"""
db_init.py — one-shot / idempotent RDS PostgreSQL database bootstrapper.

Invoked by Terraform (aws_lambda_invocation, see db-init.tf) after the RDS
PostgreSQL instance is available. Creates the fixed set of system databases
SEMOSS expects to already exist before it starts: security, localmaster,
scheduler, themes, user_tracking, model_logs, prompt_hub, audit_logs (the
exact list lives in local.system_databases in Terraform and is passed in
here via the DB_NAMES env var so it is never hard-coded twice).

Uses pg8000 (pure-Python PostgreSQL driver, vendored under lambda/vendor/ so
no build step or compiled layer is needed)
instead of psycopg2, which requires a compiled libpq C extension and would
need a Docker-based Lambda layer build step.

Idempotency: PostgreSQL's CREATE DATABASE has no IF NOT EXISTS clause, so
each target database is checked via pg_database before being created. Safe
to invoke repeatedly (re-running finds everything already created and is a
no-op) — required because aws_lambda_invocation re-invokes on every
`terraform apply` where its trigger inputs change.

Also creates/updates a dedicated "semoss_app" Postgres role (credential in
Secrets Manager, see APP_DB_SECRET_ARN / db-init.tf) and makes it the OWNER
of every target database and that database's "public" schema. This runs as
the master user only for this one-time bootstrap — the running SEMOSS
application itself is only ever given the semoss_app credential (iam.tf), never
the RDS master secret, so a compromised task can't get admin DB access. Ownership (not just GRANT) is what's needed here:
Postgres 15+ no longer grants CREATE on the "public" schema to non-owners by
default, and SEMOSS's own migrations need to create tables in it.
"""

import json
import logging
import os
import re
import ssl
import sys

# Vendored pure-Python dependencies (pg8000 + scramp + asn1crypto +
# python-dateutil + six) live alongside this file at lambda/vendor/ and are
# zipped into the same Lambda package by the archive_file data source in
# db-init.tf — no site-packages install or compiled layer needed. Lambda's
# default sys.path includes the package root (/var/task) but NOT a "vendor"
# subdirectory inside it, so without this, "import pg8000" fails with
# "No module named 'pg8000'" even though the files are physically present
# in the deployment zip (confirmed via a real invocation failure) — this
# must run before any of the vendored imports below.
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "vendor"))

import boto3

import pg8000.native as pg8000_native  # noqa: E402

logger = logging.getLogger()
logger.setLevel(logging.INFO)

secrets_client = boto3.client("secretsmanager")


HERE = os.path.dirname(os.path.abspath(__file__))
IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,62}$")


def _tls_context():
    """Verify the RDS server certificate chain AND host name (the equivalent of
    sslmode=verify-full). Trust is limited to the AWS GovCloud RDS root bundle for
    this region, committed under lambda/certs/ (downloaded from the AWS RDS truststore;
    SHA-256 recorded in the module README). pg8000's ssl_context=True would encrypt
    but NOT verify, so a context is built explicitly instead."""
    region = os.environ["AWS_REGION"]
    cafile = os.path.join(HERE, "certs", f"{region}-bundle.pem")
    if not os.path.isfile(cafile):
        raise RuntimeError(f"no RDS root bundle for region {region} under lambda/certs/")
    context = ssl.create_default_context(cafile=cafile)
    context.check_hostname = True
    context.verify_mode = ssl.CERT_REQUIRED
    return context


def _get_secret_credentials(secret_arn):
    """Fetch a username/password JSON secret (used for both the RDS-managed
    master secret and the semoss_app secret - same shape)."""
    response = secrets_client.get_secret_value(SecretId=secret_arn)
    payload = json.loads(response["SecretString"])
    return payload["username"], payload["password"]


def _database_exists(conn, db_name):
    rows = conn.run(
        "SELECT 1 FROM pg_database WHERE datname = :db_name", db_name=db_name
    )
    return len(rows) > 0


def _role_exists(conn, role_name):
    rows = conn.run(
        "SELECT 1 FROM pg_roles WHERE rolname = :role_name", role_name=role_name
    )
    return len(rows) > 0


def _ensure_app_role(conn, role_name, password):
    """Create the semoss_app role if missing, otherwise sync its password
    (Terraform's random_password is stable across applies unless explicitly
    rotated, so this ALTER is normally a no-op - it's here so a deliberate
    rotation of the Secrets Manager value actually takes effect).

    PostgreSQL DDL (CREATE ROLE / ALTER ROLE) does not accept bind
    parameters at all - only DML (SELECT/INSERT/UPDATE/...) does - so
    conn.run(..., password=password)'s ":password" placeholder fails with a
    parser-level "syntax error at or near $1" here (confirmed via a real
    invocation failure). The password literal must be inlined into the DDL
    string instead. This is still safe: the value only ever comes from
    Terraform's random_password (db-init.tf), which is alphanumeric-only
    (special = false) - the quote-doubling below is defensive-in-depth, not
    load-bearing on that guarantee.
    """
    escaped_password = password.replace("'", "''")
    if _role_exists(conn, role_name):
        conn.run(f"ALTER ROLE \"{role_name}\" WITH LOGIN PASSWORD '{escaped_password}'")
        logger.info("Role %s already existed - password synced", role_name)
    else:
        conn.run(f"CREATE ROLE \"{role_name}\" WITH LOGIN PASSWORD '{escaped_password}'")
        logger.info("Created role %s", role_name)


def _make_app_role_owner(default_conn, connect_kwargs, db_name, role_name):
    """Owning the database AND its "public" schema (two separate ownership
    concepts in Postgres) is what lets semoss_app create tables during
    SEMOSS's own migrations - see module docstring for why GRANT alone isn't
    enough on Postgres 15+. Database ownership can be set from any
    connection (default_conn, already open); schema ownership must be set
    from a connection to that specific database, so a short-lived one is
    opened just for that statement."""
    default_conn.run(f'ALTER DATABASE "{db_name}" OWNER TO "{role_name}"')

    with pg8000_native.Connection(database=db_name, **connect_kwargs) as db_conn:
        db_conn.run(f'ALTER SCHEMA public OWNER TO "{role_name}"')


def handler(event, context):
    """
    Env vars (set by Terraform in db-init.tf):
      DB_SECRET_ARN      - Secrets Manager ARN of the RDS master-user secret
      APP_DB_SECRET_ARN  - Secrets Manager ARN of the semoss_app credential
                           (username/password JSON, same shape as the master
                           secret - see aws_secretsmanager_secret_version.
                           semoss_app_db in db-init.tf)
      DB_HOST            - RDS instance endpoint
      DB_PORT            - PostgreSQL port (5432)
      DEFAULT_DB         - existing default database to connect to (postgres)
      DB_NAMES           - comma-separated list of target database names to
                           ensure exist (local.system_databases)
    """
    secret_arn = os.environ["DB_SECRET_ARN"]
    app_secret_arn = os.environ["APP_DB_SECRET_ARN"]
    host = os.environ["DB_HOST"]
    port = int(os.environ["DB_PORT"])
    default_db = os.environ["DEFAULT_DB"]
    target_db_names = [
        name.strip() for name in os.environ["DB_NAMES"].split(",") if name.strip()
    ]

    username, password = _get_secret_credentials(secret_arn)
    app_role_name, app_role_password = _get_secret_credentials(app_secret_arn)
    if not IDENTIFIER.match(app_role_name):
        raise ValueError(f"Refusing to use unexpected application role name: {app_role_name!r}")

    logger.info(
        "Connecting to %s:%s/%s as %s to provision %d SEMOSS databases",
        host,
        port,
        default_db,
        username,
        len(target_db_names),
    )

    # TLS is mandatory AND verified (chain + host name against the pinned GovCloud RDS
    # roots); the instance also sets rds.force_ssl=1 in its parameter group (rds.tf).
    # The same context is reused for the short-lived per-database connections
    # _make_app_role_owner opens to set "public" schema ownership.
    connect_kwargs = dict(
        user=username, password=password, host=host, port=port, ssl_context=_tls_context()
    )

    conn = pg8000_native.Connection(database=default_db, **connect_kwargs)

    created = []
    already_existed = []

    try:
        _ensure_app_role(conn, app_role_name, app_role_password)

        for db_name in target_db_names:
            # Identifier is validated against the same pattern Terraform
            # enforces on var.semoss_database_names (see variables.tf) before
            # this function is ever invoked, but we defensively double-check
            # here since this string is interpolated directly into DDL.
            if not db_name.replace("_", "").isalnum():
                raise ValueError(
                    f"Refusing to operate on database with unexpected name: {db_name!r}"
                )

            if _database_exists(conn, db_name):
                logger.info("Database %s already exists - skipping creation", db_name)
                already_existed.append(db_name)
            else:
                # CREATE DATABASE cannot run inside a multi-statement
                # transaction block and has no IF NOT EXISTS form - the
                # existence check above is the only available idempotency
                # mechanism.
                logger.info("Creating database %s", db_name)
                conn.run(f'CREATE DATABASE "{db_name}"')
                created.append(db_name)

            # Always (re-)assert ownership, even for a database that already
            # existed before this feature was added - ALTER ... OWNER TO is
            # idempotent (a no-op if already owned by semoss_app), so this
            # safely retrofits databases created by an older version of this
            # Lambda.
            _make_app_role_owner(conn, connect_kwargs, db_name, app_role_name)
    finally:
        conn.close()

    result = {
        "created": created,
        "already_existed": already_existed,
        "total_target_databases": len(target_db_names),
    }
    logger.info("db_init result: %s", json.dumps(result))
    return result
