#!/bin/sh
set -eu
if [ "${JAVA_TOOL_OPTIONS+x}" ] || [ "${JDK_JAVA_OPTIONS+x}" ] || [ "${JAVA_OPTS+x}" ]; then
    echo "Do not inject global JVM options; use reviewed CATALINA_OPTS instead." >&2
    exit 1
fi
# The start-up steps that do not depend on one another run side by side: three of them are JVM starts and
# sequentially they added about 11 s to every pod start. Each background step is remembered in $pids and
# join() waits for all of them and stops the container if any one failed, so a failing step stops it exactly
# as it did when they ran one after another (set -e does not see a failure inside a background job).
pids=""
join() {
    rc=0
    for pid in $pids; do
        wait "$pid" || rc=1
    done
    pids=""
    [ "$rc" -eq 0 ] || exit 1
}
# The same provider options are used by the check and by the Tomcat JVM.
(
    . /opt/tomcat/bin/setenv.sh
    java $CATALINA_OPTS -cp '/opt/fips/*:/opt/fips-check' FipsCheck
) &
pids="$pids $!"
(
    . /opt/tomcat/bin/setenv.sh
    java $CATALINA_OPTS -cp '/opt/fips/*:/opt/fips-check:/opt/tomcat/webapps/Monolith/WEB-INF/lib/*' JdbcCheck
) &
pids="$pids $!"
/opt/semoss-python/bin/python -I -c \
    'import sys, pandas, pyarrow, jsonpickle; assert sys.version_info[:2] == (3, 14); print("PASS: Python 3.14 core imports")' &
pids="$pids $!"
if [ "${1:-}" = "--check" ]; then
    join
    exit 0
fi
if [ "${1:-}" != "run" ] || [ "$#" -ne 1 ]; then
    echo "Usage: semoss-entrypoint [run|--check]" >&2
    exit 1
fi
for file in /run/secrets/server.bcfks /run/secrets/server.password; do
    if [ ! -r "$file" ] || [ ! -s "$file" ]; then
        echo "Required TLS secret is missing, empty, or unreadable: $file" >&2
        exit 1
    fi
done
# CAC/PIV is required unless a site explicitly sets CAC_PIV_REQUIRED=false (see
# conf/setenv.sh). The connector can only judge a card against the DoD PKI trust
# store a site mounts, so refuse to start without it rather than fall back to
# the JVM's public-CA store, which would accept any publicly issued certificate.
if [ "${CAC_PIV_REQUIRED:-true}" = "true" ]; then
    for file in /run/secrets/cac-truststore.bcfks /run/secrets/cac-truststore.password; do
        if [ ! -r "$file" ] || [ ! -s "$file" ]; then
            echo "CAC/PIV is required but its trust store secret is missing, empty, or unreadable: $file" >&2
            echo "Mount the DoD PKI CA bundle, or set CAC_PIV_REQUIRED=false to run without CAC/PIV." >&2
            exit 1
        fi
    done
    # the password reaches Tomcat through a space-separated JVM option, so keep it to a safe alphabet
    if [ -n "$(tr -d 'A-Za-z0-9._@%+=:,/-' < /run/secrets/cac-truststore.password | tr -d '\n')" ]; then
        echo "/run/secrets/cac-truststore.password may only contain letters, digits and . _ @ % + = : , / -" >&2
        exit 1
    fi
fi
# Render deployment-supplied configuration into the SEMOSS home before SEMOSS starts. Each renderer
# does nothing unless its settings are present, and a partial or invalid setting stops the container.
#   render_system_smss.py       CUSTOM_<P>_* -> the eight system databases on PostgreSQL (else embedded H2)
#   render_bedrock_models.py    BEDROCK_MODELS -> Amazon Bedrock model definitions (task role, no stored keys)
#   render_social_properties.py SEMOSS_CAC_ACCESS_KEYS_ALLOWED -> opt-in access keys for CAC users (off by default)
# They write only db/, model/ and social.properties, which none of the other steps here read.
(
    /opt/semoss-python/bin/python -I /usr/local/bin/render_system_smss.py
    /opt/semoss-python/bin/python -I /usr/local/bin/render_bedrock_models.py
    /opt/semoss-python/bin/python -I /usr/local/bin/render_social_properties.py
) &
pids="$pids $!"
# Shared login sessions (SESSION_STORE=jdbc): validate the settings, write the
# Monolith-only Tomcat descriptor to a private temporary directory, and make sure the
# session table exists. Any failure stops the container rather than letting it run
# with sessions that other containers cannot see. SESSION_STORE_* are read from the
# environment, never from the command line.
(
    case "${SESSION_STORE:-memory}" in
        memory) ;;
        jdbc)
            /opt/semoss-python/bin/python -I /opt/python-check/session_store.py prepare /tmp/session-store
            (
                . /opt/tomcat/bin/setenv.sh
                java $CATALINA_OPTS -cp '/opt/fips/*:/opt/fips-check:/opt/tomcat/webapps/Monolith/WEB-INF/lib/*' SessionStoreInit
            )
            ;;
        *)
            echo "SESSION_STORE must be memory or jdbc" >&2
            exit 1
            ;;
    esac
) &
pids="$pids $!"
# Shared object storage (SEMOSS_STORAGE_PROVIDER=AWS or S3): make sure the image's platform
# projects are in the bucket. SEMOSS pulls an app's portal from the bucket with a sync that
# deletes local files the bucket lacks, so an empty bucket makes every platform app 404.
# Does nothing for other storage; a failure stops the container (see the script's notes).
/opt/semoss-python/bin/python -I /opt/python-check/seed_platform_projects.py &
pids="$pids $!"
# Nothing below runs until every step above has succeeded.
join
# Metadata tags for engines (SEMOSS_ENGINE_TAGS), for example the text-generation tag the
# playground needs before it offers a model. Validated now, so a bad value stops the container;
# applied in the background once SEMOSS has registered the engines, so it never delays startup.
if [ -n "${SEMOSS_ENGINE_TAGS:-}" ]; then
    /opt/semoss-python/bin/python -I /opt/python-check/seed_engine_tags.py prepare /tmp/engine-tags.tsv
    (
        . /opt/tomcat/bin/setenv.sh
        exec java $CATALINA_OPTS -cp '/opt/fips/*:/opt/fips-check:/opt/tomcat/webapps/Monolith/WEB-INF/lib/*' EngineTagSeed /tmp/engine-tags.tsv
    ) &
fi
exec /opt/tomcat/bin/catalina.sh run
