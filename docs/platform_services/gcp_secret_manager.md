# GCP Secret Manager secret store

Set `SECRET_STORE_ENABLED` to `true` and `SECRET_STORE_TYPE` to `GCP_SECRET_MANAGER` to keep engine and insight secrets in Google Cloud Secret Manager. The connector is [GcpSecretManagerUtil](../../src/prerna/io/connector/secrets/gcp/secretmanager/GcpSecretManagerUtil.java). It calls the Secret Manager REST API, so it adds no client library.

## Settings

Each is read from the environment first and then from RDF_Map.

| Setting | Meaning |
|---|---|
| `GCP_SECRET_MANAGER_PROJECT_ID` | The project that holds the secrets. Blank uses the project of the credentials or the metadata server. |
| `GCP_SECRET_MANAGER_CREDENTIALS_FILE` | A service account key file. Blank uses Application Default Credentials: Workload Identity on GKE, or `gcloud auth application-default login` on a laptop. |
| `GCP_SECRET_MANAGER_ENDPOINT` | An endpoint override, such as a private service connect address. |
| `GCP_SECRET_MANAGER_REPLICA_LOCATIONS` | Comma separated locations for new secrets, such as `us-east4`. Blank uses automatic replication. |

The base paths `SECRETS_DB_PATH`, `SECRETS_PROJECT_PATH` and the other `SECRETS_*_PATH` settings work as they do for the other stores.

## What is stored

One secret per engine, insight and insight encryption key. Its value is a JSON object of names and values, such as `{"USERNAME":"reader","PASSWORD":"..."}`. The engine reads the keys in upper case, and a key held in the store wins over the same key in the smss file.

Secret ids allow only letters, digits, hyphens and underscores, so the parts are joined with a hyphen and any other character becomes an underscore:

| Secret | Id |
|---|---|
| Engine | `<base path>-<engine id>`, such as `semoss_database-<engine id>` for a base path of `semoss/database` |
| Insight | `<project base path>-<project id>-<insight id>` |
| Insight encryption key | the insight id followed by `-insightencrypt` |

A write adds a new version of the secret and disables the one before it, so only the latest value can be read. Reads use the `latest` version. A script that loads secrets without going through `ISecrets` must use the same ids and the same JSON shape.

## Access

| Who | Roles |
|---|---|
| The server, to only read secrets an admin loaded | `roles/secretmanager.secretAccessor` |
| The server, to also change secrets (the upload, model id and engine copy reactors write them) | `roles/secretmanager.admin`, because creating and deleting a secret has no narrower predefined role |
| An admin script that loads secrets | `roles/secretmanager.admin` |

A write also disables the previous version, which needs `secretmanager.versions.disable`. The grant can be limited to the base path with an IAM condition on the secret name.
