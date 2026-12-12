###############################################################################
# secrets.tf — Secrets Manager containers for the four TLS/CAC files the image
# needs at /run/secrets before Tomcat starts, and the application's database
# credential.
#
# The four TLS/CAC secrets are created EMPTY on purpose: private keys and trust
# stores never pass through Terraform or its state. Fill them after the first
# apply (see the first_run output):
#
#   tls_keystore                  SecretBinary  server.bcfks   (BCFKS: server private key + full chain)
#   tls_keystore_password         SecretString  server.password (keystore and key password)
#   cac_truststore                SecretBinary  cac-truststore.bcfks (BCFKS of the DoD PKI root and
#                                               intermediate CAs - public certificates only)
#   cac_truststore_password       SecretString  cac-truststore.password (A-Za-z0-9._@%+=:,/- only)
#
# Build the CAC trust store with ../../scripts/build_cac_truststore.sh; for a
# development self-signed server certificate use ../../scripts/populate_dev_tls.sh.
# Until all four hold a value the tls-init container fails and no task starts.
###############################################################################

locals {
  tls_secrets = {
    tls_keystore            = { name = "tls-keystore", description = "server.bcfks (SecretBinary): BCFKS keystore with the server private key and chain. Populated out-of-band." }
    tls_keystore_password   = { name = "tls-keystore-password", description = "server.password (SecretString): password of server.bcfks. Populated out-of-band." }
    cac_truststore          = { name = "cac-truststore", description = "cac-truststore.bcfks (SecretBinary): BCFKS of the DoD PKI CA certificates. Populated out-of-band." }
    cac_truststore_password = { name = "cac-truststore-password", description = "cac-truststore.password (SecretString): integrity password of cac-truststore.bcfks. Populated out-of-band." }
  }
}

resource "aws_secretsmanager_secret" "tls" {
  for_each = local.tls_secrets

  name                    = "${var.name_prefix}-${each.value.name}"
  description             = each.value.description
  kms_key_id              = local.kms_key_arn
  recovery_window_in_days = var.secret_recovery_window_days
}

# Application database role. The password is generated here and stored in
# Secrets Manager; the db-init Lambda creates the role with it. It appears in
# the Terraform state (as in any random_password flow), so keep the state in an
# encrypted, access-controlled backend. It is never an output.
resource "random_password" "semoss_app_db" {
  length  = 32
  special = false # alphanumeric: the Lambda must inline it into CREATE ROLE
}

resource "aws_secretsmanager_secret" "semoss_app_db" {
  name                    = "${var.name_prefix}-semoss-app-db-credential"
  description             = "semoss_app PostgreSQL role (JSON: username, password). Read by the db-init Lambda; the pods get it as the semoss-db Kubernetes Secret in the generated manifests."
  kms_key_id              = local.kms_key_arn
  recovery_window_in_days = var.secret_recovery_window_days
}

resource "aws_secretsmanager_secret_version" "semoss_app_db" {
  secret_id = aws_secretsmanager_secret.semoss_app_db.id
  secret_string = jsonencode({
    username = local.db_app_username
    password = random_password.semoss_app_db.result
  })
}
