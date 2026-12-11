# Iron Bank (registry1.dso.mil) credentials. The secret is created EMPTY: Terraform never holds the value, so it is
# not in state. The operator stores a JSON object with the keys "Username" and "Password" (see the
# ironbank_secret_instructions output). CodeBuild reads those two keys as secrets-manager environment variables.

resource "aws_secretsmanager_secret" "ironbank" {
  count       = var.existing_ironbank_secret_arn == null ? 1 : 0
  name        = "${var.name_prefix}/semoss-il4/ironbank"
  description = "Iron Bank registry credentials for the SEMOSS IL4 image build. JSON keys: Username, Password."
  kms_key_id  = local.kms_key_arn
}

locals {
  ironbank_secret_arn = var.existing_ironbank_secret_arn != null ? var.existing_ironbank_secret_arn : aws_secretsmanager_secret.ironbank[0].arn
}
