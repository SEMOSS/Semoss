###############################################################################
# providers.tf
# No profile, no hardcoded region: credentials come from the environment
# (AWS_PROFILE / AWS_ACCESS_KEY_ID / SSO / role assumption) and the region from
# var.region. Every resource this module creates inherits default_tags.
###############################################################################

provider "aws" {
  region = var.region

  default_tags {
    tags = merge(
      {
        Application = "semoss-il4"
        ManagedBy   = "terraform"
        Stack       = var.name_prefix
      },
      var.tags,
    )
  }
}

data "aws_caller_identity" "current" {}
data "aws_partition" "current" {}

locals {
  partition  = data.aws_partition.current.partition # "aws-us-gov" in GovCloud
  account_id = data.aws_caller_identity.current.account_id
}
