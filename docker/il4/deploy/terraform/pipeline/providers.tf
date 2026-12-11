# Region and credentials come from var.region and the usual AWS environment/profile settings; nothing site-specific
# is hardcoded here.
provider "aws" {
  region = var.region

  default_tags {
    tags = var.tags
  }
}

data "aws_partition" "current" {}
data "aws_caller_identity" "current" {}
