# Mirror target for the approved ZooKeeper image (never pulled from a public registry at run time).
resource "aws_ecr_repository" "zookeeper" {
  name                 = "${var.name_prefix}-zookeeper"
  image_tag_mutability = "IMMUTABLE"
  force_delete         = true

  image_scanning_configuration {
    scan_on_push = true
  }
  encryption_configuration {
    encryption_type = "KMS"
    kms_key         = local.kms_key_arn
  }
}
