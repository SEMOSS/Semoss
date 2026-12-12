###############################################################################
# s3.tf — the SEMOSS object store (SEMOSS_STORAGE_PROVIDER=AWS). Apps, engines
# and published portals live here, not on a shared file system; each pod keeps a
# working copy on its own ephemeral disk and syncs from the bucket.
#
# Private, versioned, encrypted, TLS-only, public access blocked, noncurrent
# versions expire. Bucket access is by the pod role (IRSA) only (iam.tf); there is no
# bucket ACL and no cross-account access.
###############################################################################

locals {
  s3_bucket_name = coalesce(var.s3_bucket_name, "${var.name_prefix}-semoss-data-${local.account_id}-${var.region}")
}

resource "aws_s3_bucket" "data" {
  bucket        = local.s3_bucket_name
  force_destroy = var.s3_force_destroy
}

resource "aws_s3_bucket_ownership_controls" "data" {
  bucket = aws_s3_bucket.data.id

  rule {
    object_ownership = "BucketOwnerEnforced"
  }
}

resource "aws_s3_bucket_public_access_block" "data" {
  bucket                  = aws_s3_bucket.data.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

# SEMOSS lists and reads object versions (app version history), so versioning is
# required, not optional.
resource "aws_s3_bucket_versioning" "data" {
  bucket = aws_s3_bucket.data.id

  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "data" {
  bucket = aws_s3_bucket.data.id

  rule {
    bucket_key_enabled = var.s3_sse_kms

    apply_server_side_encryption_by_default {
      sse_algorithm     = var.s3_sse_kms ? "aws:kms" : "AES256"
      kms_master_key_id = var.s3_sse_kms ? local.kms_key_arn : null
    }
  }
}

resource "aws_s3_bucket_lifecycle_configuration" "data" {
  bucket = aws_s3_bucket.data.id

  # Lifecycle rules need versioning to be configured first.
  depends_on = [aws_s3_bucket_versioning.data]

  rule {
    id     = "expire-noncurrent-versions"
    status = "Enabled"

    filter {}

    noncurrent_version_expiration {
      noncurrent_days = var.s3_noncurrent_version_expiration_days
    }

    abort_incomplete_multipart_upload {
      days_after_initiation = 7
    }
  }

  rule {
    id     = "remove-expired-delete-markers"
    status = "Enabled"

    filter {}

    expiration {
      expired_object_delete_marker = true
    }
  }
}

data "aws_iam_policy_document" "bucket" {
  statement {
    sid       = "DenyInsecureTransport"
    effect    = "Deny"
    actions   = ["s3:*"]
    resources = [aws_s3_bucket.data.arn, "${aws_s3_bucket.data.arn}/*"]
    principals {
      type        = "*"
      identifiers = ["*"]
    }
    condition {
      test     = "Bool"
      variable = "aws:SecureTransport"
      values   = ["false"]
    }
  }
}

resource "aws_s3_bucket_policy" "data" {
  bucket = aws_s3_bucket.data.id
  policy = data.aws_iam_policy_document.bucket.json

  depends_on = [aws_s3_bucket_public_access_block.data]
}
