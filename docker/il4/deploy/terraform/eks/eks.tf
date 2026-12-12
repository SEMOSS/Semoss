###############################################################################
# eks.tf - EKS Auto Mode cluster, private endpoint only, three AZs, secrets
# envelope-encrypted with the module's KMS key. The built-in "general-purpose"
# node pool supplies nodes; SEMOSS pods select amd64.
###############################################################################

resource "aws_cloudwatch_log_group" "eks" {
  name              = local.log_group_names.eks
  retention_in_days = var.log_retention_days
  kms_key_id        = local.kms_key_arn

  depends_on = [aws_kms_key.this]
}

resource "aws_eks_cluster" "this" {
  name                          = "${var.name_prefix}-cluster"
  role_arn                      = aws_iam_role.eks_cluster.arn
  version                       = var.eks_version
  bootstrap_self_managed_addons = false

  access_config {
    authentication_mode                         = "API"
    bootstrap_cluster_creator_admin_permissions = true
  }

  vpc_config {
    subnet_ids              = var.private_subnet_ids
    endpoint_private_access = true
    endpoint_public_access  = false
  }

  compute_config {
    enabled       = true
    node_pools    = ["general-purpose"]
    node_role_arn = aws_iam_role.eks_node.arn
  }

  kubernetes_network_config {
    elastic_load_balancing {
      enabled = true
    }
  }

  storage_config {
    block_storage {
      enabled = true
    }
  }

  encryption_config {
    resources = ["secrets"]
    provider {
      key_arn = local.kms_key_arn
    }
  }

  enabled_cluster_log_types = ["api", "audit", "authenticator"]

  depends_on = [
    aws_iam_role_policy_attachment.eks_cluster,
    aws_iam_role_policy_attachment.eks_node,
    aws_cloudwatch_log_group.eks,
  ]
}

resource "aws_iam_openid_connect_provider" "eks" {
  url            = aws_eks_cluster.this.identity[0].oidc[0].issuer
  client_id_list = ["sts.amazonaws.com"]
}
