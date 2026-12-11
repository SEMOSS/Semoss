###############################################################################
# vpc-endpoints.tf — optional (create_vpc_endpoints). What a private GovCloud VPC
# with no NAT needs for this stack. The container sets AWS_USE_FIPS_ENDPOINT=true,
# so its SDK calls go to the *-fips host names; those resolve to a private IP only
# through the matching -fips interface endpoint (private DNS), hence both the
# plain and the FIPS endpoint for Secrets Manager (the Fargate agent uses the
# plain name, the application and the db-init Lambda the FIPS one).
#
#   S3                       gateway   ECR layers, SEMOSS data (s3-fips resolves to S3 addresses
#                                      and is carried by the same gateway endpoint)
#   ecr.api, ecr.dkr         interface image pull
#   logs                     interface awslogs driver
#   secretsmanager           interface Fargate secret injection
#   secretsmanager-fips      interface tls-init, db-init Lambda
#   kms-fips                 interface any direct KMS call from the SDK
#   bedrock-runtime-fips     interface model invocation
#   ssmmessages              interface only with enable_execute_command
#
# Availability of each -fips service was confirmed in us-gov-west-1 only. If you
# already have endpoints for these services in the VPC, leave this off (a second
# endpoint with private DNS for the same name fails to create).
###############################################################################

locals {
  interface_endpoint_services = concat(
    ["ecr.api", "ecr.dkr", "logs", "secretsmanager", "secretsmanager-fips", "kms-fips", "bedrock-runtime-fips"],
    var.enable_execute_command ? ["ssmmessages"] : [],
  )
  endpoint_subnet_ids = coalesce(var.endpoint_subnet_ids, var.private_subnet_ids)
}

data "aws_prefix_list" "s3" {
  count = var.create_vpc_endpoints ? 1 : 0

  name = "com.amazonaws.${var.region}.s3"
}

resource "aws_vpc_endpoint" "s3" {
  count = var.create_vpc_endpoints ? 1 : 0

  vpc_id            = var.vpc_id
  service_name      = "com.amazonaws.${var.region}.s3"
  vpc_endpoint_type = "Gateway"
  route_table_ids   = var.private_route_table_ids

  lifecycle {
    precondition {
      condition     = length(var.private_route_table_ids) > 0
      error_message = "create_vpc_endpoints = true needs private_route_table_ids (the route tables of the private subnets) for the S3 gateway endpoint."
    }
  }
}

resource "aws_vpc_endpoint" "interface" {
  for_each = var.create_vpc_endpoints ? toset(local.interface_endpoint_services) : toset([])

  vpc_id              = var.vpc_id
  service_name        = "com.amazonaws.${var.region}.${each.key}"
  vpc_endpoint_type   = "Interface"
  subnet_ids          = local.endpoint_subnet_ids
  security_group_ids  = [aws_security_group.endpoints[0].id]
  private_dns_enabled = true

  tags = {
    Name = "${var.name_prefix}-${each.key}"
  }
}
