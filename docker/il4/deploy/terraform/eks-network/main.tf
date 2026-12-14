###############################################################################
# eks-network - the network the eks module deploys into.
#
#   * a VPC with NO internet path: three subnets each for nodes and pods, the
#     database, the VPC endpoints and the internal load balancer, an S3 gateway
#     endpoint and the interface endpoints the cluster, the pods and the db-init
#     Lambda need (FIPS variants where the service has them);
#   * optionally (create_build_vpc) a second, small VPC with a NAT gateway for the
#     CodeBuild image pipeline, which has to reach Iron Bank and the Monolith
#     source on the internet. Keep it separate so the cluster VPC stays closed.
#
# Skip this module if your site already provides such a VPC; the eks module only
# needs the outputs below as inputs.
###############################################################################

terraform {
  required_version = ">= 1.5"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = ">= 6.0, < 7.0"
    }
  }
}

provider "aws" {
  region = var.region
  default_tags { tags = var.tags }
}

data "aws_availability_zones" "available" {
  state = "available"
}

locals {
  prefix = var.name_prefix
  azs    = slice(data.aws_availability_zones.available.names, 0, 3)

  # Layout of the /21 (2,048 addresses):
  #   nodes and pods   three /23     (offsets 0, 512, 1024)
  #   database         three /26     (offset 1536)
  #   VPC endpoints    three /27     (offset 1728)
  #   load balancer    three /27     (offset 1824)
  app_cidrs = [for i in range(3) : cidrsubnet(var.vpc_cidr, 2, i)]
  db_cidrs  = [for i in range(3) : cidrsubnet(var.vpc_cidr, 5, 24 + i)]
  ep_cidrs  = [for i in range(3) : cidrsubnet(var.vpc_cidr, 6, 54 + i)]
  lb_cidrs  = [for i in range(3) : cidrsubnet(var.vpc_cidr, 6, 57 + i)]

  interface_endpoints = [
    "ec2", "ecr.api", "ecr.dkr", "sts", "logs", "elasticloadbalancing", "autoscaling", "eks", "eks-auth",
    "secretsmanager", "secretsmanager-fips", "kms", "kms-fips", "bedrock-runtime", "bedrock-runtime-fips",
    "rds", "monitoring", "ssm", "ssmmessages", "ec2messages",
  ]
}

############ EKS VPC (no internet path) ############
resource "aws_vpc" "eks" {
  cidr_block           = var.vpc_cidr
  enable_dns_support   = true
  enable_dns_hostnames = true
  tags                 = { Name = "${local.prefix}-eks-vpc" }
}

resource "aws_subnet" "app" {
  count             = 3
  vpc_id            = aws_vpc.eks.id
  cidr_block        = local.app_cidrs[count.index]
  availability_zone = local.azs[count.index]
  tags              = { Name = "${local.prefix}-app-${count.index}" }
}
resource "aws_subnet" "db" {
  count             = 3
  vpc_id            = aws_vpc.eks.id
  cidr_block        = local.db_cidrs[count.index]
  availability_zone = local.azs[count.index]
  tags              = { Name = "${local.prefix}-db-${count.index}" }
}
resource "aws_subnet" "ep" {
  count             = 3
  vpc_id            = aws_vpc.eks.id
  cidr_block        = local.ep_cidrs[count.index]
  availability_zone = local.azs[count.index]
  tags              = { Name = "${local.prefix}-endpoints-${count.index}" }
}
resource "aws_subnet" "lb" {
  count             = 3
  vpc_id            = aws_vpc.eks.id
  cidr_block        = local.lb_cidrs[count.index]
  availability_zone = local.azs[count.index]
  tags = {
    Name                              = "${local.prefix}-lb-${count.index}"
    "kubernetes.io/role/internal-elb" = "1"
    "kubernetes.io/role/elb"          = var.internet_facing_lb ? "1" : null
  }
}

resource "aws_route_table" "eks" {
  vpc_id = aws_vpc.eks.id
  tags   = { Name = "${local.prefix}-eks-private" }
}
resource "aws_route_table_association" "app" {
  count          = 3
  subnet_id      = aws_subnet.app[count.index].id
  route_table_id = aws_route_table.eks.id
}
resource "aws_route_table_association" "db" {
  count          = 3
  subnet_id      = aws_subnet.db[count.index].id
  route_table_id = aws_route_table.eks.id
}
resource "aws_route_table_association" "ep" {
  count          = 3
  subnet_id      = aws_subnet.ep[count.index].id
  route_table_id = aws_route_table.eks.id
}
# Opt-in (internet_facing_lb): the load-balancer subnets alone get a route to an internet gateway so an
# internet-facing NLB can be created. Nodes, pods, the database and the endpoints stay on the private route table
# and keep no internet path. Off by default; the VPC then has no internet path at all.
resource "aws_internet_gateway" "lb" {
  count  = var.internet_facing_lb ? 1 : 0
  vpc_id = aws_vpc.eks.id
  tags   = { Name = "${local.prefix}-lb-igw" }
}
resource "aws_route_table" "lb_public" {
  count  = var.internet_facing_lb ? 1 : 0
  vpc_id = aws_vpc.eks.id
  route {
    cidr_block = "0.0.0.0/0"
    gateway_id = aws_internet_gateway.lb[0].id
  }
  tags = { Name = "${local.prefix}-lb-public" }
}
resource "aws_route_table_association" "lb" {
  count          = 3
  subnet_id      = aws_subnet.lb[count.index].id
  route_table_id = var.internet_facing_lb ? aws_route_table.lb_public[0].id : aws_route_table.eks.id
}

resource "aws_vpc_endpoint" "s3" {
  vpc_id            = aws_vpc.eks.id
  service_name      = "com.amazonaws.${var.region}.s3"
  vpc_endpoint_type = "Gateway"
  route_table_ids   = [aws_route_table.eks.id]
  tags              = { Name = "${local.prefix}-s3" }
}

resource "aws_security_group" "endpoints" {
  name        = "${local.prefix}-endpoints"
  description = "Interface VPC endpoints: HTTPS from inside the VPC"
  vpc_id      = aws_vpc.eks.id
  ingress {
    description = "HTTPS from the VPC"
    from_port   = 443
    to_port     = 443
    protocol    = "tcp"
    cidr_blocks = [aws_vpc.eks.cidr_block]
  }
  tags = { Name = "${local.prefix}-endpoints" }
}

resource "aws_vpc_endpoint" "interface" {
  for_each            = toset(local.interface_endpoints)
  vpc_id              = aws_vpc.eks.id
  service_name        = "com.amazonaws.${var.region}.${each.key}"
  vpc_endpoint_type   = "Interface"
  subnet_ids          = aws_subnet.ep[*].id
  security_group_ids  = [aws_security_group.endpoints.id]
  private_dns_enabled = true
  tags                = { Name = "${local.prefix}-${each.key}" }
}

############ Build VPC (NAT for CodeBuild) ############
resource "aws_vpc" "build" {
  count = var.create_build_vpc ? 1 : 0

  lifecycle {
    precondition {
      condition     = var.build_vpc_cidr != null
      error_message = "build_vpc_cidr is required when create_build_vpc is true."
    }
  }

  cidr_block           = var.build_vpc_cidr
  enable_dns_support   = true
  enable_dns_hostnames = true
  tags                 = { Name = "${local.prefix}-build-vpc" }
}
resource "aws_internet_gateway" "build" {
  count  = var.create_build_vpc ? 1 : 0
  vpc_id = aws_vpc.build[0].id
  tags   = { Name = "${local.prefix}-build-igw" }
}
resource "aws_subnet" "build_public" {
  count             = var.create_build_vpc ? 1 : 0
  vpc_id            = aws_vpc.build[0].id
  cidr_block        = cidrsubnet(var.build_vpc_cidr, 4, 0)
  availability_zone = local.azs[var.build_nat_az_index]
  tags              = { Name = "${local.prefix}-build-public" }
}
resource "aws_subnet" "build_private" {
  count             = var.create_build_vpc ? 2 : 0
  vpc_id            = aws_vpc.build[0].id
  cidr_block        = cidrsubnet(var.build_vpc_cidr, 3, 2 + count.index)
  availability_zone = local.azs[count.index]
  tags              = { Name = "${local.prefix}-build-private-${count.index}" }
}
resource "aws_eip" "nat" {
  count  = var.create_build_vpc ? 1 : 0
  domain = "vpc"
  tags   = { Name = "${local.prefix}-build-nat" }
}
resource "aws_nat_gateway" "build" {
  count         = var.create_build_vpc ? 1 : 0
  allocation_id = aws_eip.nat[0].id
  subnet_id     = aws_subnet.build_public[0].id
  depends_on    = [aws_internet_gateway.build]
  tags          = { Name = "${local.prefix}-build-nat" }
}
resource "aws_route_table" "build_public" {
  count  = var.create_build_vpc ? 1 : 0
  vpc_id = aws_vpc.build[0].id
  route {
    cidr_block = "0.0.0.0/0"
    gateway_id = aws_internet_gateway.build[0].id
  }
  tags = { Name = "${local.prefix}-build-public" }
}
resource "aws_route_table" "build_private" {
  count  = var.create_build_vpc ? 1 : 0
  vpc_id = aws_vpc.build[0].id
  route {
    cidr_block     = "0.0.0.0/0"
    nat_gateway_id = aws_nat_gateway.build[0].id
  }
  tags = { Name = "${local.prefix}-build-private" }
}
resource "aws_route_table_association" "build_public" {
  count          = var.create_build_vpc ? 1 : 0
  subnet_id      = aws_subnet.build_public[0].id
  route_table_id = aws_route_table.build_public[0].id
}
resource "aws_route_table_association" "build_private" {
  count          = var.create_build_vpc ? 2 : 0
  subnet_id      = aws_subnet.build_private[count.index].id
  route_table_id = aws_route_table.build_private[0].id
}

output "eks_vpc_id" { value = aws_vpc.eks.id }
output "eks_vpc_cidr" { value = aws_vpc.eks.cidr_block }
output "app_subnet_ids" {
  description = "eks module: private_subnet_ids (and bastion_subnet_id: any one of them)"
  value       = aws_subnet.app[*].id
}
output "db_subnet_ids" {
  description = "eks module: db_subnet_ids"
  value       = aws_subnet.db[*].id
}
output "lb_subnet_ids" {
  description = "eks module: lb_subnet_ids"
  value       = aws_subnet.lb[*].id
}
output "endpoint_sg_id" {
  description = "eks module: endpoint_sg_id"
  value       = aws_security_group.endpoints.id
}
output "build_vpc_id" {
  description = "pipeline module: vpc_id (null when create_build_vpc = false)"
  value       = one(aws_vpc.build[*].id)
}
output "build_subnet_ids" {
  description = "pipeline module: subnet_ids (empty when create_build_vpc = false)"
  value       = aws_subnet.build_private[*].id
}
