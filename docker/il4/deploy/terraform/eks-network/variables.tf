variable "region" {
  description = "GovCloud region."
  type        = string

  validation {
    condition     = contains(["us-gov-west-1", "us-gov-east-1"], var.region)
    error_message = "region must be us-gov-west-1 or us-gov-east-1."
  }
}

variable "name_prefix" {
  description = "Prefix for every resource name (3-24 characters). Use the same value as the eks module."
  type        = string

  validation {
    condition     = can(regex("^[a-z][a-z0-9-]{2,23}$", var.name_prefix))
    error_message = "name_prefix must be 3-24 characters: lower-case letters, digits and hyphens, starting with a letter."
  }
}

variable "vpc_cidr" {
  description = "CIDR of the cluster VPC. Must be a /21 (2,048 addresses): the subnet layout is derived from it. Choose a range that does not overlap your other networks."
  type        = string

  validation {
    condition     = can(cidrhost(var.vpc_cidr, 0)) && endswith(var.vpc_cidr, "/21")
    error_message = "vpc_cidr must be an IPv4 /21 block, for example 10.20.0.0/21."
  }
}

variable "create_build_vpc" {
  description = "Also create the small NAT-bearing VPC for the CodeBuild image pipeline. Set false if the pipeline already has a VPC with outbound internet access."
  type        = bool
  default     = true
}

variable "build_vpc_cidr" {
  description = "CIDR of the build VPC, required when create_build_vpc is true (a /24 is plenty; CodeBuild needs about ten free addresses in a subnet). Must not overlap vpc_cidr or your other networks."
  type        = string
  default     = null

  validation {
    condition     = var.build_vpc_cidr == null ? true : can(cidrhost(var.build_vpc_cidr, 0)) && endswith(var.build_vpc_cidr, "/24")
    error_message = "build_vpc_cidr must be an IPv4 /24 block."
  }
}

variable "build_nat_az_index" {
  description = "Which of the three Availability Zones (0, 1 or 2) holds the build VPC's NAT gateway. Change it when CreateNatGateway fails with NatGatewayLimitExceeded: the limit is per Availability Zone and the default zone may already be full. The build subnets can reach a NAT in another zone."
  type        = number
  default     = 0

  validation {
    condition     = contains([0, 1, 2], var.build_nat_az_index)
    error_message = "build_nat_az_index must be 0, 1 or 2."
  }
}

variable "internet_facing_lb" {
  description = "Give ONLY the three load-balancer subnets a route to an internet gateway, so the eks module can create an internet-facing NLB (lb_scheme = \"internet-facing\"). Nodes, pods, the database and the endpoints keep no internet path. Default false: the VPC has no internet path at all. Turning it on is an exposure decision: pair it with a narrow allowed_client_cidrs."
  type        = bool
  default     = false
}

variable "tags" {
  description = "Tags applied to every resource."
  type        = map(string)
  default     = {}
}
