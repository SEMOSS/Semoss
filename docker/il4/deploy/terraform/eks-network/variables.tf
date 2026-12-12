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

variable "tags" {
  description = "Tags applied to every resource."
  type        = map(string)
  default     = {}
}
