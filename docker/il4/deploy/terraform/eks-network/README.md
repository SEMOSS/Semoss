# Network for the EKS deployment

A VPC with **no internet path** for the cluster, and optionally a small NAT-bearing VPC for the image pipeline.
Skip it if your site already provides a VPC with the same shape; the `../eks` module only needs the outputs below.

| Resource | Notes |
| --- | --- |
| Cluster VPC, `vpc_cidr` (a /21) | three /23 subnets for nodes and pods, three /26 for the database, three /27 for the interface endpoints, three /27 for the load balancer (tagged `kubernetes.io/role/internal-elb=1`); one route table with no default route |
| S3 gateway endpoint | |
| Interface endpoints | `ec2`, `ecr.api`, `ecr.dkr`, `sts`, `logs`, `elasticloadbalancing`, `autoscaling`, `eks`, `eks-auth`, `rds`, `monitoring`, `ssm`, `ssmmessages`, `ec2messages`, and plain plus `-fips` for `secretsmanager`, `kms`, `bedrock-runtime`; private DNS on; their security group admits 443 from the VPC |
| Build VPC, `build_vpc_cidr` (optional) | internet gateway, one NAT gateway, one public and two private subnets. CodeBuild needs outbound internet (Iron Bank, the Monolith source). Keep it separate so the cluster VPC stays closed |

Add an endpoint to `local.interface_endpoints` for any other AWS service you enable.

## Outputs to the other modules

| Output | Use |
| --- | --- |
| `eks_vpc_id` | `../eks` `vpc_id` |
| `app_subnet_ids` | `../eks` `private_subnet_ids`; any one is the `bastion_subnet_id` |
| `db_subnet_ids`, `lb_subnet_ids`, `endpoint_sg_id` | the same-named `../eks` variables |
| `build_vpc_id`, `build_subnet_ids` | `../pipeline` `vpc_id` and `subnet_ids` |

```bash
cp terraform.tfvars.example terraform.tfvars    # choose a /21 that does not overlap your networks
terraform init && terraform apply
```

The three Availability Zones are the first three available in the region. The subnet layout was checked against the deployment this code was extracted from: the same /21 produces the same
fifteen subnet ranges.
