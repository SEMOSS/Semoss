# Aurora accepts 5432 from the EKS cluster security group (nodes and pods) and
# from the db-init Lambda. The db-init Lambda reaches Secrets Manager through the
# interface endpoints (their SG admits the whole VPC).

resource "aws_security_group" "rds" {
  name        = "${var.name_prefix}-aurora"
  description = "SEMOSS Aurora PostgreSQL"
  vpc_id      = var.vpc_id
}

resource "aws_security_group" "db_init" {
  name        = "${var.name_prefix}-db-init"
  description = "SEMOSS db-init Lambda"
  vpc_id      = var.vpc_id
}

resource "aws_vpc_security_group_ingress_rule" "rds_from_cluster" {
  security_group_id            = aws_security_group.rds.id
  description                  = "PostgreSQL from the EKS cluster (nodes and pods)"
  from_port                    = 5432
  to_port                      = 5432
  ip_protocol                  = "tcp"
  referenced_security_group_id = aws_eks_cluster.this.vpc_config[0].cluster_security_group_id
}

resource "aws_vpc_security_group_ingress_rule" "rds_from_db_init" {
  security_group_id            = aws_security_group.rds.id
  description                  = "PostgreSQL from the db-init Lambda"
  from_port                    = 5432
  to_port                      = 5432
  ip_protocol                  = "tcp"
  referenced_security_group_id = aws_security_group.db_init.id
}

resource "aws_vpc_security_group_egress_rule" "db_init_to_rds" {
  security_group_id            = aws_security_group.db_init.id
  description                  = "PostgreSQL"
  from_port                    = 5432
  to_port                      = 5432
  ip_protocol                  = "tcp"
  referenced_security_group_id = aws_security_group.rds.id
}

resource "aws_vpc_security_group_egress_rule" "https_to_endpoints" {
  security_group_id            = aws_security_group.db_init.id
  description                  = "AWS APIs through the VPC endpoints"
  from_port                    = 443
  to_port                      = 443
  ip_protocol                  = "tcp"
  referenced_security_group_id = var.endpoint_sg_id
}

# Pods and nodes reach the interface endpoints on 443 (egress is open on the
# cluster SG by default). Let the endpoint SG see the cluster SG explicitly too.
resource "aws_vpc_security_group_ingress_rule" "endpoints_from_cluster" {
  security_group_id            = var.endpoint_sg_id
  description                  = "HTTPS from the EKS cluster"
  from_port                    = 443
  to_port                      = 443
  ip_protocol                  = "tcp"
  referenced_security_group_id = aws_eks_cluster.this.vpc_config[0].cluster_security_group_id
}
