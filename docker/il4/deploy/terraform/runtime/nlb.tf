###############################################################################
# nlb.tf — Network Load Balancer with a plain TCP listener: the TLS connection
# passes THROUGH to Tomcat, which terminates it with the server keystore and asks
# the browser for the CAC/PIV certificate. A TLS listener or an ALB would end the
# connection at the load balancer and the card's certificate would never reach
# Tomcat. Do not "fix" this by adding a certificate to the load balancer.
#
# Session affinity: SEMOSS keeps a login in the memory of the task that created
# it (and in the jdbc session store as a failover), so a client should keep
# landing on the same task. Source-IP stickiness is the only affinity a TCP
# target group has.
###############################################################################

locals {
  nlb_subnet_ids = coalesce(var.nlb_subnet_ids, var.private_subnet_ids)
}

resource "aws_lb" "semoss" {
  name               = "${var.name_prefix}-nlb"
  load_balancer_type = "network"
  internal           = var.nlb_internal
  subnets            = local.nlb_subnet_ids
  security_groups    = [aws_security_group.nlb.id]
  ip_address_type    = "ipv4"

  enable_cross_zone_load_balancing = var.nlb_cross_zone_enabled
  enable_deletion_protection       = var.nlb_deletion_protection
}

resource "aws_lb_target_group" "semoss" {
  name        = "${var.name_prefix}-semoss"
  port        = 8443
  protocol    = "TCP"
  vpc_id      = var.vpc_id
  target_type = "ip" # required for awsvpc (Fargate) tasks

  deregistration_delay = var.deregistration_delay_seconds
  preserve_client_ip   = false

  stickiness {
    enabled = true
    type    = "source_ip"
  }

  # The container does its own TLS, so the health check is HTTPS to Tomcat. NLB
  # health checks do not validate the backend certificate (a self-signed or
  # site-internal CA certificate is fine). /Monolith/health/ready answers 200
  # only after SEMOSS has finished starting.
  health_check {
    protocol            = "HTTPS"
    port                = "8443"
    path                = "/Monolith/health/ready"
    matcher             = "200-399"
    interval            = 30
    timeout             = 10
    healthy_threshold   = 2
    unhealthy_threshold = 3
  }
}

resource "aws_lb_listener" "semoss" {
  load_balancer_arn = aws_lb.semoss.arn
  port              = var.nlb_listener_port
  protocol          = "TCP" # passthrough, not TLS - see the file header

  default_action {
    type             = "forward"
    target_group_arn = aws_lb_target_group.semoss.arn
  }
}

resource "aws_route53_record" "semoss" {
  count = var.route53_zone_id != "" && var.route53_record_name != "" ? 1 : 0

  zone_id = var.route53_zone_id
  name    = var.route53_record_name
  type    = "A"

  alias {
    name                   = aws_lb.semoss.dns_name
    zone_id                = aws_lb.semoss.zone_id
    evaluate_target_health = true
  }
}
