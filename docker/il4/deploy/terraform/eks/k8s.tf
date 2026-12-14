###############################################################################
# k8s.tf - renders the Kubernetes manifests (namespace, service account, config,
# database credential Secret, ZooKeeper ensemble, SEMOSS StatefulSet, internal
# NLB) into ./manifests. They are applied with kubectl through the bastion
# port-forward; Terraform never talks to the (private) cluster API.
###############################################################################

locals {
  ns = local.k8s_namespace

  zk_fqdns          = [for i in range(3) : "zookeeper-${i}.zookeeper.${local.ns}.svc.cluster.local"]
  zk_connect_string = join(",", [for f in local.zk_fqdns : "${f}:2181"])

  db_hostport = "${aws_rds_cluster.this.endpoint}:${aws_rds_cluster.this.port}"
  # targetServerType=primary makes the driver refuse a connection to a read-only instance. After an Aurora failover the
  # cluster endpoint can still resolve to the demoted writer for a few seconds; a connection made then is healthy but
  # read-only, the pool keeps it, and writes through it fail until the pod restarts (measured: minutes).
  db_url_params = "currentSchema=public&sslmode=verify-full&sslfactory=org.postgresql.ssl.DefaultJavaSSLFactory&connectTimeout=10&socketTimeout=120&targetServerType=primary"

  system_db_env = merge([
    for p, d in local.system_databases : merge(
      {
        "CUSTOM_${p}_DRIVER"         = "org.postgresql.Driver"
        "CUSTOM_${p}_RDBMS_TYPE"     = "POSTGRES"
        "CUSTOM_${p}_SCHEMA"         = "public"
        "CUSTOM_${p}_DATABASE"       = d.database
        "CUSTOM_${p}_CONNECTION_URL" = "jdbc:postgresql://${local.db_hostport}/${d.database}?${local.db_url_params}"
      },
      d.flag == null ? {} : { (d.flag) = "true" },
    )
  ]...)

  semoss_env = merge(
    var.extra_environment,
    local.system_db_env,
    {
      SESSION_STORE     = "jdbc"
      SESSION_STORE_URL = "jdbc:postgresql://${local.db_hostport}/${local.system_databases["SECURITY"].database}?sslmode=verify-full&sslfactory=org.postgresql.ssl.DefaultJavaSSLFactory&targetServerType=primary"

      # Re-resolve the database endpoint every 5 s instead of the JVM default of 30 s, so a failover is followed sooner.
      # Anything given in extra_environment is kept.
      CATALINA_OPTS = join(" ", compact(["-Dsun.net.inetaddr.ttl=5", lookup(var.extra_environment, "CATALINA_OPTS", "")]))

      SECURITY_ON                    = "true"
      ENABLE_NATIVE                  = "true"
      ENABLE_NATIVE_REGISTRATION     = tostring(var.enable_native_registration)
      SEMOSS_CAC_ACCESS_KEYS_ALLOWED = tostring(var.cac_access_keys_allowed)
      SEMOSS_REQUIRE_POSTGRES        = "true"
      CAC_PIV_REQUIRED               = tostring(var.cac_piv_required)
      CAC_PIV_CLIENT_AUTH            = "true"

      AWS_USE_FIPS_ENDPOINT = "true"
      AWS_REGION            = var.region
      AWS_DEFAULT_REGION    = var.region
      BEDROCK_REGION        = local.bedrock_region
      BEDROCK_MODELS        = local.bedrock_models_json
      FE_ROUTE              = var.fe_route

      SEMOSS_STORAGE_PROVIDER = "AWS"
      S3_BUCKET               = aws_s3_bucket.data.bucket
      S3_REGION               = var.region
      SEMOSS_IS_CLUSTER       = "true"
      SEMOSS_IS_CLUSTER_ZK    = "true"
      ZK_SERVER               = local.zk_connect_string
      ZK                      = local.zk_connect_string
    },
    local.engine_tags_json == "" ? {} : { SEMOSS_ENGINE_TAGS = local.engine_tags_json },
  )

  db_secret_env = concat(
    flatten([
      for p in sort(keys(local.system_databases)) : [
        { name = "CUSTOM_${p}_USERNAME", valueFrom = { secretKeyRef = { name = "semoss-db", key = "username" } } },
        { name = "CUSTOM_${p}_PASSWORD", valueFrom = { secretKeyRef = { name = "semoss-db", key = "password" } } },
      ]
    ]),
    [
      { name = "SESSION_STORE_USER", valueFrom = { secretKeyRef = { name = "semoss-db", key = "username" } } },
      { name = "SESSION_STORE_PASSWORD", valueFrom = { secretKeyRef = { name = "semoss-db", key = "password" } } },
    ],
  )

  # Runs in the image's own Python (boto3) with the pod's IRSA role. Binary secrets
  # are written byte for byte, strings as UTF-8; files are 0600 and handed to uid 10001.
  tls_init_script = <<-PY
    import os
    import boto3
    client = boto3.client("secretsmanager")
    for env, name, binary in (
        ("TLS_KEYSTORE_SECRET_ARN", "server.bcfks", True),
        ("TLS_PASSWORD_SECRET_ARN", "server.password", False),
        ("CAC_TRUSTSTORE_SECRET_ARN", "cac-truststore.bcfks", True),
        ("CAC_TRUSTSTORE_PASSWORD_SECRET_ARN", "cac-truststore.password", False),
    ):
        value = client.get_secret_value(SecretId=os.environ[env])
        data = value["SecretBinary"] if binary else value["SecretString"].encode()
        path = "/run/secrets/" + name
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        with os.fdopen(fd, "wb") as handle:
            handle.write(data)
        os.chown(path, 10001, 10001)
        print("wrote", path, len(data), "bytes")
  PY

  writable_volumes = {
    "semosshome"  = "/opt/semosshome"
    "public-home" = "/opt/tomcat/webapps/Monolith/public_home"
    "tmp"         = "/tmp"
    "tomcat-temp" = "/opt/tomcat/temp"
    "tomcat-work" = "/opt/tomcat/work"
    "tomcat-logs" = "/opt/tomcat/logs"
  }

  prepare_volumes_script = <<-SH
    set -eu
    cp -a /opt/semosshome/. /mnt/semosshome/
    chown 10001:10001 ${join(" ", [for v in sort(keys(local.writable_volumes)) : "/mnt/${v}"])}
    chmod 1777 /mnt/tmp
  SH

  amd64 = { "kubernetes.io/arch" = "amd64" }

  m_namespace = {
    apiVersion = "v1"
    kind       = "Namespace"
    metadata = {
      name = local.ns
      labels = {
        "pod-security.kubernetes.io/enforce" = "baseline"
        # EKS Auto Mode adds a readiness gate to every pod created here: a pod is not Ready until its load balancer
        # target is healthy, so a rolling restart does not take the last serving pod out of the load balancer. The
        # upstream controller's elbv2.k8s.aws label is not in the Auto Mode webhook's selector; this one is.
        "eks.amazonaws.com/pod-readiness-gate-inject" = "enabled"
      }
    }
  }

  m_sa = {
    apiVersion = "v1"
    kind       = "ServiceAccount"
    metadata = {
      name        = local.k8s_service_account
      namespace   = local.ns
      annotations = { "eks.amazonaws.com/role-arn" = aws_iam_role.pod.arn }
    }
  }

  m_config = {
    apiVersion = "v1"
    kind       = "ConfigMap"
    metadata   = { name = "semoss-config", namespace = local.ns }
    data       = local.semoss_env
  }

  m_zk_service = {
    apiVersion = "v1"
    kind       = "Service"
    metadata   = { name = "zookeeper", namespace = local.ns }
    spec = {
      clusterIP                = "None"
      publishNotReadyAddresses = true
      selector                 = { app = "zookeeper" }
      ports = [
        { name = "client", port = 2181 },
        { name = "peer", port = 2888 },
        { name = "election", port = 3888 },
      ]
    }
  }

  zk_start = <<-SH
    ORD=$${HOSTNAME##*-}
    export ZOO_MY_ID=$((ORD + 1))
    S=""
    for i in 0 1 2; do
      if [ "$i" = "$ORD" ]; then H=0.0.0.0; else H="zookeeper-$i.zookeeper.${local.ns}.svc.cluster.local"; fi
      S="$S server.$((i + 1))=$H:2888:3888;2181"
    done
    export ZOO_SERVERS="$S"
    exec /docker-entrypoint.sh zkServer.sh start-foreground
  SH

  m_zk = {
    apiVersion = "apps/v1"
    kind       = "StatefulSet"
    metadata   = { name = "zookeeper", namespace = local.ns }
    spec = {
      serviceName         = "zookeeper"
      replicas            = 3
      podManagementPolicy = "Parallel"
      selector            = { matchLabels = { app = "zookeeper" } }
      template = {
        metadata = { labels = { app = "zookeeper" } }
        spec = {
          nodeSelector = local.amd64
          # Hard rules: a soft zone spread let a node drain put two of the three ZooKeeper pods on one node, so losing
          # that node lost quorum. One pod per zone, and never two on a node. minDomains matters: without it only
          # zones that already have a node count, so two pods could share a zone while a third zone sat empty;
          # with it the scheduler waits and Auto Mode adds a node in the missing zone.
          topologySpreadConstraints = [{
            maxSkew           = 1
            minDomains        = 3
            topologyKey       = "topology.kubernetes.io/zone"
            whenUnsatisfiable = "DoNotSchedule"
            labelSelector     = { matchLabels = { app = "zookeeper" } }
          }]
          affinity = {
            podAntiAffinity = {
              requiredDuringSchedulingIgnoredDuringExecution = [{
                topologyKey   = "kubernetes.io/hostname"
                labelSelector = { matchLabels = { app = "zookeeper" } }
              }]
            }
          }
          containers = [{
            name    = "zookeeper"
            image   = var.zookeeper_image_uri
            command = ["/bin/bash", "-c", local.zk_start]
            env = [
              { name = "ZOO_4LW_COMMANDS_WHITELIST", value = "ruok,srvr" },
              { name = "ZOO_ADMINSERVER_ENABLED", value = "false" },
              { name = "ZOO_STANDALONE_ENABLED", value = "false" },
              { name = "JVMFLAGS", value = "-Xmx512m" },
            ]
            ports = [
              { name = "client", containerPort = 2181 },
              { name = "peer", containerPort = 2888 },
              { name = "election", containerPort = 3888 },
            ]
            resources      = { requests = { cpu = "500m", memory = "1Gi" }, limits = { memory = "1Gi" } }
            readinessProbe = { tcpSocket = { port = 2181 }, periodSeconds = 10 }
            volumeMounts   = [{ name = "data", mountPath = "/data" }, { name = "datalog", mountPath = "/datalog" }]
          }]
          volumes = [{ name = "data", emptyDir = {} }, { name = "datalog", emptyDir = {} }]
        }
      }
    }
  }

  # One voluntary disruption at a time (node drain, Auto Mode node replacement). A drain waits until the evicted
  # pod is Ready again before it takes the next one, so it can no longer remove quorum or both application pods.
  m_zk_pdb = {
    apiVersion = "policy/v1"
    kind       = "PodDisruptionBudget"
    metadata   = { name = "zookeeper", namespace = local.ns }
    spec = {
      maxUnavailable = 1
      selector       = { matchLabels = { app = "zookeeper" } }
    }
  }

  m_semoss_pdb = {
    apiVersion = "policy/v1"
    kind       = "PodDisruptionBudget"
    metadata   = { name = "semoss", namespace = local.ns }
    spec = {
      maxUnavailable = 1
      selector       = { matchLabels = { app = "semoss" } }
    }
  }

  m_semoss = {
    apiVersion = "apps/v1"
    kind       = "StatefulSet"
    metadata   = { name = "semoss", namespace = local.ns }
    spec = {
      serviceName = "semoss"
      replicas    = var.semoss_replicas
      # OrderedReady: start semoss-1 only after semoss-0 is Ready. On a database with no schema yet, two pods that
      # start together race on CREATE TABLE IF NOT EXISTS (PostgreSQL "pg_type_typname_nsp_index" duplicate key);
      # the loser reports every system database "not loaded" and answers 503 until the startup probe kills it
      # (about 10 minutes). Rolling updates are one pod at a time under either policy, so only a first start differs.
      podManagementPolicy = "OrderedReady"
      selector            = { matchLabels = { app = "semoss" } }
      template = {
        metadata = { labels = { app = "semoss" } }
        spec = {
          serviceAccountName = local.k8s_service_account
          # Must cover the preStop delay below plus Tomcat's own shutdown.
          terminationGracePeriodSeconds = 120
          nodeSelector                  = local.amd64
          securityContext = {
            seccompProfile = { type = "RuntimeDefault" }
            fsGroup        = 10001
          }
          topologySpreadConstraints = [{
            maxSkew           = 1
            minDomains        = min(var.semoss_replicas, 3)
            topologyKey       = "topology.kubernetes.io/zone"
            whenUnsatisfiable = "DoNotSchedule"
            labelSelector     = { matchLabels = { app = "semoss" } }
          }]
          affinity = {
            podAntiAffinity = {
              requiredDuringSchedulingIgnoredDuringExecution = [{
                topologyKey   = "kubernetes.io/hostname"
                labelSelector = { matchLabels = { app = "semoss" } }
              }]
            }
          }
          initContainers = [
            {
              name    = "tls-init"
              image   = var.image_uri
              command = ["/opt/semoss-python/bin/python", "-I", "-c", local.tls_init_script]
              env = [
                { name = "TLS_KEYSTORE_SECRET_ARN", value = aws_secretsmanager_secret.tls["tls_keystore"].arn },
                { name = "TLS_PASSWORD_SECRET_ARN", value = aws_secretsmanager_secret.tls["tls_keystore_password"].arn },
                { name = "CAC_TRUSTSTORE_SECRET_ARN", value = aws_secretsmanager_secret.tls["cac_truststore"].arn },
                { name = "CAC_TRUSTSTORE_PASSWORD_SECRET_ARN", value = aws_secretsmanager_secret.tls["cac_truststore_password"].arn },
                { name = "AWS_REGION", value = var.region },
                { name = "AWS_DEFAULT_REGION", value = var.region },
                { name = "AWS_USE_FIPS_ENDPOINT", value = "true" },
                { name = "PYTHONDONTWRITEBYTECODE", value = "1" },
              ]
              securityContext = { runAsUser = 0, allowPrivilegeEscalation = false, readOnlyRootFilesystem = true }
              volumeMounts    = [{ name = "tls", mountPath = "/run/secrets" }]
            },
            {
              name            = "prepare-volumes"
              image           = var.image_uri
              command         = ["/bin/sh", "-c", local.prepare_volumes_script]
              securityContext = { runAsUser = 0, allowPrivilegeEscalation = false }
              volumeMounts    = [for v in sort(keys(local.writable_volumes)) : { name = v, mountPath = "/mnt/${v}" }]
            },
          ]
          containers = [{
            name    = "semoss"
            image   = var.image_uri
            ports   = [{ name = "https", containerPort = 8443 }]
            envFrom = [{ configMapRef = { name = "semoss-config" } }]
            env     = local.db_secret_env
            securityContext = {
              runAsUser                = 10001
              runAsGroup               = 10001
              runAsNonRoot             = true
              allowPrivilegeEscalation = false
              readOnlyRootFilesystem   = true
              capabilities             = { drop = ["ALL"] }
            }
            resources = { requests = { cpu = "2", memory = "4Gi" }, limits = { memory = "4Gi" } }
            volumeMounts = concat(
              [{ name = "tls", mountPath = "/run/secrets", readOnly = true }],
              [for v in sort(keys(local.writable_volumes)) : { name = v, mountPath = local.writable_volumes[v] }],
            )
            # The load balancer keeps sending new connections to a pod for several seconds after the pod starts to
            # terminate (target deregistration is asynchronous). Keep serving through that window, then let Tomcat stop.
            lifecycle      = { preStop = { sleep = { seconds = 30 } } }
            # Probe every 2 s: the pod only joins the load balancer after this probe succeeds, so a 10 s period added
            # about 5 s on average to every start (measured). 300 x 2 s keeps the 10 minute budget a slow start had.
            startupProbe   = { httpGet = { path = "/Monolith/health/ready", port = 8443, scheme = "HTTPS" }, periodSeconds = 2, failureThreshold = 300 }
            readinessProbe = { httpGet = { path = "/Monolith/health/ready", port = 8443, scheme = "HTTPS" }, periodSeconds = 15 }
            livenessProbe  = { tcpSocket = { port = 8443 }, periodSeconds = 30, failureThreshold = 6 }
          }]
          volumes = concat(
            [{ name = "tls", emptyDir = { medium = "Memory" } }],
            [for v in sort(keys(local.writable_volumes)) : { name = v, emptyDir = {} }],
          )
        }
      }
    }
  }

  m_service = {
    apiVersion = "v1"
    kind       = "Service"
    metadata = {
      name      = "semoss"
      namespace = local.ns
      annotations = {
        "service.beta.kubernetes.io/aws-load-balancer-scheme"                  = var.lb_scheme
        "service.beta.kubernetes.io/aws-load-balancer-nlb-target-type"         = "ip"
        "service.beta.kubernetes.io/aws-load-balancer-subnets"                 = join(",", var.lb_subnet_ids)
        "service.beta.kubernetes.io/aws-load-balancer-target-group-attributes" = "stickiness.enabled=true,stickiness.type=source_ip"
        # Cross-zone must be on for the stickiness above to hold: with it off, each NLB node (one per zone) only
        # reaches pods in its own zone, so a client that resolves the DNS name to different nodes alternates between
        # pods, and the pods do not share sessions (measured: a 20-request series from one client split 8 and 13 between the two pods).
        "service.beta.kubernetes.io/aws-load-balancer-attributes" = "load_balancing.cross_zone.enabled=true"
      }
    }
    spec = {
      type                     = "LoadBalancer"
      loadBalancerClass        = "eks.amazonaws.com/nlb"
      loadBalancerSourceRanges = var.allowed_client_cidrs
      selector                 = { app = "semoss" }
      ports                    = [{ name = "https", port = 443, targetPort = 8443, protocol = "TCP" }]
    }
  }

  m_secret = {
    apiVersion = "v1"
    kind       = "Secret"
    metadata   = { name = "semoss-db", namespace = local.ns }
    type       = "Opaque"
    stringData = { username = local.db_app_username, password = random_password.semoss_app_db.result }
  }
}

resource "local_file" "m_00_namespace" {
  filename = "${path.module}/manifests/00-namespace.yaml"
  content  = join("---\n", [for m in [local.m_namespace, local.m_sa, local.m_config] : yamlencode(m)])
}

resource "local_file" "m_20_zookeeper" {
  filename = "${path.module}/manifests/20-zookeeper.yaml"
  content  = join("---\n", [yamlencode(local.m_zk_service), yamlencode(local.m_zk), yamlencode(local.m_zk_pdb)])
}

resource "local_file" "m_30_semoss" {
  filename = "${path.module}/manifests/30-semoss.yaml"
  content  = join("---\n", [yamlencode(local.m_semoss), yamlencode(local.m_semoss_pdb)])
}

resource "local_file" "m_40_service" {
  filename = "${path.module}/manifests/40-service.yaml"
  content  = yamlencode(local.m_service)
}

resource "local_sensitive_file" "m_10_secret" {
  filename        = "${path.module}/manifests/10-db-secret.yaml"
  file_permission = "0600"
  content         = yamlencode(local.m_secret)
}
