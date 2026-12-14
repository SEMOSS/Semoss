# Deploying the IL4 image on Amazon EKS (Auto Mode): step by step

> **Status: exercised twice on disposable test deployments (2026-12-11 and 2026-12-12).** The second run started from
> a clean clone of this branch (commit `bc25a595b`) and used only the Terraform in `deploy/terraform` and this
> document. The steps below are what ran, in that order, on EKS Auto Mode in AWS GovCloud with Aurora PostgreSQL, S3
> object storage and a three-node ZooKeeper. Section "What was proven" lists exactly what passed, what failed and
> what was changed because of it. Anything marked **Not yet proven** has not been run: do it in a test cluster
> before relying on it.
>
> This replaces an earlier design that used EFS volumes and a Helm-installed load balancer controller. That design
> was never run and is no longer the recommendation: with S3 storage the pods keep no state on disk, so there is
> no volume to back up, no EFS mount target to size, and a pod can be replaced freely.

Placeholders: `<account>`, `<region>` (for example `us-gov-west-1`), `<prefix>` (a short name prefix for every
resource), `<cluster>` (`<prefix>-cluster`), `<digest>` (the image's `sha256:` digest), `<nlb-dns>`. In GovCloud
ARNs start `arn:aws-us-gov:`. Keep real account IDs, ARNs and host names in your change record, not in this
repository.

Related: [DEPLOY-ECS.md](./DEPLOY-ECS.md) (the ECS Fargate version of the same design), the
[GovCloud overview](./deploy/DEPLOY-GOVCLOUD.md), [README.md](./README.md) (image contents, persistence, CAC/PIV),
[TLS.md](./TLS.md), [RDS.md](./RDS.md), [DEPLOYMENT-CHECKLIST.md](./DEPLOYMENT-CHECKLIST.md).

## How the deployment fits together

```
client (CAC) --TCP 443, TLS passes through--> internal Network Load Balancer (Service type LoadBalancer)
                                                  | targets: pod IPs, source-IP stickiness, listener 443 -> 8443
                                      StatefulSet "semoss" (2 pods, spread over zones)
   initContainer tls-init         -> reads 4 secrets with IRSA, writes /run/secrets/*  (root, in-memory volume)
   initContainer prepare-volumes  -> seeds /opt/semosshome from the image, sets ownership on the writable paths
   container semoss (10001:10001, read-only root, all capabilities dropped)
        |-- Aurora PostgreSQL (verify-full TLS): the 8 system databases, the session store
        |-- S3 bucket: apps, project files, published portals (SEMOSS_STORAGE_PROVIDER=AWS)
        |-- ZooKeeper StatefulSet (3 pods): cluster coordination (SEMOSS_IS_CLUSTER_ZK)
        '-- emptyDir volumes: /opt/semosshome, public_home, /tmp, Tomcat temp/work/logs  (disposable)
```

The rules that carry over from ECS: pass TLS through to Tomcat (CAC needs the card's certificate to arrive),
require the CAC trust store, keep every credential out of the repository, and deploy the image by digest.

What is different from ECS and from the earlier EKS design:

- **No volumes to keep.** Apps and project files live in S3 and the database holds the records, so every volume
  in the pod is an `emptyDir`. A replaced pod finds its platform apps in S3 (the rolling-restart test below
  re-checked 248 and re-uploaded none).
- **No add-ons to install.** EKS Auto Mode runs the nodes (the built-in `general-purpose` pool), block storage and
  the load balancer controller. A `Service` with `loadBalancerClass: eks.amazonaws.com/nlb` is enough.
- **The cluster API is private only.** Nothing public. You reach it from a workstation through an SSM port-forward
  to a small bastion (step 4).

## Step 1. Decide which image to deploy

Use the IL4-dev pipeline described in step 1 of [DEPLOY-ECS.md](./DEPLOY-ECS.md): the GitHub Actions workflow
`il4-container.yml`, or the CodeBuild project from `deploy/terraform/pipeline`. Both pin the Monolith commit in
`MONOLITH_COMMIT`. **The pin must include `623a1320`** (a card with an email subject-alternative-name otherwise
gets HTTP 500 on its first request) and `2b7c3e54`. The CodeBuild "6.0" project builds Monolith `v6.0.0`, which has
no CAC filter; do not use it where a card is required.

Every build re-resolves the Iron Bank base digests, so a fresh build has the newest OS packages. Deploy **by
digest**, never a moving tag, and write down the harness commit, Monolith commit and base digests from the build
log.

CodeBuild needs outbound internet to reach Iron Bank, so the pipeline runs in its own small VPC with a NAT
gateway (a /24 is plenty), separate from the no-NAT VPC the cluster uses.

**Check:** you have `<account>.dkr.ecr.<region>.amazonaws.com/<prefix>-semoss-il4@sha256:<digest>`.

## Step 2. Scan the image

Read the Amazon Inspector findings for the digest until the count is stable
(see step 2 of [DEPLOY-ECS.md](./DEPLOY-ECS.md)). Only the accepted vendor-bundled findings (Jackson, lz4) and any
finding you have recorded a decision on should remain. On the test deployment that was one critical (Tomcat 11.0.29;
fixed in 11.0.30, which the image now pins, so rescan to confirm it has cleared), three medium (`css-what`) and four untriaged (`orjson`).

## Step 3. Create the network, the data layer and the cluster

All of this was Terraform in the test, and now lives in this repository: `deploy/terraform/eks-network` builds the
VPC and endpoints (and the separate build VPC), `deploy/terraform/eks` builds the data layer, the cluster, the pod
role and the bastion and writes the manifests used in steps 5 to 10, and `deploy/terraform/pipeline` builds the
image (point its `vpc_id` and `subnet_ids` at the build VPC). Use them as written, or read the settings below if your
site builds these by hand. [eks/README.md](./deploy/terraform/eks/README.md) lists every input.

The generated manifests in `eks/manifests/` match the YAML shown in steps 5 to 10, with your values filled in.

**Network.** One VPC with no internet route: three private subnets for nodes and pods (a /23 each), three for the
database (/26), three for the endpoints (/27) and three for the load balancer (/27). Add the S3 gateway endpoint
and these interface endpoints: `ec2`, `ecr.api`, `ecr.dkr`, `sts`, `logs`, `elasticloadbalancing`, `autoscaling`,
`eks`, `eks-auth`, `rds`, `monitoring`, `ssm`, `ssmmessages`, `ec2messages`, and for `secretsmanager`, `kms` and
`bedrock-runtime` both the plain and the `-fips` endpoint (the pods set `AWS_USE_FIPS_ENDPOINT=true`). Their
security group allows 443 from the VPC. Pods and the db-init Lambda then reach every AWS API privately. Add an
endpoint for any other AWS service you enable.

**Data layer.**

- KMS key (one key for secrets, logs, S3, Aurora and the cluster's secret encryption).
- Aurora PostgreSQL 18, writer plus one reader, `rds.force_ssl=1`, encrypted. The pods connect with
  `sslmode=verify-full`, so the image must carry the RDS CA bundle ([RDS.md](./RDS.md)). Its security group accepts
  5432 from the **EKS cluster security group** (nodes and pods share it) and from the db-init Lambda.
- The db-init Lambda creates the eight system databases and the roles, as on ECS. It needs the Secrets Manager
  and KMS endpoints and 5432 to Aurora. After a destroy its network interface can take about 20 minutes to
  release, which holds up deleting its subnet.
- S3 bucket, encrypted with the KMS key, versioned, public access blocked, TLS-only policy.
- Four Secrets Manager secrets: the server keystore and its password, the CAC trust store and its password
  ([TLS.md](./TLS.md), [README.md](./README.md#giving-the-connector-its-trust-store)). Passwords may contain only
  `A-Za-z0-9._@%+=:,/-`.
- An ECR repository for ZooKeeper (step 6). The application repository comes from the pipeline module.

**Cluster.**

```hcl
resource "aws_eks_cluster" "this" {
  name                          = "<cluster>"
  version                       = "<a supported version; 1.36 was used>"
  bootstrap_self_managed_addons = false
  access_config { authentication_mode = "API"  bootstrap_cluster_creator_admin_permissions = true }
  vpc_config    { subnet_ids = <the three node subnets>  endpoint_private_access = true  endpoint_public_access = false }
  compute_config {
    enabled       = true
    node_pools    = ["general-purpose"]
    node_role_arn = <role with AmazonEKSWorkerNodeMinimalPolicy and AmazonEC2ContainerRegistryPullOnly>
  }
  kubernetes_network_config { elastic_load_balancing { enabled = true } }
  storage_config            { block_storage { enabled = true } }
  encryption_config { resources = ["secrets"]  provider { key_arn = <the KMS key> } }
  enabled_cluster_log_types = ["api", "audit", "authenticator"]
}
```

The cluster role needs `AmazonEKSClusterPolicy`, `AmazonEKSComputePolicy`, `AmazonEKSBlockStoragePolicy`,
`AmazonEKSLoadBalancingPolicy` and `AmazonEKSNetworkingPolicy`, and its trust policy must allow both
`sts:AssumeRole` and `sts:TagSession`. Create an `aws_iam_openid_connect_provider` from the cluster's OIDC issuer
(client id `sts.amazonaws.com`) for the pod role.

**Pod role (IRSA).** Trust the OIDC provider for `system:serviceaccount:semoss:semoss` with audience
`sts.amazonaws.com`. Allow: the S3 bucket (list, get/put/delete objects, multipart), `kms:Decrypt` and
`kms:GenerateDataKey` on the key via S3, `secretsmanager:GetSecretValue` on **exactly the four** TLS and CAC
secrets (plus `kms:Decrypt` via Secrets Manager), and `bedrock:InvokeModel*` on the models you enable.

**Bastion.** A `t3.small` Amazon Linux instance in a private subnet with no inbound rule, `AmazonSSMManagedInstanceCore`,
IMDSv2 required and an encrypted root volume. Add an ingress rule on the **cluster security group** for 443 from
the bastion's security group. It needs no tools installed.

**Check:** `aws eks describe-cluster` says `ACTIVE`; the OIDC provider exists; Aurora is `available`; the db-init
Lambda has run successfully.

## Step 4. Reach the private cluster from your workstation

```bash
aws ssm start-session --region <region> --target <bastion-instance-id> \
  --document-name AWS-StartPortForwardingSessionToRemoteHost \
  --parameters '{"host":["<cluster endpoint host, without https://>"],"portNumber":["443"],"localPortNumber":["8443"]}'
```

Leave it running. Build a kubeconfig that points at `https://localhost:8443` and sets `tls-server-name` to the
cluster endpoint host, so the certificate still verifies:

```bash
aws eks update-kubeconfig --region <region> --name <cluster> --kubeconfig ./kubeconfig
# then in ./kubeconfig, for the cluster entry:
#   server: https://localhost:8443
#   tls-server-name: <cluster endpoint host>
export KUBECONFIG=$PWD/kubeconfig
kubectl get nodes
```

The creator of the cluster is an admin through the access entry. Nodes appear a minute or two after the first pod
is scheduled: Auto Mode creates them on demand.

**Check:** `kubectl get ns` works. If it hangs, the tunnel is down (it ends when the SSM session ends).

## Step 5. Namespace and service account

```yaml
apiVersion: v1
kind: Namespace
metadata:
  name: semoss
  labels:
    pod-security.kubernetes.io/enforce: baseline
    eks.amazonaws.com/pod-readiness-gate-inject: enabled   # pods are Ready only when their NLB target is healthy
---
apiVersion: v1
kind: ServiceAccount
metadata:
  name: semoss
  namespace: semoss
  annotations: {eks.amazonaws.com/role-arn: "arn:aws-us-gov:iam::<account>:role/<prefix>-semoss-pod"}
```

`baseline` is the strictest level that admits the `tls-init` and `prepare-volumes` init containers, which run as
root (they must `chown` files to 10001). If your policy forbids root entirely, a different delivery of the secrets
is needed; that is **Not yet proven**.

## Step 6. Mirror ZooKeeper into your private registry

The cluster has no internet route, and pulling a public image at run time is not acceptable. Copy the approved
official image into your own ECR repository once, from a machine that can reach both (the tag below was used):

```bash
docker pull --platform linux/amd64 zookeeper:3.9.5
docker tag  zookeeper:3.9.5 <account>.dkr.ecr.<region>.amazonaws.com/<prefix>-zookeeper:3.9.5
aws ecr get-login-password --region <region> | docker login --username AWS --password-stdin <account>.dkr.ecr.<region>.amazonaws.com
docker push <account>.dkr.ecr.<region>.amazonaws.com/<prefix>-zookeeper:3.9.5
```

Record its digest in the change record and scan it like the application image.

## Step 7. Database credentials and configuration

The pods read the database user and password from a Kubernetes Secret. Create it from the generated password
without printing it, and never commit it:

```bash
kubectl -n semoss create secret generic semoss-db \
  --from-literal=username=<db user> --from-file=password=<file holding the password>
```

(Secrets are envelope-encrypted by the cluster's KMS key. The password's source of truth stays in Secrets Manager.)

Create the ConfigMap `semoss-config`. These keys were used; angle brackets are yours:

| Key | Value |
| --- | --- |
| `CAC_PIV_REQUIRED`, `CAC_PIV_CLIENT_AUTH` | `true`, `true`. Never set `CAC_PIV_REQUIRED=false` in a deployment. |
| `SEMOSS_CAC_ACCESS_KEYS_ALLOWED` | `false` |
| `SEMOSS_REQUIRE_POSTGRES` | `true` (the container refuses to start on embedded databases) |
| `CUSTOM_<NAME>_CONNECTION_URL`, `_DATABASE`, `_DRIVER`, `_RDBMS_TYPE`, `_SCHEMA` | for each of the eight system databases: `SECURITY`, `LM`, `SCHEDULER`, `THEMES`, `USER_TRACKING`, `AUDITLOGS`, `MODEL_INFERENCE_LOGS`, `PROMPT`. URL: `jdbc:postgresql://<aurora-writer-endpoint>:5432/<db>?currentSchema=public&sslmode=verify-full&sslfactory=org.postgresql.ssl.DefaultJavaSSLFactory&connectTimeout=10&socketTimeout=120&targetServerType=primary`; driver `org.postgresql.Driver`; type `POSTGRES`; schema `public`. |
| `SESSION_STORE`, `SESSION_STORE_URL` | `jdbc`, and the security database's URL with only `sslmode`, `sslfactory` and `targetServerType=primary`. **Measured on EKS with Aurora: this did not make a session visible to another pod, nor to a replacement pod** (step 13). Keep the load balancer's stickiness (step 10). |
| `CATALINA_OPTS` | `-Dsun.net.inetaddr.ttl=5`: the JVM re-resolves the database endpoint every 5 seconds instead of 30, so a failover is followed sooner. Anything you add in `extra_environment` is kept after it. |
| `SEMOSS_STORAGE_PROVIDER`, `S3_BUCKET`, `S3_REGION` | `AWS`, the bucket, the region |
| `SEMOSS_IS_CLUSTER`, `SEMOSS_IS_CLUSTER_ZK`, `ZK`, `ZK_SERVER` | `true`, `true`, and the three ZooKeeper client addresses `zookeeper-N.zookeeper.semoss.svc.cluster.local:2181`, comma-separated |
| `AWS_REGION`, `AWS_DEFAULT_REGION`, `BEDROCK_REGION`, `AWS_USE_FIPS_ENDPOINT` | the region (all three), `true` |
| `BEDROCK_MODELS` | the JSON list of models; see the README. Models start **private**; step 12 makes them public. |
| `FE_ROUTE`, `SECURITY_ON`, `ENABLE_NATIVE`, `ENABLE_NATIVE_REGISTRATION`, `USER_TRACKING_ENABLED`, `AUDIT_LOGS_DATABASE_ENABLED`, `MODEL_INFERENCE_LOGS_ENABLED`, `PROMPT_DB_ENABLED` | `/Monolith`, `true`, and the rest as your site decides. Turn `ENABLE_NATIVE_REGISTRATION` off before anyone else can reach the site. |

The user and password variables are not in the ConfigMap: each of `CUSTOM_<NAME>_USERNAME`,
`CUSTOM_<NAME>_PASSWORD`, `SESSION_STORE_USER` and `SESSION_STORE_PASSWORD` is a `secretKeyRef` to `semoss-db`
in the container's `env` (step 9).

## Step 8. Deploy ZooKeeper

Three pods, no persistent volume (the data is coordination state that ZooKeeper rebuilds), started in parallel. The
script derives each pod's id from its name and gives its own entry `0.0.0.0`, which the ZooKeeper image requires
inside a StatefulSet.

Placement is a hard rule: one pod per zone and never two on a node. A soft spread let a node drain put two of the
three pods on one node, and losing that node then lost the quorum. `minDomains: 3` makes the scheduler wait for a
node in a zone that has none (Auto Mode adds it) instead of doubling up in a zone that has one. A
`PodDisruptionBudget` lets a drain or a node replacement take one pod at a time.

```yaml
apiVersion: v1
kind: Service
metadata: {name: zookeeper, namespace: semoss}
spec:
  clusterIP: None
  publishNotReadyAddresses: true
  selector: {app: zookeeper}
  ports: [{name: client, port: 2181}, {name: peer, port: 2888}, {name: election, port: 3888}]
---
apiVersion: apps/v1
kind: StatefulSet
metadata: {name: zookeeper, namespace: semoss}
spec:
  serviceName: zookeeper
  replicas: 3
  podManagementPolicy: Parallel
  selector: {matchLabels: {app: zookeeper}}
  template:
    metadata: {labels: {app: zookeeper}}
    spec:
      nodeSelector: {kubernetes.io/arch: amd64}
      topologySpreadConstraints:
        - {maxSkew: 1, minDomains: 3, topologyKey: topology.kubernetes.io/zone, whenUnsatisfiable: DoNotSchedule,
           labelSelector: {matchLabels: {app: zookeeper}}}
      affinity:
        podAntiAffinity:
          requiredDuringSchedulingIgnoredDuringExecution:
            - {topologyKey: kubernetes.io/hostname, labelSelector: {matchLabels: {app: zookeeper}}}
      containers:
        - name: zookeeper
          image: <account>.dkr.ecr.<region>.amazonaws.com/<prefix>-zookeeper:3.9.5
          command: ["/bin/bash", "-c"]
          args:
            - |
              ORD=${HOSTNAME##*-}
              export ZOO_MY_ID=$((ORD + 1))
              S=""
              for i in 0 1 2; do
                if [ "$i" = "$ORD" ]; then H=0.0.0.0; else H="zookeeper-$i.zookeeper.semoss.svc.cluster.local"; fi
                S="$S server.$((i + 1))=$H:2888:3888;2181"
              done
              export ZOO_SERVERS="$S"
              exec /docker-entrypoint.sh zkServer.sh start-foreground
          env:
            - {name: ZOO_4LW_COMMANDS_WHITELIST, value: "ruok,srvr"}
            - {name: ZOO_ADMINSERVER_ENABLED, value: "false"}
            - {name: ZOO_STANDALONE_ENABLED, value: "false"}
            - {name: JVMFLAGS, value: "-Xmx512m"}
          ports: [{containerPort: 2181}, {containerPort: 2888}, {containerPort: 3888}]
          readinessProbe: {tcpSocket: {port: 2181}, periodSeconds: 10}
          resources: {requests: {cpu: 500m, memory: 1Gi}, limits: {memory: 1Gi}}
          volumeMounts: [{name: data, mountPath: /data}, {name: datalog, mountPath: /datalog}]
      volumes: [{name: data, emptyDir: {}}, {name: datalog, emptyDir: {}}]
---
apiVersion: policy/v1
kind: PodDisruptionBudget
metadata: {name: zookeeper, namespace: semoss}
spec:
  maxUnavailable: 1
  selector: {matchLabels: {app: zookeeper}}
```

**Check:** all three pods `Running` and ready, one in each zone (`kubectl -n semoss get pods -o wide`), and
`kubectl -n semoss exec zookeeper-0 -- zkServer.sh status` shows `Mode: leader` on one pod and `Mode: follower` on
the other two.

## Step 9. Deploy the application

Save as `semoss.yaml`, set the image digest in **all three** places, add the `secretKeyRef` entries from step 7
under `env`, and apply it.

```yaml
apiVersion: apps/v1
kind: StatefulSet
metadata: {name: semoss, namespace: semoss}
spec:
  serviceName: semoss
  replicas: 2
  podManagementPolicy: OrderedReady               # see "A first start on an empty database" below
  selector: {matchLabels: {app: semoss}}
  template:
    metadata: {labels: {app: semoss}}
    spec:
      serviceAccountName: semoss
      terminationGracePeriodSeconds: 120                 # the 30 s preStop below, then Tomcat's own shutdown
      nodeSelector: {kubernetes.io/arch: amd64}          # the image is linux/amd64
      securityContext: {fsGroup: 10001, seccompProfile: {type: RuntimeDefault}}
      topologySpreadConstraints:
        - {maxSkew: 1, minDomains: 2, topologyKey: topology.kubernetes.io/zone, whenUnsatisfiable: DoNotSchedule,
           labelSelector: {matchLabels: {app: semoss}}}
      affinity:
        podAntiAffinity:
          requiredDuringSchedulingIgnoredDuringExecution:
            - {topologyKey: kubernetes.io/hostname, labelSelector: {matchLabels: {app: semoss}}}
      initContainers:
        - name: tls-init                                  # writes the four secret files with IRSA
          image: <account>.dkr.ecr.<region>.amazonaws.com/<prefix>-semoss-il4@sha256:<digest>
          securityContext: {runAsUser: 0, allowPrivilegeEscalation: false, readOnlyRootFilesystem: true}
          command: ["/opt/semoss-python/bin/python", "-I", "-c"]
          args:
            - |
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
          env:
            - {name: TLS_KEYSTORE_SECRET_ARN, value: "<keystore secret ARN>"}
            - {name: TLS_PASSWORD_SECRET_ARN, value: "<keystore password secret ARN>"}
            - {name: CAC_TRUSTSTORE_SECRET_ARN, value: "<CAC trust store secret ARN>"}
            - {name: CAC_TRUSTSTORE_PASSWORD_SECRET_ARN, value: "<CAC trust store password secret ARN>"}
            - {name: AWS_REGION, value: "<region>"}
            - {name: AWS_DEFAULT_REGION, value: "<region>"}
            - {name: AWS_USE_FIPS_ENDPOINT, value: "true"}
            - {name: PYTHONDONTWRITEBYTECODE, value: "1"}
          volumeMounts: [{name: tls, mountPath: /run/secrets}]
        - name: prepare-volumes                           # fills the home folder from the image, fixes ownership
          image: <account>.dkr.ecr.<region>.amazonaws.com/<prefix>-semoss-il4@sha256:<digest>
          securityContext: {runAsUser: 0, allowPrivilegeEscalation: false}
          command: ["/bin/sh", "-c"]
          args:
            - |
              set -eu
              cp -a /opt/semosshome/. /mnt/semosshome/
              chown 10001:10001 /mnt/public-home /mnt/semosshome /mnt/tmp /mnt/tomcat-logs /mnt/tomcat-temp /mnt/tomcat-work
              chmod 1777 /mnt/tmp
          volumeMounts:
            - {name: public-home, mountPath: /mnt/public-home}
            - {name: semosshome, mountPath: /mnt/semosshome}
            - {name: tmp, mountPath: /mnt/tmp}
            - {name: tomcat-logs, mountPath: /mnt/tomcat-logs}
            - {name: tomcat-temp, mountPath: /mnt/tomcat-temp}
            - {name: tomcat-work, mountPath: /mnt/tomcat-work}
      containers:
        - name: semoss
          image: <account>.dkr.ecr.<region>.amazonaws.com/<prefix>-semoss-il4@sha256:<digest>
          envFrom: [{configMapRef: {name: semoss-config}}]
          # env: the secretKeyRef entries from step 7, for example
          #   - name: CUSTOM_SECURITY_USERNAME
          #     valueFrom: {secretKeyRef: {name: semoss-db, key: username}}
          ports: [{name: https, containerPort: 8443}]
          securityContext:
            runAsNonRoot: true
            runAsUser: 10001
            runAsGroup: 10001
            allowPrivilegeEscalation: false
            readOnlyRootFilesystem: true
            capabilities: {drop: ["ALL"]}
          resources: {requests: {cpu: "2", memory: 4Gi}, limits: {memory: 4Gi}}
          lifecycle:
            preStop: {sleep: {seconds: 30}}                 # keep serving while the load balancer drops this pod
          startupProbe:
            httpGet: {path: /Monolith/health/ready, port: 8443, scheme: HTTPS}
            periodSeconds: 2          # the pod joins the load balancer only after this passes; 300 x 2 s = the 10 minute budget
            failureThreshold: 300
          readinessProbe:
            httpGet: {path: /Monolith/health/ready, port: 8443, scheme: HTTPS}
            periodSeconds: 15
          livenessProbe:
            tcpSocket: {port: 8443}
            periodSeconds: 30
            failureThreshold: 6
          volumeMounts:
            - {name: tls, mountPath: /run/secrets, readOnly: true}
            - {name: semosshome, mountPath: /opt/semosshome}
            - {name: public-home, mountPath: /opt/tomcat/webapps/Monolith/public_home}
            - {name: tmp, mountPath: /tmp}
            - {name: tomcat-logs, mountPath: /opt/tomcat/logs}
            - {name: tomcat-temp, mountPath: /opt/tomcat/temp}
            - {name: tomcat-work, mountPath: /opt/tomcat/work}
      volumes:
        - {name: tls, emptyDir: {medium: Memory}}
        - {name: semosshome, emptyDir: {}}
        - {name: public-home, emptyDir: {}}
        - {name: tmp, emptyDir: {}}
        - {name: tomcat-logs, emptyDir: {}}
        - {name: tomcat-temp, emptyDir: {}}
        - {name: tomcat-work, emptyDir: {}}
---
apiVersion: policy/v1
kind: PodDisruptionBudget
metadata: {name: semoss, namespace: semoss}
spec:
  maxUnavailable: 1
  selector: {matchLabels: {app: semoss}}
```

Notes that cost time on the test:

- **Rolling updates and drains are gentle only with the `preStop` delay.** The load balancer removes a pod from its
  target group some seconds after the pod starts to terminate, and keeps sending it new connections meanwhile. Without
  the delay a rolling restart under one request per second failed 7 of 239 requests (three or so per pod swap).
  With a 30-second `preStop` the same drill failed 0 of 195, 0 of 193 and 3 of 185 in three runs, and four node drains
  failed none (3 of 417 before). The three failures were one ten-second gap while the second pod was being replaced:
  Kubernetes called the new pod Ready before the load balancer had marked its target healthy, so for a few seconds the
  pinned client had no healthy target.
- **The readiness gate closes that gap, and its label is not the upstream one.** On EKS Auto Mode the namespace label is
  `eks.amazonaws.com/pod-readiness-gate-inject: enabled`; the `elbv2.k8s.aws/pod-readiness-gate-inject` label from the
  AWS Load Balancer Controller documentation is not in the selector of Auto Mode's `mpod.eks.amazonaws.com` webhook (read from the
  webhook configuration; the upstream label was not tried).
  Pods created after the label exists get a `target-health.eks.amazonaws.com/<target group>` readiness gate and are Ready
  only when the load balancer reports the target healthy. Four rolling restarts with the label on failed 0 of 254, 256,
  257 and 255 requests (the first of the four ran partly on pods created before the label). A restart takes about
  4.5 minutes with the gate, against about 3.5 without. Four clean runs against one failed run in three is good
  evidence, not proof. Pods that already exist do not get the gate until they are recreated, so label the namespace
  before the first deploy or restart the pods once afterwards. The `preStop` delay is still needed: the gate covers pods
  coming up, the delay covers pods going away.
- **Drains and placement.** The `PodDisruptionBudget` and the hard
  placement above make a drain move one pod at a time and keep each pod in its own zone; `minDomains` is what made
  Auto Mode add a node in the third zone.

- **A read-only root works** with exactly those seven writable paths. Add nothing else without a reason.
- **A first start on an empty database needs the pods started one at a time.** Found on the second test run
  and explained from the pod logs. When both pods started together against a database with no schema, both ran
  `CREATE TABLE IF NOT EXISTS CONCEPT ...` in the `localmaster` database at the same instant. PostgreSQL lets one
  of two concurrent creators of the same table fail with `duplicate key value violates unique constraint
  "pg_type_typname_nsp_index"`. The loser logged `Error initializing local master database schema` and
  `STARTUP CHECK FAILED: security is not loaded` (and the other system databases), after which Tomcat was up but
  `/Monolith/health/ready` answered **503** for as long as the JVM lived. The JVM does not exit, so only the startup
  probe ends it (10 minutes), and the second start, with the schema in place, takes about a minute. This is almost
  certainly the "stalled first start" of the first test run too (that one was seen without the log, so it is not
  proven to be the same). The manifest therefore uses `podManagementPolicy: OrderedReady`: `semoss-1` starts only
  after `semoss-0` is Ready, which is after the schema exists. Rolling updates already go one pod at a time under
  either policy, so only a first deployment changes (about a minute and a half slower). **Not yet re-proven**: the
  change was made after the race was found and has not been exercised on an empty database; deploy to a fresh
  environment once and confirm both pods are Ready with no restart. If you scale up later, new pods find the schema
  and are not affected.
- **Node scale-out.** The first pods wait while Auto Mode launches nodes (about a minute or two). `Pending` pods
  with `FailedScheduling` right after the first apply are normal.

**Check:** `kubectl -n semoss get pods` shows `semoss-0` and `semoss-1` as `1/1 Running`, and
`kubectl -n semoss logs semoss-0 -c semoss` contains `Server startup in [...] milliseconds` (about 45 seconds
after the init containers) with no `ERROR`/`SEVERE` in the first minutes.

## Step 10. Expose it with a Network Load Balancer

TLS must pass through to Tomcat, so use a `Service` of type `LoadBalancer` for an NLB with a TCP listener, **not**
an Ingress or an Application Load Balancer. In Auto Mode no add-on is needed.

```yaml
apiVersion: v1
kind: Service
metadata:
  name: semoss
  namespace: semoss
  annotations:
    service.beta.kubernetes.io/aws-load-balancer-scheme: internal
    service.beta.kubernetes.io/aws-load-balancer-nlb-target-type: ip
    service.beta.kubernetes.io/aws-load-balancer-subnets: "<lb-subnet-1>,<lb-subnet-2>,<lb-subnet-3>"
    service.beta.kubernetes.io/aws-load-balancer-target-group-attributes: stickiness.enabled=true,stickiness.type=source_ip
    service.beta.kubernetes.io/aws-load-balancer-attributes: load_balancing.cross_zone.enabled=true
spec:
  type: LoadBalancer
  loadBalancerClass: eks.amazonaws.com/nlb
  loadBalancerSourceRanges: ["<the client ranges>"]
  selector: {app: semoss}
  ports: [{name: https, port: 443, targetPort: 8443, protocol: TCP}]
```

Source-IP stickiness matters once there is more than one pod, because **the pods do not share sessions** (step 13).
**Cross-zone load balancing must be on for the stickiness to work.** An NLB has one node per zone. With cross-zone
off, a node sends traffic only to pods in its own zone, so a client whose DNS lookups return different NLB nodes
alternates between the two pods. Measured from one client with cross-zone off: 20 requests split 8 and 13 between
the pods, and `bootstrap.sh` failed 3 runs out of 3 with an intermittent `403` (its token request and its POST landed
on different pods). With cross-zone on: 40 of 40 requests from one client went to one pod, over three different NLB
node addresses, and `bootstrap.sh` succeeded 5 runs out of 5.

The TLS certificate users see is the pod's own `server.bcfks`, so it must be issued for `<nlb-dns>` (or the name you
put in front of it). The listener is **443**, not 8443: use `https://<nlb-dns>/...` with no port.

```bash
kubectl apply -f service.yaml
kubectl -n semoss get svc semoss -w          # wait for the load balancer hostname
```

**Check:** the target group lists each pod IP `healthy`. After a rollout the old targets sit in `draining` for a
few minutes; that is normal. The NLB's own TCP health checks appear in the Tomcat access log as
`null - 400 - 0` lines (a connection with no request); they are harmless.

A new target needs about 30 s to turn `healthy` after the pod is `ContainersReady`, and the pod stays not `Ready`
(the readiness gate) until then. Measured with the health-check interval at 10 s and at 5 s and the healthy
threshold at 3 and at 2: the wait was 29 to 30 s every time, so the
`aws-load-balancer-healthcheck-*` annotations do not shorten it. Plan for it in rolling updates: two pods start
one after the other, each about 30 s longer than the application's own start.

## Step 11. Verify the deployment

From a host with a route to the NLB, and the CA that signed the server certificate:

```bash
curl --fail --cacert approved-ca.pem https://<nlb-dns>/Monolith/health/ready      # 200, startupComplete: true
curl -s -o /dev/null -w '%{http_code}\n' --cacert approved-ca.pem https://<nlb-dns>/Monolith/api/config   # 403
```

The second call has no card and must return **403** with `{"errorType":"CAC_REQUIRED",...}`; `/health*` is the only
path reachable without one. A browser with no card is sent to `/Monolith/cacRequired/`.

## Step 12. First administrator and the Bedrock models (do this before anyone signs in)

The first card request to any `/Monolith/api/*` path registers that card holder as an ordinary user, and
`setInitialAdmins` works only while no user exists. After that the whole `/adminconfig` path answers 404. So
**nothing may present a card to the site until this step is done**: no browser, no probe with a card, no script
that calls `/api/...`.

`deploy/scripts/bootstrap.sh` does it in the right order: it takes its session and CSRF token from an
`/adminconfig` path (which is not behind the card filter and registers nobody), registers the DoD ID, and only then
makes the models public through `/api/...`. The card you give it must be that administrator's.

```bash
CA_BUNDLE=approved-ca.pem deploy/scripts/bootstrap.sh --host <nlb-dns> --admin-id <10-digit DoD ID> \
  --cert admin-card.pem --key admin-card.key --models-json bedrock-models.json
```

A card on a hardware token cannot be exported; either pass curl's PKCS#11 options through `CURL_EXTRA_ARGS` or do
the two steps in a browser after registering the administrator (admin UI, Model catalog, make public). If the
script reports that "the first-administrator window is already closed", someone already presented a card: promote
that user in the admin UI, or, on a deployment with no data worth keeping, reset the security database.

**Check:** sign in with the administrator's card; the admin menu is present; the models appear and answer in chat.

**Result on the second test run.** On a database with no user, the two requests the script makes (token from
`/adminconfig/setInitialAdmins`, then the POST) returned `200` with `"success":true`, and no `/api` request had been made
before them. The first full run of the script failed with `403` at that POST, because of the load-balancer routing
described in step 10 (cross-zone off); the same two requests made by hand on one pod succeeded, so the admin was
registered by the hand-made request, **not by the script run**. The script's own admin step has therefore **not** been
seen to succeed end to end on an empty database. Its models step (`setEngineGlobal`) was proven: 4 of 4 models made public
3 runs out of 3 directly against one pod, and 5 runs out of 5 through the NLB once cross-zone was on. After the models
were public, Claude Sonnet 5-5 answered a prompt through `POST /Monolith/api/model-<id>/llm` (HTTP 200, reply `pong`)
and Titan Embed Text V2 answered `POST .../embeddings` (HTTP 200); both ran on EKS with Bedrock reached privately. The
embeddings call takes the field `values`, not `command`.

**Not yet proven:** the script's admin step succeeding end to end on an empty database. Do it once on a new
environment with the cross-zone setting in place and update the script's status note.

## Step 13. Prove rotation, failover and persistence

On the test deployment each of these was done and passed:

1. **Pod rotation.** `kubectl -n semoss rollout restart statefulset/semoss` and
   `kubectl -n semoss rollout status statefulset/semoss --timeout=10m`. It took about three and a half minutes for
   both pods (two and a half before the 30-second `preStop`). Afterwards the startup log reported the platform apps found in S3 (248 checked, none uploaded again),
   the card gave 200, a request without a card gave 403 and `/health` gave 200.
2. **ZooKeeper failover.** Delete the leader pod; the ensemble elects a new leader and the SEMOSS pods keep serving.
   Wait for the replacement to rejoin before the next test.
3. **Card login for both certificate shapes.** A card whose certificate has an email subject-alternative-name
   (the shape that failed with HTTP 500 before Monolith `623a1320`) and one without. Both return 200 on both pods.

On the second run these were also done and passed:

4. **An app created by the administrator survives a rotation.** `CreateProject` through `/api/engine/runPixel` as the
   registered administrator created an app (its `.smss` file and its folder appeared in the S3 bucket under
   `semoss-project/`). After `rollout restart` (about 2.5 minutes, no pod restarts) the app was still listed with the
   same owner, the administrator could still make a model public, and the log of both pods again reported 248 platform apps
   checked and none uploaded.

What did **not** work, and is a known limit rather than a step to repeat:

5. **Sessions are not shared between pods, and do not survive a pod replacement.** Measured with one cookie jar and a
   valid CSRF token: the same cookie and token sent to the other pod gave `403` (immediately and 20 seconds later), and
   that pod answered with a **new** session cookie and a different token, so it had not found the first pod's session.
   After deleting the pod that held the session, the same cookie and token gave `403` on its replacement. This is with
   `SESSION_STORE=jdbc`, `maxIdleBackup="0"` and the `tomcat_sessions` table present, and no error logged by either pod;
   the README describes the opposite and records it as checked in a local lab with PostgreSQL 16 and two containers, so
   the difference between that lab and EKS with Aurora has not been found. Plan on this: keep source-IP stickiness
   with cross-zone on (step 10), and expect a request to be refused with `403` once after a pod is replaced or a
   target changes state, until the page fetches a new CSRF token (reloading the page does it). With a card the user does
   not log in again, because the card is presented on every request.

## Step 14. Deploy a new image later

1. Build, publish and scan (steps 1 and 2).
2. Take an Aurora snapshot.
3. Change **only** the image digest, in `tls-init`, `prepare-volumes` and `semoss`:
   `kubectl -n semoss set image statefulset/semoss tls-init=<image> prepare-volumes=<image> semoss=<image>`.
4. `kubectl -n semoss rollout status statefulset/semoss`, then repeat steps 11 and 13.
5. **Rollback:** `kubectl -n semoss rollout undo statefulset/semoss`. Restore the Aurora snapshot first if the new
   image changed the schema.

`prepare-volumes` copies the image's home folder into an empty directory on every start, so a new image's settings
files arrive with the new pod. Apps and project data are in S3 and PostgreSQL and are not touched.

## Step 15. Troubleshooting

| Symptom | Cause and action |
| --- | --- |
| `kubectl` hangs | The SSM port-forward ended. Start it again (step 4). |
| Pod `Init:Error` at `tls-init` | The pod role lacks `secretsmanager:GetSecretValue` on a secret or `kms:Decrypt`, the service account lacks the role annotation, or the Secrets Manager endpoint is unreachable; `kubectl logs semoss-0 -c tls-init`. |
| Pod `Pending`, `FailedScheduling` | Auto Mode is still launching a node; wait. If it persists, check the node subnets have free addresses and the cluster role has the five policies. |
| `ImagePullBackOff` | The node role lacks `AmazonEC2ContainerRegistryPullOnly`, the ECR or S3 endpoint is missing, or the image reference is wrong. The ZooKeeper image must be in your ECR (step 6). |
| Pod crash-loops with a CAC message | Trust store or password file missing or unreadable by 10001, or the password has a disallowed character. |
| Container exits at start naming `render_system_smss` | A system database is only partly configured, or the password has a backslash or newline. |
| Pod `Running` but never `Ready`, the access log shows `/health/ready 503` | Search the pod log for `duplicate key value violates unique constraint "pg_type_typname_nsp_index"` and `STARTUP CHECK FAILED`: two pods raced on creating the schema (step 9). `kubectl -n semoss delete pod <pod>` restarts it at once instead of waiting for the startup probe; the second start finds the schema. Also check the pod log for its own `Server startup` line. |
| An intermittent `403` on a POST that worked a moment ago (including `bootstrap.sh`) | Requests from one client reached two different pods and the pods do not share sessions. Check the NLB has cross-zone load balancing on (step 10): `aws elbv2 describe-load-balancer-attributes`. |
| Target group unhealthy | The cluster security group blocks 8443 from the load balancer subnets. |
| Card gives HTTP 500 right after login | The image's Monolith is older than `623a1320` (email-SAN card, optional form builder database). |
| `setInitialAdmins` answers 404 | A user already exists (see step 12). |
| Models listed but "does not exist or no access" | They are still private; make each public (step 12). |
| The front end shows "Something went wrong!" | Usually no certificate was presented; quit the browser fully and reopen it after inserting the card. |
| Aurora connection refused or certificate error | The cluster security group is not allowed on 5432, or `sslmode=verify-full` cannot verify (see [RDS.md](./RDS.md)). |

## What was proven

On the test deployment, from a commit pinned to Monolith `623a1320`:

| Area | Result |
| --- | --- |
| Terraform from a clean clone: `eks-network`, `pipeline`, `eks` applied unmodified | passed (60, 11 and 65 resources, no errors) |
| Image build from the pushed commit in CodeBuild | passed (both runs) |
| Aurora and the db-init Lambda, over verified TLS | passed |
| Private-only cluster reached through an SSM tunnel | passed |
| IRSA: the pod read the four secrets and S3 | passed |
| Read-only root with seven writable `emptyDir` paths | passed |
| S3 storage and ZooKeeper cluster mode, two replicas | passed (ZooKeeper: one leader, two followers) |
| Internal NLB with TLS passthrough, source-IP stickiness | passed once cross-zone load balancing was turned on (it was not, and requests alternated between pods) |
| CAC gate: 403 without a card, `/health` open | passed |
| Card with an email subject-alternative-name | passed (first run, 200 on both pods) |
| ZooKeeper leader failover | passed (first run) |
| Rolling restart, platform apps found in S3 | passed (about 3.5 minutes with the `preStop`; 2.5 before it) |
| Rolling restart and node drain under one request per second, with the `preStop`, hard placement and budgets | restart: 0 of 195, 0 of 193 and 3 of 185 failed in three runs, then 0 of 1,022 in four runs with the readiness gate (7 of 239 before any of it); drain: 0 failures in four drains (3 of 417 before) |
| ZooKeeper placement after a drain | one pod per zone, no two on a node (before: two pods on one node, which would have lost the quorum with it) |
| First start of two pods on an empty database | **failed**: schema-creation race, one pod 503 for 10 minutes; manifest changed to start pods in order, **not yet re-proven** |
| First administrator registered on an empty database | passed by hand (200, `"success":true`); **the script's own admin step has not been seen to succeed** |
| Bedrock models made public and called through the app | passed (Claude Sonnet 5-5 chat, Titan Embed Text V2 embeddings) |
| An administrator-created app and the administrator role surviving a rotation | passed |
| Session shared between pods, or surviving a pod replacement | **failed** (403, new session); cause not found; stickiness with cross-zone on is the mitigation |
| Image scan | one critical (Tomcat 11.0.29; the pin is now 11.0.30 and the rescan is not yet done), three medium (`css-what`), four untriaged (`orjson`); unchanged between the runs |

## Failure drills: what happens, and what is still open

Run on a disposable deployment before this one went anywhere near production. Method: one request per second with a
card, from a host outside the cluster VPC through the load balancer, to a cheap endpoint
(`/Monolith/api/config/fetchCsrf`), counting every answer that is not 200. After each drill the administrator could still
sign in, the public models were still public and a model call through the app still worked, because that state is in
Aurora and S3. Repeat the drills on your own deployment and keep the counts with the evidence below.

```bash
# on the client host; CA, card certificate and key as in step 11
while true; do
  printf '%s %s\n' "$(date -u +%T)" "$(curl -s --max-time 4 --cacert server.pem --cert card.pem --key card.key \
    -H 'X-CSRF-Token: Fetch' -o /dev/null -w '%{http_code} %{time_total}' "https://$NLB/Monolith/api/config/fetchCsrf" || echo '000 fail')" >> probe.log
  sleep 1
done
```

Source-IP stickiness pins one client to one pod, so a drill only shows a failure if it touches the pod the probe is
pinned to. Restart or drain both pods, or run the probe from two source addresses.

| # | Drill | Result (settings in this document) | Before the placement and shutdown settings |
| --- | --- | --- | --- |
| 1 | Delete one `semoss` pod (each pod in turn) | 0 of 106 failed for each pod; the pod was Ready again in under 2 minutes | same |
| 2 | Delete the ZooKeeper leader | new leader elected, the pod rejoined in about 20 seconds, 0 failures | same |
| 3 | `rollout restart` of `semoss` | `preStop` only: 0 of 195, 0 of 193 and **3 of 185** failed (three runs), about 3.5 minutes; the three failures were one ten-second gap while the second pod was replaced. With the readiness gate added: 0 of 254, 256, 257 and 255 (four runs), about 4.5 minutes | 7 of 239 failed, about three per pod swap |
| 4 | Delete both `semoss` pods at once | **full outage of about two minutes** (23 of 84 requests failed), both pods Ready after about 3 minutes | same |
| 5 | Aurora failover to the other instance | the cluster is `available` again in about 35 to 45 seconds. The first runs probed a request that does not touch the database (0 of 49 and 0 of 60 failed) and so missed a fault; with a probe that writes to the security database at about 5 writes per second, see "Aurora failover and read-only connections" below | same |
| 6 | `kubectl drain` of a node in each zone in turn (the one holding `semoss-0` and `zookeeper-0`, the one holding `semoss-1` and `zookeeper-1`, and the third) | 0 of 178, 203, 204 and 170 failed; every pod Ready again in about 3 to 3.5 minutes, ZooKeeper back to one pod per zone | 3 of 417 failed; two ZooKeeper pods ended up on one node |
| 7 | Two ZooKeeper pods deleted together (quorum lost) | quorum back in about 20 seconds; 0 of 313 and 0 of 19 failed (two runs); the `semoss` pods did not restart and logged no ZooKeeper error | same |
| 8 | Evict a ZooKeeper pod while another is down | all three attempts refused (`TooManyRequests`, the budget allowed 0 disruptions); nothing failed | no budget existed |

What the drills changed in the manifests, all of it in the steps above: the 30-second `preStop` and the namespace readiness-gate label (drill 3), the hard zone
spread with `minDomains`, the anti-affinity and the `PodDisruptionBudget`s (drills 6 and 8), and the removal of the extra rule
on the endpoints security group, which the next `eks-network` apply would have undone.

What to expect, so it is not mistaken for a fault:

- Deleting the pods yourself (drill 4) is not a voluntary disruption, so the budgets do not stop it. Use `rollout restart`
  or `drain` for planned work; both go one pod at a time.
- A drain waits for the evicted pod to be Ready again before it takes the next one, and the replacement may need a new
  node (about two to three minutes).
- ZooKeeper can lose its quorum for about 20 seconds without a visible effect on requests. Losing two pods in the same
  zone or node is what the placement rules exist to prevent.
- An Aurora failover costs about 5 to 10 seconds of failed database writes ("Could not get connection") and about 45 seconds until the cluster reports `available`; requests that do not need the database keep answering.

### Aurora failover and read-only connections

A probe that does not touch the database cannot see this, so drill 5 was repeated with one that does: five parallel loops,
about 5 writes per second in all, each writing a small row to the security database through the load balancer
(`SetUserMetadata`, a delete and an insert in one transaction), and counting every answer that reports an error.

**The fault.** Right after a failover the cluster endpoint can still resolve to the instance that has just been demoted.
A new connection made in that moment is healthy but read-only. The pool (HikariCP, default settings) keeps it, because it
passes validation, and every write through it fails with `cannot execute UPDATE in a read-only transaction` until the pod
restarts or the connection reaches its 30-minute maximum age. In the baseline runs the pods logged 1,389, 1,196 and 822
of those errors in the 150 seconds after the cluster was `available` again, and one pod was still failing four minutes
after the failover. Some of the failing writes (the sign-in timestamp) are caught and logged, so no client sees them.

**The change.** `targetServerType=primary` on every JDBC URL makes the driver refuse a read-only server, so the pool retries
instead of keeping the connection; `-Dsun.net.inetaddr.ttl=5` shortens the JVM's DNS cache so the retry finds the new writer
sooner. Both are in `k8s.tf`.

| Run (pods restarted first, two failovers each) | Writes failed | Seconds with failures | Read-only errors in the 150 s after |
| --- | --- | --- | --- |
| Baseline | 36 of 818 and 34 of 425 (also 27 of 436, 0 of 833) | 8 to 14 | 1,389, 1,196 and 822 (the other pod had 0 in the first run) |
| `targetServerType=primary` only | 82 of 751 and 0 of 824 | 30 (the JVM's default DNS cache), then none | 0, 0, 0, 0 |
| and the 5 second DNS cache | 25 of 857 and 34 of 808 | 5 and 9 | 0, 0, 0, 0 |

What this does and does not show: the read-only connections are gone in all four runs with the change, which is the
repeatable result. The failed writes during the failover itself did not go away; they last about as long as Aurora takes to
promote the new writer (the instance events show 7 to 10 seconds from the call), and the runs vary by a few seconds. Two
failovers per setting is not enough to say the DNS cache made them shorter, only that it removed the 30 second window.
The other fault seen in the same runs, `current transaction is aborted, commands ignored until end of transaction block`
(a pooled connection handed out again after an error without a rollback), still turned up once or twice in some runs; it is in
the application, not in this configuration.

**Not covered, so not claimed:**

- **A rolling restart with no failed requests, beyond four runs.** With the readiness gate (the Auto Mode namespace label)
  four restarts lost nothing, against one failed run in three before it. That is four runs on one deployment; repeat it
  on yours before relying on it, and note it was run against one pod behind stickiness (both pods were restarted each time).

- **Loss of a node or a zone.** The test account denied `ec2:TerminateInstances`, so no node was terminated; drill 7 is a
  substitute for the ZooKeeper side only. Run a real node termination, and a zone loss, on a deployment that allows it
  before relying on the placement rules.
- **An image-to-image upgrade and rollback** (step 14). Only one image existed in the registry. Run it with the release
  candidate.
- **Sessions across pods** (step 13, item 5): still failing, still mitigated by stickiness.
- Negative CAC tests (expired or revoked card, unreachable revocation list), certificate rotation, load and soak runs.
- The cosmetic `rds.force_ssl` difference that every `eks` plan shows on the Aurora parameter group
  (`apply_method`); it changes nothing in the database.

## Evidence to keep with the change

Image digest; harness commit, Monolith commit and the three base digests from the build log; the Inspector count
for that digest and the ZooKeeper digest; the manifests (or their hash) applied; results of steps 11 to 13; and the
date of the last Aurora snapshot.
