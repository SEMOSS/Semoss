# Running several SEMOSS pods on Kubernetes

Settings that kept a multi-pod deployment answering through rolling restarts, node drains and database failover, and the behaviour to expect when something is disrupted. Cluster layout, images and properties come from [SEMOSS-deployment](https://github.com/SEMOSS/SEMOSS-deployment); this page covers only what to carry into the manifests and what to expect.

## Where this was measured

An Amazon EKS Auto Mode cluster (Kubernetes 1.36): two `semoss` pods in a StatefulSet, a three-pod ZooKeeper StatefulSet, Aurora PostgreSQL with two instances, S3 for assets, `SESSION_STORE=jdbc`, and a Network Load Balancer passing TLS straight through to the pods. The image was the IL4 build. The application behaviour below (ZooKeeper loss, database failover, first start) comes from code shared with `dev`, but `dev` builds have not been run through these drills, and the load-balancer behaviour is specific to NLB with IP targets.

The probe was one request per second from outside the cluster VPC through the load balancer to `/Monolith/api/config/fetchCsrf`, counting every answer that is not 200.

## Settings to carry into the manifests

| Setting | Why |
| --- | --- |
| `lifecycle.preStop.sleep.seconds: 30` on the `semoss` container, and `terminationGracePeriodSeconds` of at least 120 | The load balancer keeps sending new connections to a pod for some seconds after the pod starts to terminate. Without the delay a rolling restart failed about three requests per pod swap (7 of 239). With it, three runs failed 0 of 195, 0 of 193 and 3 of 185: Kubernetes calls a new pod Ready before the load balancer has marked its target healthy, so a short gap remains while the second pod is replaced. The readiness gate in the next row closes that gap. The grace period must cover the delay plus Tomcat's own shutdown. |
| A pod readiness gate for the load balancer. On EKS Auto Mode, label the namespace `eks.amazonaws.com/pod-readiness-gate-inject: enabled` before the pods are created | A pod then stays not Ready until its load balancer target is healthy, so a rolling restart does not move on to the next pod while the new one cannot yet take traffic. Four rolling restarts with the label on failed 0 of 1,022 requests (three without it failed 3 of 185 in one run). Pods created before the label do not get the gate until they are recreated. Auto Mode's webhook selects on this label, not on the `elbv2.k8s.aws/pod-readiness-gate-inject` label that the AWS Load Balancer Controller documents; on a cluster that runs that controller instead, use its label (not tried here). Keep the `preStop` delay as well: the gate covers pods starting, the delay covers pods stopping. |
| `targetServerType=primary` on every JDBC URL that points at an Aurora cluster endpoint, and `-Dsun.net.inetaddr.ttl=5` in the JVM options | After a failover the cluster endpoint can still resolve to the demoted instance for a few seconds. A connection made then is healthy but read-only; the connection pool keeps it, and writes through it fail until the pod restarts or the connection reaches its maximum age. With five parallel writers, the pods logged 822 to 1,389 `cannot execute ... in a read-only transaction` errors in the 150 seconds after a failover, and one pod was still failing four minutes later; with the parameter there were none in four runs. The driver refuses a read-only server, so the pool retries. The short DNS cache (5 s, the JVM default is 30 s) makes the retry find the new writer sooner. |
| `topologySpreadConstraints` on the zone label with `whenUnsatisfiable: DoNotSchedule` and `minDomains` set to the number of zones you want covered (3 for ZooKeeper) | A soft spread (`ScheduleAnyway`) let a drain put two of three ZooKeeper pods on one node, so losing it would lose the quorum. Without `minDomains` only zones that already have a node count, so two pods shared a zone while a third zone sat empty. |
| Required `podAntiAffinity` on `kubernetes.io/hostname` for ZooKeeper and for `semoss` | Never two of the same kind on one node, even when the cluster spans fewer zones than pods. |
| A `PodDisruptionBudget` with `maxUnavailable: 1` for each StatefulSet | A drain or node replacement takes one pod at a time and waits for the evicted pod to be Ready again. With `maxUnavailable: 1` a single-replica deployment can still be drained. |
| `podManagementPolicy: OrderedReady` for `semoss` | Two pods starting together against a database with no schema raced on `CREATE TABLE IF NOT EXISTS`; the loser answered 503 until its startup probe killed it (about 10 minutes). Rolling updates are one pod at a time either way, so only the first start differs. |
| NLB target-group stickiness `source_ip` and cross-zone load balancing on | Sessions are not shared between pods (see the limits below), so a client has to stay on one pod. With cross-zone off, each load-balancer node only reaches pods in its own zone and a client's requests alternated between pods. |

## Measured behaviour

| Disruption | Result |
| --- | --- |
| Delete one `semoss` pod (each pod in turn) | 0 of 106 failed for each; the pod was Ready again in under 2 minutes |
| Delete the ZooKeeper leader | new leader, the pod rejoined in about 20 seconds, 0 failures |
| Rolling restart of `semoss`, `preStop` only | 0 of 195, 0 of 193 and **3 of 185** failed in three runs, about 3.5 minutes; the three failures were one ten-second gap while the second pod was replaced |
| Rolling restart of `semoss`, `preStop` and readiness gate | 0 of 254, 256, 257 and 255 failed in four runs, about 4.5 minutes (the first run ran partly on pods created before the label) |
| Drain a node in each zone in turn | 0 of 178, 203, 204 and 170 failed; all pods Ready in about 3 to 3.5 minutes; ZooKeeper back to one pod per zone |
| Two ZooKeeper pods deleted together | quorum lost for about 20 seconds; 0 of 313 and 0 of 19 failed in two runs; the `semoss` pods did not restart and logged no ZooKeeper error |
| Aurora failover to the other instance | the cluster is available again in about 35 to 45 seconds. A probe that does not use the database saw nothing (0 of 109 failed); a probe that writes to the database at about 5 writes per second saw 5 to 9 seconds of `Could not get connection` per failover (25 of 857 and 34 of 808 writes), which is about the time Aurora takes to promote the new writer. No pod restarted |
| Both `semoss` pods deleted at once | **full outage of about two minutes** (23 of 84 requests failed); both Ready after about 3 minutes. Not a voluntary disruption, so the budgets do not prevent it |
| Evict a ZooKeeper pod while another is down | refused three times (`TooManyRequests`); nothing failed |

After each of these the administrator could still sign in, public models were still public and a model call worked: that state lives in the database and object store, not in the pods.

## Limits

- **Sessions are not shared between pods and do not survive a pod replacement.** With `SESSION_STORE=jdbc` and the `tomcat_sessions` table present, the same cookie and CSRF token sent to the other pod gave 403 and that pod issued a new session; no error was logged and the cause was not found. Keep source-IP stickiness, and expect one refused request after a pod is replaced or a target changes state, until the page fetches a new CSRF token.
- **A probe pinned by stickiness only sees the pod it is pinned to.** Restart or drain both pods, or probe from two source addresses.
- **Four clean restarts are evidence, not proof.** The readiness gate was measured on one deployment, against a client pinned to one pod (both pods were restarted each time). Repeat the restart on your own before relying on it.
- **A probe has to use the database to see a database fault.** The first failover runs used the same request as the other drills and reported nothing, while the pods were logging thousands of read-only write errors. Use a request that writes.
- **Not tested:** the other disruptions with the gate on, loss of a real node or zone (the test account denied instance termination), an image-to-image upgrade and rollback, load and soak runs.

## Reading the result of a drill

Count non-200 answers per second of probe, not per drill: three failures spread over a pod swap is the signature of a missing `preStop` delay, and a run of failures lasting until a node returns is a placement problem. Keep the counts and the pod placement afterwards (`kubectl get pods -o wide`) with the deployment record.
