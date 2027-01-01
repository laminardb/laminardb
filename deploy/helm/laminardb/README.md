# LaminarDB Helm chart

This chart runs the [LaminarDB](https://laminardb.io) streaming SQL server on Kubernetes 1.25 or
newer, as a single node or as a cluster. [Python process functions](#python-process-functions) need
Kubernetes 1.29. It is published as a plain HTTP Helm repository at
`https://laminardb.io/charts`.

The production checklist for the server itself (memory, checkpoints, security, monitoring) is at
[laminardb.io/docs/#production](https://laminardb.io/docs/#production).

## Quick start

The HTTP API listens on all interfaces, so it needs a console token. Create it as a Secret in the
installation namespace, then install:

```bash
export LAMINAR_CONSOLE_TOKEN="$(openssl rand -hex 32)"
kubectl create secret generic laminardb-console --from-literal=token="$LAMINAR_CONSOLE_TOKEN"

helm repo add laminardb https://laminardb.io/charts
helm repo update
helm install my-laminardb laminardb/laminardb \
  --set laminardb.consoleToken.existingSecret=laminardb-console
```

Without the Secret the pod fails at startup, because a non-loopback bind needs a token.

The defaults are for trying LaminarDB out. They do not keep data:

- `laminardb.delivery` is `best_effort`. The server's own default is `at_least_once`.
- Checkpoints go to an `emptyDir` volume, so a replaced pod starts empty.
- The chart creates a Deployment with one replica.

Connect with `kubectl port-forward svc/my-laminardb 8080:8080`. The Service and workload take the
release name when it contains `laminardb`, and `<release>-laminardb` otherwise.

## Durable single node

A single node with replay needs a persistent volume and `at_least_once` (or `exactly_once`)
delivery:

```yaml
laminardb:
  delivery: at_least_once

persistence:
  checkpoints:
    enabled: true
    size: 50Gi
```

With the volume enabled the chart creates a StatefulSet with one `checkpoints` claim per pod, and
the server checkpoints to `file:///var/lib/laminardb/checkpoints` on it. Leave
`laminardb.checkpoint.url` empty for this. A single node refuses an object-store URL with
`at_least_once` or `exactly_once` (error `LDB-0014`); object stores are for clusters, or for
`best_effort`.

Keep `replicaCount: 1` in single mode. More replicas are independent servers, and each one runs
every pipeline.

## Install from a clone or a packaged chart

The chart in this repository carries an old `appVersion` in `Chart.yaml`, and the image tag
defaults to it. When you install from a clone, set the release you want, without the leading `v`:

```bash
TAG=$(curl -fsSL https://api.github.com/repos/laminardb/laminardb/releases/latest \
  | sed -n 's/.*"tag_name": *"\([^"]*\)".*/\1/p')
helm install my-laminardb deploy/helm/laminardb \
  --set laminardb.consoleToken.existingSecret=laminardb-console \
  --set image.tag="${TAG#v}"
```

Charts from the Helm repository already name the matching image. For an air-gapped cluster, run
`helm pull laminardb/laminardb` on a connected machine, copy the chart file and the
`laminardb/laminardb-server` image across, and set `image.repository` if you mirror the image.
A new release can reach the repository later than the image; `helm search repo laminardb
--versions` lists what it has.

## Cluster mode

LaminarDB can spread pipelines across several nodes. Cluster mode admits fewer SQL shapes and
connector combinations than a single node, and refuses the others before it starts them.
LaminarDB is pre-1.0, so test your workload and its recovery in a staging cluster first.

A cluster needs all of the following:

1. `laminardb.mode: cluster` and `replicaCount: 3` (or more).
2. `laminardb.delivery: at_least_once` or `exactly_once`. The chart refuses `best_effort` in
   cluster mode.
3. A shared checkpoint URL: `s3://`, `gs://` or `az://`, with credentials in the pod environment.
   If you leave the URL empty, the chart asks you to enable the checkpoint volume. Do not follow
   that advice: the server refuses `file://` checkpoints in a cluster.
4. The console token Secret.
5. `terminationGracePeriodSeconds` at least `laminardb.cluster.drainTimeoutSeconds + 60`. The
   defaults (240 and 150) satisfy this.
6. Network access between the pods, described in [Network policy](#network-policy).

Each pod uses its own name as its node ID and its headless-Service DNS name as its address. The
chart generates the seed list from `replicaCount`. Leave `laminardb.cluster.nodeId` and
`laminardb.cluster.discovery.advertiseHost` empty: the chart writes one ConfigMap for all pods, so
a fixed value would be shared by every pod.

Example values file (`cluster-values.yaml`):

```yaml
replicaCount: 3

laminardb:
  mode: cluster
  delivery: at_least_once
  logLevel: info
  keyGroups: 256
  consoleToken:
    existingSecret: laminardb-console
  checkpoint:
    interval: "30s"
    timeout: "120s"
    # Shared by every node.
    url: "az://laminardb-checkpoints/cluster"
  cluster:
    discovery:
      strategy: gossip
      gossipPort: 7946

persistence:
  # The object store holds the checkpoints, so no volume is needed.
  checkpoints:
    enabled: false

# Object-store credentials. The server reads AWS_*, GOOGLE_* and AZURE_* variables.
extraEnv:
  - name: AZURE_STORAGE_ACCOUNT_NAME
    valueFrom:
      secretKeyRef: { name: laminardb-azure, key: account }
  - name: AZURE_STORAGE_ACCOUNT_KEY
    valueFrom:
      secretKeyRef: { name: laminardb-azure, key: key }

guaranteedQoS: true

resources:
  limits:
    cpu: "4"
    memory: 8Gi
  requests:
    cpu: "4"
    memory: 8Gi

topologySpreadConstraints:
  - maxSkew: 1
    topologyKey: kubernetes.io/hostname
    whenUnsatisfiable: DoNotSchedule
    labelSelector:
      matchLabels:
        app.kubernetes.io/name: laminardb
```

```bash
helm install my-laminardb laminardb/laminardb -f cluster-values.yaml
```

Traffic between nodes (discovery, barrier sync and row shuffle) is plaintext by default. To
require mutual TLS, set the four `[discovery].cluster_tls_*` keys through
`laminardb.configOverride` and mount the certificates with `extraVolumes` and `extraVolumeMounts`.

## Network policy

Cluster pods talk to each other in three ways:

| Traffic | Port | Protocol |
|---|---|---|
| Gossip discovery (`strategy: gossip`) | `gossipPort` (7946) | **UDP** |
| Static discovery (`strategy: static`) | `gossipPort` (7946) | TCP |
| Row shuffle and barrier sync (gRPC) | chosen by the operating system at startup | TCP |

The chart declares the gossip port as TCP on the pods and the headless Service. Kubernetes does
not enforce those declarations, so traffic flows without a NetworkPolicy. The shuffle and barrier
ports change on every start and are advertised to peers through discovery.

The chart creates no NetworkPolicy unless `networkPolicy.enabled` is true. If you enable it, or
your cluster applies its own policies, allow all TCP and UDP traffic between LaminarDB pods of the
release, as well as port 8080 from your clients:

```yaml
networkPolicy:
  enabled: true
  ingress:
    # Every port and protocol between the pods of this release.
    - from:
        - podSelector:
            matchLabels:
              app.kubernetes.io/name: laminardb
              app.kubernetes.io/instance: my-laminardb
    # The HTTP API and metrics from your clients and Prometheus; narrow the selector.
    - from:
        - namespaceSelector: {}
      ports:
        - port: 8080
          protocol: TCP
```

If you also restrict egress, allow the same pods, DNS, the checkpoint object store and every
broker or database your sources and sinks use.

## Scaling a cluster

Changing the replica count and completing the state handoff are separate steps. Kubernetes
changes pods; the LaminarDB leader then moves vnodes with a checkpoint and a fenced assignment.

1. Check `GET /api/v1/cluster/topology`. Do not scale while `live_migration` is set: a
   committed topology migration has not yet reached `Active` with its own checkpoint, and until
   then only same-slot pod replacement is supported.
2. Scale out with `kubectl scale statefulset my-laminardb --replicas=N+1`. With gossip
   discovery, generated seeds come from `replicaCount`; also raise `replicaCount` in your values
   so later upgrades keep the same seeds.
3. Scale in one pod at a time. The highest ordinal receives SIGTERM, drains for up to
   `drainTimeoutSeconds` and exits once the leader has reassigned its vnodes. Wait until
   `GET /api/v1/cluster/vnodes` no longer lists that node before removing the next one.
4. If a drain runs out of time the pod exits with `graceful drain incomplete`. Survivors then
   recover its vnodes from the last committed checkpoint. With at-least-once delivery, output
   may replay.

Readiness probes and PodDisruptionBudgets do not stop a StatefulSet scale-down. They only limit
voluntary evictions. The optional HPA (`autoscaling.enabled`) scales on average CPU only. It
does not see migrations, source partition counts, hot keys or slow sinks. In cluster mode the
chart disables HPA scale-down (`selectPolicy: Disabled`) unless
`autoscaling.scaleDown.enabled=true`, and it requires gossip discovery. Use the manual steps
above for production. In single mode, keep autoscaling off: extra replicas are independent
servers.

## Upgrading a cluster

From 0.46.0 on, `helm upgrade` with a new `image.tag` replaces the pods of a cluster one at a time.
State, source positions and exactly-once sinks continue from the last committed checkpoint.

Nodes of different versions work together while they speak the same cluster protocol. The upgrade to
0.46.0, and to any later release whose changelog says that the protocol changed, needs a full stop
instead: in a rolling update the first replaced pod could not join the old ones, would fail its
startup probe and block the rollout, while the old pods keep running. A cluster that runs a process
function also needs a full stop for the upgrade from 0.47.0.

1. Stop every pod: run `helm upgrade` with the values you run now and `--set replicaCount=0`.
2. Wait until all pods are gone. They exit with an error, because no node is left to take their
   vnodes. That is expected. Releases before 0.46.0 wait out `drainTimeoutSeconds` (150 s by
   default) first.
3. Run `helm upgrade` with `image.tag` set to the new version and your usual `replicaCount`.

With `autoscaling.enabled` the chart does not set the replica count. Use
`kubectl scale statefulset my-laminardb --replicas=0` for step 1, and scale back to at least
`replicaCount` after step 3.

The same steps finish an upgrade that is already stuck halfway.

## Probes

All three probes call the HTTP port (container port 8080).

| Probe | Path | Timing |
|---|---|---|
| Startup | `/health` | starts after 5 s, every 5 s, 12 failures allowed (about 65 s) |
| Liveness | `/health` | every 10 s, 3 s timeout, 3 failures |
| Readiness | `/ready` | every 5 s, 3 s timeout, 3 failures |

- `/health` returns 503 only when the pipeline is `Stopped`. A `Faulted` pipeline still returns
  200, so Kubernetes does not restart a pod whose pipeline has failed. The pod drops out of the
  Service instead, because `/ready` fails.
- `/ready` returns 200 when the pipeline is `Running`, or while a planned cluster topology change
  moves it. It returns 503 while a cluster node is recovering.
- A cluster pod opens its HTTP port only after it has found its peers (up to 60 seconds) and
  joined the cluster, so every probe fails until then. The startup probe allows about 65 seconds,
  and the chart has no value to change it. If pods restart during the first start of a cluster,
  check that they can reach each other before anything else.
- The container port and the probes stay on 8080 whatever `laminardb.httpBind` says. Keep the
  bind port at 8080.

Alert on readiness or on `GET /api/v1/pipeline/status`, not on liveness.

## PostgreSQL wire protocol

`laminardb.pgwire.enabled: true` opens the listener on `0.0.0.0:5432` and adds port `pg` to the
Service. A non-loopback listener needs TLS and at least one user; without them the pod fails at
startup.

```yaml
laminardb:
  pgwire:
    enabled: true
    users:
      alice: PGWIRE_ALICE          # name of an env var that holds the password
    tls:
      existingSecret: laminardb-pgwire-tls   # tls.crt and tls.key (and ca.crt with mtls)

extraEnv:
  - name: PGWIRE_ALICE
    valueFrom:
      secretKeyRef: { name: laminardb-pgwire-users, key: alice }
```

The password may be plaintext of at least 12 characters or the pre-hashed form `md5` followed by
32 lowercase hexadecimal characters. The chart sets `LAMINAR_DISABLE_FILE_WATCH=1` unless
`laminardb.configWatch` is true, and that also stops automatic reloading of rotated certificates:
roll the pods after you replace the Secret.

## Credentials and environment variables

Pass credentials as environment variables from Secrets with `extraEnv` or `extraEnvFrom`:

```yaml
extraEnvFrom:
  - secretRef:
      name: laminardb-credentials
  - configMapRef:
      name: laminardb-global-config
```

Mount credential files, such as a GCS service-account key, with `extraVolumes` and
`extraVolumeMounts`, and point the matching variable (for example
`GOOGLE_APPLICATION_CREDENTIALS`) at the mounted path.

The server reads object-store credentials (`AWS_*`, `GOOGLE_*`, `AZURE_*`) directly. Any other
variable takes effect only where the configuration refers to it as `${NAME}`. The chart copies
source and sink properties into the configuration file as written, so you can refer to a variable
there:

```yaml
extraEnv:
  - name: KAFKA_BOOTSTRAP_SERVERS
    value: "kafka.default.svc.cluster.local:9092"

sources:
  - name: trades
    connector: kafka
    format: json
    properties:
      bootstrap.servers: "${KAFKA_BOOTSTRAP_SERVERS}"
      topic: raw-trades
      group.id: laminardb-trades
```

The console token works the same way: the chart writes `console_token = "${LAMINAR_CONSOLE_TOKEN}"`
and fills the variable from `laminardb.consoleToken.existingSecret`, so the token never enters the
ConfigMap. With `laminardb.configOverride`, include that line in your TOML yourself.

## Python process functions

Each entry of `processFunctions` adds a `[[process_function]]` section to the configuration and a
sidecar container with its Python worker to every server pod. The two containers talk over a Unix
socket. Kubernetes 1.29 or newer starts the worker before the server, restarts it on its own when it
fails, and stops it after the server.

Build an image from `laminardb/laminardb-process-worker` that adds your handler, write its manifest with
`laminardb-process build handler.py`, and give the chart the manifest file:

```yaml
laminardb:
  delivery: at_least_once

persistence:
  checkpoints:
    enabled: true

processFunctions:
  - output: activity
    source: events
    sourceSql: |
      CREATE SOURCE events (key VARCHAR NOT NULL, amount BIGINT NOT NULL, ts TIMESTAMP NOT NULL,
        WATERMARK FOR ts AS ts - INTERVAL '5' SECOND)
      FROM KAFKA ('bootstrap.servers' = 'kafka:9092', 'topic' = 'events', 'group.id' = 'activity')
      FORMAT JSON
    image: registry.example.com/activity-worker:1

sinks:
  - name: activity_out
    pipeline: activity
    connector: kafka
    format: json
    properties:
      bootstrap.servers: "kafka:9092"
      topic: activity
```

```bash
helm install my-laminardb laminardb/laminardb -f values.yaml \
  --set laminardb.consoleToken.existingSecret=laminardb-console \
  --set-file 'processFunctions[0].manifest=handler.manifest.json'
```

`sourceSql` creates the source. Leave it out when `source` names an entry of `sources` or `pipelines`,
or the `output` of another function.

A worker that takes no more calls fails its liveness probe, and Kubernetes restarts it within about
two minutes. Until then the pipeline keeps recovering from its last checkpoint. When a cluster node
cannot reach its worker for 3 minutes, its server exits and the other nodes take over its keys. It
joins again once the worker is back. The worker is a separate container for `resources` too, so set
them in its entry. It sees only its own socket and gets no Kubernetes API token.

With `laminardb.configOverride`, write the `[[process_function]]` section in your TOML yourself. For
the output `activity` it needs `manifest = "activity.manifest.json"` and
`endpoint = "unix:/run/laminardb/worker-activity/worker.sock"`. The socket's directory has the name
of the worker's container, which `helm template` shows.

To deploy another handler, manifest or worker image, stop every server pod first: a server refuses a
worker with another manifest, and cluster nodes with different handlers for one function do not run
together. Follow the full stop under [upgrading a cluster](#upgrading-a-cluster), and pass the new files
in its last step. The function continues from the last checkpoint.

A cluster that has taken a checkpoint gets a new function in two steps. Add the entry to
`processFunctions`, without `sourceSql` and without sinks that read the output, and let `helm upgrade`
restart the pods one at a time. Then create its stream and its sinks with one request to
`POST /api/v1/sql`. A single node with `config_topology = "migrate"` under `[server]` in its
`laminardb.configOverride` does both in one restart. Under exactly-once delivery that start is refused,
because a stopped pipeline cannot migrate there. Only a new checkpoint location helps then, which
starts all state empty and every source from its configured start position. See
[adding and dropping a function](../../../python/laminardb_process/README.md#adding-and-dropping-a-function),
[changing a handler](../../../python/laminardb_process/README.md#changing-a-handler) for what may
change, and [running the worker](../../../python/laminardb_process/README.md#running-the-worker) for
its behaviour and metrics.

## Logs

The server writes plain-text logs to standard output with ANSI colour codes. Add `NO_COLOR=1`
through `extraEnv` if your log collector does not strip them. `laminardb.logLevel` sets the level
for the LaminarDB crates. A `RUST_LOG` variable replaces it completely and silences every target
it does not name, so list each crate:

```yaml
extraEnv:
  - name: RUST_LOG
    value: "laminardb=debug,laminar_server=debug,laminar_db=debug,laminar_core=info,laminar_sql=info,laminar_connectors=info"
```

## Monitoring and alerts

The chart can create Prometheus Operator objects:

```yaml
serviceMonitor:
  enabled: true
  interval: 15s

prometheusRule:
  enabled: true
  rules:
    - alert: LaminarDBDown
      expr: up{job="laminardb"} == 0
      for: 2m
      labels:
        severity: critical
      annotations:
        summary: "LaminarDB instance is down on {{ $labels.pod }}"
```

The chart ships no alert rules of its own. In cluster mode the ServiceMonitor matches both the
main Service and the headless Service, so each pod is scraped twice. Drop one copy:

```yaml
serviceMonitor:
  relabelings:
    - sourceLabels: [__meta_kubernetes_service_name]
      regex: ".*-headless"
      action: drop
```

`grafanaDashboard.enabled` installs a ConfigMap with the cluster dashboard for the Grafana
sidecar. That copy has no failure-domain placement row; import
[`grafana/laminardb-cluster.json`](../../../grafana/laminardb-cluster.json) for it. Import the
[overview dashboard](../../../grafana/laminardb.json) as well for Kafka reader lag and freshness
panels. See the [monitoring notes](../../../grafana/README.md) for metric semantics and opt-in
checkpoint progress alerts using the existing `prometheusRule.rules` setting.

## Security

- The HTTP API has no built-in TLS. Terminate TLS at your ingress or a trusted proxy. pgwire and
  cluster TLS settings do not protect HTTP.
- `/health`, `/ready` and `/metrics` need no token. Keep them off public networks.
- Requests to `/api/v1/*` need `Authorization: Bearer <token>`.
- Pods run as uid 1000 with a read-only root file system, no privilege escalation, all
  capabilities dropped and the `RuntimeDefault` seccomp profile.

## Configuration reference

Every value is in [`values.yaml`](values.yaml). The main ones:

| Value | Default | Description |
|---|---|---|
| `replicaCount` | `1` | Number of pods. In cluster mode it also generates the seed list. |
| `image.repository` | `laminardb/laminardb-server` | Image on Docker Hub. |
| `image.tag` | chart `appVersion` | Image tag. Set it when you install from a clone. |
| `image.pullPolicy` | `IfNotPresent` | |
| `podManagementPolicy` | `Parallel` | StatefulSet launch ordering: `Parallel` or `OrderedReady`. Cannot change after creation. |
| `clusterDomain` | `cluster.local` | DNS suffix used for generated discovery addresses. |
| `laminardb.mode` | `single` | `single` or `cluster`. |
| `laminardb.delivery` | `best_effort` | `best_effort`, `at_least_once` or `exactly_once`. |
| `laminardb.logLevel` | `info` | `trace`, `debug`, `info`, `warn` or `error`. |
| `laminardb.httpBind` | `0.0.0.0:8080` | HTTP bind address. Keep port 8080. |
| `laminardb.keyGroups` | `256` | Stable hash partitions; one node owns all of them in single mode. |
| `laminardb.checkpoint.interval` | `30s` | Time between checkpoints. |
| `laminardb.checkpoint.timeout` | `120s` | Deadline for one checkpoint attempt. |
| `laminardb.checkpoint.url` | `""` | Empty means `file:///var/lib/laminardb/checkpoints`. Clusters need `s3://` (or `s3a://`, including S3-compatible stores such as R2 and MinIO), `gs://` or `az://` (or `abfs://`, `abfss://`). |
| `laminardb.consoleToken.existingSecret` | `""` | Secret that holds the console token. Required for the default bind. |
| `laminardb.consoleToken.secretKey` | `token` | Key inside that Secret. |
| `laminardb.consoleCorsAllowedOrigins` | `[]` | CORS allow-list of console origins. Empty allows any origin. |
| `laminardb.configWatch` | `false` | Watch the configuration file. When false the pod gets `LAMINAR_DISABLE_FILE_WATCH=1`; ConfigMap changes roll the pods instead. |
| `laminardb.configOverride` | `""` | A complete TOML file that replaces everything the chart would generate. |
| `laminardb.pgwire.enabled` | `false` | Open the PostgreSQL wire protocol listener. Needs `users` and `tls.existingSecret`. |
| `laminardb.pgwire.bind` | `0.0.0.0:5432` | pgwire bind address. Keep port 5432. |
| `laminardb.pgwire.allowRemote` | `true` | Allow the non-loopback bind. |
| `laminardb.pgwire.users` | `{}` | User name to the name of an environment variable that holds the password. |
| `laminardb.pgwire.maxConnections` | `256` | Concurrent session limit. |
| `laminardb.pgwire.maxAuthFailuresPerMin` | `10` | Failed logins per client IP per minute; `0` disables the limit. |
| `laminardb.pgwire.tls.existingSecret` | `""` | Secret with `tls.crt`, `tls.key` and, for mTLS, `ca.crt`. |
| `laminardb.pgwire.tls.mtls` | `false` | Require client certificates signed by `ca.crt`. |
| `laminardb.pgwire.tls.minVersion` | `"1.2"` | `"1.2"` or `"1.3"`. |
| `laminardb.cluster.nodeId` | `""` | Empty uses the pod name. Leave it empty. |
| `laminardb.cluster.drainTimeoutSeconds` | `150` | SIGTERM handoff allowance; at least `checkpoint.timeout`. |
| `laminardb.cluster.discovery.strategy` | `gossip` | `gossip` (UDP) or `static` (TCP). |
| `laminardb.cluster.discovery.gossipPort` | `7946` | Discovery port. |
| `laminardb.cluster.discovery.seeds` | `[]` | Empty generates one seed per replica from the headless Service. |
| `laminardb.cluster.discovery.advertiseHost` | `""` | Empty uses the pod's headless-Service DNS name. Leave it empty. |
| `sources`, `lookups`, `pipelines`, `sinks` | `[]` | Rendered into `[[source]]`, `[[lookup]]`, `[[pipeline]]` and `[[sink]]` sections. A lookup `strategy` is `replicated` or `on-demand`. The chart does not render `[[lookup.schema]]`, which the server requires, so a lookup given in `lookups` cannot start: define lookups in `laminardb.configOverride` or with `CREATE LOOKUP TABLE` through the SQL API. A pipeline has only `name` and `sql`; `parallelism` is ignored. |
| `processFunctions` | `[]` | Python process functions, each with `output`, `source`, `manifest` and `image`, and optionally `sourceSql`, `handlerFile` (`handler.py`), `maxInFlight` (2), `timeout` (`15s`), `resources`, `env` and `envFrom` (see [Python process functions](#python-process-functions)). |
| `service.type` | `ClusterIP` | |
| `service.httpPort` | `8080` | Service port for HTTP. |
| `service.pgPort` | `5432` | Service port for pgwire. |
| `service.gossipPort` | `7946` | Headless Service port for discovery (declared as TCP). |
| `headlessService.enabled` | `false` | Create the headless Service in single mode too. Always created in cluster mode. |
| `ingress.enabled` | `false` | Ingress to the HTTP port. |
| `resources` | `{}` | No requests or limits by default. Set them from measured peaks. |
| `guaranteedQoS` | `false` | Copy `resources.limits` into requests. |
| `persistence.checkpoints.enabled` | `false` | One checkpoint volume per pod (switches to a StatefulSet). |
| `persistence.checkpoints.size` | `50Gi` | Volume size. |
| `persistence.checkpoints.storageClass` | `""` | Empty uses the default class. |
| `terminationGracePeriodSeconds` | `240` | In cluster mode at least `drainTimeoutSeconds + 60`. |
| `podDisruptionBudget.enabled` | `false` | With one replica, `minAvailable: 1` blocks node drains. |
| `autoscaling.enabled` | `false` | Optional CPU-only HPA (see [Scaling a cluster](#scaling-a-cluster)). |
| `autoscaling.scaleDown.enabled` | `false` | Allow HPA scale-down in cluster mode. |
| `serviceMonitor.enabled` | `false` | Prometheus Operator ServiceMonitor for `/metrics`. |
| `prometheusRule.enabled` | `false` | PrometheusRule with your `rules`. |
| `grafanaDashboard.enabled` | `false` | ConfigMap with the cluster dashboard. |
| `networkPolicy.enabled` | `false` | NetworkPolicy built from `networkPolicy.ingress` and `.egress`. |
| `serviceAccount.create` | `true` | The server does not call the Kubernetes API. |
| `nodeSelector`, `tolerations`, `affinity`, `topologySpreadConstraints` | empty | Scheduling. |
| `extraEnv`, `extraEnvFrom` | `[]` | Extra environment variables. |
| `extraVolumes`, `extraVolumeMounts` | `[]` | Extra volumes. |

Some server settings have no chart value: object-store settings in `[checkpoint.storage]`, memory
and queue limits, idle and stall timeouts, cluster TLS, failure domains, `[supervision]`, AI
providers and raw `sql`. Set them through `laminardb.configOverride`.

The chart stops at render time when:

- cluster mode uses `best_effort` delivery;
- cluster mode has `terminationGracePeriodSeconds` below `drainTimeoutSeconds + 60`;
- cluster mode combines autoscaling with static discovery;
- `at_least_once` or `exactly_once` uses a `file://` checkpoint URL without the checkpoint volume;
- `processFunctions` is set on Kubernetes older than 1.29.

The `ci/` values files are render tests for the chart's CI, not deployment examples.
