# LaminarDB Helm Chart

A Helm chart for deploying [LaminarDB](https://laminardb.io) (Embedded Streaming SQL Database) on Kubernetes.

## 🚀 Quick Start (Standalone / Standalone-Durable)

By default, the chart runs in `single` (standalone) mode and binds HTTP on all interfaces.
Non-loopback binds require a console token. Create a secret in the installation namespace:

```bash
export LAMINAR_CONSOLE_TOKEN="$(openssl rand -hex 32)"
kubectl create secret generic laminardb-console --from-literal=token="$LAMINAR_CONSOLE_TOKEN"
```

```bash
helm repo add laminardb https://laminardb.io/charts
helm repo update
helm install my-laminardb laminardb/laminardb \
  --set laminardb.consoleToken.existingSecret=laminardb-console
```

For air-gapped / on-prem clusters, install from a local clone or a packaged tarball:
```bash
helm install my-laminardb deploy/helm/laminardb \
  --set laminardb.consoleToken.existingSecret=laminardb-console
# A packaged chart uses the same --set option.
```

---

## 🌐 Durable Clustered Setup (`cluster` mode)

LaminarDB supports distributed streaming execution across multiple nodes.

Cluster mode is still pre-production while the open security and operability work is completed. To run a durable 3-node cluster configuration for evaluation:

1. **Set `laminardb.mode` to `"cluster"`**
2. **Increase `replicaCount` to `3` (or more)**
3. **Configure a cluster-shared checkpoint URL**
4. **Supply the console-token secret created above**

Here is an example cluster values file (`cluster-values.yaml`):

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
    # Object store so checkpoints are recoverable across nodes (credentials via extraEnv).
    url: "az://laminardb-checkpoints/cluster"
    
  cluster:
    discovery:
      strategy: gossip
      gossipPort: 7946
      # seeds are generated from replicaCount (per-pod headless DNS names);
      # set `seeds` explicitly only for non-standard topologies

persistence:
  # The cluster uses the object store above, so it needs no checkpoint PVC.
  checkpoints:
    enabled: false

# Object-store credentials (example: Azure).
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

Apply this via:
```bash
helm install my-laminardb deploy/helm/laminardb -f cluster-values.yaml
```

---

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
above for production.

## Upgrading a cluster

From 0.46.0 on, `helm upgrade` with a new `image.tag` replaces the pods of a cluster one at a time.
State, source positions and exactly-once sinks continue from the last committed checkpoint.

Nodes of different versions work together while they speak the same cluster protocol. The upgrade to
0.46.0, and to any later release whose changelog says that the protocol changed, needs a full stop
instead: in a rolling update the first replaced pod could not join the old ones, would fail its
startup probe and block the rollout, while the old pods keep running.

1. Stop every pod: run `helm upgrade` with the values you run now and `--set replicaCount=0`.
2. Wait until all pods are gone. They exit with an error, because no node is left to take their
   vnodes. That is expected. Releases before 0.46.0 wait out `drainTimeoutSeconds` (150 s by
   default) first.
3. Run `helm upgrade` with `image.tag` set to the new version and your usual `replicaCount`.

With `autoscaling.enabled` the chart does not set the replica count. Use
`kubectl scale statefulset my-laminardb --replicas=0` for step 1, and scale back to at least
`replicaCount` after step 3.

The same steps finish an upgrade that is already stuck halfway.

## 🔑 Custom Secrets, Credentials, & Kafka Configuration

If you connect to external sources (like Kafka, Postgres CDC, or Azure Event Hubs), you can inject credential configurations via standard environment variables or files:

### 1. Environment Variable injection

```yaml
extraEnv:
  - name: KAFKA_BOOTSTRAP_SERVERS
    value: "kafka.default.svc.cluster.local:9092"
```

### 2. Loading from existing ConfigMaps / Secrets (`extraEnvFrom`)

For secret tokens, database credentials, or Azure SAS tokens, reference Kubernetes secrets directly:

```yaml
extraEnvFrom:
  - secretRef:
      name: laminardb-credentials
  - configMapRef:
      name: laminardb-global-config
```

---

## 📊 Monitoring & Alerts

The chart integrates natively with the Prometheus Operator:

```yaml
serviceMonitor:
  enabled: true
  interval: 15s

prometheusRule:
  enabled: true
  rules:
    - alert: LaminarDBClusterDown
      expr: up{job="laminardb"} == 0
      for: 2m
      labels:
        severity: critical
      annotations:
        summary: "LaminarDB instance is down on {{ $labels.pod }}"
```

`grafanaDashboard.enabled` installs the separate cluster dashboard. Import the
[overview dashboard](../../../grafana/laminardb.json) as well for Kafka reader lag and freshness
panels. See the [monitoring notes](../../../grafana/README.md) for metric semantics and opt-in
checkpoint progress alerts using the existing `prometheusRule.rules` setting.

---

## ⚙️ Configuration Reference

| Option | Description | Default |
|--------|-------------|---------|
| `replicaCount` | Number of pods to run | `1` |
| `podManagementPolicy` | StatefulSet pod launch ordering: `Parallel` or `OrderedReady` (immutable after creation) | `Parallel` |
| `laminardb.mode` | Server mode: `single` or `cluster` | `single` |
| `laminardb.logLevel` | Log level: `trace`, `debug`, `info`, `warn`, `error` | `info` |
| `laminardb.httpBind` | HTTP API bind address | `0.0.0.0:8080` |
| `laminardb.keyGroups` | Stable hash partitions; one node owns all in single mode and clusters distribute them | `256` |
| `laminardb.consoleToken.existingSecret` | Secret holding the console API bearer token (key from `secretKey`, default `token`); required for non-loopback HTTP binds | `""` |
| `laminardb.consoleCorsAllowedOrigins` | CORS allow-list of console origins; empty = permissive legacy policy | `[]` |
| `laminardb.delivery` | Pipeline-wide delivery: `best_effort`, `at_least_once`, or capability-gated `exactly_once` | `best_effort` |
| `laminardb.checkpoint.interval` | Checkpoint frequency | `30s` |
| `laminardb.checkpoint.url` | Provider-neutral checkpoint URL: `s3://` (including R2/MinIO), `gs://`, `az://`, `abfs(s)://`, or local `file://`. Empty = local default. | `""` |
| `laminardb.configWatch` | Hot-reload config on file change. Off in K8s (config changes roll pods via the checksum annotation); sets `LAMINAR_DISABLE_FILE_WATCH=1`. | `false` |
| `laminardb.cluster.discovery.strategy` | Discovery method (`gossip`, `static`) | `gossip` |
| `laminardb.cluster.drainTimeoutSeconds` | SIGTERM handoff allowance rendered as `server.drain_timeout`; at least `checkpoint.timeout` | `150` |
| `terminationGracePeriodSeconds` | Pod grace period; a cluster render fails below `drainTimeoutSeconds + 60` | `240` |
| `autoscaling.enabled` | Optional coarse CPU HPA (see [Scaling](#scaling-a-cluster)) | `false` |
| `autoscaling.scaleDown.enabled` | Allow HPA replica reduction in cluster mode | `false` |
| `persistence.checkpoints.enabled` | Provision a dedicated checkpoints PVC. Off by default — prefer an object store via `laminardb.checkpoint.url`. | `false` |
| `guaranteedQoS` | Pin requests == limits for guaranteed CPU/Mem | `false` |
| `extraEnvFrom` | Inject variables from ConfigMaps / Secrets | `[]` |
| `extraVolumes` | Additional volumes to mount into pods | `[]` |

For `at_least_once` or `exactly_once`, a local `file://` checkpoint URL requires
`persistence.checkpoints.enabled=true`; the chart rejects an ephemeral combination at render time.

An empty console-token secret with the default bind fails server startup. The token is resolved
from `LAMINAR_CONSOLE_TOKEN` in the pod and never written to the ConfigMap. With `configOverride`,
include `server.console_token` in the custom TOML and supply its secret through the pod environment.
Use `Authorization: Bearer <token>` for control-plane requests. Terminate HTTP TLS at a trusted
proxy and restrict network access to public health/metrics routes; cluster and pgwire TLS settings
do not protect HTTP.
