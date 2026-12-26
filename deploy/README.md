# Deploying LaminarDB

You can run the LaminarDB server three ways: as a Docker image, as a release binary, or on
Kubernetes with the Helm chart. All three run the same `laminardb` binary and read the same TOML
configuration file.

This guide covers installing and operating the server. The full configuration reference is at
[laminardb.io/docs/#install](https://laminardb.io/docs/#install), and the production checklist
(memory, checkpoints, security, monitoring) is at
[laminardb.io/docs/#production](https://laminardb.io/docs/#production).

## Before you start

Two settings decide whether the server starts and whether its state survives a restart.

**Console token.** The HTTP API needs a bearer token whenever it listens on anything other than
loopback, which includes every container. The token must be at least 8 characters. Configuration
files refer to it as `console_token = "${LAMINAR_CONSOLE_TOKEN}"`, and the server fills that in
from the environment when it loads the file. If the variable is not set, the server exits at
startup. Generate one:

```bash
export LAMINAR_CONSOLE_TOKEN="$(openssl rand -hex 32)"
```

Send it as `Authorization: Bearer $LAMINAR_CONSOLE_TOKEN` on every `/api/v1/*` request.
`/health`, `/ready` and `/metrics` never need it.

**Delivery guarantee and checkpoint store.** The `[server].delivery` setting and the
`[checkpoint].url` must fit together:

| Deployment | `delivery` | Checkpoint URL |
|---|---|---|
| Single node | `at_least_once` (server default) or `exactly_once` | `file://` on a persistent disk. Object stores are refused. |
| Single node | `best_effort` | Anything; nothing is replayed after a failure. |
| Cluster | `at_least_once` or `exactly_once` | `s3://`, `gs://` or `az://`, shared by every node. `file://` is refused. |

## Run with Docker

```bash
export LAMINAR_CONSOLE_TOKEN="$(openssl rand -hex 32)"
docker run -d --name laminardb \
  -p 127.0.0.1:8080:8080 \
  -e LAMINAR_CONSOLE_TOKEN \
  -v laminardb-data:/var/lib/laminardb \
  laminardb/laminardb-server:latest

curl http://localhost:8080/health
```

The image starts with a built-in configuration that has no pipelines. It binds `0.0.0.0:8080`,
reads the console token from `LAMINAR_CONSOLE_TOKEN`, and writes checkpoints to
`/var/lib/laminardb/checkpoints` every 30 seconds. Mount a volume at `/var/lib/laminardb` so that
checkpoints survive the container.

### Use your own configuration

Mount your file over the built-in one:

```bash
docker run -d --name laminardb \
  -p 127.0.0.1:8080:8080 \
  -e LAMINAR_CONSOLE_TOKEN \
  -v "$PWD/laminardb.toml:/etc/laminardb/laminardb.toml:ro" \
  -v laminardb-data:/var/lib/laminardb \
  laminardb/laminardb-server:latest
```

Inside a container your file must bind a non-loopback address, such as `bind = "0.0.0.0:8080"`,
and therefore needs `console_token`. A file that binds `127.0.0.1` starts, but nothing outside the
container can reach it. Point `[checkpoint].url` at `file:///var/lib/laminardb/checkpoints` so
that checkpoints land on the mounted volume.

The image turns off the configuration file watcher (`LAMINAR_DISABLE_FILE_WATCH=1`). After you edit
a mounted file, call `POST /api/v1/reload` with the console token. The same variable also turns off
automatic reloading of pgwire TLS certificates, so restart the container after you rotate them.

### Image tags

Images are built for `linux/amd64` and `linux/arm64` on every release tag and on every push to
`main`.

| Tag | Contents |
|---|---|
| `latest` | The newest release |
| `X.Y.Z` | One release, without the leading `v` |
| `X.Y` | The newest patch release of a minor version |
| `main` | The latest build of the `main` branch, not a release |
| `sha-<commit>` | One commit (seven characters) |

Pull from Docker Hub (`laminardb/laminardb-server`). The workflow also pushes to the GitHub
Container Registry, but anonymous pulls from there are currently refused.

### What the image contains

- The connectors in the default build: Kafka, PostgreSQL CDC and sink, MongoDB, NATS, Delta
  Lake, Iceberg (REST catalogue), files, WebSocket, OpenTelemetry, Parquet lookups, and cluster
  mode with S3, GCS and Azure checkpoint storage.
- Not included: RabbitMQ, IBM MQ, FIX, FpML, Kafka zstd compression, Iceberg storage on GCS or
  Azure, and the Glue, Hive, S3 Tables and SQL Iceberg catalogues. Use the
  `x86_64-unknown-linux-gnu` release binary, which has all of them, or build from source.
- No Python interpreter. Python process functions (`[[process_function]]`) need an image of your
  own that adds one.
- The server runs as user `laminardb` (uid 1000, gid 1000) under `tini`.
- A Docker health check calls `http://localhost:8080/health` every 10 seconds. If you move the
  HTTP port, the health check fails.

The image declares ports 8080, 5432, 7946 and 7947. Only 8080 is open by default. 5432 is the
usual pgwire port when you enable it. 7946 is the default cluster discovery port, but gossip
discovery uses UDP and the image declares TCP. Nothing listens on 7947. Cluster nodes also open
shuffle and control ports chosen by the operating system, so Docker port publishing cannot cover
a multi-host cluster. Run clusters on Kubernetes or on hosts that reach each other directly.

### Docker Compose

The root `docker-compose.yml` builds the server from source and starts it with Redpanda (a
Kafka-compatible broker). `docker compose --profile monitoring up -d` also starts Prometheus and
Grafana.

As shipped, the LaminarDB service is not usable from outside its container:

- It mounts `examples/laminardb.toml`, which binds `127.0.0.1:8080`. The published port and the
  Prometheus target cannot reach the server.
- That file checkpoints to `/tmp`, so the `laminardb-state` volume stays empty.
- Its pipeline joins a PostgreSQL lookup table, and the compose file starts no PostgreSQL.
- `RUST_LOG=laminardb=info` hides the engine's own log lines (see [Logs](#logs)).
- Grafana starts with no data source and no dashboards.

To make it work, copy the example to `laminardb.local.toml` and change it:

```toml
[server]
mode = "single"
bind = "0.0.0.0:8080"
console_token = "${LAMINAR_CONSOLE_TOKEN}"
delivery = "at_least_once"

[checkpoint]
url = "file:///var/lib/laminardb/checkpoints"
interval = "10s"
```

Then either start a PostgreSQL server with an `instruments` table and set `POSTGRES_URL`, or
replace the example `[[lookup]]` and `[[pipeline]]` sections with your own. The lookup connects
with verified TLS and refuses a password, so `POSTGRES_URL` names a role that needs none, with
`?user=` rather than `user@host`; the comments in `examples/laminardb.toml` show how to turn TLS
off for a local database. Add a
`docker-compose.override.yml` next to `docker-compose.yml`:

```yaml
services:
  laminardb:
    volumes:
      - ./laminardb.local.toml:/etc/laminardb/laminardb.toml:ro
    environment:
      - LAMINAR_CONSOLE_TOKEN
      - POSTGRES_URL
      - RUST_LOG=laminardb=info,laminar_server=info,laminar_db=info,laminar_core=info,laminar_sql=info,laminar_connectors=info
```

Start it with `LAMINAR_CONSOLE_TOKEN` exported in your shell. In Grafana
(`http://localhost:3000`, user `admin`, password `admin`), add a Prometheus data source at
`http://prometheus:9090` and import the dashboards from [`grafana/`](../grafana/README.md).

## Run a release binary

Each release has one archive per target and a `SHA256SUMS` file.

| Platform | Target | Optional connectors included |
|---|---|---|
| Linux x86_64, glibc 2.43 or newer (Ubuntu 26.04, Fedora 44) | `x86_64-unknown-linux-gnu` | RabbitMQ, IBM MQ, FIX, FpML, Kafka zstd, Iceberg on GCS and Azure, Glue, Hive, S3 Tables and SQL Iceberg catalogues |
| Linux ARM64, glibc 2.39 or newer (Ubuntu 24.04) | `aarch64-unknown-linux-gnu` | FIX, FpML |
| Linux x86_64, any distribution (musl, static) | `x86_64-unknown-linux-musl` | none |
| macOS Apple silicon | `aarch64-apple-darwin` | FIX, FpML |
| macOS Intel | `x86_64-apple-darwin` | FIX, FpML |
| Windows x86_64 | `x86_64-pc-windows-msvc` | FIX, FpML |

Every archive also has the default connectors listed under [What the image contains](#what-the-image-contains).
The IBM MQ connector loads the IBM MQ client library at run time, so install that library too.

Archive names carry the release tag (`laminardb-server-<target>-<tag>.tar.gz`, `.zip` on Windows).
The [install commands in the README](../README.md#install) look the tag up, download the archive
and `SHA256SUMS`, check the checksum and extract the binary; set `TARGET` to the row above that
matches the host.

With the GitHub CLI, `gh release download --repo laminardb/laminardb --pattern "laminardb-server-$TARGET-*" --pattern SHA256SUMS`
fetches the same files from the latest release.

The archive has no top-level folder, which is why the install commands extract it into one. It holds the
`laminardb` binary (`laminardb.exe` on Windows), `README.md`, `LICENSE`, third-party licence
notices under `licenses/`, and `examples/laminardb.toml`.

### First run

`examples/laminardb.toml` is a reference for a Kafka pipeline. It needs a Kafka broker at
`localhost:9092` (or `KAFKA_BROKERS`) with a `trades` topic, and a PostgreSQL database with an
`instruments` table (or `POSTGRES_URL`). Start those first, or the example pipeline cannot run.

To try the server with nothing else running, save this as `laminardb.toml`. It uses the built-in
generator source and listens on loopback, so it needs no console token:

```toml
sql = '''
CREATE SOURCE ticks FROM GENERATOR ('rows.per.second' = '10');

CREATE MATERIALIZED VIEW tick_totals AS
    SELECT COUNT(*) AS rows_seen, MAX(seq) AS last_seq
    FROM ticks;
'''

[server]
mode = "single"
bind = "127.0.0.1:8080"

[checkpoint]
url = "file://${HOME}/laminardb/checkpoints"
interval = "10s"
```

The server fills in `${HOME}` when it loads the file. On Windows, set `HOME` first or write the
full path of a folder instead.

```bash
./laminardb/laminardb --config laminardb.toml

curl -s http://127.0.0.1:8080/api/v1/sql \
  -H 'Content-Type: application/json' \
  -d '{"sql": "SELECT * FROM tick_totals"}'
```

Without `--config` the server looks for `laminardb.toml` in the working directory. Run
`laminardb --help` for the other options (`--log-level`, `--admin-bind`, `--pgwire-bind`). None of
them can be set from an environment variable.

## Run on Kubernetes with Helm

Create the console token Secret in the target namespace, then install the chart from the
LaminarDB Helm repository:

```bash
export LAMINAR_CONSOLE_TOKEN="$(openssl rand -hex 32)"
kubectl create secret generic laminardb-console \
  --from-literal=token="$LAMINAR_CONSOLE_TOKEN"

helm repo add laminardb https://laminardb.io/charts
helm repo update
helm install laminardb laminardb/laminardb \
  --set laminardb.consoleToken.existingSecret=laminardb-console
```

The chart deploys the image of the release it was packaged with. Its defaults are for trying
LaminarDB out, not for keeping data: `laminardb.delivery` is `best_effort` and checkpoints go to an
`emptyDir`, so nothing survives a pod replacement.

- For a durable single node, set `persistence.checkpoints.enabled=true` and
  `laminardb.delivery=at_least_once`.
- For a cluster, set `laminardb.mode=cluster`, an `s3://`, `gs://` or `az://` checkpoint URL, and
  object-store credentials through `extraEnv`. Pods must reach each other on UDP for gossip and on
  any TCP port for shuffle.

The [chart README](helm/laminardb/README.md) covers every value, cluster setup, scaling,
upgrades and network policies.

### Install from a clone or for an air-gapped cluster

The repository copy of `Chart.yaml` carries an old `appVersion`, and the chart uses it as the
default image tag. When you install from a clone, set the tag of the release you want (without the
leading `v`):

```bash
helm install laminardb deploy/helm/laminardb \
  --set laminardb.consoleToken.existingSecret=laminardb-console \
  --set image.tag=X.Y.Z
```

For an air-gapped cluster, run `helm pull laminardb/laminardb` on a connected machine. The
packaged chart already names the matching image. Copy the chart file and the
`laminardb/laminardb-server` image to your environment, and set `image.repository` if you mirror
the image. Images for [Python process functions](helm/laminardb/README.md#python-process-functions)
start from `laminardb/laminardb-process-worker`. The chart repository is a plain HTTP Helm
repository, not an OCI registry. A new release can reach it later than the image;
`helm search repo laminardb --versions` lists what it has.

### Connect after install

The Service takes the release name when that name contains `laminardb`, and
`<release>-laminardb` otherwise. For the release `laminardb` above:

```bash
kubectl port-forward svc/laminardb 8080:8080

curl http://localhost:8080/health
curl -X POST http://localhost:8080/api/v1/sql \
  -H "Authorization: Bearer $LAMINAR_CONSOLE_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"sql": "SHOW SOURCES"}'
```

Read the token back with
`kubectl get secret laminardb-console -o jsonpath='{.data.token}' | base64 -d` if your shell no
longer has it.

## Operate the server

### Health and readiness

| Endpoint | Returns 200 when | Use it for |
|---|---|---|
| `GET /health` | The process is up and the pipeline is not `Stopped`. A `Faulted`, `Starting` or `ShuttingDown` pipeline still returns 200. | Liveness only |
| `GET /ready` | The pipeline is `Running` (or a planned cluster topology change is in progress) and, in a cluster, the node is not recovering | Load balancers, readiness, alerts |

A faulted pipeline therefore keeps passing liveness checks. Alert on `/ready` or on
`GET /api/v1/pipeline/status`, not on `/health` alone.

### Logs

The server writes plain-text logs to standard output. There is no JSON format. Lines carry ANSI
colour codes unless `NO_COLOR` is set to a non-empty value, so set `NO_COLOR=1` when your log
collector does not strip them.

`--log-level` (default `info`) applies to the LaminarDB crates only. `RUST_LOG` replaces it
completely, and targets it does not name are silenced. `RUST_LOG=laminardb=debug` therefore shows
the server's startup messages and hides the engine. Name every crate you want:

```bash
RUST_LOG=laminardb=debug,laminar_server=debug,laminar_db=debug,laminar_core=info,laminar_sql=info,laminar_connectors=info
```

### Metrics and dashboards

`GET /metrics` serves Prometheus text format without authentication.
[`deploy/prometheus.yml`](prometheus.yml) is a minimal scrape configuration (job `laminardb`,
every 15 seconds). The [Grafana notes](../grafana/README.md) describe the two dashboards and the
metrics behind them.

### Configuration changes

Outside containers the server watches its configuration file and reloads it when it changes. The
Docker image and the Helm chart turn the watcher off: call `POST /api/v1/reload`, or in Kubernetes
let the changed ConfigMap roll the pods.

- On a single node with a committed checkpoint, a reload applies the whole new topology, including
  the top-level `sql` field, as one topology migration that keeps committed state. The response
  reports whether it applied.
- Otherwise a reload applies source, sink, lookup and pipeline changes one at a time, and a change
  to the top-level `sql` field waits for a restart.
- Changes to `[server]`, `[checkpoint]`, `[discovery]`, `[supervision]`, `[ai]`, `[models]` and
  `[[process_function]]` always need a restart. The reload response lists them as warnings.

### Network ports

| Purpose | Default | Protocol | Notes |
|---|---|---|---|
| HTTP API, WebSocket, probes, metrics | `127.0.0.1:8080` (`0.0.0.0:8080` in the image and chart) | TCP | `[server].bind` |
| PostgreSQL wire protocol | off | TCP | `[server].pgwire_bind`; a non-loopback bind needs users, TLS and `pgwire_allow_remote = true` |
| Cluster discovery | 7946 | UDP for `gossip`, TCP for `static` | `[discovery].gossip_port` |
| Cluster shuffle and control | chosen by the operating system | TCP | Advertised to peers through discovery; allow any TCP port between nodes |

### Security

- The HTTP API has no built-in TLS. Put it behind a proxy or ingress that terminates TLS, and keep
  `/health`, `/ready` and `/metrics` off public networks.
- pgwire supports MD5 passwords, TLS and client certificates. It refuses a non-loopback bind
  without users and TLS.
- Traffic between cluster nodes is plaintext unless you set all four `[discovery].cluster_tls_*`
  keys. Run clusters on a trusted network.
- Release archives are not signed. Check them against `SHA256SUMS`. Docker images carry an SBOM
  and a build provenance attestation:
  `docker buildx imagetools inspect laminardb/laminardb-server:latest --format '{{ json .SBOM }}'`.

## For maintainers

The main GitHub Actions workflows that test, build and publish the artefacts above:

| Workflow | File | Triggers | Purpose |
|---|---|---|---|
| CI | `ci.yml` | push, pull request | Format, clippy, tests, MSRV, feature matrix |
| Release | `release.yml` | `v*` tags | CI and fault soak, six release archives, `SHA256SUMS`, GitHub release, crates.io publication, `laminardb-process` on PyPI, `compatibility.json` pull request |
| Docker | `docker.yml` | push to `main`, `v*` tags, pull request, manual | Multi-arch images of the server (SBOM, Trivy scan) and the Python process worker to Docker Hub and GHCR |
| Helm lint | `helm-lint.yml` | push or pull request touching `deploy/helm/**` | Lint and render the chart with each `ci/*.yaml` file |
| Documentation | `docs.yml` | push to `main` (docs, code, site, examples, chart), release published, Docker workflow finished for a tag, manual | Site, API documentation and the Helm repository at `/charts` on GitHub Pages |
| Benchmarks | `bench.yml` | push to `main` | Track performance |
| Coverage | `coverage.yml` | push, pull request | Coverage reported to Codecov |
| Dependencies | `deps.yml` | weekly (Sunday) | Outdated dependency check and update pull request |

Notes on publication:

- The Docker workflow does not wait for the release workflow's CI and soak gates, so a tag's image
  can appear before its GitHub release.
- The Helm chart for a release is packaged only by a `docs.yml` run that sees both the release as
  "latest" and its image on Docker Hub. A release created with `GITHUB_TOKEN` does not trigger
  `docs.yml`, so the chart waits for the next qualifying run.
- `laminar-server` is `publish = false`; its crates.io step always fails and is ignored. The
  library crates are published.
- The `compatibility.json` update job pushes a branch and opens a pull request. It needs a
  `GH_PAT` that may push to the repository.

Required secrets:

| Secret | Used by | How to obtain |
|---|---|---|
| `DOCKERHUB_USERNAME` | `docker.yml` | Docker Hub account name |
| `DOCKERHUB_TOKEN` | `docker.yml` | Docker Hub, Settings, Security, New Access Token |
| `CARGO_REGISTRY_TOKEN` | `release.yml` | crates.io, Settings, API Tokens |
| `GH_PAT` | `release.yml` (`compatibility.json` pull request) | Personal access token with `contents` and `pull-requests` write |
| `CODECOV_TOKEN` | `coverage.yml` | codecov.io project settings |
| `GITHUB_TOKEN` | all workflows | Provided by GitHub Actions |
