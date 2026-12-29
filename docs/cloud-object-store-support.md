# Cloud object-store support

**Status:** current implementation boundary, 2026-12-18

Cloud storage is a backend capability, not a file or table format. This page records support for
each storage consumer separately. It also separates code/configuration support from evidence: a
build, unit test, or emulator run is not native-provider certification.

## Status terms

- **Compiled**: the provider-specific minimal Cargo feature is built in CI.
- **URI/config supported**: startup validates and adapts the provider location and configuration.
- **Emulator smoke-tested**: an emulator or compatible endpoint exercises I/O; this is never native
  evidence.
- **Native integration-tested**: all required native integration tests ran against the exact commit
  and produced an eligible JSON artefact.
- **Native fault-soak certified**: the native fault tests passed without skips against the exact
  commit and produced eligible evidence.
- **Exact-delivery admitted**: production admission permits the composition. Admission is an
  independent fail-closed policy, not a consequence of compilation or a single integration test.
- **Experimental**: usable behind an explicit feature, but either its upstream implementation or
  LaminarDB evidence is not yet sufficient for general-availability claims.
- **Unsupported**: rejected at configuration/startup before backend I/O.

No CI workflow runs the native AWS, Azure or GCS tests. They run by hand against a real provider
(see [Native evidence](#native-evidence)), and a provider without a current evidence artefact is not
certified.

**Azure checkpoint certification status (2026-09-17):** Azure Blob/ADLS checkpoint storage is
certified by local native runs against Azure Blob, not by CI. Seventeen instrumented native CI
runs (PRs #521–#537) proved the checkpoint/recovery machinery correct end to end on native
Azure — including complete kill-recovery rounds with Release publication and consumption — but
the soak's recovery liveness window cannot be met reliably on 4-CPU hosted runners: a latency
limit of that runner class, not a correctness gap, so the native CI workflow was removed. Local
certification: run the three-node checkpoint soak
with `--features cluster,kafka,azure` against a native Azure container
(`LAMINAR_NATIVE_CLOUD=1`, `AZURE_USE_AZURE_CLI=true`) and archive the three evidence JSONs
bound to the tested SHA.

## Capability matrix

“Native tests” means native test suites exist for the consumer but have not established
certification for the current commit. “ALO” means at-least-once only in cluster mode.

| Consumer | AWS S3 | Azure Blob / ADLS Gen2 | Google Cloud Storage | Local filesystem | S3-compatible endpoint |
|---|---|---|---|---|---|
| Checkpoint/recovery | URI/config; native capability + fault tests; no current artefact | URI/config; Azurite Blob conditional/CAS/fault smoke job; native capability + fault tests; local-native certification, no CI artefact (see status note) | URI/config; GCS-emulator basic I/O/restart smoke only; no emulator multipart/CAS/fault evidence; keyless native tests; no current native artefact | Supported through the built-in local directory; only absolute `file://` URLs classify as node-durable | URI/config; MinIO smoke coverage; compatibility tier only |
| Delta source | URI/config; MinIO smoke; native tests; replayable change feed, exactly-once certified; in a cluster on one node at a time | URI/config; Azurite read/reopen smoke job; native tests; no current native artefact | URI/config; GCS-emulator read/reopen smoke job; keyless native tests; no current native artefact | Supported | MinIO smoke; compatibility tier only |
| Delta sink | URI/config; MinIO smoke; native tests; S3/S3A cluster exact admission retained | URI/config; coordinated-publication emulator smoke job; native tests; cluster ALO only | URI/config; emulator append/read/reopen smoke at ALO only; keyless native tests; no current native artefact; cluster ALO only | Supported; local coordinated delivery rules apply | MinIO smoke; S3/S3A cluster exact requires native ETag conditional put and a successful atomic conditional-create startup probe. Any configured `s3_locking_provider` and enabled unsafe-rename mode are rejected; a lock provider is not required. |
| Iceberg source | REST + S3/file wiring; append read exactly-once certified, cluster EO and ALO with `read.splits`; MinIO smoke; native tests | **Experimental** `iceberg-azure`; native tests; no current artefact | `iceberg-gcs`; native tests; no current artefact | Supported by `iceberg` | MinIO smoke; SeaweedFS process-kill exactly-once tests and a three-node split soak leg exactly-once into Delta; compatibility tier only |
| Iceberg sink | REST + S3/file wiring; existing direct-S3 admission retained; native tests | **Experimental** `iceberg-azure`; ALO only; no current artefact | `iceberg-gcs`; ALO only; no current artefact | Supported; local coordinated delivery rules apply | MinIO smoke; no native certification claim |
| Files source (Parquet/CSV/JSON) | CSV/JSON/text with declared columns; exactly-once certified; cluster EO and ALO with `splits` | URI/config only; no emulator or native evidence | URI/config only; no emulator or native evidence | Supported | SeaweedFS end-to-end restart and process-kill exactly-once tests, and three-node split soak legs at-least-once and exactly-once into Delta; compatibility tier only |
| Files sink (Parquet/CSV/JSON) | Unsupported remote URL | Unsupported remote URL | Unsupported remote URL | Supported | Unsupported remote URL |

The Files source reads an object-store directory: it lists the directory's direct children every
`poll_interval`, reads each object whole, and checkpoints object keys relative to the directory, so
a resume does not depend on the endpoint or URL form. The keys do not identify a dataset: a resume
against another bucket or prefix is valid only when it holds the same objects, because keys already
recorded are skipped as read; otherwise reset the source. Each key is read once, so producers write
every object under a new key. Credentials come from `storage.*`
options or the environment, as for Delta Lake. Object-store paths take CSV, JSON, or text with
declared columns; Parquet, Arrow IPC, FpML, and schema inference still need a local path. The Files
sink stays local-only: remote URLs are detected before any `std::fs` operation and return an
actionable error. No object-store sink was added because a safe remote sink needs deterministic
keys, conditional publication, content validation on retry, and a durable visibility manifest;
POSIX rename semantics are not emulated over object storage.

Cluster exact-delivery admission remains limited to Kafka, split generator, Delta Lake change
feed, NATS JetStream replay, MongoDB change stream (on a replica set, or on a sharded cluster from MongoDB 8.0),
split object-store files or split Iceberg append input with an S3/S3A append-mode Delta sink, a REST-catalogue Iceberg append sink backed by
S3/S3A storage (not the change feed or a MongoDB `changelog`, whose changes carry retractions), a Kafka sink with
`partition.count` set, or a MongoDB sink with `write.mode=insert` or `upsert` (change feed or MongoDB
`changelog` input only into an upsert topic or an upserted collection). Sink
startup probes a custom S3 endpoint's atomic conditional create before new table creation; failure
closes admission.
Delta Lake and Iceberg sinks on Azure and GCS remain at-least-once in cluster mode; sources on them
(the Delta change feed, split files and split Iceberg append reads) are certified across nodes into
those S3 sinks.

## Locations and canonicalisation

All consumers use one parsed provider/location model, then a small consumer-specific adapter.
Schemes are case-insensitive. Query parameters, fragments, and credential-bearing user-info are
rejected; credentials, SAS tokens, and signed query parameters must be configured separately. The
user-info component in a qualified Azure Hadoop URL carries its filesystem/container rather than a
credential. `http://`, `https://`, and `s3n://` are not storage locations.

| Provider | Accepted input | Consumer form |
|---|---|---|
| AWS | `s3://bucket/prefix`, `s3a://bucket/prefix` | S3/S3A is retained for object_store, Delta, and Iceberg |
| GCS | `gs://bucket/prefix`, `gcs://bucket/prefix` | `gcs://` is canonicalised to `gs://` |
| Azure object_store/Delta | `az://container/prefix`; qualified `abfs[s]://` and `wasb[s]://` | Qualified authorities become `az://container/prefix` plus derived account/container/endpoint options |
| Azure Iceberg/OpenDAL | `abfs[s]://filesystem@account.dfs.<suffix>/prefix`; `wasb[s]://container@account.blob.<suffix>/prefix` | The complete qualified URL is retained, including sovereign/private endpoint suffixes |
| Local | absolute `file://` URL | Absolute local path; a remote authority or relative file location is rejected |

An unqualified Azure shorthand can remain valid for object_store/Delta when the account is supplied
by configuration. Iceberg requires the fully qualified form because the pinned OpenDAL AzDLS
backend resolves the filesystem, account, service, and endpoint suffix from each object URL.
Repeated slashes, dot segments, percent escapes, spaces, and Unicode in object prefixes are not
normalised away.

Azure Iceberg remains experimental for both ADLS Gen2 and Blob-style aliases. In particular, the
pinned AzDLS implementation accepts `wasb[s]://` input but constructs its service endpoint through
the ADLS/DFS path internally; native Blob-endpoint behaviour has not been established. Use of a
Blob-style alias is therefore configuration wiring, not evidence of general Blob interoperability.

Known public and sovereign Azure cloud suffixes are classified as native. Other qualified suffixes
are still preserved for private/compatibility deployments, but are classified as custom and cannot
produce native-certification evidence.

## Features

| Consumer | Minimal feature |
|---|---|
| Checkpoint core | `laminar-core/aws`, `laminar-core/azure`, or `laminar-core/gcs` |
| Checkpoint through DB/server | `checkpoint-aws`, `checkpoint-azure`, or `checkpoint-gcs` |
| Delta | `delta-lake-s3`, `delta-lake-azure`, or `delta-lake-gcs` |
| Iceberg REST + S3 + local | `iceberg` |
| Iceberg REST + GCS | `iceberg-gcs` |
| Iceberg REST + Azure | `iceberg-azure` (experimental) |
| Local Files | `files` |

The existing `aws`, `azure`, and `gcs` DB/server features remain aliases for checkpoint-provider
wiring for backward compatibility. They do not imply that Delta, Iceberg, or Files is enabled.
The lower-level `iceberg-storage-*` features remain available in `laminar-connectors`; applications
should normally use the provider-specific public features above. The pinned
`laminardb-iceberg-storage-opendal` (Iceberg 0.11.0) provider features are used directly; the broad OpenDAL service set
is not enabled.

## Credentials and endpoints

Resolution order is explicit connector/server configuration, explicitly selected profile or
credential source, provider environment/configuration, then the downstream default chain. Empty
values are ignored. LaminarDB classifies the selected mechanism for non-secret diagnostics but does
not cache refreshable tokens or replace SDK/provider default chains with static credentials.

- AWS options include `aws_access_key_id`, `aws_secret_access_key`, `aws_session_token`,
  `aws_web_identity_token_file`, `aws_role_arn`, region, endpoint, addressing style, and
  `aws_allow_http`. Web identity, container credentials, and instance metadata refresh downstream.
  `aws_profile`/`AWS_PROFILE` is supported by the Delta AWS integration, but the pinned
  `object_store` checkpoint client has no shared-config/profile loader; use web identity, container
  credentials, instance metadata, or explicit credentials for checkpoint storage. HTTP is valid
  only for an explicitly configured compatibility endpoint.
- Azure options include account name/key, SAS, tenant/client/client-secret, federated token file,
  authority host, managed-identity endpoint, and Azure CLI selection. Checkpoint and Delta use the
  pinned `object_store` workload-identity, managed-identity, or Azure CLI providers. The
  experimental Iceberg AzDLS adapter accepts account/key, SAS, service-principal properties, and
  its own Azure CLI/managed-identity default chain; it does not currently map a federated-token
  file property. A qualified Azure URL and conflicting explicit account/endpoint configuration
  fail closed.
- GCS checkpoint and Delta accept service-account JSON/path, Application Default Credentials,
  metadata discovery, and `external_account` workload-identity federation files. The pinned
  `object_store` 0.13.2 data client is retained; for external accounts LaminarDB injects the
  official `google-cloud-auth` refreshable provider through its credential-provider hook. The
  provider, rather than LaminarDB, owns token caching and refresh. Iceberg/OpenDAL independently
  supports `gcs.credentials-json`, `gcs.oauth2.token`, service-account paths, external-account
  ADC, and metadata/default discovery. Custom endpoints and no-auth are compatibility/test modes,
  not native evidence.
- Iceberg passes exact upstream properties through `storage.property.*`. Common keys are
  `s3.*`, `gcs.credentials-json`, `gcs.oauth2.token`, `gcs.service.path`, and `adls.account-name`,
  `adls.account-key`, `adls.sas-token`, `adls.tenant-id`, `adls.client-id`,
  `adls.client-secret`, and `adls.authority-host`. `storage.endpoint` maps to S3/GCS only;
  the pinned experimental AzDLS adapter derives its endpoint from the fully qualified URL.

The code-side GCS workload identity gate is closed, so the native checkpoint and Delta tests accept
GCS. This is not a GCS certification or delivery-admission claim: promotion still requires eligible
exact-commit native capability and fault artefacts. The GCS Iceberg test uses OpenDAL's independent
credential implementation.

Endpoint overrides are classified in diagnostics without hostname, path, query, bucket, account,
container, or object key. An S3 override is **S3-compatible**, while Azure/GCS overrides are
**custom/emulator**. Debug/error/evidence paths expose option names and an authentication category,
never option values or full signed URLs.

## Emulator smoke workflow

`.github/workflows/cloud-object-store-emulator-smoke.yml` runs on pull requests without cloud
credentials. It uses version-pinned Azurite and GCS-compatible containers, creates a per-job test
container/bucket, and emits artefacts that are explicitly classified as emulator evidence.

The Azure job executes the shared conditional-create, stale-CAS, fresh-client, cleanup, and
checkpoint fault-boundary contracts. It also exercises Delta's coordinated descriptor publication,
conflicting-cut rejection, idempotent retry, read, and fresh-client cursor recovery.

The GCS job is deliberately narrower. The fake server used by pinned `object_store 0.13.2` does not
implement XML multipart upload or honour `ifGenerationMatch`, so it runs basic put/get/range/head,
list/delete, prefix-isolation, cleanup, fresh-client, and Delta ALO append/read/reopen smoke only.
Its evidence records conditional-create, stale-CAS, and multipart as unproven (`false`).

Azurite covers the Azure Blob protocol only and does not emulate ADLS Gen2 hierarchical namespace
behaviour. The GCS-compatible container does not establish native generation, identity, retry, or
service behaviour. Artefacts from this workflow therefore say `native_or_emulator=emulator` and are
do not establish native-provider behaviour.

## Native evidence

The native suites are ignored tests that run only with `LAMINAR_NATIVE_CLOUD=1`; with
`LAMINAR_NATIVE_CLOUD_REQUIRED=1` missing setup fails instead of skipping. They reject endpoint
overrides and use an ambient identity (`LAMINAR_NATIVE_AUTH_SOURCE` names its category, for example
`azure-cli` or `application-default`). The conformance, Delta and Iceberg tests write JSON evidence
bound to `LAMINAR_TESTED_SHA` into `LAMINAR_CLOUD_EVIDENCE_DIR`; keep the checkpoint process soak's
log with the tested SHA. `LAMINAR_NATIVE_CLOUD_PROVIDER` is `aws`, `azure` or `gcs`. Point the
provider URL at a fresh prefix such as `<bucket>/laminardb-tests/<sha>/<run-id>/<suite>/` and run
the cleanup command for it afterwards.

| Suite | Command (`<p>` is the provider feature: `aws`, `azure` or `gcs`) |
|---|---|
| Object-store conformance | `cargo test -p laminar-core --no-default-features --features <p> --test object_store_conformance native_object_store_conformance -- --ignored --exact` |
| Checkpoint fault contract | the same command with `native_checkpoint_store_fault_contract` |
| Checkpoint process soak | `cargo test --profile soak -p laminar-server --no-default-features --features cluster,kafka,<p> --test cluster_soak three_node_alo_join_kill9_soak -- --ignored --exact` |
| Delta | `cargo test -p laminar-connectors --no-default-features --features delta-lake-<s3, azure or gcs>,testing --test native_delta_cloud -- --ignored` |
| Iceberg | `cargo test -p laminar-connectors --no-default-features --features <iceberg, iceberg-azure or iceberg-gcs> --test native_iceberg_cloud native_iceberg_append_scan_restart -- --ignored --exact` |
| Cleanup | the conformance command with `native_cleanup_prefix`, and `LAMINAR_NATIVE_CLEANUP_URL` set to the run's prefix |

Each provider needs a test location and an identity limited to it:

- AWS: `LAMINAR_AWS_TEST_URL` and a region; grant list/read/create/update/delete only for the
  pre-provisioned test bucket/prefix.
- Azure: `LAMINAR_AZURE_TEST_URL`; grant the identity the built-in **Storage Blob Data
  Contributor** role at the test container scope. Management-plane Owner, Contributor, or Storage
  Account Contributor alone is insufficient. The conformance cleanup uses Blob Batch, whose parent
  request needs blob write and whose subrequests need blob delete; any role-assignment condition
  must allow both under the generated `laminardb-tests/` prefix. Use a fully qualified
  `abfss://filesystem@account.dfs.<suffix>` or `wasbs://container@account.blob.<suffix>` URL so the
  account, filesystem/container, and native endpoint are derived without another identifier.
  Generic HTTPS and signed URLs are rejected. Iceberg additionally uses
  `LAMINAR_AZURE_ICEBERG_TEST_URL` in the same fully qualified form.
- GCP: `LAMINAR_GCS_TEST_URL`; grant object list/read/create/update/delete only for the test
  bucket/prefix.
- Iceberg tests additionally require `LAMINAR_ICEBERG_CATALOG_URI`, `LAMINAR_ICEBERG_NAMESPACE` and
  a pre-provisioned REST catalogue/namespace policy.

Actual account IDs, project IDs, tenant IDs, bucket names, secrets, and signed URLs must never be
committed. Emulator runs belong in pull-request smoke coverage and must report
`native_or_emulator=emulator`.

Promotion requires every required native capability and fault test to run without skips against
the exact production commit, pass atomic create/stale-CAS/restart/cleanup assertions, and upload a
validated artefact. A later or different commit does not automatically inherit the result, and an
evidence job does not automatically change delivery admission.
