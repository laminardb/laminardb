## Connectors {#connectors}

A connector is named in SQL (`FROM KAFKA (...)`, `INTO DELTA_LAKE (...)`) or in a structured
`[[source]]`, `[[sink]]` or `[[lookup]]` table. Options are quoted strings. A value may be a
`${NAME}` reference, resolved from the environment when the statement runs, so secrets stay out of
the file. Inside `laminardb.toml`, in `sql` and in structured tables alike, write `$${NAME}`: the
server replaces `${NAME}` throughout the file before parsing it, so the connector would receive the
value itself rather than the reference. Each connector states the delivery guarantees and deployment modes it supports, and the
engine checks them before it opens a connection. `GET /api/v1/connectors` lists every connector in
the running build with its options.

| Connector | Source | Sink | Lookup | Cluster | Strongest guarantee | Build |
|---|---|---|---|---|---|---|
| [Kafka](#kafka-source) | yes | [yes, with upsert](#kafka-sink) | | source and sink | exactly-once | default |
| [NATS](#nats-source) | core and JetStream | [yes](#nats-sink) | | source and sink | exactly-once (JetStream replay) | default |
| [RabbitMQ](#rabbitmq-source) | classic and quorum queues | [yes](#rabbitmq-sink) | | source and sink | at-least-once | `rabbitmq` |
| [IBM MQ](#ibmmq-source) | yes | [yes](#ibmmq-sink) | | source and sink | at-least-once | `ibmmq` |
| [PostgreSQL](#postgres-cdc) | logical replication | [yes, with upsert](#postgres-sink) | [yes](#postgres-lookup) | source and sink | at-least-once | default |
| [MongoDB](#mongodb-cdc) | change streams | [yes, with upsert](#mongodb-sink) | [yes](#mongodb-lookup) | source and sink | exactly-once, one node | default |
| [Delta Lake](#delta-source) | snapshot and change feed | [yes, with upsert](#delta-sink) | [yes](#delta-lookup) | source and sink | exactly-once | default |
| [Apache Iceberg](#iceberg-source) | snapshot and append reads | [yes](#iceberg-sink) | [yes](#iceberg-lookup) | source and sink | exactly-once | default |
| [Files](#file-source) | yes | [yes](#file-sink) | | source | exactly-once source | default |
| [FIX](#fix-source) | TagValue sessions | | | | exactly-once, one node | `fix` |
| [WebSocket](#websocket-source) | yes | [yes](#websocket-sink) | | | best effort | default |
| [OpenTelemetry](#otel-source) | OTLP/gRPC | | | | best effort | default |
| [Generator](#generator-source) | yes | | | source | exactly-once | default |

Lookup tables run embedded or on a single node; a cluster refuses them. The [delivery guarantees](#delivery) section gives each source and sink's guarantee on one node
and in a cluster. Formats are described under [formats](#formats), FpML under [FpML](#fpml), and
object-store credentials under [object storage](#object-storage).
