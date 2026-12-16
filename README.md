# OFM Gig Service

Owns gig drafts, packages, questions, media references, requirements and publication; PostgreSQL authoritative, Redis derived.

## Ownership and flow

gRPC API; NATS workflow commands; PostgreSQL/outbox; Kafka CDC; Redis read model.

## Technologies and libraries

Go, pgx/sqlx, Redis, NATS, kafka-go, gRPC, Fx, OTel.

| Library | Role |
|---|---|
| `pgx/v5` and `sqlx` | PostgreSQL driver and SQL convenience layer for the service-owned write model. |
| `google.golang.org/grpc` + protobuf | Typed internal RPC APIs and generated wire contracts. |
| `segmentio/kafka-go` | Kafka consumer/producer integration for event, CDC, or recovery flows. |
| `nats.go` | NATS connection and JetStream command/event transport. |
| `go-redis/v9` | Redis client for derived read models, coordination, or session state. |
| `go.uber.org/zap` / `ofm-common/pkg/logging` | Structured JSON application logs. |
| `prometheus/client_golang` / shared metrics | Counters, histograms and `/metrics` exposition. |
| OpenTelemetry SDK + OTLP | Distributed trace creation/export; HTTP/gRPC instrumentation where the service has those boundaries. |
| `go.uber.org/fx` | Explicit dependency composition and lifecycle wiring. |

## Environment variables

| Variable | Required / default | Purpose |
|---|---|---|
| `APP_ENV` | Optional; default is configured in code | Selects the runtime environment. |
| `APP_OBSERVABILITY_MODE` | Optional; default is configured in code | Selects production or development transport log detail. |
| `CLICKHOUSE_DATABASE` | Optional; default is configured in code | ClickHouse run-history connection or credentials. |
| `CLICKHOUSE_ENDPOINT` | Required | ClickHouse run-history connection or credentials. |
| `CLICKHOUSE_PASSWORD` | Required | Secret or credential. Supply through a local secret or deployment secret; do not commit real values. |
| `CLICKHOUSE_REFRESH_PERIOD` | Optional; default is configured in code | ClickHouse run-history connection or credentials. |
| `CLICKHOUSE_TABLE` | Optional; default is configured in code | ClickHouse run-history connection or credentials. |
| `CLICKHOUSE_USER` | Required | ClickHouse run-history connection or credentials. |
| `DB_CONN_MAX_LIFETIME` | Optional; default is configured in code | Maximum lifetime for pooled database connections. |
| `DB_HOST` | Required | PostgreSQL hostname. |
| `DB_MAX_IDLE_CONNS` | Optional; default is configured in code | Maximum idle database connections. |
| `DB_MAX_OPEN_CONNS` | Optional; default is configured in code | Maximum database connection pool size. |
| `DB_NAME` | Required | Database name. |
| `DB_PASSWORD` | Required | Secret or credential. Supply through a local secret or deployment secret; do not commit real values. |
| `DB_PORT` | Required | PostgreSQL port. |
| `DB_SSLMODE` | Optional; default is configured in code | PostgreSQL TLS mode. |
| `DB_USER` | Required | Database username. |
| `FILE_SERVICE_ADDRESS` | Required | Address of the downstream service gRPC endpoint. |
| `GIG_PREVIEW_PAGE_SIZE` | Optional; default is configured in code | Gig preview pagination and read-window tuning. |
| `GIG_PREVIEW_WINDOW_SIZE` | Optional; default is configured in code | Gig preview pagination and read-window tuning. |
| `GIG_PREVIEW_WINDOW_TTL` | Optional; default is configured in code | Gig preview pagination and read-window tuning. |
| `GIG_WARMUP_ENABLED` | Optional; unset unless needed | Enables or disables the named feature. |
| `GRPC_HOST` | Optional; default is configured in code | Internal gRPC listener address. |
| `GRPC_PORT` | Optional; default is configured in code | Internal gRPC listener address. |
| `KAFKA_GIG_DLQ_TOPIC` | Optional; default is configured in code | Kafka topic used for this event or command boundary. |
| `KAFKA_GIG_GROUP_ID` | Optional; default is configured in code | Kafka consumer group or durable identity. |
| `KAFKA_GIG_ORDER_FUNDED_TOPIC` | Optional; default is configured in code | Kafka topic used for this event or command boundary. |
| `KAFKA_GIG_PREVIEW_PROJECTION_TOPIC` | Optional; default is configured in code | Kafka topic used for this event or command boundary. |
| `KAFKA_GIG_PROJECTION_TOPIC` | Optional; default is configured in code | Kafka topic used for this event or command boundary. |
| `KAFKA_GIG_RECOVERY_COMPLETED_TOPIC` | Optional; default is configured in code | Kafka topic used for this event or command boundary. |
| `KAFKA_GIG_RECOVERY_GROUP` | Optional; default is configured in code | Kafka consumer group or durable identity. |
| `KAFKA_GIG_RECOVERY_TOPIC` | Optional; default is configured in code | Kafka topic used for this event or command boundary. |
| `KAFKA_GIG_REVIEW_RATING_TOPIC` | Optional; default is configured in code | Kafka topic used for this event or command boundary. |
| `LOG_LEVEL` | Optional; default is configured in code | Sets the minimum application log level. |
| `METRICS_ENABLED` | Optional; default is configured in code | Enables or disables the Prometheus endpoint. |
| `METRICS_HOST` | Optional; default is configured in code | Prometheus listener host. |
| `METRICS_PATH` | Optional; default is configured in code | Prometheus scrape path. |
| `METRICS_PORT` | Optional; default is configured in code | Prometheus listener port. |
| `MIGRATIONS_PATH` | Optional; default is configured in code | Database migration path or schema tracking configuration. |
| `MIGRATIONS_TABLE` | Optional; default is configured in code | Database migration path or schema tracking configuration. |
| `NATS_DURABLE_GIG_PREVIEW_PROJECTION` | Optional; default is configured in code | Durable consumer name. |
| `NATS_DURABLE_GIG_PROJECTION` | Optional; default is configured in code | Durable consumer name. |
| `NATS_DURABLE_ORDER_FUNDED` | Optional; default is configured in code | Durable consumer name. |
| `NATS_DURABLE_REVIEW_GIG_RATING` | Optional; default is configured in code | Durable consumer name. |
| `NATS_GIG_PROJECTION_ACK_WAIT` | Optional; default is configured in code | NATS consumer batching, delivery, or adaptive throughput setting. |
| `NATS_GIG_PROJECTION_ADAPTIVE_CHECK_INTERVAL` | Optional; default is configured in code | NATS consumer batching, delivery, or adaptive throughput setting. |
| `NATS_GIG_PROJECTION_ADAPTIVE_ENABLED` | Optional; default is configured in code | NATS consumer batching, delivery, or adaptive throughput setting. |
| `NATS_GIG_PROJECTION_ADAPTIVE_HIGH_BATCH_SIZE` | Optional; default is configured in code | NATS consumer batching, delivery, or adaptive throughput setting. |
| `NATS_GIG_PROJECTION_ADAPTIVE_HIGH_MAX_WAIT` | Optional; default is configured in code | NATS consumer batching, delivery, or adaptive throughput setting. |
| `NATS_GIG_PROJECTION_ADAPTIVE_HIGH_PENDING` | Optional; default is configured in code | NATS consumer batching, delivery, or adaptive throughput setting. |
| `NATS_GIG_PROJECTION_ADAPTIVE_LOW_BATCH_SIZE` | Optional; default is configured in code | NATS consumer batching, delivery, or adaptive throughput setting. |
| `NATS_GIG_PROJECTION_ADAPTIVE_LOW_MAX_WAIT` | Optional; default is configured in code | NATS consumer batching, delivery, or adaptive throughput setting. |
| `NATS_GIG_PROJECTION_ADAPTIVE_MEDIUM_BATCH_SIZE` | Optional; default is configured in code | NATS consumer batching, delivery, or adaptive throughput setting. |
| `NATS_GIG_PROJECTION_ADAPTIVE_MEDIUM_MAX_WAIT` | Optional; default is configured in code | NATS consumer batching, delivery, or adaptive throughput setting. |
| `NATS_GIG_PROJECTION_ADAPTIVE_MEDIUM_PENDING` | Optional; default is configured in code | NATS consumer batching, delivery, or adaptive throughput setting. |
| `NATS_GIG_PROJECTION_BATCH_SIZE` | Optional; default is configured in code | NATS consumer batching, delivery, or adaptive throughput setting. |
| `NATS_GIG_PROJECTION_MAX_DELIVER` | Optional; default is configured in code | NATS consumer batching, delivery, or adaptive throughput setting. |
| `NATS_GIG_PROJECTION_MAX_WAIT` | Optional; default is configured in code | NATS consumer batching, delivery, or adaptive throughput setting. |
| `NATS_GIG_PROJECTION_QUEUE_SIZE` | Optional; default is configured in code | NATS consumer batching, delivery, or adaptive throughput setting. |
| `NATS_GIG_PROJECTION_WORKERS` | Optional; default is configured in code | NATS consumer batching, delivery, or adaptive throughput setting. |
| `NATS_PASSWORD` | Optional; unset unless needed | Secret or credential. Supply through a local secret or deployment secret; do not commit real values. |
| `NATS_STREAM_GIG_EVENTS` | Optional; default is configured in code | JetStream stream name. |
| `NATS_STREAM_ORDER_EVENTS` | Optional; default is configured in code | JetStream stream name. |
| `NATS_STREAM_REVIEW_EVENTS` | Optional; default is configured in code | JetStream stream name. |
| `NATS_SUBJECT_GIG_PREVIEW_PROJECTION` | Optional; default is configured in code | NATS subject or routed command/event name. |
| `NATS_SUBJECT_GIG_PROJECTION` | Optional; default is configured in code | NATS subject or routed command/event name. |
| `NATS_SUBJECT_GIG_PUBLISHED` | Optional; default is configured in code | NATS subject or routed command/event name. |
| `NATS_SUBJECT_GIG_VIEWED` | Optional; default is configured in code | NATS subject or routed command/event name. |
| `NATS_SUBJECT_ORDER_FUNDED` | Optional; default is configured in code | NATS subject or routed command/event name. |
| `NATS_SUBJECT_REVIEW_GIG_RATING_REQUESTED` | Optional; default is configured in code | NATS subject or routed command/event name. |
| `NATS_URL` | Optional; unset unless needed | NATS server URL. |
| `NATS_USER` | Optional; unset unless needed | NATS authentication credentials. |
| `ORDER_SERVICE_ADDRESS` | Required | Address of the downstream service gRPC endpoint. |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | Optional; default is configured in code | OpenTelemetry exporter endpoint or protocol. |
| `OTEL_EXPORTER_OTLP_PROTOCOL` | Optional; default is configured in code | OpenTelemetry exporter endpoint or protocol. |
| `PAYMENT_SERVICE_ADDRESS` | Required | Address of the downstream service gRPC endpoint. |
| `REDIS_DB` | Optional; default is configured in code | Redis connection, pool or derived read-model configuration. |
| `REDIS_HOST` | Required | Redis connection, pool or derived read-model configuration. |
| `REDIS_PASSWORD` | Optional; unset unless needed | Secret or credential. Supply through a local secret or deployment secret; do not commit real values. |
| `REDIS_PORT` | Required | Redis connection, pool or derived read-model configuration. |
| `REVIEW_SERVICE_ADDRESS` | Required | Address of the downstream service gRPC endpoint. |
| `SERVICE_VERSION` | Optional; default is configured in code | Version attached to telemetry resource attributes. |
| `TRACING_ENABLED` | Optional; default is configured in code | Enables OpenTelemetry trace export. |
| `TRACING_SAMPLE_RATIO` | Optional; default is configured in code | Fraction of traces sampled. |
| `USER_SERVICE_ADDRESS` | Required | Address of the downstream service gRPC endpoint. |

The table follows the runtime configuration in `config/` (or `internal/config/`). See [`.env.example`](.env.example) for a local template. Never commit real credentials.

## Observability

Services use Uber `zap` structured JSON logs, Prometheus metrics and OpenTelemetry traces. Logs flow through Vector to ClickHouse/Grafana; Prometheus scrapes metrics; OTLP traces flow through the Collector to Tempo/Grafana. See observability configuration in [ofm-infra](https://github.com/ofm-microservices/ofm-infra).

## Tests

`go test ./...` includes Ginkgo/Gomega behavior specs, GoMock collaborator tests, SQL mock tests, and Testcontainers integration tests against real owned dependencies.

## Local development

```sh
cp .env.example .env
just run
go test ./...
```

To start the complete local stack, open [ofm-infra](https://github.com/ofm-microservices/ofm-infra) and run `just up`. The service Dockerfile and Helm values are deployment sources.

## Related references

- Shared contracts: [ofm-common](https://github.com/ofm-microservices/ofm-common)
- Local infrastructure: [ofm-infra](https://github.com/ofm-microservices/ofm-infra)
