# Scalene

A horizontally sharded PostgreSQL wire-protocol proxy, SQL AST router, and live shard splitter written in Go—modeled after Figma's `DBProxy` + Colos + Logical/Physical sharding architecture.

## Architecture

- **`internal/wire`** — Raw `pgwire` framing (`ReadStartup`, `ReadFrame`, `WriteFrame`), `sync.Pool` write scratch buffers, Extended Query (`Parse`/`Bind`/`Close`) decoding, and `RowDescription`/`DataRow` decoding.
- **`internal/pool`** — Bounded, transaction-level Postgres connection pool (`sync.Cond` with `context.Context` cancellation, LIFO idle reuse, `DISCARD ALL` reset, dirty-connection eviction).
- **`internal/planner`** — Postgres C AST parser (`pg_query_go/v6`), `colos.yaml` Colo registry, shard-key extraction (`SELECT`/`INSERT`/`UPDATE`/`DELETE`/CTEs/`$N` params), `pg_attribute` `SchemaCache` for positional `INSERT`s, and Figma-style logical view AST rewriting (`RewriteTableForLogicalShard`).
- **`internal/shard`** — Deterministic FNV-1a hashing (`logical_bucket -> physical_shard`), gap/overlap validation, and lock-free `atomic.Pointer[Table]` routing swaps (`Router.Swap`).
- **`internal/split` & `cmd/scalene-split`** — Logical-view DDL generator (`views`) and shard range copier + atomic `shards.yaml` updater (`move`).
- **`internal/metrics`** — Lock-free Prometheus `/metrics` endpoint (`-metrics :9090`).

## Quickstart (2-Shard Local Cluster)

```bash
# 1. Start two Postgres 16 shards (ports 5433 and 5434)
docker compose up -d

# 2. Start scalene in sharded mode with Prometheus metrics
go run ./cmd/scalene -colos colos.yaml -shards shards.yaml -metrics :9090

# 3. Connect with psql or any Postgres driver
psql -h 127.0.0.1 -p 6432 -U postgres
```

### Logical Sharding Mode (1 DB, Views)

```bash
go run ./cmd/scalene-split views -colos colos.yaml -num-logical 64 | psql -h 127.0.0.1 -p 5433 -U postgres
go run ./cmd/scalene -colos colos.yaml -shards shards.yaml -logical-sharding
```

### Live Shard Split + Atomic `SIGHUP` Reload

```bash
go run ./cmd/scalene-split move -colos colos.yaml -shards shards.yaml \
  -colo customer_colo -start 32 -end 63 -to shard-1 \
  -src-dsn postgres://postgres@127.0.0.1:5433/postgres \
  -dst-dsn postgres://postgres@127.0.0.1:5434/postgres

kill -HUP $(pgrep scalene)
```

## Tests

```bash
go test -race -v ./...
```

