# High-frequency ad auction conductor

This repository contains the latency-sensitive Auction Service from the supplied design. It accepts one-impression OpenRTB 2.6-compatible requests, selects bidders from an immutable PostgreSQL snapshot, fans out concurrently, chooses a deterministic first-price winner, durably publishes `AuctionCompleted` to Kafka, and only then returns the winner.

The Kafka-to-ClickHouse analytics ingestor is intentionally not included; it is an independently deployable service in the design.

## Implemented invariants

- No PostgreSQL, Redis, or ClickHouse query occurs inside an auction request.
- The initial bidder snapshot and Kafka connection must validate before readiness succeeds.
- Refreshes build a complete snapshot and atomically replace the last-known-good value.
- A stale snapshot makes the pod unready; refresh errors do not terminate it.
- Global auction and per-bidder concurrency are bounded and shed load without queuing.
- Bidder QPS uses a local token bucket; repeated failures briefly open a circuit breaker.
- Bidder calls use pooled HTTP transports, bounded bodies, no redirects, and request-scoped deadlines.
- Money is converted once to integer micros for floor and winner comparisons.
- Ties use the SHA-256 order of `auction_id || bidder_id`; arrival order cannot change the winner.
- Results received after the collection deadline cannot win, including timer/channel races.
- At most three bids are retained. The full response set is never sorted.
- Every completed winner or no-bid decision is published with `acks=all` and an idempotent Kafka producer.
- A Kafka failure or missed deadline returns `503`; an unacknowledged winner is never returned.

## Repository map

```text
cmd/auction-service       process startup, readiness and shutdown
internal/auction          conductor, validation and top-three selection
internal/bidder           immutable snapshots, eligibility and HTTP bidder client
internal/openrtb          boundary parsing and response conversion
internal/registry         PostgreSQL snapshot loader and refresh loop
internal/publisher        Kafka durability adapter
internal/server           HTTP routes, admission control and metrics
migrations/postgres       bidder registry DDL
deploy/kubernetes         baseline Deployment, Service and PDB
```

## Run

Prerequisites are Go 1.25+, PostgreSQL with the migration applied, Kafka, and at least one enabled bidder endpoint.

```bash
psql "$DATABASE_URL" -f migrations/postgres/001_bidders.sql
go test ./...
go run ./cmd/auction-service
```

Required configuration:

```bash
export DATABASE_URL='postgres://auction:secret@localhost:5432/auction?sslmode=require'
export KAFKA_BROKERS='localhost:9092'
```

Useful optional values are `LISTEN_ADDRESS=:8080`, `KAFKA_TOPIC=auction.completed.v1`, `KAFKA_TLS=true`, `MAX_BIDDERS=20`, `MAX_IN_FLIGHT_AUCTIONS=1000`, `DEFAULT_TMAX=100ms`, `MIN_TMAX=20ms`, `MAX_TMAX=200ms`, `KAFKA_RESERVE=10ms`, `SNAPSHOT_REFRESH=60s`, `SNAPSHOT_JITTER=10s`, and `SNAPSHOT_MAX_AGE=15m`.

The PostgreSQL connection string controls PostgreSQL TLS. Set `KAFKA_TLS=true` for TLS with system trust roots. Workload identity/SASL or client-certificate Kafka authentication should be added for the target cluster rather than placing secrets in bidder rows.

## HTTP API

- `POST /openrtb2/auction` — auction endpoint
- `GET /health/live` — process liveness
- `GET /health/ready` — dependencies and snapshot freshness
- `GET /metrics` — Prometheus text metrics

Example request:

```bash
curl -i http://localhost:8080/openrtb2/auction \
  -H 'Content-Type: application/json' \
  --data '{
    "id":"auction-123",
    "tmax":100,
    "imp":[{"id":"home-banner","banner":{"w":300,"h":250},"bidfloor":1.5,"bidfloorcur":"USD"}],
    "site":{"publisher":{"id":"publisher-17"}},
    "device":{"geo":{"country":"IN"}},
    "cur":["USD"]
  }'
```

A winner is an OpenRTB JSON response. A durably recorded no-bid is `204`. Invalid input is `400`. Overload, unready dependencies, or failed Kafka durability is `503`.

## Scope notes

This MVP deliberately supports one impression per auction and banner, video, or native format detection; its outbound bidder adapter currently constructs the banner fields completely and leaves partner-specific video/native enrichment for an adapter extension. Bidder credentials are not read from PostgreSQL. Resolve `auth_secret_ref` through the deployment's secret provider and inject authentication in a bidder-specific client wrapper.
