# Booking Service

Java 21 booking service with health, readiness, metrics, and create/read/cancel HTTP flows. With `BOOKING_DATABASE_URL`, the service stores pending bookings and idempotency results in its PostgreSQL database. Without it, the Phase 3 in-memory adapter remains available for isolated development.

## Requirements

Java 21, Maven 3.10.3, dbmate 2.39.0, Docker and Gitleaks 8.30.1. `.tool-versions` records the JDK and Maven versions.

## Run

```sh
make run
```

Set `HTTP_PORT` to choose the listening port; it defaults to `8080` and must be between 1 and 65535.

After starting the platform PostgreSQL profile, apply or inspect the owned schema with `make migrate` or `make migrate-status`. Set `BOOKING_DATABASE_URL` to the service connection URL and optionally `REDIS_URL` to cache completed idempotency results. See the platform [migration standard](https://github.com/project-symphony-suite/project-symphony/blob/main/docs/DATABASE_MIGRATIONS.md); migrations do not create the database.

## Endpoints

- `GET /health`: process health.
- `GET /ready`: process and configured PostgreSQL readiness.
- `GET /metrics`: Prometheus text exposition.
- `GET /v1/listings/{listingId}/availability`: Phase 3 in-memory availability response.
- `POST /v1/bookings`: in PostgreSQL mode, send `Idempotency-Key` and JSON `{ "listingId", "userId", "checkIn", "checkOut" }`. IDs are UUIDs; `listingId` identifies a property unit and dates use ISO format. Prices come from availability slots. A successful request creates a pending payment booking. The memory adapter accepts the original `listingId` and `userId` fields.
- `GET /v1/bookings/{bookingId}`: reads the booking.
- `POST /v1/bookings/{bookingId}/cancel`: transitions the booking to cancelled.

Responses include `X-Request-ID`; request logs are structured JSON.

The first result and its request fingerprint are committed with the booking in one PostgreSQL transaction. Reusing a key with different input returns `409`; Redis caches results for 300 seconds and falls back to PostgreSQL on outage or expiry. Inventory holds and the payment saga remain Phase 6 work.

## Quality commands

`make fmt`, `make fmt-check`, `make lint`, `make typecheck`, `make test`, `make test-integration`, `make build`, `make scan`, `make check`, and `make hooks` are available. `make scan` uses OSV-Scanner 2.8.0 and Gitleaks 8.30.1. Do not bypass repository hooks.
Apply migrations before `make test-integration`; it uses local PostgreSQL and Redis with synthetic records and cleans up its database fixtures.

## Container

```sh
docker build -t booking-service:local .
docker run --rm -p 8080:8080 booking-service:local
```

## Required quality

Pull requests and merge groups run on fresh PostgreSQL 17.2 and Redis 7.4.2 containers. To reproduce locally, use the Java and Maven versions in `.tool-versions`, install dbmate 2.39.0, OSV-Scanner 2.8.0 and Gitleaks 8.30.1 from their upstream releases on PATH, and start Docker. Point the service database and Redis URLs at disposable local instances before running these commands.

```sh
make migrate migrate-status
make check test-integration
gitleaks git --redact --no-banner .
make scan-image
```

The image scan uses Trivy 0.69.3 in Docker and fails on high or critical vulnerabilities. If migrations or integration checks cannot connect, verify the service database already exists and both stores are healthy. Override `MVN`, `OSV` or `DBMATE` for custom executable locations.
