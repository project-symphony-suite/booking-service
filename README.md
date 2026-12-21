# Booking Service

Java 21 booking service with process health, readiness, metrics, in-memory booking state, listing availability, and create/read/cancel HTTP flows. The Phase 4 Booking schema migration and migration commands are present; runtime persistence and durable inventory reservations remain to be implemented.

## Requirements

Java 21, Maven 3.10.3, dbmate 2.39.0, Docker and Gitleaks 8.30.1. `.tool-versions` records the JDK and Maven versions.

## Run

```sh
make run
```

Set `HTTP_PORT` to choose the listening port; it defaults to `8080` and must be between 1 and 65535.

After starting the platform PostgreSQL profile, apply or inspect the owned schema with `make migrate` or `make migrate-status`. `BOOKING_DATABASE_URL` can override the local-only default. See the platform [migration standard](https://github.com/project-symphony-suite/project-symphony/blob/main/docs/DATABASE_MIGRATIONS.md); the service migration command does not create its database.

## Endpoints

- `GET /health`: process health.
- `GET /ready`: process-only readiness. Database checks are deferred to Phase 4.
- `GET /metrics`: Prometheus text exposition.
- `GET /v1/listings/{listingId}/availability`: Phase 3 in-memory availability response.
- `POST /v1/bookings`: JSON `{ "listingId", "userId" }`; creates a confirmed booking.
- `GET /v1/bookings/{bookingId}`: reads the in-memory booking.
- `POST /v1/bookings/{bookingId}/cancel`: transitions the booking to cancelled.

Responses include `X-Request-ID`; request logs are structured JSON.

## Quality commands

`make fmt`, `make fmt-check`, `make lint`, `make typecheck`, `make test`, `make test-integration`, `make build`, `make scan`, `make check`, and `make hooks` are available. `make scan` uses OSV-Scanner 2.8.0 and Gitleaks 8.30.1. Do not bypass repository hooks.

## Container

```sh
docker build -t booking-service:local .
docker run --rm -p 8080:8080 booking-service:local
```
