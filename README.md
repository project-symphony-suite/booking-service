# Booking Service

Java 21 booking service with process health, readiness, metrics, in-memory booking state, listing availability, and create/read/cancel HTTP flows. Booking data is lost on restart. PostgreSQL schemas, transactions, and durable inventory reservations are Phase 4 work.

## Requirements

Java 21, Maven 3.10.3, Docker and Gitleaks 8.30.1. `.tool-versions` records the JDK and Maven versions.

## Run

```sh
make run
```

Set `HTTP_PORT` to choose the listening port; it defaults to `8080` and must be between 1 and 65535.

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
