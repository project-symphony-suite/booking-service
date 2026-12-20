# Booking Service

Java 21 scaffold for Project Symphony booking and inventory. It currently exposes process health, readiness, metrics and validated port configuration. Booking workflows, inventory, database access and events are not implemented.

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

Responses include `X-Request-ID`; request logs are structured JSON.

## Quality commands

`make fmt`, `make fmt-check`, `make lint`, `make typecheck`, `make test`, `make test-integration`, `make build`, `make scan`, `make check`, and `make hooks` are available. Dependency scanning requires OSV-Scanner; it is not installed in the current environment yet. Do not bypass repository hooks.

## Container

```sh
docker build -t booking-service:local .
docker run --rm -p 8080:8080 booking-service:local
```
