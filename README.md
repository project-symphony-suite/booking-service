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
- `POST /v1/bookings`: in PostgreSQL mode, send `Idempotency-Key` and JSON `{ "listingId", "userId", "checkIn", "checkOut" }`. IDs must be full UUIDs in 8-4-4-4-12 hexadecimal format on HTTP paths and in request bodies (either case accepted); `listingId` identifies a property unit and dates use ISO format. Prices come from availability slots. A successful request creates a pending payment booking. The memory adapter accepts the original `listingId` and `userId` fields.
- `GET /v1/bookings/{bookingId}`: reads the booking.
- `POST /v1/bookings/{bookingId}/cancel`: transitions the booking to cancelled.

Responses include `X-Request-ID`; request logs are structured JSON.

The first result and its request fingerprint are committed with the booking in one PostgreSQL transaction. Reusing a key with different input returns `409`; Redis caches results for 300 seconds and falls back to PostgreSQL on outage or expiry. Replays return the original creation response. Read the booking by ID for its current status.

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

## Transactional outbox

Run `make migrate` before enabling the writer. PostgreSQL triggers append booking.created and booking.cancelled to `booking_outbox` in the same transaction as each transition. Idempotent replay does not generate a new transition. A rollback removes the corresponding event. Existing records are not backfilled.

Configure `BOOKING_DATABASE_URL` and set `KAFKA_BOOTSTRAP_SERVERS=localhost:9092` for the local plaintext broker, then run `make run`. Provision `ps.booking.v1` as specified in the platform event catalog first. Without broker configuration PostgreSQL still records pending events for later delivery. The in-memory adapter cannot publish.

The relay sends the v1 JSON envelope keyed by aggregate UUID with all-replica acknowledgement and producer idempotence. Each transaction locks one pending event. Other workers skip it and cannot overtake it for the same aggregate. Failed sends increment the durable attempt count and retry with exponential jitter up to 64 seconds. Investigate an increasing backlog using the query below. Restore the broker or correct the configuration and restart the service to continue. Preserve the original event IDs. A crash after delivery but before PostgreSQL commits the checkpoint can repeat an event, so consumers must deduplicate by event ID.

```sql
SELECT count(*), min(created_at), max(attempts)
FROM booking_outbox WHERE published_at IS NULL;
```

For `make test-integration`, use a disposable migrated database without a competing relay, Redis, and a Kafka broker with topic creation and deletion allowed (default localhost port 9092). The suite creates unique topics, rolls back a transition, injects broker failure, interrupts checkpointing after a real acknowledgement and verifies identical replay before cleanup. GitHub provisions all three dependencies for each run.

## Phase 6 payment saga

In PostgreSQL mode, creation locks each available night in date order and checks its currency and total. The new booking, expected payment UUID, inventory decrement, one hold per night, idempotency record and creation event commit together. A missing or sold-out night yields HTTP 409 without a partial hold. The initial memory adapter and its availability stub are for development only. Always use the PostgreSQL creation response to determine whether the hold succeeded.

- Set `BOOKING_HOLD_SECONDS` to 1–86400 (default 900). A periodic worker expires overdue holds even when Kafka is offline. A late outcome checks the database clock after locking the booking and cannot confirm expired inventory.
- With `KAFKA_BOOTSTRAP_SERVERS`, the `ps.booking.v1.saga` group reads `ps.payment.v1`. Provision those event topics and `ps.booking.v1.saga.dlq` before starting. For an isolated drill set the same `SAGA_TOPIC_PREFIX` on both producers and consumers, and use separate migrated databases. A prefix alone does not isolate unpublished outbox rows.
- The consumer validates the payment key, booking correlation, expected payment, customer, amount and currency. An authorized payment confirms all held nights. A decline cancels the booking and releases them. A cancellation after confirmation releases inventory and emits revision 3. Repeated cancellation returns the cancelled booking. Expiry and cancellation emit terminal events for Payment to compensate any late approval.
- A booking row lock serializes competing transitions. Terminal-state guards prevent repeated compensation. Kafka offsets advance after the database commits or the dead-letter broker acknowledges the source coordinates of an invalid event. Database failures retry with jitter before rejoining from committed offsets. Monitor consumer lag and investigate failures before the source retention window closes.
- Apply `make migrate` before deploying the new writer. The migration adds nullable saga fields and a partial expiry index. Earlier bookings have no automatic charge or expiry and keep the previous event format. Upgrade downstream consumers before enabling this producer. Drain writers before a rollback and roll the schema forward whenever saga data exists.

Run `make check test-integration` against disposable local dependencies to exercise two concurrent clients, idempotent replay, deadlines, broker redelivery, DLQ handling and cancellation. Examine `inventory_reservations`, `bookings` and `booking_outbox` by booking ID to trace the local transaction. The state becomes visible to another service only after publication and consumption.

## Runtime safety checks


The required GitHub pull request job runs `make check test-integration` on Java 21.
The clean compiler pass enables Error Prone and NullAway for service and test code.
Mark optional references with JSpecify `@Nullable` and handle them before use.
SpotBugs and PMD check production code alongside Checkstyle and Spotless.

The integration target runs unit and integration tests together against the migrated
database, Redis and Kafka. JaCoCo requires more than 95% line and branch coverage
across the service. Open `target/site/jacoco/index.html` to inspect missed branches.
The tests include malformed HTTP and event data, database outages and concurrent
idempotency requests. These checks reduce risk. New runtime failures still need a
regression test for the specific inputs and timing involved.

## Currency validation

The booking and availability tables reference a shared catalog. Incoming payment
events must use the same ISO 4217 code. The snapshot uses the [SIX List One XML](https://www.six-group.com/dam/download/financial-information/data-center/iso-currrency/lists/list-one.xml)
dated 2026-09-17. It includes non-fund currencies with numeric minor units.
Before upgrading, reconcile any codes outside that list. Migration validation
stops on unknown codes without silently converting historical amounts.

Refresh the catalog with a new migration and update BookingCurrencies together.
The integration suite checks the full set for agreement.

## Booking access

Install Identity’s public P-256 verification keys in `JWT_JWKS`. Booking creation, reads and cancellation require an ES256 guest bearer token. Use the subject UUID as userId. Mismatched ownership on creation returns 403. Unknown and inaccessible bookings both return 404. The database cancellation predicate checks both booking ID and customer. Availability remains public.
