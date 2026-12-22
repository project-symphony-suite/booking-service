MVN := /Users/chandrabhan/Documents/Codex/.tools/apache-maven-3.10.3/bin/mvn
OSV := /Users/chandrabhan/Documents/Codex/.tools/osv-scanner
JAVA_HOME ?= /opt/homebrew/opt/openjdk@21/libexec/openjdk.jdk/Contents/Home
export JAVA_HOME
PATH := $(JAVA_HOME)/bin:$(PATH)
.PHONY: fmt fmt-check lint typecheck test test-integration build scan check hooks run
fmt:
	$(MVN) spotless:apply
fmt-check:
	$(MVN) spotless:check
lint:
	$(MVN) checkstyle:check
typecheck:
	$(MVN) -DskipTests compile
test:
	$(MVN) test
test-integration:
	BOOKING_DATABASE_URL="$(BOOKING_DATABASE_URL)" REDIS_URL="$${REDIS_URL:-redis://127.0.0.1:6379}" $(MVN) -Dtest=IdempotencyStoreIT,BookingPersistenceIT test
build:
	$(MVN) -DskipTests package
scan:
	$(OSV) scan source -r .
	gitleaks dir . --no-banner
check: fmt-check lint typecheck test build scan
hooks:
	git config core.hooksPath .githooks
run:
	$(MVN) exec:java
DBMATE ?= dbmate
BOOKING_DATABASE_URL ?= postgres://booking:booking_local_only@localhost:5432/booking?sslmode=disable
export DATABASE_URL := $(BOOKING_DATABASE_URL)
.PHONY: migrate migrate-status migrate-new
migrate: ## Apply pending Booking PostgreSQL migrations
	$(DBMATE) --migrations-dir db/migrations --no-dump-schema migrate
migrate-status: ## Show Booking migration status
	$(DBMATE) --migrations-dir db/migrations --no-dump-schema status
migrate-new: ## Create a migration (usage: make migrate-new name=add_example)
	@test -n "$(name)" || { echo 'usage: make migrate-new name=add_example'; exit 2; }
	$(DBMATE) --migrations-dir db/migrations new $(name)
