TOOLS ?= ../../.tools
MVN ?= $(or $(wildcard $(TOOLS)/apache-maven-3.10.3/bin/mvn),mvn)
OSV ?= $(or $(wildcard $(TOOLS)/osv-scanner),osv-scanner)
ifneq ($(wildcard /opt/homebrew/opt/openjdk@21),)
JAVA_HOME ?= /opt/homebrew/opt/openjdk@21/libexec/openjdk.jdk/Contents/Home
endif
ifdef JAVA_HOME
export JAVA_HOME
PATH := $(JAVA_HOME)/bin:$(PATH)
endif
.PHONY: fmt fmt-check lint typecheck test test-integration build scan check hooks run
fmt:
	$(MVN) spotless:apply
fmt-check:
	$(MVN) spotless:check
lint:
	$(MVN) checkstyle:check pmd:check
typecheck:
	$(MVN) clean compile spotbugs:check
test:
	$(MVN) test
test-integration:
	BOOKING_DATABASE_URL="$(BOOKING_DATABASE_URL)" REDIS_URL="$${REDIS_URL:-redis://127.0.0.1:6379}" $(MVN) jacoco:prepare-agent '-Dtest=*Test,*IT' test jacoco:report jacoco:check
	test -s target/site/jacoco/jacoco.xml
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

.PHONY: scan-image
scan-image:
	docker build $(BUILD_SETTINGS) -t booking-service:quality .
	@set -eu; tmp=$$(mktemp -d); trap 'rm -f "$$tmp/image.tar"; rmdir "$$tmp"' EXIT; \
	  docker save -o "$$tmp/image.tar" booking-service:quality; \
	  docker run --rm -v "$$tmp:/scan:ro" -v project-symphony-pr-trivy:/root/.cache/trivy aquasec/trivy:0.69.3 image --timeout 20m --no-progress --input /scan/image.tar --scanners vuln --severity HIGH,CRITICAL --exit-code 1
