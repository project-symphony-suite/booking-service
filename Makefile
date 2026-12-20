MVN := /Users/chandrabhan/Documents/Codex/.tools/apache-maven-3.10.3/bin/mvn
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
	$(MVN) -Pintegration verify
build:
	$(MVN) -DskipTests package
scan:
	gitleaks dir . --no-banner
check: fmt-check lint typecheck test build scan
hooks:
	git config core.hooksPath .githooks
run:
	$(MVN) exec:java
