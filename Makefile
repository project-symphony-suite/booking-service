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
	$(MVN) -Dtest=HttpEndpointsTest test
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
