# Everything runs from the repository root. AWS credentials come from the
# environment: AWS_PROFILE=my-profile make up
TF      := terraform -chdir=deploy/terraform
COMPOSE := docker compose
LOCAL   := $(COMPOSE) -f compose.yaml -f compose.local.yaml
# Load generator settings: make load REPORTS=16 DURATION=40m
REPORTS  ?= 12
WRITERS  ?= 4
READERS  ?= 8
DURATION ?= 0
THINK    ?= 0s
MAX_ORDER ?= 2000000
# How long make local-failover keeps the local database down.
DOWN     ?= 20

DB_ID = $(shell grep '^DB_INSTANCE_ID=' .env 2>/dev/null | cut -d= -f2)
REGION = $(shell grep '^AWS_REGION=' .env 2>/dev/null | cut -d= -f2)

.PHONY: up infra stack wait urls load watch failover local local-failover annotate logs stats stop destroy down test

## up: RDS (terraform) + API, Prometheus, Grafana and Jaeger (docker compose)
up: infra stack wait urls

## infra: create the Multi-AZ RDS PostgreSQL and write .env and scaler-policy/
infra:
	$(TF) init -input=false
	$(TF) apply -input=false $(if $(AUTO_APPROVE),-auto-approve)

## stack: build and start the API and the observability stack against RDS
stack:
	@test -f .env || { echo "no .env: run 'make infra' first"; exit 1; }
	$(COMPOSE) up -d --build api prometheus grafana jaeger

## local: the same stack against a PostgreSQL container (no AWS)
local:
	$(LOCAL) up -d --build api prometheus grafana jaeger
	@$(MAKE) --no-print-directory wait urls

## wait: wait until the API answers (the first start seeds the data)
wait:
	@echo "waiting for the API (the first start seeds the orders)..."
	@until curl -fsS localhost:8080/readyz >/dev/null 2>&1; do sleep 3; done
	@echo "API ready"

urls:
	@echo "API      http://localhost:8080/stats"
	@echo "Grafana  http://localhost:3000   (dashboard: Orders API, no login)"
	@echo "Jaeger   http://localhost:16686  (service orders-api)"

## load: run the load generator (Ctrl-C to stop)
load: wait
	$(COMPOSE) --profile load run --rm loadgen \
		-reports $(REPORTS) -writers $(WRITERS) -readers $(READERS) -duration $(DURATION) -think $(THINK) -max-order $(MAX_ORDER)

## watch: follow class, status, AZ, CPU and the autoscaler alarm (RDS)
watch:
	./scripts/watch.sh

## failover: force a Multi-AZ failover of the RDS instance (no class change)
failover:
	@test -n "$(DB_ID)" || { echo "no .env: run 'make infra' first"; exit 1; }
	@$(MAKE) --no-print-directory annotate TEXT="forced failover of $(DB_ID)"
	aws rds reboot-db-instance --region $(REGION) --db-instance-identifier $(DB_ID) --force-failover \
		--query 'DBInstance.DBInstanceStatus' --output text

## local-failover: stop the local database for DOWN seconds, then start it
local-failover:
	@$(MAKE) --no-print-directory annotate TEXT="local database stopped for $(DOWN)s"
	$(LOCAL) stop postgres
	sleep $(DOWN)
	$(LOCAL) start postgres

## annotate: mark the Grafana dashboard, e.g. make annotate TEXT="class change"
annotate:
	@curl -fsS -X POST localhost:3000/api/annotations -H 'Content-Type: application/json' \
		-d '{"dashboardUID":"orders-api","tags":["demo"],"text":"$(TEXT)"}' >/dev/null \
		&& echo "annotated: $(TEXT)" || echo "Grafana not reachable, no annotation"

logs:
	$(COMPOSE) logs -f api

stats:
	@curl -fsS localhost:8080/stats; echo

## stop: stop every container (keeps the RDS instance and the volumes)
stop:
	$(LOCAL) --profile load down

## destroy: stop the containers and delete the RDS instance (stops the AWS cost)
destroy down: stop
	$(TF) destroy -input=false $(if $(AUTO_APPROVE),-auto-approve)

test:
	go test ./...
