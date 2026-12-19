COMPOSE ?= docker compose
PYTHON ?= python
CORE_PYTHON ?= $(or $(wildcard .venv/bin/python),$(PYTHON))
N ?= 10000
RUN ?= run
TOOLS := $(COMPOSE) run --rm --no-deps tools

.PHONY: up down logs status produce verify demo demo-core demo-ui kibana results benchmark checksum drift lint types test

up:
	$(COMPOSE) up --build --wait --wait-timeout 300
	$(COMPOSE) run --rm --no-deps search-init

down:
	$(COMPOSE) --profile kibana down

logs:
	$(COMPOSE) logs --tail=100 -f

status:
	$(COMPOSE) ps -a

produce:
	$(TOOLS) generate --count $(N)

verify:
	$(TOOLS) verify --run-id $(RUN)

demo:
	@running="$$($(COMPOSE) ps -q --status running enricher)" || exit $$?; \
		if [ -z "$$running" ]; then \
			printf '%s\n' 'Start the full stack with make up first. If image downloads are blocked, run make demo-core.'; \
			exit 1; \
		fi
	$(TOOLS) demo

demo-core:
	@running="$$($(COMPOSE) ps -q --status running enricher warehouse fraud)" || exit $$?; \
		if [ -n "$$running" ]; then \
			printf '%s\n' 'Compose workers are already running. Use make demo for the full stack.'; \
			exit 1; \
		fi
	@$(CORE_PYTHON) -m minibank --help >/dev/null || { printf '%s\n' 'Install Python dependencies with uv sync --locked.'; exit 1; }
	$(COMPOSE) up --pull never --no-build --wait --wait-timeout 120 kafka-init warehouse-db
	KAFKA_BOOTSTRAP_SERVERS=localhost:19092 WAREHOUSE_DSN=postgresql://minibank:minibank@127.0.0.1:5433/warehouse $(CORE_PYTHON) -m minibank demo-core

demo-ui:
	$(COMPOSE) up --pull never --no-build --wait --wait-timeout 60 kafka-ui
	@printf '\n%s\n' 'Open http://127.0.0.1:8080 to see transactions.enriched, transactions.dlq, and alerts.'

kibana:
	$(COMPOSE) up --no-build --wait --wait-timeout 180 kibana
	$(COMPOSE) --profile kibana exec -T kibana sh -s < infra/search/register-data-view.sh
	@printf '\n%s\n' 'Open http://127.0.0.1:5601/app/discover and choose Last 7 days.'

results:
	$(COMPOSE) exec -T warehouse-db psql -X -U minibank -d warehouse -P pager=off -v ON_ERROR_STOP=1 \
		-c 'SELECT trx_id, status, amount, category FROM fact_transaction ORDER BY occurred_at DESC, trx_id DESC LIMIT 10;' \
		-c "SELECT payload->>'rule' AS rule, payload->>'event_count' AS event_count, published_at FROM fraud_alert_outbox WHERE published_at IS NOT NULL ORDER BY published_at DESC, alert_id DESC LIMIT 5;"

benchmark:
	$(TOOLS) benchmark --rows $(N)

checksum:
	$(TOOLS) checksum

drift:
	$(TOOLS) drift

lint:
	$(PYTHON) -m ruff check .

types:
	$(PYTHON) -m mypy src

test:
	$(PYTHON) -m pytest -q
