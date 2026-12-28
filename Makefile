# Shortcuts for common commands. Run `make help` to see the list.

DBT      = docker compose exec airflow-scheduler /opt/airflow/dbt_venv/bin/dbt
DBT_FILE = docker compose exec -T airflow-scheduler /opt/airflow/dbt_venv/bin/dbt --quiet
DBT_DIRS = --project-dir /opt/airflow/dbt --profiles-dir /opt/airflow/dbt
STG_DIR  = dbt/models/staging

.PHONY: help up down ps build logs dbt-debug dbt-deps dbt-run dbt-test dbt-codegen dbt-snapshot

help:  ## Show available commands
	@grep -E '^[a-z-]+:.*## ' Makefile | awk -F ':.*## ' '{printf "  make %-12s %s\n", $$1, $$2}'

# ---------- Docker (local stack) ----------

up:  ## Start all services in the background
	docker compose up -d

down:  ## Stop and remove containers (keeps DB data)
	docker compose down

ps:  ## Show containers, image, created time, status
	docker compose ps -a

build:  ## Rebuild the Airflow image (after airflow.Dockerfile changes)
	docker compose build airflow-scheduler

logs:  ## Follow logs of one service: make logs S=airflow-scheduler
	@test -n "$(S)" || (echo "Usage: make logs S=<service>"; exit 1)
	docker compose logs -f --tail 100 $(S)

# ---------- dbt ----------

dbt-debug:  ## Check dbt config and DB connection
	$(DBT) debug $(DBT_DIRS)

dbt-deps:  ## Install dbt packages from dbt/packages.yml
	$(DBT) deps $(DBT_DIRS)

dbt-run:  ## Build all dbt models
	$(DBT) run $(DBT_DIRS)

dbt-test:  ## Run all dbt tests
	$(DBT) test $(DBT_DIRS)

dbt-codegen:  ## Staging skeleton: make dbt-codegen SOURCE=bronze TABLE=bts_flights
	@test -n "$(SOURCE)" -a -n "$(TABLE)" || (echo "Usage: make dbt-codegen SOURCE=<source> TABLE=<table>"; exit 1)
	@test ! -s $(STG_DIR)/stg_$(TABLE).sql || (echo "$(STG_DIR)/stg_$(TABLE).sql already exists. Not overwriting."; exit 1)
	$(DBT_FILE) run-operation codegen.generate_base_model $(DBT_DIRS) --args '{"source_name": "$(SOURCE)", "table_name": "$(TABLE)"}' > $(STG_DIR)/stg_$(TABLE).sql.tmp \
		&& mv $(STG_DIR)/stg_$(TABLE).sql.tmp $(STG_DIR)/stg_$(TABLE).sql \
		|| (rm -f $(STG_DIR)/stg_$(TABLE).sql.tmp; exit 1)
	@echo "Created $(STG_DIR)/stg_$(TABLE).sql"

dbt-snapshot: ## Record SCD2 history from sources (dbt snapshot)
	$(DBT) snapshot $(DBT_DIRS)
