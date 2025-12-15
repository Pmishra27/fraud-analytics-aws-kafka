SHELL := /bin/bash

.PHONY: help install run-serving lint fmt docker-build terraform-init terraform-plan terraform-apply terraform-destroy airflow-up

help:
	@echo "Targets:"
	@echo "  install            Install Python deps"
	@echo "  run-serving        Start FastAPI scoring service"
	@echo "  docker-build       Build serving image"
	@echo "  terraform-init     Init Terraform (infra/terraform)"
	@echo "  terraform-plan     Terraform plan"
	@echo "  terraform-apply    Terraform apply"
	@echo "  terraform-destroy  Terraform destroy"
	@echo "  airflow-up         Run local Airflow (docker-compose placeholder)"

install:
	pip install -r requirements.txt

run-serving:
	uvicorn serving.app:app --host 0.0.0.0 --port 8080 --reload

docker-build:
	docker build -t fraud-serving:dev -f serving/Dockerfile .

terraform-init:
	cd infra/terraform && terraform init

terraform-plan:
	cd infra/terraform && terraform plan

terraform-apply:
	cd infra/terraform && terraform apply -auto-approve

terraform-destroy:
	cd infra/terraform && terraform destroy -auto-approve

airflow-up:
	@echo "Add your docker-compose or MWAA configuration here."
# =============================
# Fraud Analytics — Makefile
# =============================
SHELL := /bin/bash
DC := docker compose
ENV_FILE := .env

# Default service for logs target (override: `make logs S=mlflow`)
S ?= ui

.PHONY: help check-env install install-dev fmt lint \
        up infra up-app down restart ps logs build nuke \
        topics seed psql redis-cli cypher-shell \
        run-serving docker-build simulate \
        mlflow-open mlflow-shell

help:
	@echo ""
	@echo "Fraud Analytics — common tasks"
	@echo "--------------------------------"
	@echo "make up            : Start full stack (infra + app)"
	@echo "make infra         : Start infra only (zk,kafka,redis,postgres,neo4j,mlflow)"
	@echo "make up-app        : Start app layer (rules_api,risk_orchestrator,alert_proxy,ui)"
	@echo "make topics        : Create Kafka topics (runs kafka-init one-shot)"
	@echo "make seed          : Seed Postgres (runs init/sql/*.sql)"
	@echo "make ps            : Show running containers"
	@echo "make logs S=ui     : Tail logs for a service (default S=$(S))"
	@echo "make restart       : Restart all services"
	@echo "make down          : Stop and keep volumes"
	@echo "make nuke          : Stop and REMOVE volumes (⚠ data loss)"
	@echo "make build         : Rebuild app images"
	@echo "make install       : pip install -r requirements.txt (repo root)"
	@echo "make install-dev   : Install dev tools (ruff, black)"
	@echo "make fmt           : Format python via black"
	@echo "make lint          : Lint via ruff"
	@echo "make run-serving   : Run local FastAPI (serving.app:app) on :8080"
	@echo "make simulate      : Run example producer (edit args inside target)"
	@echo "make psql          : Open psql into Postgres container"
	@echo "make redis-cli     : Open redis-cli into Redis container"
	@echo "make cypher-shell  : Open Neo4j cypher-shell"
	@echo "make mlflow-open   : Prints MLflow DB path & UI link"
	@echo "make mlflow-shell  : Shell into mlflow container"
	@echo ""

check-env:
	@test -f $(ENV_FILE) || (echo "❌ $(ENV_FILE) not found. Copy .env.example to .env and fill values."; exit 1)
	@$(DC) config >/dev/null

# ----------------
# Local utilities
# ----------------
install:
	pip install -r requirements.txt

install-dev:
	python -m pip install --upgrade pip
	pip install black==24.8.0 ruff==0.6.9

fmt:
	black .

lint:
	ruff check .

# ----------------
# Docker Compose
# ----------------
infra: check-env
	$(DC) up -d zookeeper kafka redis postgres neo4j mlflow

up: check-env
	$(DC) up -d

up-app: check-env
	$(DC) up -d rules_api risk_orchestrator alert_proxy ui

down:
	$(DC) down

nuke:
	$(DC) down -v --remove-orphans

restart:
	$(DC) restart

ps:
	$(DC) ps

logs:
	$(DC) logs -f --tail=200 $(S)

build:
	$(DC) build --no-cache

topics: check-env
	$(DC) up --exit-code-from kafka-init kafka-init

seed: check-env
	# Runs all SQL in init/sql on first boot automatically, but you can re-run the main seed:
	$(DC) exec -T postgres psql -U $$POSTGRES_USER -d $$POSTGRES_DB -f /docker-entrypoint-initdb.d/001_edd_casebook.sql

# ----------------
# DB/broker CLIs
# ----------------
psql:
	$(DC) exec -it postgres psql -U $$POSTGRES_USER -d $$POSTGRES_DB

redis-cli:
	$(DC) exec -it redis redis-cli

cypher-shell:
	# Password is taken from NEO4J_AUTH=neo4j/<pass>
	$(DC) exec -it neo4j cypher-shell -u neo4j -p $$(echo $$NEO4J_AUTH | cut -d/ -f2)

mlflow-shell:
	$(DC) exec -it mlflow-tracking sh

mlflow-open:
	@echo "MLflow UI  : http://localhost:5000"
	@echo "SQLite file: ./mlflow-data/mlflow.db (if using bind mount) or in mlflow-data volume if named"

# ----------------
# Your existing local service
# ----------------
run-serving:
	uvicorn serving.app:app --host 0.0.0.0 --port 8080 --reload

docker-build:
	docker build -t fraud-serving:dev -f serving/Dockerfile .

# ----------------
# Demo producer
# ----------------
simulate:
	# Edit args as needed; assumes local Python runner outside containers
	python3 simulation/send_payment.py --rate 10 --limit 200 --bootstrap $$KAFKA_BOOTSTRAP --topic $$PAYMENTS_TOPIC
