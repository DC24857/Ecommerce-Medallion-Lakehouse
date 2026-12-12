# E-commerce Medallion Lakehouse - Makefile
# Common development and operations commands

.PHONY: help up down logs clean test lint dbt-run dbt-test dbt-docs generate-data

# Default target
help:
	@echo "E-commerce Medallion Lakehouse - Available Commands:"
	@echo ""
	@echo "Infrastructure:"
	@echo "  make up           - Start all services (PostgreSQL, Airflow)"
	@echo "  make down         - Stop all services"
	@echo "  make logs         - View service logs"
	@echo "  make clean        - Remove all containers and volumes"
	@echo ""
	@echo "Data Generation:"
	@echo "  make generate-data - Generate Bronze layer synthetic data"
	@echo ""
	@echo "dbt Commands:"
	@echo "  make dbt-deps     - Install dbt packages"
	@echo "  make dbt-debug    - Test dbt connection"
	@echo "  make dbt-run      - Run all dbt models"
	@echo "  make dbt-run-silver - Run Silver layer models only"
	@echo "  make dbt-run-gold - Run Gold layer models only"
	@echo "  make dbt-test     - Run all dbt tests"
	@echo "  make dbt-docs     - Generate and serve dbt documentation"
	@echo ""
	@echo "Development:"
	@echo "  make install      - Install Python dependencies"
	@echo "  make lint         - Run linting (sqlfluff, ruff)"
	@echo "  make test         - Run all tests"
	@echo "  make format       - Format code (sqlfluff fix, ruff format)"

# Infrastructure
up:
	docker compose up -d
	@echo "Waiting for services to be healthy..."
	@sleep 10
	@docker compose ps

down:
	docker compose down

logs:
	docker compose logs -f --tail=100

clean:
	docker compose down -v --remove-orphans
	docker system prune -f

# Data Generation
generate-data:
	docker compose exec airflow-webserver python /opt/airflow/scripts/generate_bronze_data.py

# dbt Commands
dbt-deps:
	docker compose exec dbt dbt deps

dbt-debug:
	docker compose exec dbt dbt debug

dbt-run:
	docker compose exec dbt dbt run

dbt-run-silver:
	docker compose exec dbt dbt run --select tag:silver

dbt-run-gold:
	docker compose exec dbt dbt run --select tag:gold

dbt-test:
	docker compose exec dbt dbt test

dbt-test-silver:
	docker compose exec dbt dbt test --select tag:silver

dbt-test-gold:
	docker compose exec dbt dbt test --select tag:gold

dbt-docs:
	docker compose exec dbt dbt docs generate && dbt docs serve --port 8081

dbt-fresh:
	docker compose exec dbt dbt clean && dbt deps && dbt run && dbt test

# Development
install:
	pip install -r requirements.txt
	pre-commit install

lint:
	sqlfluff lint dbt/models/ --rules L001,L003,L004,L006,L010,L014,L016,L019,L027,L030,L031,L034,L036,L039,L044,L045,L047,L049,L050,L051,L053,L056,L058,L059,L061,L062,L063,L064
	ruff check scripts/ dbt/macros/

format:
	sqlfluff fix dbt/models/ --rules L001,L003,L004,L006,L010,L014,L016,L019,L027,L030,L031,L034,L036,L039,L044,L045,L047,L049,L050,L051,L053,L056,L058,L059,L061,L062,L063,L064
	ruff format scripts/ dbt/macros/

test:
	@echo "Running dbt tests..."
	docker compose exec dbt dbt test
	@echo "Running Python tests..."
	pytest tests/ -v

# Quick start - full pipeline
quickstart: up generate-data dbt-deps dbt-run dbt-test
	@echo ""
	@echo "✅ Quickstart complete!"
	@echo "   Airflow UI: http://localhost:8080"
	@echo "   dbt Docs:   Run 'make dbt-docs' to serve"
	@echo "   PostgreSQL: localhost:5432 (airflow/airflow/ecommerce_dw)"

# CI simulation
ci: lint dbt-deps dbt-debug dbt-run dbt-test
	@echo "✅ CI checks passed!"