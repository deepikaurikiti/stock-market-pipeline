# Stock Market Data Pipeline Makefile
.PHONY: help setup build up down logs clean test validate monitor

help:
	@echo "Stock Market Data Pipeline - Available Commands:"
	@echo ""
	@echo "Setup Commands:"
	@echo "  setup         - Initial setup with directory creation and permissions"
	@echo "  build         - Build all Docker images"
	@echo "  up            - Start all services"
	@echo "  down          - Stop all services"
	@echo ""
	@echo "Development Commands:"
	@echo "  logs          - View logs from all services"
	@echo "  shell         - Open shell in Airflow container"
	@echo "  db-shell      - Open PostgreSQL shell"
	@echo ""
	@echo "Maintenance Commands:"
	@echo "  clean         - Clean up containers and volumes"
	@echo "  restart       - Restart all services"
	@echo ""
	@echo "Testing Commands:"
	@echo "  test          - Run data fetcher tests"
	@echo "  validate      - Validate pipeline setup"

setup:
	@echo "Setting up Stock Market Data Pipeline..."
	@mkdir -p airflow/dags/utils airflow/logs airflow/plugins airflow/config scripts
	@chmod +x scripts/entrypoint.sh
	@chmod 777 airflow/logs
	@echo "Setup complete! Please update .env with your API keys."

build:
	@echo "Building Docker images..."
	docker-compose build --no-cache

up:
	@echo "Starting all services..."
	docker-compose up -d
	@echo "Services started. Airflow UI: http://localhost:8080 (admin/admin)"

down:
	@echo "Stopping all services..."
	docker-compose down

logs:
	docker-compose logs -f

shell:
	docker-compose exec airflow-webserver bash

db-shell:
	docker-compose exec postgres psql -U airflow -d stock_data

clean:
	@echo "Cleaning up containers and volumes..."
	docker-compose down -v
	docker system prune -f

restart:
	docker-compose restart

test:
	@echo "Running stock data fetcher tests..."
	docker-compose exec airflow-worker python /opt/airflow/dags/utils/stock_data_fetcher.py --symbols AAPL

validate:
	@echo "Validating pipeline setup..."
	@docker-compose ps
	@docker-compose exec postgres pg_isready -U airflow

quickstart: setup build up
	@echo "🚀 Pipeline started! Access: http://localhost:8080 (admin/admin)"
