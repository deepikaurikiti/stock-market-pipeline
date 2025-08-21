# Stock Market Data Pipeline

A Dockerized data pipeline using Apache Airflow to fetch, process, and store stock market data.

## Quick Start

```bash
# 1. Update .env with your Alpha Vantage API key
# 2. Start the pipeline
make up

# 3. Access Airflow UI
# http://localhost:8080 (admin/admin)
```

## Commands

- `make up` - Start all services
- `make down` - Stop all services  
- `make logs` - View logs
- `make test` - Test data fetching
- `make clean` - Clean up everything

## Configuration

Update `.env` file with:
- `ALPHA_VANTAGE_API_KEY` - Your API key from Alpha Vantage
- `STOCK_SYMBOLS` - Comma-separated stock symbols to monitor

## Services

- Airflow UI: http://localhost:8080
- Flower (Celery): http://localhost:5555
- PostgreSQL: localhost:5432

For detailed documentation, see the full README in the repository.
