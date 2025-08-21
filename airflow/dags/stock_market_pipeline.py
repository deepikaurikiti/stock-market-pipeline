import os
import sys
from datetime import datetime, timedelta
from typing import Dict, Any

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.sensors.filesystem import FileSensor
from airflow.models import Variable
from airflow.utils.dates import days_ago
from airflow.utils.task_group import TaskGroup
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook

# Add the utils directory to Python path
sys.path.append('/opt/airflow/dags/utils')

from stock_data_fetcher import StockDataFetcher, DatabaseManager

# DAG configuration
DAG_ID = 'stock_market_data_pipeline'
SCHEDULE_INTERVAL = '@hourly'  # Run every hour during market hours
MAX_ACTIVE_RUNS = 1

# Default arguments for all tasks
default_args = {
    'owner': 'data-engineering-team',
    'depends_on_past': False,
    'start_date': days_ago(1),
    'email_on_failure': True,
    'email_on_retry': False,
    'retries': 3,
    'retry_delay': timedelta(minutes=5),
    'retry_exponential_backoff': True,
    'max_retry_delay': timedelta(minutes=30),
}

# Stock symbols to fetch - can be configured via Airflow Variables
def get_stock_symbols() -> list:
    """Get stock symbols from Airflow Variables or environment"""
    try:
        # Try to get from Airflow Variables first
        symbols_var = Variable.get("stock_symbols", default_var=None)
        if symbols_var:
            return [s.strip().upper() for s in symbols_var.split(',')]
    except Exception:
        pass
    
    # Fallback to environment variable
    symbols_env = os.getenv('STOCK_SYMBOLS', 'AAPL,GOOGL,MSFT,AMZN,TSLA,NVDA,META,NFLX,AMD,INTC')
    return [s.strip().upper() for s in symbols_env.split(',')]


def check_market_hours(**context) -> bool:
    """
    Check if current time is within market hours (9:30 AM - 4:00 PM EST)
    Returns True if within market hours, False otherwise
    """
    from datetime import datetime
    import pytz
    
    # Get current time in Eastern timezone
    eastern = pytz.timezone('US/Eastern')
    now = datetime.now(eastern)
    
    # Check if it's a weekday (Monday=0, Sunday=6)
    if now.weekday() >= 5:  # Weekend
        context['task_instance'].log.info("Weekend detected, skipping market data fetch")
        return False
    
    # Check if within market hours (9:30 AM - 4:00 PM EST)
    market_open = now.replace(hour=9, minute=30, second=0, microsecond=0)
    market_close = now.replace(hour=16, minute=0, second=0, microsecond=0)
    
    if market_open <= now <= market_close:
        context['task_instance'].log.info("Within market hours, proceeding with data fetch")
        return True
    else:
        context['task_instance'].log.info("Outside market hours, skipping data fetch")
        return False


def test_database_connection(**context) -> bool:
    """Test database connectivity before starting the pipeline"""
    try:
        db_manager = DatabaseManager()
        if db_manager.test_connection():
            context['task_instance'].log.info("Database connection successful")
            return True
        else:
            raise Exception("Database connection test failed")
    except Exception as e:
        context['task_instance'].log.error(f"Database connection error: {e}")
        raise


def test_api_connectivity(**context) -> Dict[str, bool]:
    """Test API connectivity for all configured APIs"""
    import requests
    import yfinance as yf
    
    api_status = {
        'yahoo_finance': False,
        'alpha_vantage': False
    }
    
    # Test Yahoo Finance
    try:
        ticker = yf.Ticker("AAPL")
        info = ticker.info
        if info and 'symbol' in info:
            api_status['yahoo_finance'] = True
            context['task_instance'].log.info("Yahoo Finance API accessible")
    except Exception as e:
        context['task_instance'].log.warning(f"Yahoo Finance API test failed: {e}")
    
    # Test Alpha Vantage
    alpha_vantage_key = os.getenv('ALPHA_VANTAGE_API_KEY')
    if alpha_vantage_key:
        try:
            url = f"https://www.alphavantage.co/query?function=GLOBAL_QUOTE&symbol=AAPL&apikey={alpha_vantage_key}"
            response = requests.get(url, timeout=10)
            if response.status_code == 200 and 'Global Quote' in response.json():
                api_status['alpha_vantage'] = True
                context['task_instance'].log.info("Alpha Vantage API accessible")
        except Exception as e:
            context['task_instance'].log.warning(f"Alpha Vantage API test failed: {e}")
    
    # At least one API should be working
    if not any(api_status.values()):
        raise Exception("No APIs are accessible")
    
    context['task_instance'].xcom_push(key='api_status', value=api_status)
    return api_status


def fetch_stock_data_batch(**context) -> Dict[str, Any]:
    """Fetch stock data for a batch of symbols"""
    symbols = get_stock_symbols()
    
    # Split symbols into smaller batches for parallel processing
    batch_size = 5
    symbol_batch = context['params'].get('symbol_batch', symbols[:batch_size])
    
    context['task_instance'].log.info(f"Fetching data for symbols: {symbol_batch}")
    
    try:
        fetcher = StockDataFetcher()
        results = fetcher.fetch_and_store_stock_data(symbol_batch)
        
        # Log results
        context['task_instance'].log.info(f"Batch processing complete: {results}")
        
        # Push results to XCom for downstream tasks
        context['task_instance'].xcom_push(key='fetch_results', value=results)
        
        return results
        
    except Exception as e:
        context['task_instance'].log.error(f"Batch fetch failed: {e}")
        raise


def validate_data_quality(**context) -> Dict[str, Any]:
    """Validate the quality of fetched data"""
    import psycopg2
    from psycopg2.extras import RealDictCursor
    
    db_manager = DatabaseManager()
    
    validation_results = {
        'total_records_today': 0,
        'symbols_with_data': [],
        'data_quality_issues': [],
        'validation_passed': True
    }
    
    try:
        with db_manager.get_connection() as conn:
            with conn.cursor(cursor_factory=RealDictCursor) as cursor:
                # Check records inserted today
                cursor.execute("""
                    SELECT 
                        symbol,
                        COUNT(*) as record_count,
                        MIN(timestamp) as earliest_time,
                        MAX(timestamp) as latest_time,
                        AVG(close_price) as avg_price
                    FROM stock_prices 
                    WHERE DATE(created_at) = CURRENT_DATE
                    GROUP BY symbol
                    ORDER BY symbol
                """)
                
                results = cursor.fetchall()
                
                for row in results:
                    validation_results['total_records_today'] += row['record_count']
                    validation_results['symbols_with_data'].append(row['symbol'])
                    
                    # Basic data quality checks
                    if row['avg_price'] is None or row['avg_price'] <= 0:
                        validation_results['data_quality_issues'].append(
                            f"Invalid price data for {row['symbol']}"
                        )
                        validation_results['validation_passed'] = False
                
                # Check for missing data
                expected_symbols = get_stock_symbols()
                missing_symbols = set(expected_symbols) - set(validation_results['symbols_with_data'])
                
                if missing_symbols:
                    validation_results['data_quality_issues'].append(
                        f"Missing data for symbols: {list(missing_symbols)}"
                    )
                
                context['task_instance'].log.info(f"Data validation results: {validation_results}")
                
    except Exception as e:
        context['task_instance'].log.error(f"Data validation failed: {e}")
        validation_results['validation_passed'] = False
        validation_results['data_quality_issues'].append(str(e))
    
    context['task_instance'].xcom_push(key='validation_results', value=validation_results)
    return validation_results


def send_pipeline_summary(**context) -> None:
    """Send a summary of the pipeline execution"""
    # Collect results from previous tasks
    fetch_results = context['task_instance'].xcom_pull(task_ids='fetch_data_group.fetch_batch_1', key='fetch_results')
    validation_results = context['task_instance'].xcom_pull(task_ids='validate_data', key='validation_results')
    
    summary = {
        'execution_date': context['execution_date'].isoformat(),
        'dag_run_id': context['dag_run'].run_id,
        'fetch_results': fetch_results,
        'validation_results': validation_results,
        'status': 'SUCCESS' if validation_results.get('validation_passed', False) else 'WARNING'
    }
    
    context['task_instance'].log.info(f"Pipeline execution summary: {summary}")
    
    # In a production environment, you might send this to monitoring systems
    # or notification services like Slack, email, etc.


# Create the DAG
dag = DAG(
    DAG_ID,
    default_args=default_args,
    description='Automated stock market data pipeline with error handling',
    schedule_interval=SCHEDULE_INTERVAL,
    max_active_runs=MAX_ACTIVE_RUNS,
    catchup=False,
    tags=['stock-market', 'data-pipeline', 'finance'],
    doc_md=__doc__,
)

# Task 1: Check if we should run during market hours
market_hours_check = PythonOperator(
    task_id='check_market_hours',
    python_callable=check_market_hours,
    dag=dag,
    doc_md="Check if current time is within market trading hours"
)

# Task 2: Test database connectivity
test_db_task = PythonOperator(
    task_id='test_database_connection',
    python_callable=test_database_connection,
    dag=dag,
    doc_md="Verify database connectivity before pipeline execution"
)

# Task 3: Test API connectivity
test_apis_task = PythonOperator(
    task_id='test_api_connectivity',
    python_callable=test_api_connectivity,
    dag=dag,
    doc_md="Test connectivity to stock market APIs"
)

# Task 4: Ensure database table exists
create_table_task = PostgresOperator(
    task_id='ensure_table_exists',
    postgres_conn_id='postgres_default',
    sql="""
    CREATE TABLE IF NOT EXISTS stock_prices (
        id SERIAL PRIMARY KEY,
        symbol VARCHAR(10) NOT NULL,
        timestamp TIMESTAMP NOT NULL,
        open_price DECIMAL(10,4),
        high_price DECIMAL(10,4),
        low_price DECIMAL(10,4),
        close_price DECIMAL(10,4),
        volume BIGINT,
        market_cap BIGINT,
        pe_ratio DECIMAL(8,2),
        dividend_yield DECIMAL(5,4),
        fifty_two_week_high DECIMAL(10,4),
        fifty_two_week_low DECIMAL(10,4),
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
        updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
        UNIQUE(symbol, timestamp)
    );
    """,
    dag=dag,
    doc_md="Ensure the stock_prices table exists in the database"
)

# Task Group: Fetch data in parallel batches
with TaskGroup("fetch_data_group", dag=dag) as fetch_data_group:
    symbols = get_stock_symbols()
    batch_size = 5
    
    # Create multiple fetch tasks for parallel processing
    for i in range(0, len(symbols), batch_size):
        batch = symbols[i:i + batch_size]
        batch_num = (i // batch_size) + 1
        
        fetch_task = PythonOperator(
            task_id=f'fetch_batch_{batch_num}',
            python_callable=fetch_stock_data_batch,
            params={'symbol_batch': batch},
            doc_md=f"Fetch stock data for batch {batch_num}: {batch}"
        )

# Task 6: Validate data quality
validate_data_task = PythonOperator(
    task_id='validate_data',
    python_callable=validate_data_quality,
    dag=dag,
    doc_md="Validate the quality and completeness of fetched data"
)

# Task 7: Clean up old data (optional)
cleanup_old_data_task = PostgresOperator(
    task_id='cleanup_old_data',
    postgres_conn_id='postgres_default',
    sql="""
    DELETE FROM stock_prices 
    WHERE created_at < NOW() - INTERVAL '30 days'
    AND symbol NOT IN ('AAPL', 'GOOGL', 'MSFT');  -- Keep more data for major stocks
    """,
    dag=dag,
    doc_md="Clean up old stock data to manage database size"
)

# Task 8: Send pipeline summary
send_summary_task = PythonOperator(
    task_id='send_pipeline_summary',
    python_callable=send_pipeline_summary,
    trigger_rule='all_done',  # Run regardless of upstream task status
    dag=dag,
    doc_md="Send execution summary and notifications"
)

# Define task dependencies
market_hours_check >> [test_db_task, test_apis_task]
[test_db_task, test_apis_task] >> create_table_task
create_table_task >> fetch_data_group
fetch_data_group >> validate_data_task
validate_data_task >> cleanup_old_data_task
cleanup_old_data_task >> send_summary_task
