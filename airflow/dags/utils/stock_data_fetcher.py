import os
import sys
import json
import time
import logging
from datetime import datetime, timezone
from typing import Dict, List, Optional, Tuple, Any
import requests
import pandas as pd
import psycopg2
from psycopg2.extras import RealDictCursor
from tenacity import retry, stop_after_attempt, wait_exponential
import yfinance as yf

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class DatabaseManager:
    """Handles PostgreSQL database operations"""
    
    def __init__(self):
        self.db_config = {
            'host': os.getenv('DB_HOST', 'postgres'),
            'port': os.getenv('DB_PORT', '5432'),
            'database': os.getenv('DB_NAME', 'stock_data'),
            'user': os.getenv('DB_USER', 'airflow'),
            'password': os.getenv('DB_PASSWORD', 'airflow')
        }
        
    @retry(stop=stop_after_attempt(3), wait=wait_exponential(multiplier=1, min=4, max=10))
    def get_connection(self):
        """Get database connection with retry logic"""
        try:
            conn = psycopg2.connect(**self.db_config)
            return conn
        except Exception as e:
            logger.error(f"Database connection failed: {e}")
            raise
    
    def test_connection(self) -> bool:
        """Test database connectivity"""
        try:
            with self.get_connection() as conn:
                with conn.cursor() as cursor:
                    cursor.execute("SELECT 1")
                    return True
        except Exception as e:
            logger.error(f"Database connection test failed: {e}")
            return False
    
    def create_table_if_not_exists(self):
        """Create stock_prices table if it doesn't exist"""
        create_table_sql = """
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
        """
        try:
            with self.get_connection() as conn:
                with conn.cursor() as cursor:
                    cursor.execute(create_table_sql)
                    conn.commit()
                    logger.info("Table creation verified")
        except Exception as e:
            logger.error(f"Table creation failed: {e}")
            raise
    
    def upsert_stock_data(self, stock_data: List[Dict[str, Any]]) -> int:
        """
        Insert or update stock data using PostgreSQL UPSERT
        Returns number of rows affected
        """
        if not stock_data:
            logger.warning("No stock data to insert")
            return 0
            
        upsert_sql = """
        INSERT INTO stock_prices (
            symbol, timestamp, open_price, high_price, low_price, close_price,
            volume, market_cap, pe_ratio, dividend_yield, fifty_two_week_high, fifty_two_week_low
        ) VALUES (
            %(symbol)s, %(timestamp)s, %(open_price)s, %(high_price)s, %(low_price)s, %(close_price)s,
            %(volume)s, %(market_cap)s, %(pe_ratio)s, %(dividend_yield)s, %(fifty_two_week_high)s, %(fifty_two_week_low)s
        )
        ON CONFLICT (symbol, timestamp) 
        DO UPDATE SET
            open_price = EXCLUDED.open_price,
            high_price = EXCLUDED.high_price,
            low_price = EXCLUDED.low_price,
            close_price = EXCLUDED.close_price,
            volume = EXCLUDED.volume,
            market_cap = EXCLUDED.market_cap,
            pe_ratio = EXCLUDED.pe_ratio,
            dividend_yield = EXCLUDED.dividend_yield,
            fifty_two_week_high = EXCLUDED.fifty_two_week_high,
            fifty_two_week_low = EXCLUDED.fifty_two_week_low,
            updated_at = CURRENT_TIMESTAMP
        """
        
        try:
            with self.get_connection() as conn:
                with conn.cursor() as cursor:
                    cursor.executemany(upsert_sql, stock_data)
                    rows_affected = cursor.rowcount
                    conn.commit()
                    logger.info(f"Successfully upserted {rows_affected} rows")
                    return rows_affected
        except Exception as e:
            logger.error(f"Database upsert failed: {e}")
            raise


class AlphaVantageAPI:
    """Handles Alpha Vantage API interactions"""
    
    def __init__(self):
        self.api_key = os.getenv('ALPHA_VANTAGE_API_KEY')
        self.base_url = 'https://www.alphavantage.co/query'
        
        if not self.api_key:
            logger.warning("Alpha Vantage API key not found")
    
    @retry(stop=stop_after_attempt(3), wait=wait_exponential(multiplier=1, min=4, max=10))
    def fetch_stock_data(self, symbol: str) -> Optional[Dict]:
        """Fetch intraday stock data from Alpha Vantage"""
        if not self.api_key:
            logger.error("Alpha Vantage API key is required")
            return None
            
        params = {
            'function': 'TIME_SERIES_INTRADAY',
            'symbol': symbol,
            'interval': '60min',
            'apikey': self.api_key,
            'outputsize': 'compact'
        }
        
        try:
            response = requests.get(self.base_url, params=params, timeout=30)
            response.raise_for_status()
            
            data = response.json()
            
            # Check for API errors
            if 'Error Message' in data:
                logger.error(f"Alpha Vantage API error: {data['Error Message']}")
                return None
            
            if 'Note' in data:
                logger.warning(f"Alpha Vantage API note: {data['Note']}")
                return None
                
            return data
            
        except requests.exceptions.RequestException as e:
            logger.error(f"Alpha Vantage API request failed for {symbol}: {e}")
            return None
        except json.JSONDecodeError as e:
            logger.error(f"Failed to decode Alpha Vantage JSON response: {e}")
            return None
    
    def parse_alpha_vantage_data(self, data: Dict, symbol: str) -> List[Dict[str, Any]]:
        """Parse Alpha Vantage API response into database format"""
        if not data:
            return []
            
        time_series_key = 'Time Series (60min)'
        if time_series_key not in data:
            logger.error(f"No time series data found for {symbol}")
            return []
        
        time_series = data[time_series_key]
        parsed_data = []
        
        for timestamp_str, values in time_series.items():
            try:
                # Parse timestamp
                timestamp = datetime.strptime(timestamp_str, '%Y-%m-%d %H:%M:%S')
                timestamp = timestamp.replace(tzinfo=timezone.utc)
                
                # Extract price data
                stock_record = {
                    'symbol': symbol.upper(),
                    'timestamp': timestamp,
                    'open_price': float(values.get('1. open', 0)),
                    'high_price': float(values.get('2. high', 0)),
                    'low_price': float(values.get('3. low', 0)),
                    'close_price': float(values.get('4. close', 0)),
                    'volume': int(values.get('5. volume', 0)),
                    'market_cap': None,  # Not available in intraday data
                    'pe_ratio': None,    # Not available in intraday data
                    'dividend_yield': None,  # Not available in intraday data
                    'fifty_two_week_high': None,  # Not available in intraday data
                    'fifty_two_week_low': None    # Not available in intraday data
                }
                
                parsed_data.append(stock_record)
                
            except (ValueError, KeyError) as e:
                logger.warning(f"Error parsing data point for {symbol} at {timestamp_str}: {e}")
                continue
        
        logger.info(f"Parsed {len(parsed_data)} records for {symbol}")
        return parsed_data


class YahooFinanceAPI:
    """Handles Yahoo Finance API interactions using yfinance"""
    
    @retry(stop=stop_after_attempt(3), wait=wait_exponential(multiplier=1, min=4, max=10))
    def fetch_stock_data(self, symbol: str, period: str = '1d') -> Optional[Tuple[pd.DataFrame, Dict]]:
        """Fetch stock data from Yahoo Finance"""
        try:
            ticker = yf.Ticker(symbol)
            
            # Get historical data
            hist_data = ticker.history(period=period, interval='1h')
            
            # Get additional info
            info = ticker.info
            
            if hist_data.empty:
                logger.warning(f"No historical data found for {symbol}")
                return None
                
            return hist_data, info
            
        except Exception as e:
            logger.error(f"Yahoo Finance API request failed for {symbol}: {e}")
            return None
    
    def parse_yahoo_finance_data(self, hist_data: pd.DataFrame, info: Dict, symbol: str) -> List[Dict[str, Any]]:
        """Parse Yahoo Finance data into database format"""
        if hist_data.empty:
            return []
            
        parsed_data = []
        
        for timestamp, row in hist_data.iterrows():
            try:
                # Ensure timezone-aware timestamp
                if timestamp.tz is None:
                    timestamp = timestamp.replace(tzinfo=timezone.utc)
                else:
                    timestamp = timestamp.astimezone(timezone.utc)
                
                # Extract additional info with safe fallbacks
                market_cap = info.get('marketCap')
                pe_ratio = info.get('trailingPE')
                dividend_yield = info.get('dividendYield')
                fifty_two_week_high = info.get('fiftyTwoWeekHigh')
                fifty_two_week_low = info.get('fiftyTwoWeekLow')
                
                stock_record = {
                    'symbol': symbol.upper(),
                    'timestamp': timestamp,
                    'open_price': float(row['Open']) if pd.notna(row['Open']) else None,
                    'high_price': float(row['High']) if pd.notna(row['High']) else None,
                    'low_price': float(row['Low']) if pd.notna(row['Low']) else None,
                    'close_price': float(row['Close']) if pd.notna(row['Close']) else None,
                    'volume': int(row['Volume']) if pd.notna(row['Volume']) else None,
                    'market_cap': int(market_cap) if market_cap else None,
                    'pe_ratio': float(pe_ratio) if pe_ratio else None,
                    'dividend_yield': float(dividend_yield) if dividend_yield else None,
                    'fifty_two_week_high': float(fifty_two_week_high) if fifty_two_week_high else None,
                    'fifty_two_week_low': float(fifty_two_week_low) if fifty_two_week_low else None
                }
                
                parsed_data.append(stock_record)
                
            except (ValueError, KeyError) as e:
                logger.warning(f"Error parsing data point for {symbol} at {timestamp}: {e}")
                continue
        
        logger.info(f"Parsed {len(parsed_data)} records for {symbol}")
        return parsed_data


class StockDataFetcher:
    """Main class that orchestrates stock data fetching and storage"""
    
    def __init__(self):
        self.db_manager = DatabaseManager()
        self.alpha_vantage = AlphaVantageAPI()
        self.yahoo_finance = YahooFinanceAPI()
        
        # Default stock symbols to fetch
        self.default_symbols = ['AAPL', 'GOOGL', 'MSFT', 'AMZN', 'TSLA']
    
    def fetch_and_store_stock_data(self, symbols: List[str] = None) -> Dict[str, Any]:
        """
        Main method to fetch and store stock data
        Returns a summary of the operation
        """
        if symbols is None:
            symbols = self.default_symbols
            
        # Test database connection
        if not self.db_manager.test_connection():
            raise Exception("Database connection failed")
        
        # Ensure table exists
        self.db_manager.create_table_if_not_exists()
        
        results = {
            'symbols_processed': [],
            'symbols_failed': [],
            'total_records_inserted': 0,
            'errors': []
        }
        
        for symbol in symbols:
            try:
                logger.info(f"Processing symbol: {symbol}")
                
                # Try Yahoo Finance first (more reliable and doesn't require API key)
                stock_data = self._fetch_from_yahoo_finance(symbol)
                
                # If Yahoo Finance fails, try Alpha Vantage as fallback
                if not stock_data:
                    logger.info(f"Yahoo Finance failed for {symbol}, trying Alpha Vantage")
                    stock_data = self._fetch_from_alpha_vantage(symbol)
                
                if stock_data:
                    # Store data in database
                    rows_inserted = self.db_manager.upsert_stock_data(stock_data)
                    
                    results['symbols_processed'].append(symbol)
                    results['total_records_inserted'] += rows_inserted
                    
                    logger.info(f"Successfully processed {symbol}: {rows_inserted} records")
                    
                    # Rate limiting - be respectful to APIs
                    time.sleep(1)
                else:
                    logger.warning(f"No data retrieved for {symbol}")
                    results['symbols_failed'].append(symbol)
                    
            except Exception as e:
                error_msg = f"Failed to process {symbol}: {str(e)}"
                logger.error(error_msg)
                results['symbols_failed'].append(symbol)
                results['errors'].append(error_msg)
        
        return results
    
    def _fetch_from_yahoo_finance(self, symbol: str) -> List[Dict[str, Any]]:
        """Fetch data from Yahoo Finance"""
        try:
            result = self.yahoo_finance.fetch_stock_data(symbol)
            if result:
                hist_data, info = result
                return self.yahoo_finance.parse_yahoo_finance_data(hist_data, info, symbol)
            return []
        except Exception as e:
            logger.error(f"Yahoo Finance fetch failed for {symbol}: {e}")
            return []
    
    def _fetch_from_alpha_vantage(self, symbol: str) -> List[Dict[str, Any]]:
        """Fetch data from Alpha Vantage"""
        try:
            data = self.alpha_vantage.fetch_stock_data(symbol)
            if data:
                return self.alpha_vantage.parse_alpha_vantage_data(data, symbol)
            return []
        except Exception as e:
            logger.error(f"Alpha Vantage fetch failed for {symbol}: {e}")
            return []
    
    def get_stock_symbols_from_config(self) -> List[str]:
        """Get stock symbols from environment variable or use defaults"""
        symbols_env = os.getenv('STOCK_SYMBOLS', '')
        if symbols_env:
            return [s.strip().upper() for s in symbols_env.split(',')]
        return self.default_symbols


def main():
    """Main function for standalone execution"""
    import argparse
    
    parser = argparse.ArgumentParser(description='Fetch stock market data')
    parser.add_argument('--symbols', nargs='+', default=None,
                       help='Stock symbols to fetch (e.g., AAPL GOOGL MSFT)')
    
    args = parser.parse_args()
    
    try:
        fetcher = StockDataFetcher()
        
        symbols = args.symbols if args.symbols else fetcher.get_stock_symbols_from_config()
        
        logger.info(f"Starting stock data fetch for symbols: {symbols}")
        results = fetcher.fetch_and_store_stock_data(symbols)
        
        logger.info("=== FETCH SUMMARY ===")
        logger.info(f"Symbols processed: {results['symbols_processed']}")
        logger.info(f"Symbols failed: {results['symbols_failed']}")
        logger.info(f"Total records inserted: {results['total_records_inserted']}")
        
        if results['errors']:
            logger.error("Errors encountered:")
            for error in results['errors']:
                logger.error(f"  - {error}")
        
        # Return appropriate exit code
        sys.exit(0 if not results['symbols_failed'] else 1)
        
    except Exception as e:
        logger.error(f"Critical error: {e}")
        sys.exit(1)


if __name__ == "__main__":
    main()
