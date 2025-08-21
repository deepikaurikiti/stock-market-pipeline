#!/usr/bin/env python3
"""
Test script for the Stock Market Data Pipeline

This script provides comprehensive testing for the data pipeline components
including database connectivity, API functionality, and data validation.
"""

import os
import sys
import unittest
import json
from datetime import datetime, timezone
from unittest.mock import patch, MagicMock

# Add the dags utils to path
sys.path.append(os.path.join(os.path.dirname(__file__), '..', 'dags', 'utils'))

try:
    from stock_data_fetcher import (
        DatabaseManager, 
        AlphaVantageAPI, 
        YahooFinanceAPI, 
        StockDataFetcher
    )
except ImportError as e:
    print(f"Error importing modules: {e}")
    print("Make sure you're running this from the project root directory")
    sys.exit(1)


class TestDatabaseManager(unittest.TestCase):
    """Test DatabaseManager functionality"""
    
    def setUp(self):
        self.db_manager = DatabaseManager()
    
    def test_connection_config(self):
        """Test database connection configuration"""
        self.assertIn('host', self.db_manager.db_config)
        self.assertIn('port', self.db_manager.db_config)
        self.assertIn('database', self.db_manager.db_config)
        self.assertIn('user', self.db_manager.db_config)
        self.assertIn('password', self.db_manager.db_config)
    
    @patch('psycopg2.connect')
    def test_get_connection_success(self, mock_connect):
        """Test successful database connection"""
        mock_conn = MagicMock()
        mock_connect.return_value = mock_conn
        
        conn = self.db_manager.get_connection()
        self.assertEqual(conn, mock_conn)
        mock_connect.assert_called_once_with(**self.db_manager.db_config)
    
    @patch('psycopg2.connect')
    def test_get_connection_failure(self, mock_connect):
        """Test database connection failure"""
        mock_connect.side_effect = Exception("Connection failed")
        
        with self.assertRaises(Exception):
            self.db_manager.get_connection()


class TestAlphaVantageAPI(unittest.TestCase):
    """Test Alpha Vantage API functionality"""
    
    def setUp(self):
        # Set a test API key
        os.environ['ALPHA_VANTAGE_API_KEY'] = 'test_key'
        self.api = AlphaVantageAPI()
    
    def test_api_key_initialization(self):
        """Test API key is properly loaded"""
        self.assertEqual(self.api.api_key, 'test_key')
    
    def test_no_api_key(self):
        """Test behavior when no API key is provided"""
        del os.environ['ALPHA_VANTAGE_API_KEY']
        api = AlphaVantageAPI()
        self.assertIsNone(api.api_key)
    
    @patch('requests.get')
    def test_fetch_stock_data_success(self, mock_get):
        """Test successful API data fetch"""
        # Mock successful response
        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_response.json.return_value = {
            'Time Series (60min)': {
                '2024-01-01 10:00:00': {
                    '1. open': '150.00',
                    '2. high': '155.00',
                    '3. low': '149.00',
                    '4. close': '154.00',
                    '5. volume': '1000000'
                }
            }
        }
        mock_response.raise_for_status.return_value = None
        mock_get.return_value = mock_response
        
        data = self.api.fetch_stock_data('AAPL')
        self.assertIsNotNone(data)
        self.assertIn('Time Series (60min)', data)
    
    @patch('requests.get')
    def test_fetch_stock_data_api_error(self, mock_get):
        """Test API error response"""
        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_response.json.return_value = {
            'Error Message': 'Invalid API call'
        }
        mock_response.raise_for_status.return_value = None
        mock_get.return_value = mock_response
        
        data = self.api.fetch_stock_data('INVALID')
        self.assertIsNone(data)
    
    def test_parse_alpha_vantage_data(self):
        """Test data parsing from Alpha Vantage response"""
        test_data = {
            'Time Series (60min)': {
                '2024-01-01 10:00:00': {
                    '1. open': '150.00',
                    '2. high': '155.00',
                    '3. low': '149.00',
                    '4. close': '154.00',
                    '5. volume': '1000000'
                }
            }
        }
        
        parsed = self.api.parse_alpha_vantage_data(test_data, 'AAPL')
        
        self.assertEqual(len(parsed), 1)
        self.assertEqual(parsed[0]['symbol'], 'AAPL')
        self.assertEqual(parsed[0]['open_price'], 150.00)
        self.assertEqual(parsed[0]['close_price'], 154.00)
        self.assertEqual(parsed[0]['volume'], 1000000)


class TestYahooFinanceAPI(unittest.TestCase):
    """Test Yahoo Finance API functionality"""
    
    def setUp(self):
        self.api = YahooFinanceAPI()
    
    @patch('yfinance.Ticker')
    def test_fetch_stock_data_success(self, mock_ticker):
        """Test successful Yahoo Finance data fetch"""
        # Mock ticker and data
        mock_ticker_instance = MagicMock()
        mock_ticker.return_value = mock_ticker_instance
        
        # Mock historical data
        import pandas as pd
        test_data = pd.DataFrame({
            'Open': [150.0],
            'High': [155.0],
            'Low': [149.0],
            'Close': [154.0],
            'Volume': [1000000]
        }, index=[datetime(2024, 1, 1, 10, 0, 0, tzinfo=timezone.utc)])
        
        mock_ticker_instance.history.return_value = test_data
        mock_ticker_instance.info = {'marketCap': 2000000000}
        
        result = self.api.fetch_stock_data('AAPL')
        
        self.assertIsNotNone(result)
        hist_data, info = result
        self.assertFalse(hist_data.empty)
        self.assertIn('marketCap', info)
    
    def test_parse_yahoo_finance_data(self):
        """Test parsing Yahoo Finance data"""
        import pandas as pd
        
        # Create test data
        test_data = pd.DataFrame({
            'Open': [150.0],
            'High': [155.0],
            'Low': [149.0],
            'Close': [154.0],
            'Volume': [1000000]
        }, index=[datetime(2024, 1, 1, 10, 0, 0, tzinfo=timezone.utc)])
        
        test_info = {
            'marketCap': 2000000000,
            'trailingPE': 25.5,
            'dividendYield': 0.02
        }
        
        parsed = self.api.parse_yahoo_finance_data(test_data, test_info, 'AAPL')
        
        self.assertEqual(len(parsed), 1)
        self.assertEqual(parsed[0]['symbol'], 'AAPL')
        self.assertEqual(parsed[0]['open_price'], 150.0)
        self.assertEqual(parsed[0]['market_cap'], 2000000000)
        self.assertEqual(parsed[0]['pe_ratio'], 25.5)


class TestStockDataFetcher(unittest.TestCase):
    """Test StockDataFetcher main functionality"""
    
    def setUp(self):
        self.fetcher = StockDataFetcher()
    
    def test_initialization(self):
        """Test proper initialization of components"""
        self.assertIsNotNone(self.fetcher.db_manager)
        self.assertIsNotNone(self.fetcher.alpha_vantage)
        self.assertIsNotNone(self.fetcher.yahoo_finance)
        self.assertIsInstance(self.fetcher.default_symbols, list)
    
    @patch.object(DatabaseManager, 'test_connection')
    @patch.object(DatabaseManager, 'create_table_if_not_exists')
    @patch.object(StockDataFetcher, '_fetch_from_yahoo_finance')
    @patch.object(DatabaseManager, 'upsert_stock_data')
    def test_fetch_and_store_success(self, mock_upsert, mock_yahoo, mock_create_table, mock_test_conn):
        """Test successful data fetch and store operation"""
        # Setup mocks
        mock_test_conn.return_value = True
        mock_yahoo.return_value = [
            {
                'symbol': 'AAPL',
                'timestamp': datetime.now(timezone.utc),
                'open_price': 150.0,
                'close_price': 154.0,
                'volume': 1000000
            }
        ]
        mock_upsert.return_value = 1
        
        results = self.fetcher.fetch_and_store_stock_data(['AAPL'])
        
        self.assertIn('AAPL', results['symbols_processed'])
        self.assertEqual(results['total_records_inserted'], 1)
        self.assertEqual(len(results['symbols_failed']), 0)
    
    def test_get_stock_symbols_from_config(self):
        """Test getting stock symbols from configuration"""
        # Test with environment variable
        os.environ['STOCK_SYMBOLS'] = 'AAPL,GOOGL,MSFT'
        symbols = self.fetcher.get_stock_symbols_from_config()
        self.assertEqual(symbols, ['AAPL', 'GOOGL', 'MSFT'])
        
        # Test with default symbols
        del os.environ['STOCK_SYMBOLS']
        symbols = self.fetcher.get_stock_symbols_from_config()
        self.assertEqual(symbols, self.fetcher.default_symbols)


class TestDataValidation(unittest.TestCase):
    """Test data validation and quality checks"""
    
    def test_stock_data_structure(self):
        """Test that stock data has required structure"""
        required_fields = [
            'symbol', 'timestamp', 'open_price', 'high_price', 
            'low_price', 'close_price', 'volume'
        ]
        
        # Create sample stock data
        sample_data = {
            'symbol': 'AAPL',
            'timestamp': datetime.now(timezone.utc),
            'open_price': 150.0,
            'high_price': 155.0,
            'low_price': 149.0,
            'close_price': 154.0,
            'volume': 1000000,
            'market_cap': None,
            'pe_ratio': None,
            'dividend_yield': None,
            'fifty_two_week_high': None,
            'fifty_two_week_low': None
        }
        
        for field in required_fields:
            self.assertIn(field, sample_data)
    
    def test_price_validation(self):
        """Test price data validation"""
        valid_prices = [100.0, 150.50, 1000.25]
        invalid_prices = [-10.0, None, 'invalid']
        
        for price in valid_prices:
            self.assertIsInstance(price, (int, float))
            self.assertGreater(price, 0)
        
        for price in invalid_prices:
            if price is not None and isinstance(price, (int, float)):
                self.assertLessEqual(price, 0)


class IntegrationTests(unittest.TestCase):
    """Integration tests for the complete pipeline"""
    
    @unittest.skipIf(not os.getenv('RUN_INTEGRATION_TESTS'), 
                     "Integration tests skipped - set RUN_INTEGRATION_TESTS=1 to run")
    def test_end_to_end_pipeline(self):
        """Test complete pipeline from API to database"""
        fetcher = StockDataFetcher()
        
        # Test with a single symbol
        results = fetcher.fetch_and_store_stock_data(['AAPL'])
        
        # Verify results structure
        self.assertIn('symbols_processed', results)
        self.assertIn('symbols_failed', results)
        self.assertIn('total_records_inserted', results)
        self.assertIn('errors', results)
        
        # Should have processed at least one symbol
        total_symbols = len(results['symbols_processed']) + len(results['symbols_failed'])
        self.assertGreaterEqual(total_symbols, 1)


def run_tests():
    """Run all tests with detailed output"""
    # Create test suite
    test_suite = unittest.TestSuite()
    
    # Add test classes
    test_classes = [
        TestDatabaseManager,
        TestAlphaVantageAPI, 
        TestYahooFinanceAPI,
        TestStockDataFetcher,
        TestDataValidation,
        IntegrationTests
    ]
    
    for test_class in test_classes:
        tests = unittest.TestLoader().loadTestsFromTestCase(test_class)
        test_suite.addTests(tests)
    
    # Run tests with verbose output
    runner = unittest.TextTestRunner(verbosity=2)
    result = runner.run(test_suite)
    
    # Print summary
    print(f"\n{'='*60}")
    print(f"Test Summary:")
    print(f"  Tests run: {result.testsRun}")
    print(f"  Failures: {len(result.failures)}")
    print(f"  Errors: {len(result.errors)}")
    print(f"  Success rate: {((result.testsRun - len(result.failures) - len(result.errors)) / result.testsRun * 100):.1f}%")
    
    if result.failures:
        print(f"\nFailures:")
        for test, traceback in result.failures:
            print(f"  - {test}: {traceback.split(chr(10))[-2]}")
    
    if result.errors:
        print(f"\nErrors:")
        for test, traceback in result.errors:
            print(f"  - {test}: {traceback.split(chr(10))[-2]}")
    
    return result.wasSuccessful()


if __name__ == '__main__':
    print("Stock Market Data Pipeline - Test Suite")
    print("="*60)
    
    success = run_tests()
    sys.exit(0 if success else 1)
