"""
Ingestion module for ETL CEX.

This module provides functionality to ingest market data from external sources
(primarily Binance) for use in transaction analysis and reporting.

Main Components:
    - BinanceClient: API client for Binance with rate limiting and retries
    - TransactionAnalyzer: Analyzes transactions to determine rate requirements
    - RatesIngester: Orchestrates the full ingestion pipeline
    - Configuration classes: BinanceConfig, IngestionConfig

Example:
    >>> from etl_cex.ingestion import RatesIngester, IngestionConfig
    >>> from pathlib import Path
    >>>
    >>> config = IngestionConfig(
    ...     transactions_path=Path("data/transactions.csv"),
    ...     output_dir=Path("output/raw_rates"),
    ... )
    >>>
    >>> with RatesIngester(config) as ingester:
    ...     df = ingester.ingest()
"""

from .analyzer import TransactionAnalyzer
from .client import BinanceAPIError, BinanceClient, SymbolNotFoundError
from .config import BinanceConfig, IngestionConfig
from .ingester import RatesIngester
from .models import CurrencyTimeRange, KlineRecord

__all__ = [
    # Configuration
    "BinanceConfig",
    "IngestionConfig",
    # Client
    "BinanceClient",
    "BinanceAPIError",
    "SymbolNotFoundError",
    # Analyzer
    "TransactionAnalyzer",
    # Ingester
    "RatesIngester",
    # Models
    "CurrencyTimeRange",
    "KlineRecord",
]
