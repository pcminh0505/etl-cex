"""
Configuration classes for the ingestion module.

This module contains all configuration dataclasses used by the ingestion
pipeline, following the principle of separating configuration from logic.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path


@dataclass(frozen=True)
class BinanceConfig:
    """Configuration for Binance API client.

    Attributes:
        base_url: Binance API base URL
        klines_endpoint: Endpoint for klines/candlestick data
        interval: Kline interval (1h, 4h, 1d, etc.)
        quote_currency: Quote currency for trading pairs
        max_limit: Maximum records per API request
        requests_per_minute: Rate limit (requests per minute)
        request_delay: Delay between requests in seconds
        max_retries: Maximum retry attempts for failed requests
        retry_backoff_factor: Exponential backoff factor for retries
        retry_status_codes: HTTP status codes that trigger retry
    """

    base_url: str = "https://api.binance.com"
    klines_endpoint: str = "/api/v3/klines"
    interval: str = "1h"
    quote_currency: str = "USDT"
    max_limit: int = 1000  # Binance max limit per request

    # Rate limiting
    requests_per_minute: int = 1200  # Binance weight limit
    request_delay: float = 0.1  # Delay between requests in seconds

    # Retry configuration
    max_retries: int = 3
    retry_backoff_factor: float = 0.5
    retry_status_codes: tuple[int, ...] = (429, 500, 502, 503, 504)

    @property
    def klines_url(self) -> str:
        """Full URL for klines endpoint."""
        return f"{self.base_url}{self.klines_endpoint}"


@dataclass
class IngestionConfig:
    """Configuration for the ingestion process.

    Attributes:
        transactions_path: Path to transactions CSV file
        output_dir: Directory for output files
        binance: Binance API configuration
        skip_currencies: Currencies to skip (fiat, base currency)
        time_buffer_hours: Buffer hours to add to time range boundaries
    """

    transactions_path: Path = field(
        default_factory=lambda: Path("data/transactions.csv")
    )
    output_dir: Path = field(default_factory=lambda: Path("output/raw_rates"))
    binance: BinanceConfig = field(default_factory=BinanceConfig)

    # Currencies to skip (fiat currencies not available on Binance)
    skip_currencies: set[str] = field(
        default_factory=lambda: {
            "VND",  # Vietnamese Dong - fiat
            "NGN",  # Nigerian Naira - fiat
            "USD",  # US Dollar - fiat
        }
    )

    # Buffer time in hours to ensure we capture all relevant rates
    time_buffer_hours: int = 1

    def __post_init__(self) -> None:
        """Convert string paths to Path objects if needed."""
        if isinstance(self.transactions_path, str):
            self.transactions_path = Path(self.transactions_path)
        if isinstance(self.output_dir, str):
            self.output_dir = Path(self.output_dir)
