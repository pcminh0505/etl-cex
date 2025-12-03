"""
Binance API client module.

This module provides a client for interacting with the Binance public API,
with built-in rate limiting, retry logic, and pagination handling.
"""

from __future__ import annotations

import logging
import time
from typing import Any

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from .config import BinanceConfig
from .models import KlineRecord

logger = logging.getLogger(__name__)


class BinanceAPIError(Exception):
    """Exception raised for Binance API errors."""

    def __init__(self, message: str, status_code: int | None = None) -> None:
        super().__init__(message)
        self.status_code = status_code


class SymbolNotFoundError(BinanceAPIError):
    """Exception raised when a trading symbol is not found on Binance."""

    pass


class BinanceClient:
    """Client for interacting with Binance public API.

    Features:
        - Automatic retry with exponential backoff
        - Rate limiting between requests
        - Pagination for large time ranges
        - Proper error handling for invalid symbols

    Example:
        >>> config = BinanceConfig()
        >>> client = BinanceClient(config)
        >>> klines = client.get_klines("BTCUSDT", start_ms, end_ms)
    """

    def __init__(self, config: BinanceConfig) -> None:
        """Initialize the Binance client.

        Args:
            config: Binance API configuration
        """
        self.config = config
        self.session = self._create_session()
        self._last_request_time: float = 0

    def _create_session(self) -> requests.Session:
        """Create a session with retry logic."""
        session = requests.Session()

        retry_strategy = Retry(
            total=self.config.max_retries,
            backoff_factor=self.config.retry_backoff_factor,
            status_forcelist=self.config.retry_status_codes,
            allowed_methods=["GET"],
        )

        adapter = HTTPAdapter(max_retries=retry_strategy)
        session.mount("https://", adapter)
        session.mount("http://", adapter)

        return session

    def _rate_limit(self) -> None:
        """Apply rate limiting between requests."""
        elapsed = time.time() - self._last_request_time
        if elapsed < self.config.request_delay:
            time.sleep(self.config.request_delay - elapsed)
        self._last_request_time = time.time()

    def get_klines(
        self,
        symbol: str,
        start_time: int,
        end_time: int,
        interval: str | None = None,
    ) -> list[KlineRecord]:
        """
        Fetch klines data for a symbol within the specified time range.

        Handles pagination automatically when the time range exceeds
        the maximum limit per request.

        Args:
            symbol: Trading pair symbol (e.g., "BTCUSDT")
            start_time: Start timestamp in milliseconds
            end_time: End timestamp in milliseconds
            interval: Kline interval (default from config)

        Returns:
            List of KlineRecord objects

        Raises:
            SymbolNotFoundError: If the symbol doesn't exist on Binance
            BinanceAPIError: For other API errors
        """
        interval = interval or self.config.interval
        all_klines: list[KlineRecord] = []
        current_start = start_time

        while current_start < end_time:
            self._rate_limit()

            params = {
                "symbol": symbol,
                "interval": interval,
                "startTime": current_start,
                "endTime": end_time,
                "limit": self.config.max_limit,
            }

            try:
                response = self.session.get(
                    self.config.klines_url,
                    params=params,
                    timeout=30,
                )
                response.raise_for_status()
                data = response.json()

                if not data:
                    break

                # Convert to KlineRecord objects
                for kline_data in data:
                    record = KlineRecord.from_api_response(symbol, kline_data)
                    all_klines.append(record)

                # Move to next batch (last close_time + 1ms)
                last_close_time = data[-1][6]
                current_start = last_close_time + 1

                logger.debug(
                    f"Fetched {len(data)} klines for {symbol}, "
                    f"total: {len(all_klines)}"
                )

            except requests.exceptions.HTTPError as e:
                if e.response is not None and e.response.status_code == 400:
                    # Invalid symbol - likely not available on Binance
                    raise SymbolNotFoundError(
                        f"Symbol {symbol} not available on Binance",
                        status_code=400,
                    ) from e
                raise BinanceAPIError(
                    f"API request failed: {e}",
                    status_code=e.response.status_code if e.response else None,
                ) from e
            except requests.exceptions.RequestException as e:
                raise BinanceAPIError(f"Request failed: {e}") from e

        return all_klines

    def check_symbol_exists(self, symbol: str) -> bool:
        """Check if a trading pair exists on Binance.

        Args:
            symbol: Trading pair symbol to check

        Returns:
            True if symbol exists, False otherwise
        """
        try:
            self._rate_limit()
            url = f"{self.config.base_url}/api/v3/ticker/price"
            response = self.session.get(url, params={"symbol": symbol}, timeout=10)
            return response.status_code == 200
        except requests.exceptions.RequestException:
            return False

    def close(self) -> None:
        """Close the session and release resources."""
        self.session.close()

    def __enter__(self) -> BinanceClient:
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        self.close()
