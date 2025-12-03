"""
Data models for the ingestion module.

This module contains dataclasses and type definitions used throughout
the ingestion pipeline.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Any


@dataclass
class CurrencyTimeRange:
    """Time range for a specific currency to fetch rates.

    Represents the time window for which we need to fetch
    USDT rates for a particular currency.

    Attributes:
        currency: Base currency code (e.g., "BTC", "ETH")
        symbol: Trading pair symbol (e.g., "BTCUSDT")
        start_time: Start of the time range (UTC)
        end_time: End of the time range (UTC)
        transaction_count: Number of transactions for this currency
    """

    currency: str
    symbol: str  # USDT pair symbol
    start_time: datetime
    end_time: datetime
    transaction_count: int

    @property
    def start_time_ms(self) -> int:
        """Start time in milliseconds (Binance API format)."""
        return int(self.start_time.timestamp() * 1000)

    @property
    def end_time_ms(self) -> int:
        """End time in milliseconds (Binance API format)."""
        return int(self.end_time.timestamp() * 1000)

    @property
    def duration_hours(self) -> float:
        """Duration of the time range in hours."""
        return (self.end_time - self.start_time).total_seconds() / 3600

    def __repr__(self) -> str:
        return (
            f"CurrencyTimeRange({self.symbol}, "
            f"from={self.start_time.isoformat()}, "
            f"to={self.end_time.isoformat()}, "
            f"txn_count={self.transaction_count})"
        )


@dataclass
class KlineRecord:
    """Single kline/candlestick record from Binance.

    Represents OHLCV data for a single time period.
    """

    symbol: str
    open_time: int
    open: str
    high: str
    low: str
    close: str
    volume: str
    close_time: int
    quote_volume: str
    trades_count: int
    taker_buy_base_volume: str
    taker_buy_quote_volume: str

    @classmethod
    def from_api_response(cls, symbol: str, data: list[Any]) -> KlineRecord:
        """Create KlineRecord from Binance API response.

        Args:
            symbol: Trading pair symbol
            data: Raw kline data from Binance API

        Returns:
            KlineRecord instance
        """
        return cls(
            symbol=symbol,
            open_time=data[0],
            open=data[1],
            high=data[2],
            low=data[3],
            close=data[4],
            volume=data[5],
            close_time=data[6],
            quote_volume=data[7],
            trades_count=data[8],
            taker_buy_base_volume=data[9],
            taker_buy_quote_volume=data[10],
        )

    def to_dict(self) -> dict[str, Any]:
        """Convert to dictionary for DataFrame creation."""
        return {
            "symbol": self.symbol,
            "open_time": self.open_time,
            "open": self.open,
            "high": self.high,
            "low": self.low,
            "close": self.close,
            "volume": self.volume,
            "close_time": self.close_time,
            "quote_volume": self.quote_volume,
            "trades_count": self.trades_count,
            "taker_buy_base_volume": self.taker_buy_base_volume,
            "taker_buy_quote_volume": self.taker_buy_quote_volume,
        }
