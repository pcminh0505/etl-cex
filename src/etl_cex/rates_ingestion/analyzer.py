"""
Transaction analyzer module.

This module provides functionality to analyze transaction data and
extract the currencies and time ranges for which we need to fetch rates.
"""

from __future__ import annotations

import logging
from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime

import pandas as pd

from .config import IngestionConfig
from .models import CurrencyTimeRange

logger = logging.getLogger(__name__)


@dataclass
class CurrencyStats:
    """Statistics for a currency extracted from transactions."""

    currency: str
    min_time: datetime
    max_time: datetime
    transaction_count: int


class TransactionAnalyzer:
    """Analyzes transaction data to extract currency time ranges.

    This class reads transaction data and determines which currencies
    need rate data and for what time periods.

    The logic for currency selection:
        1. All destination_currency values (except USDT and fiat)
        2. When destination_currency is USDT, include source_currency
           (we need the rate to value that transaction in USD)

    Example:
        >>> config = IngestionConfig(transactions_path=Path("data/transactions.csv"))
        >>> analyzer = TransactionAnalyzer(config)
        >>> df = analyzer.load_transactions()
        >>> ranges = analyzer.extract_currency_ranges(df)
    """

    def __init__(self, config: IngestionConfig) -> None:
        """Initialize the analyzer.

        Args:
            config: Ingestion configuration
        """
        self.config = config

    def load_transactions(self) -> pd.DataFrame:
        """Load and parse transactions from CSV.

        Returns:
            DataFrame with parsed transactions

        Raises:
            FileNotFoundError: If transactions file doesn't exist
        """
        logger.info(f"Loading transactions from {self.config.transactions_path}")

        df = pd.read_csv(
            self.config.transactions_path,
            parse_dates=["created_at"],
            dtype={
                "txn_id": str,
                "user_id": str,
                "status": str,
                "source_currency": str,
                "destination_currency": str,
            },
        )

        # Ensure timezone-aware timestamps (UTC)
        if df["created_at"].dt.tz is None:
            df["created_at"] = df["created_at"].dt.tz_localize("UTC")

        logger.info(f"Loaded {len(df)} transactions")
        return df

    def _extract_currencies_from_transactions(
        self,
        df: pd.DataFrame,
    ) -> dict[str, CurrencyStats]:
        """Extract currencies and their time ranges from transactions.

        Logic:
            - For transactions where dest != USDT: add destination_currency
            - For transactions where dest == USDT: add source_currency
              (we need the rate to convert source -> USDT)

        Args:
            df: Transactions DataFrame (completed only)

        Returns:
            Dictionary mapping currency to its stats
        """
        # Track min/max time and count for each currency
        currency_data: dict[str, dict] = defaultdict(
            lambda: {"min_time": None, "max_time": None, "count": 0}
        )

        quote_currency = self.config.binance.quote_currency  # USDT

        for _, row in df.iterrows():
            created_at = row["created_at"]
            dest_currency = row["destination_currency"]
            source_currency = row["source_currency"]

            # Determine which currency we need the rate for
            if dest_currency == quote_currency:
                # Converting TO USDT - need source currency rate
                target_currency = source_currency
            else:
                # Converting to something else - need destination currency rate
                target_currency = dest_currency

            # Skip if currency is in skip list or is USDT itself
            if (
                target_currency in self.config.skip_currencies
                or target_currency == quote_currency
            ):
                continue

            # Update stats
            data = currency_data[target_currency]
            data["count"] += 1

            if data["min_time"] is None or created_at < data["min_time"]:
                data["min_time"] = created_at
            if data["max_time"] is None or created_at > data["max_time"]:
                data["max_time"] = created_at

        # Convert to CurrencyStats objects
        result = {}
        for currency, data in currency_data.items():
            if data["min_time"] is not None:
                result[currency] = CurrencyStats(
                    currency=currency,
                    min_time=data["min_time"].to_pydatetime(),
                    max_time=data["max_time"].to_pydatetime(),
                    transaction_count=data["count"],
                )

        return result

    def extract_currency_ranges(
        self,
        df: pd.DataFrame,
    ) -> list[CurrencyTimeRange]:
        """
        Extract time ranges for each currency that needs rate data.

        This method analyzes completed transactions and determines:
        1. Which currencies need USDT rate data
        2. The time range for each currency

        Args:
            df: Transactions DataFrame

        Returns:
            List of CurrencyTimeRange objects sorted by currency
        """
        # Filter to completed transactions only
        completed_df = df[df["status"] == "completed"].copy()
        logger.info(f"Analyzing {len(completed_df)} completed transactions")

        # Extract currencies and their stats
        currency_stats = self._extract_currencies_from_transactions(completed_df)

        if not currency_stats:
            logger.warning("No currencies found that need rate data")
            return []

        # Log summary
        logger.info(
            f"Found {len(currency_stats)} currencies requiring USDT rates: "
            f"{sorted(currency_stats.keys())}"
        )

        # Build CurrencyTimeRange objects with buffer
        buffer = pd.Timedelta(hours=self.config.time_buffer_hours)
        quote_currency = self.config.binance.quote_currency

        ranges: list[CurrencyTimeRange] = []

        for currency in sorted(currency_stats.keys()):
            stats = currency_stats[currency]

            # Apply time buffer
            start_time = pd.Timestamp(stats.min_time) - buffer
            end_time = pd.Timestamp(stats.max_time) + buffer

            # Ensure timezone-aware
            if start_time.tzinfo is None:
                start_time = start_time.tz_localize("UTC")
            if end_time.tzinfo is None:
                end_time = end_time.tz_localize("UTC")

            ranges.append(
                CurrencyTimeRange(
                    currency=currency,
                    symbol=f"{currency}{quote_currency}",
                    start_time=start_time.to_pydatetime(),
                    end_time=end_time.to_pydatetime(),
                    transaction_count=stats.transaction_count,
                )
            )

        return ranges

    def get_summary(self, df: pd.DataFrame) -> dict:
        """Get a summary of the transaction data.

        Args:
            df: Transactions DataFrame

        Returns:
            Dictionary with summary statistics
        """
        return {
            "total_transactions": len(df),
            "completed_transactions": len(df[df["status"] == "completed"]),
            "unique_source_currencies": df["source_currency"].nunique(),
            "unique_destination_currencies": df["destination_currency"].nunique(),
            "date_range_start": df["created_at"].min(),
            "date_range_end": df["created_at"].max(),
            "statuses": df["status"].value_counts().to_dict(),
        }
