"""
Rates ingester module.

This module provides the main orchestrator for the ingestion pipeline,
coordinating the analyzer, client, and data processing components.
"""

from __future__ import annotations

import logging
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pandas as pd

from .analyzer import TransactionAnalyzer
from .client import BinanceClient, SymbolNotFoundError
from .config import IngestionConfig
from .models import CurrencyTimeRange, KlineRecord

logger = logging.getLogger(__name__)


class RatesIngester:
    """Orchestrates the ingestion of rates data from Binance.

    This class coordinates the full ingestion pipeline:
    1. Analyze transactions to determine currencies and time ranges
    2. Fetch klines data from Binance for each currency
    3. Process and transform the data
    4. Save to parquet format

    Example:
        >>> config = IngestionConfig()
        >>> ingester = RatesIngester(config)
        >>> df = ingester.ingest()
    """

    def __init__(self, config: IngestionConfig) -> None:
        """Initialize the ingester.

        Args:
            config: Ingestion configuration
        """
        self.config = config
        self.client = BinanceClient(config.binance)
        self.analyzer = TransactionAnalyzer(config)

    def ingest(self) -> pd.DataFrame:
        """
        Run the complete ingestion process.

        Returns:
            DataFrame containing all fetched klines data
        """
        logger.info("=" * 60)
        logger.info("Starting Binance USDT Rates Ingestion")
        logger.info("=" * 60)

        # Step 1: Analyze transactions
        transactions_df = self.analyzer.load_transactions()
        currency_ranges = self.analyzer.extract_currency_ranges(transactions_df)

        if not currency_ranges:
            logger.warning("No currencies to fetch rates for")
            return pd.DataFrame()

        # Log summary
        self._log_currency_ranges(currency_ranges)

        # Step 2: Fetch klines for each currency
        all_klines, successful, failed = self._fetch_all_klines(currency_ranges)

        # Step 3: Convert to DataFrame
        if not all_klines:
            logger.warning("No klines data fetched")
            return pd.DataFrame()

        df = self._klines_to_dataframe(all_klines)

        # Step 4: Save to parquet
        output_path = self._save_to_parquet(df)

        # Log summary
        self._log_summary(df, successful, failed)

        return df

    def _log_currency_ranges(
        self,
        currency_ranges: list[CurrencyTimeRange],
    ) -> None:
        """Log the currency time ranges to be fetched."""
        logger.info(f"\nCurrency time ranges to fetch ({len(currency_ranges)} total):")
        for cr in currency_ranges:
            logger.info(f"  {cr}")

    def _fetch_all_klines(
        self,
        currency_ranges: list[CurrencyTimeRange],
    ) -> tuple[list[KlineRecord], list[str], list[str]]:
        """Fetch klines for all currencies.

        Args:
            currency_ranges: List of currency time ranges to fetch

        Returns:
            Tuple of (all_klines, successful_symbols, failed_symbols)
        """
        all_klines: list[KlineRecord] = []
        successful_symbols: list[str] = []
        failed_symbols: list[str] = []

        for i, currency_range in enumerate(currency_ranges, 1):
            logger.info(
                f"\n[{i}/{len(currency_ranges)}] Fetching {currency_range.symbol}..."
            )

            try:
                klines = self.client.get_klines(
                    symbol=currency_range.symbol,
                    start_time=currency_range.start_time_ms,
                    end_time=currency_range.end_time_ms,
                )

                if klines:
                    all_klines.extend(klines)
                    successful_symbols.append(currency_range.symbol)
                    logger.info(
                        f"  ✓ Fetched {len(klines)} klines for {currency_range.symbol}"
                    )
                else:
                    failed_symbols.append(currency_range.symbol)
                    logger.warning(f"  ✗ No data for {currency_range.symbol}")

            except SymbolNotFoundError:
                failed_symbols.append(currency_range.symbol)
                logger.warning(
                    f"  ✗ Symbol {currency_range.symbol} not available on Binance"
                )
            except Exception as e:
                failed_symbols.append(currency_range.symbol)
                logger.error(f"  ✗ Failed to fetch {currency_range.symbol}: {e}")

        return all_klines, successful_symbols, failed_symbols

    def _klines_to_dataframe(
        self,
        klines: list[KlineRecord],
    ) -> pd.DataFrame:
        """Convert kline records to processed DataFrame.

        Args:
            klines: List of KlineRecord objects

        Returns:
            Processed DataFrame
        """
        # Convert to dictionaries
        records = [k.to_dict() for k in klines]
        df = pd.DataFrame(records)

        # Convert numeric columns
        numeric_cols = [
            "open",
            "high",
            "low",
            "close",
            "volume",
            "quote_volume",
            "taker_buy_base_volume",
            "taker_buy_quote_volume",
        ]
        for col in numeric_cols:
            df[col] = pd.to_numeric(df[col], errors="coerce")

        df["trades_count"] = pd.to_numeric(df["trades_count"], errors="coerce").astype(
            "int64"
        )

        # Extract base currency from symbol
        quote_currency = self.config.binance.quote_currency
        df["base_currency"] = df["symbol"].str.replace(quote_currency, "", regex=False)
        df["quote_currency"] = quote_currency

        # Add ingestion metadata
        df["ingested_at"] = datetime.now(timezone.utc)

        # Reorder columns for clarity
        column_order = [
            "symbol",
            "base_currency",
            "quote_currency",
            "open_time",
            "close_time",
            "open",
            "high",
            "low",
            "close",
            "volume",
            "quote_volume",
            "trades_count",
            "taker_buy_base_volume",
            "taker_buy_quote_volume",
            "ingested_at",
        ]
        df = df[[col for col in column_order if col in df.columns]]

        return df.sort_values(["symbol", "open_time"]).reset_index(drop=True)

    def _save_to_parquet(self, df: pd.DataFrame) -> Path:
        """Save DataFrame to parquet file.

        Args:
            df: DataFrame to save

        Returns:
            Path to the saved file
        """
        # Create output directory
        self.config.output_dir.mkdir(parents=True, exist_ok=True)

        # Generate filename with timestamp for versioning
        timestamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
        output_path = self.config.output_dir / f"klines_{timestamp}.parquet"

        # Also save a "latest" copy for easy access
        latest_path = self.config.output_dir / "klines_latest.parquet"

        df.to_parquet(output_path, engine="pyarrow", index=False)
        df.to_parquet(latest_path, engine="pyarrow", index=False)

        logger.info(f"\nSaved {len(df):,} records to:")
        logger.info(f"  - {output_path}")
        logger.info(f"  - {latest_path}")

        return output_path

    def _log_summary(
        self,
        df: pd.DataFrame,
        successful: list[str],
        failed: list[str],
    ) -> None:
        """Log ingestion summary."""
        logger.info("\n" + "=" * 60)
        logger.info("Ingestion Complete")
        logger.info("=" * 60)
        logger.info(f"Total klines fetched: {len(df):,}")
        logger.info(f"Successful symbols ({len(successful)}): {successful}")
        if failed:
            logger.info(f"Failed symbols ({len(failed)}): {failed}")
        logger.info(f"Date range: {df['open_time'].min()} to {df['open_time'].max()}")

    def close(self) -> None:
        """Close resources."""
        self.client.close()

    def __enter__(self) -> RatesIngester:
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        self.close()
