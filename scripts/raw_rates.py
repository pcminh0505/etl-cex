#!/usr/bin/env python3
"""
CLI script for Binance USDT Rates Ingestion.

This is a thin wrapper around the etl_cex.ingestion module
that can be run directly from the command line.

Usage:
    uv run python scripts/raw_rates.py

    # Or with custom paths:
    uv run python scripts/raw_rates.py --transactions data/transactions.csv --output output/raw_rates
"""

from __future__ import annotations

import argparse
import logging
import sys
from pathlib import Path


def setup_logging(level: int = logging.INFO) -> None:
    """Configure logging for the CLI."""
    logging.basicConfig(
        level=level,
        format="%(asctime)s | %(levelname)-8s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )


def parse_args() -> argparse.Namespace:
    """Parse command line arguments."""
    parser = argparse.ArgumentParser(
        description="Ingest USDT rates from Binance for transaction currencies",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )

    parser.add_argument(
        "-t",
        "--transactions",
        type=Path,
        default=None,
        help="Path to transactions CSV file (default: data/transactions.csv)",
    )

    parser.add_argument(
        "-o",
        "--output",
        type=Path,
        default=None,
        help="Output directory for parquet files (default: output/raw_rates)",
    )

    parser.add_argument(
        "-v",
        "--verbose",
        action="store_true",
        help="Enable verbose (debug) logging",
    )

    parser.add_argument(
        "--interval",
        type=str,
        default="1h",
        choices=[
            "1m",
            "3m",
            "5m",
            "15m",
            "30m",
            "1h",
            "2h",
            "4h",
            "6h",
            "8h",
            "12h",
            "1d",
            "3d",
            "1w",
            "1M",
        ],
        help="Kline interval",
    )

    return parser.parse_args()


def main() -> int:
    """Main entry point."""
    args = parse_args()

    # Setup logging
    log_level = logging.DEBUG if args.verbose else logging.INFO
    setup_logging(log_level)

    # Import here to avoid import errors if dependencies aren't installed
    try:
        from etl_cex.rates_ingestion import (
            BinanceConfig,
            IngestionConfig,
            RatesIngester,
        )
    except ImportError as e:
        logging.error(f"Failed to import ingestion module: {e}")
        logging.error("Make sure to install dependencies: uv sync")
        return 1

    # Resolve paths relative to project root
    project_root = Path(__file__).parent.parent

    # Build configuration
    transactions_path = args.transactions or (
        project_root / "data" / "transactions.csv"
    )
    output_dir = args.output or (project_root / "output" / "raw_rates")

    binance_config = BinanceConfig(interval=args.interval)

    config = IngestionConfig(
        transactions_path=transactions_path,
        output_dir=output_dir,
        binance=binance_config,
    )

    # Run ingestion
    try:
        with RatesIngester(config) as ingester:
            df = ingester.ingest()

        if df.empty:
            logging.warning("No data was ingested")
            return 1

        # Print sample
        logging.info("\nSample of fetched data:")
        print(df.head(10).to_string())

        logging.info("\nData schema:")
        print(df.dtypes.to_string())

        return 0

    except FileNotFoundError as e:
        logging.error(f"File not found: {e}")
        return 1
    except Exception as e:
        logging.exception(f"Ingestion failed: {e}")
        return 1


if __name__ == "__main__":
    sys.exit(main())
