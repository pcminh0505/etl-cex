## Ingest currency rate for transaction detail

Purpose: Get the USD(T) price of all `destination_currency` in one batch of transactions data (sample at `data/transactions.csv`)
Method: Utilizing

### Understanding the API

- **Endpoint**: `GET /api/v3/klines` from Binance
- **Documentation**: https://developers.binance.com/docs/binance-spot-api-docs/rest-api/market-data-endpoints#klinecandlestick-data

### Key Design Decisions

#### 1. Currency Scope

- **Decision**: Fetch rates for ALL currencies involved in trading pairs
- **Logic**:
  - When `destination_currency != USDT`: add `destination_currency` to fetch list
  - When `destination_currency == USDT`: add `source_currency` to fetch list (need rate to value the source being converted)
- **Rationale**: We need USDT rates for every currency that appears in a trading pair to properly value all transactions in USD
- **Skip List**: VND/NGN/USD (fiat currencies not on Binance)

#### 2. Time Range Strategy

- Extract `min(created_at)` and `max(created_at)` for each destination currency
- This per-currency approach is more efficient than fetching the global time range for all currencies
- Add 1-hour buffer on both ends to ensure we capture rates. Kline API return the **round-up hour**.

Example API call for `ETHUSDT` pair at `2025-12-02T12:15:00.000Z` (equal `1764677700000`)

```bash
curl -s "https://api.binance.com/api/v3/klines?symbol=ETHUSDT&interval=1h&startTime=1764677700000" | jq '.'
```

Response:

```json
[
  [
    1764680400000, // -> Round-up to 13:00:00
    "2827.86000000",
    "2848.07000000",
    "2822.20000000",
    "2844.73000000",
    "29156.90590000",
    1764683999999,
    "82802509.98931400",
    250587,
    "14901.14120000",
    "42290003.10874300",
    "0"
  ],
  ...
]
```

#### 3. Timestamp & Timezone Handling

- **Critical**: Binance API uses UTC milliseconds
- Store all timestamps as timezone-aware UTC datetime
- The `created_at` in transactions is already UTC
- Output includes both `open_time` and `close_time` for each kline

#### 4. API Constraints & Rate Limiting

- Hard constraint: **1h interval** (as required)
- USDT pairs only (e.g., `BTCUSDT`, `ETHUSDT`)
- Max 1000 records per request - implemented pagination for longer time ranges
- Rate limiting: 0.1s delay between requests to respect Binance limits
- Retry logic: 3 retries with exponential backoff for transient failures

#### 5. Output Format

- **Format**: Parquet (columnar, compressed, efficient for analytics)
- **Path**: `output/raw_rates/klines_YYYYMMDD_HHMMSS.parquet`
- Also maintains `klines_latest.parquet` for easy access
- Includes ingestion metadata (`ingested_at` timestamp)

### Package Structure

The solution is organized as a proper Python package under `src/etl_cex/ingestion/`:

```txt
src/etl_cex/ingestion/
├── __init__.py      # Public API exports
├── config.py        # Configuration dataclasses (BinanceConfig, IngestionConfig)
├── models.py        # Data models (CurrencyTimeRange, KlineRecord)
├── client.py        # BinanceClient with retry, rate limiting, pagination
├── analyzer.py      # TransactionAnalyzer - extracts currencies & time ranges
└── ingester.py      # RatesIngester - orchestrates the full pipeline

scripts/
└── raw_rates.py     # Thin CLI wrapper with argument parsing
```

### Architecture Overview

```
┌─────────────────────────────────────────────────────────────┐
│                    IngestionConfig                          │
│  - transactions_path, output_dir, skip_currencies           │
│  └── BinanceConfig (base_url, rate limits, retries)         │
└─────────────────────────────────────────────────────────────┘
                              │
                              ▼
┌─────────────────────────────────────────────────────────────┐
│                   TransactionAnalyzer                       │
│  1. Load transactions.csv                                   │
│  2. Filter to completed transactions                        │
│  3. Extract currencies from BOTH source and destination:    │
│     - dest != USDT → add destination_currency               │
│     - dest == USDT → add source_currency                    │
│  4. Calculate time range per currency                       │
│  Output: List[CurrencyTimeRange]                            │
└─────────────────────────────────────────────────────────────┘
                              │
                              ▼
┌─────────────────────────────────────────────────────────────┐
│                     BinanceClient                           │
│  - Session with retry logic (HTTPAdapter)                   │
│  - Rate limiting between requests                           │
│  - Automatic pagination for large time ranges               │
│  - Error handling (invalid symbols, network issues)         │
└─────────────────────────────────────────────────────────────┘
                              │
                              ▼
┌─────────────────────────────────────────────────────────────┐
│                     RatesIngester                           │
│  1. Orchestrate the full pipeline                           │
│  2. Process klines DataFrame (type conversions)             │
│  3. Add metadata columns                                    │
│  4. Save to Parquet                                         │
└─────────────────────────────────────────────────────────────┘
```

### Data Schema (Output)

| Column                 | Type                | Description                           |
| ---------------------- | ------------------- | ------------------------------------- |
| symbol                 | string              | Trading pair (e.g., "BTCUSDT")        |
| base_currency          | string              | Base currency (e.g., "BTC")           |
| quote_currency         | string              | Quote currency ("USDT")               |
| open_time              | int64               | Kline open timestamp in milliseconds  |
| close_time             | int64               | Kline close timestamp in milliseconds |
| open                   | float64             | Opening price                         |
| high                   | float64             | Highest price                         |
| low                    | float64             | Lowest price                          |
| close                  | float64             | Closing price                         |
| volume                 | float64             | Base asset volume                     |
| quote_volume           | float64             | Quote asset volume                    |
| trades_count           | int64               | Number of trades                      |
| taker_buy_base_volume  | float64             | Taker buy base asset volume           |
| taker_buy_quote_volume | float64             | Taker buy quote asset volume          |
| ingested_at            | datetime64[ns, UTC] | When data was ingested                |

### Usage

```bash
# From project root
cd /path/to/etl-cex

# Install dependencies
uv sync

# Run ingestion (default paths)
uv run python scripts/raw_rates.py

# Run with custom paths
uv run python scripts/raw_rates.py --transactions data/transactions.csv --output output/raw_rates

# Run with verbose logging
uv run python scripts/raw_rates.py -v

# Run with different interval (default: 1h)
uv run python scripts/raw_rates.py --interval 4h
```

### Programmatic Usage

```python
from etl_cex.ingestion import RatesIngester, IngestionConfig
from pathlib import Path

config = IngestionConfig(
    transactions_path=Path("data/transactions.csv"),
    output_dir=Path("output/raw_rates"),
)

with RatesIngester(config) as ingester:
    df = ingester.ingest()
```

### Future Improvements (Out of Scope)

- Incremental ingestion with checkpoint tracking
- Async/concurrent API calls for faster ingestion
- Delta/incremental parquet writes
- Integration with Dagster for orchestration
