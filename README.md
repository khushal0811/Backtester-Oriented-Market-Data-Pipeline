# Market Data Pipeline

**A deterministic, reusable market data pipeline designed for event-driven trading engines. It downloads historical OHLCV data and dividend events, enforces UTC schema normalization, stores records in partitioned Parquet files, and streams chronological events.**

Part of the three-component Strategy Research Platform:
- **Market Data Pipeline** — Data ingestion, normalization, storage, & event streaming (this component)
- [Event-Driven Backtesting Engine](https://github.com/khushal0811/Event-Driven-Backtesting-Engine) — Core event simulation engine
- [Strategy Research Terminal](https://github.com/khushal0811/strategy-research-terminal) — REST/WS API layer and Next.js frontend dashboard

---

## Architecture Flow

The pipeline is split into four sequential stages to keep data ingestion cleanly separated from execution and backtesting systems:

```
        Ingestion (yfinance API, auto_adjust=False)
                           │
                           ▼
          Normalization (Schema & UTC conversion)
                           │
                           ▼
          Storage (Symbol-partitioned Parquet)
                           │
                           ▼
         Event Stream (Chronological Generator)
```

1. **Ingestion**: Downloads asset parameters and corporate actions from yfinance using `auto_adjust=False`, so prices are split-adjusted but **not** dividend-adjusted. Dividends are stored separately and credited as cash by the engine; adjusting the prices as well would count every dividend twice. Writes to Parquet are locked and atomic (temp file then rename).
2. **Normalization**: Standardizes column labels, handles missing values, and converts all datetime indexes to UTC timezone-aware objects.
3. **Storage**: Saves files in partitioned format using Apache Parquet for high-performance reading (OHLCV stored in `{symbol}.parquet`, dividend events stored in `{symbol}_dividends.parquet`).
4. **Event Stream**: Converts static historical tables into structured generator sequences of `MarketEvent` and `DividendEvent` objects.

---

## Data Schema

### 📈 OHLCV Data (`{symbol}.parquet`)
* `timestamp` (datetime64[ns, UTC]) — Timezone-aware date.
* `symbol` (str) — Asset identifier.
* `open` (float) — Split-adjusted open price.
* `high` (float) — Split-adjusted high price.
* `low` (float) — Split-adjusted low price.
* `close` (float) — Split-adjusted close price.
* `volume` (float) — Execution volume.

### 💵 Dividends Data (`{symbol}_dividends.parquet`)
* `timestamp` (datetime64[ns, UTC]) — Corporate distribution ex-date.
* `symbol` (str) — Asset identifier.
* `dividend_per_share` (float) — Absolute cash value paid per share.

---

## Setup & CLI Guide

### 1. Initialize and Activate Environment
```bash
cd Backtester-Oriented-Market-Data-Pipeline
python -m venv venv
source venv/bin/activate
pip install -r requirements.txt
```

### 2. Download Data via CLI Tool
Use the orchestrator script in the scripts directory to download and normalize asset records:
```bash
# Fetch daily OHLCV historical pricing only
python scripts/fetch_data.py --symbols AAPL,MSFT,SPY --start 2020-01-01 --end 2026-01-01

# Fetch daily OHLCV and ex-dividend corporate actions
python scripts/fetch_data.py --symbols AAPL,MSFT,SPY --start 2020-01-01 --end 2026-01-01 --dividends

# Fetch intraday pricing (5-minute resolution)
python scripts/fetch_data.py --symbols AAPL,MSFT --start 2026-01-01 --end 2026-03-01 --interval 5m
```

---

## Python API Integration

### 1. Retrieve Historical DataFrames
Load raw, normalized pandas tables for analysis or custom ingestion models:
```python
from market_data.api import load_data, load_dividend_data

# Load OHLCV DataFrame
df = load_data("AAPL", data_dir="data/")
print(df.head())

# Load Dividend actions (returns None if no corporate actions exist)
dividends_df = load_dividend_data("AAPL", data_dir="data/")
```

### 2. Query Asset Metadata
Quickly inspect stored boundary conditions without loading full Parquet contents:
```python
from market_data.api import get_symbol_info

meta = get_symbol_info("AAPL", data_dir="data/")
# Returns dict: { exists, start, end, row_count, has_dividends, dividend_start, dividend_end }
```

### 3. Chronological Event Generators
Consuming events sequentially via generators enforces strict lookahead-free boundaries:
```python
from market_data.api import stream_multi_symbol_with_dividends
from market_data.events import MarketEvent, DividendEvent

symbols = ["AAPL", "MSFT", "SPY"]
events = stream_multi_symbol_with_dividends(symbols, data_dir="data/")

for event in events:
    if isinstance(event, DividendEvent):
        print(f"[{event.timestamp}] {event.symbol} Dividend Paid: ${event.dividend_per_share}/share")
    elif isinstance(event, MarketEvent):
        print(f"[{event.timestamp}] {event.symbol} Closed: ${event.price}")
```
*Note: The generator merges multiple assets and corporate actions chronologically. When multiple events share the same timestamp, dividend actions are executed before market close entries to allow correct portfolio updates.*

---

## Directory Structure

```
Backtester-Oriented-Market-Data-Pipeline/
├── market_data/            # Core package sources
│   ├── __init__.py
│   ├── api.py              # Exported integration interfaces
│   ├── events.py           # Dataclasses and stream sorting routines
│   ├── ingestion.py        # yfinance downloader
│   ├── normalization.py    # Standardizes indexes and labels
│   └── storage.py          # Parquet read/write routines & metadata lookups
├── scripts/
│   └── fetch_data.py       # Orchestrator script for CLI ingestion
├── data/                   # Default storage target directory
├── pyproject.toml          # pyrefly type-checker setup
├── requirements.txt        # Package dependencies
└── README.md               # Pipeline documentation
```

---

## License

MIT — see [LICENSE](LICENSE).
