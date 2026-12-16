# Market Data Pipeline

A small Python package that downloads historical stock prices and dividends from Yahoo Finance, cleans them up, and stores them as Parquet files that a backtester can read.

It is the data layer of the [Strategy Research Platform](https://github.com/khushal0811/strategy-research-platform) and feeds the [Event-Driven Backtesting Engine](https://github.com/khushal0811/Event-Driven-Backtesting-Engine). It is a portfolio project, not a data product.

## What it does

1. **Download** with `yfinance`. Prices are split-adjusted but not dividend-adjusted (`auto_adjust=False`).
2. **Normalize** column names, sort by time, and convert timestamps to UTC.
3. **Store** one Parquet file per symbol, plus one for dividends. Writes take a file lock and go through a temp file and rename, so a crash cannot leave a half-written file.
4. **Stream** the data back as `MarketEvent` and `DividendEvent` objects in time order, across several symbols.

Why prices are not dividend-adjusted: the engine credits dividends as cash. Using dividend-adjusted prices as well would count each dividend twice.

## Data files

`data/{SYMBOL}.parquet`

| Column | Meaning |
| --- | --- |
| `timestamp` | Bar time, UTC |
| `symbol` | Ticker |
| `open`, `high`, `low`, `close` | Split-adjusted prices |
| `volume` | Shares traded |

`data/{SYMBOL}_dividends.parquet`: `timestamp` (ex-date), `symbol`, `dividend_per_share`.

## Setup

```bash
git clone https://github.com/khushal0811/Backtester-Oriented-Market-Data-Pipeline.git
cd Backtester-Oriented-Market-Data-Pipeline
python -m venv venv && source venv/bin/activate
pip install -r requirements.txt
```

## Download data

```bash
# Daily prices
python scripts/fetch_data.py --symbols AAPL,MSFT,SPY --start 2020-01-01 --end 2026-01-01

# Also fetch dividends
python scripts/fetch_data.py --symbols AAPL,MSFT,SPY --start 2020-01-01 --end 2026-01-01 --dividends

# Intraday (Yahoo only keeps a limited history for these)
python scripts/fetch_data.py --symbols AAPL --start 2026-01-01 --end 2026-03-01 --interval 5m
```

## Use it from Python

```python
from market_data.api import load_data, load_dividend_data, get_symbol_info

df = load_data("AAPL", data_dir="data/")
dividends = load_dividend_data("AAPL", data_dir="data/")   # None if there are none
info = get_symbol_info("AAPL", data_dir="data/")           # exists, start, end, row_count, ...
```

Streaming events in time order:

```python
from market_data.api import stream_multi_symbol_with_dividends
from market_data.events import MarketEvent, DividendEvent

for event in stream_multi_symbol_with_dividends(["AAPL", "MSFT"], data_dir="data/"):
    if isinstance(event, MarketEvent):
        print(event.timestamp, event.symbol, event.price)
    elif isinstance(event, DividendEvent):
        print(event.timestamp, event.symbol, event.dividend_per_share)
```

If a dividend and a price bar share a timestamp, the price bar comes first.

## Layout

```text
market_data/
  ingestion.py       yfinance download
  normalization.py   clean columns, UTC timestamps
  storage.py         Parquet read/write with locking
  events.py          MarketEvent, DividendEvent, time-ordered streams
  api.py             the functions above
scripts/fetch_data.py   command line downloader
```

## Tests

```bash
pip install -r requirements-dev.txt
pytest
```

The tests run offline: Yahoo Finance is replaced with canned data. They cover cleaning the raw data, the Parquet round trip and symbol listing, chronological merging of prices and dividends, and that prices are requested unadjusted so dividends are not counted twice.

## Limitations

- `yfinance` is an unofficial scraper. It can be rate limited or blocked (cloud servers especially), and Yahoo can change its data without notice.
- Daily data is the main use case. Intraday history from Yahoo is short.
- No data validation beyond cleaning, and no corporate actions other than splits (in the prices) and cash dividends.
- It is a local file store. It does not do concurrent multi-machine access.

## License

MIT
