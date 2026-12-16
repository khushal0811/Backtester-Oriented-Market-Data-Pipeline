"""Pipeline tests. Fully offline: yfinance is replaced with canned data."""
import os

import numpy as np
import pandas as pd
import pytest

from market_data import ingestion
from market_data.events import DividendEvent, MarketEvent, stream_multiple, stream_multiple_with_dividends
from market_data.normalization import normalize_data
from market_data.storage import (
    get_available_symbols, get_data_info, load_dividends_from_parquet, load_from_parquet,
    save_dividends_to_parquet, save_to_parquet,
)


def _raw(days=5, start="2024-01-02"):
    idx = pd.DatetimeIndex(pd.bdate_range(start, periods=days), name="Date")
    return pd.DataFrame({"Open": np.arange(days) + 100.0, "High": np.arange(days) + 102.0,
                         "Low": np.arange(days) + 99.0, "Close": np.arange(days) + 101.0,
                         "Adj Close": np.arange(days) + 50.0, "Volume": 1000.0}, index=idx)


def _clean(symbol="AAA", days=5, start="2024-01-02"):
    return normalize_data(_raw(days, start), symbol)


# --- normalisation ---------------------------------------------------------

def test_normalised_frame_has_the_expected_shape():
    df = _clean()
    assert list(df.columns) == ["timestamp", "symbol", "open", "high", "low", "close", "volume"]
    assert str(df["timestamp"].dt.tz) == "UTC" and (df["symbol"] == "AAA").all()
    assert "adj close" not in df.columns


def test_adjusted_close_is_never_used_as_the_close():
    assert _clean()["close"].iloc[0] == 101.0            # not the 50.0 'Adj Close'


def test_multiindex_columns_from_newer_yfinance_are_flattened():
    raw = _raw()
    raw.columns = pd.MultiIndex.from_product([raw.columns, ["AAA"]])
    assert _clean().equals(normalize_data(raw, "AAA"))


def test_rows_are_sorted_deduplicated_and_nan_rows_dropped():
    raw = _raw(6)
    raw = pd.concat([raw, raw.iloc[[2]]]).sample(frac=1, random_state=1)    # shuffled, one duplicate
    raw.iloc[0, raw.columns.get_loc("Close")] = np.nan
    out = normalize_data(raw, "AAA")
    assert out["timestamp"].is_monotonic_increasing
    assert out["timestamp"].is_unique and not out.isna().any().any()
    assert len(out) == 5                                  # 6 unique days minus the NaN row


def test_empty_or_none_input_gives_an_empty_frame():
    assert normalize_data(None, "AAA").empty and normalize_data(pd.DataFrame(), "AAA").empty


def test_missing_date_column_is_an_error():
    with pytest.raises(ValueError, match="date"):
        normalize_data(pd.DataFrame({"Close": [1.0]}, index=pd.Index(["x"], name="label")), "AAA")


# --- storage ---------------------------------------------------------------

def test_parquet_round_trip_preserves_data(tmp_path):
    df = _clean()
    save_to_parquet(df, "AAA", str(tmp_path))
    pd.testing.assert_frame_equal(load_from_parquet("AAA", str(tmp_path)), df)


def test_writes_leave_no_temp_files(tmp_path):
    save_to_parquet(_clean(), "AAA", str(tmp_path))
    save_to_parquet(_clean(days=3), "AAA", str(tmp_path))          # overwrite
    assert not [f for f in os.listdir(tmp_path) if f.endswith(".tmp")]
    assert len(load_from_parquet("AAA", str(tmp_path))) == 3


def test_missing_symbol_raises_file_not_found(tmp_path):
    with pytest.raises(FileNotFoundError):
        load_from_parquet("NOPE", str(tmp_path))


def test_symbol_listing_excludes_dividend_files(tmp_path):
    save_to_parquet(_clean("BBB"), "BBB", str(tmp_path))
    save_to_parquet(_clean("AAA"), "AAA", str(tmp_path))
    save_dividends_to_parquet(pd.DataFrame({"timestamp": pd.to_datetime(["2024-01-03"], utc=True),
                                            "symbol": "AAA", "dividend_per_share": [0.5]}), "AAA", str(tmp_path))
    assert get_available_symbols(str(tmp_path)) == ["AAA", "BBB"]
    assert get_available_symbols(str(tmp_path / "missing")) == []


def test_no_dividend_file_is_none_not_an_error(tmp_path):
    assert load_dividends_from_parquet("AAA", str(tmp_path)) is None


def test_data_info_reports_range_rows_and_dividends(tmp_path):
    assert get_data_info("AAA", str(tmp_path))["exists"] is False
    save_to_parquet(_clean(days=5, start="2024-01-02"), "AAA", str(tmp_path))
    info = get_data_info("AAA", str(tmp_path))
    assert info["exists"] and info["row_count"] == 5 and info["start"].startswith("2024-01-02")
    assert info["end"].startswith("2024-01-08") and info["has_dividends"] is False


# --- events ----------------------------------------------------------------

def test_multi_symbol_stream_is_chronological(tmp_path):
    save_to_parquet(_clean("AAA", start="2024-01-02"), "AAA", str(tmp_path))
    save_to_parquet(_clean("BBB", start="2024-01-04"), "BBB", str(tmp_path))
    events = list(stream_multiple(["AAA", "BBB", "MISSING"], str(tmp_path)))     # a missing symbol is skipped
    assert [e.timestamp for e in events] == sorted(e.timestamp for e in events)
    assert {e.symbol for e in events} == {"AAA", "BBB"} and all(isinstance(e, MarketEvent) for e in events)


def test_dividends_are_merged_in_time_order(tmp_path):
    save_to_parquet(_clean("AAA"), "AAA", str(tmp_path))
    save_dividends_to_parquet(pd.DataFrame({"timestamp": pd.to_datetime(["2024-01-04"], utc=True),
                                            "symbol": "AAA", "dividend_per_share": [0.25]}), "AAA", str(tmp_path))
    events = list(stream_multiple_with_dividends(["AAA"], str(tmp_path)))
    assert [e.timestamp for e in events] == sorted(e.timestamp for e in events)
    div = [e for e in events if isinstance(e, DividendEvent)]
    assert len(div) == 1 and div[0].dividend_per_share == 0.25 and len(events) == 6


# --- ingestion (yfinance replaced) -----------------------------------------

def test_prices_are_requested_unadjusted_so_dividends_are_not_counted_twice(monkeypatch):
    seen = {}
    def fake_download(**kw):
        seen.update(kw)
        return _raw()
    monkeypatch.setattr(ingestion.yf, "download", fake_download)
    assert ingestion.fetch_symbol("AAA", "2024-01-01", "2024-02-01") is not None
    assert seen["auto_adjust"] is False


def test_failed_or_empty_download_returns_none_not_a_crash(monkeypatch):
    monkeypatch.setattr(ingestion.yf, "download", lambda **kw: pd.DataFrame())
    assert ingestion.fetch_symbol("AAA", "2024-01-01", "2024-02-01") is None
    def boom(**kw): raise RuntimeError("network down")
    monkeypatch.setattr(ingestion.yf, "download", boom)
    assert ingestion.fetch_symbol("AAA", "2024-01-01", "2024-02-01") is None


def test_fetch_multiple_omits_symbols_that_failed(monkeypatch):
    monkeypatch.setattr(ingestion.yf, "download", lambda tickers, **kw: _raw() if tickers == "AAA" else None)
    assert list(ingestion.fetch_multiple(["AAA", "BAD"], "2024-01-01", "2024-02-01")) == ["AAA"]


def test_dividends_are_clipped_to_the_requested_range(monkeypatch):
    divs = pd.Series([0.1, 0.2, 0.3], index=pd.to_datetime(["2023-06-01", "2024-03-01", "2025-06-01"]).tz_localize("America/New_York"))
    monkeypatch.setattr(ingestion.yf, "Ticker", lambda s: type("T", (), {"dividends": divs})())
    out = ingestion.fetch_dividends("AAA", "2024-01-01", "2024-12-31")
    assert list(out["dividend_per_share"]) == [0.2] and str(out["timestamp"].dt.tz) == "UTC"
    assert ingestion.fetch_dividends("AAA", "2030-01-01", "2030-12-31") is None
