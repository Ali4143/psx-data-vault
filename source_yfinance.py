"""Source 4 (fallback): Yahoo Finance via yfinance. Unofficial.

Yahoo serves 1-minute bars for only the last 7 days, so this source fills recent
gaps only. 5-minute data is intentionally NOT merged, to keep the schema
consistent for the ML engine.
"""
from __future__ import annotations

import pandas as pd

from vault_core import RetryableError, SkipError, SourceError

NAME = "yfinance"
MAX_1M_DAYS = 7
COLS = ["open", "high", "low", "close", "volume"]


def fetch_1m(entry: dict, start: pd.Timestamp, end: pd.Timestamp) -> pd.DataFrame | None:
    try:
        import yfinance as yf
    except ImportError as exc:
        raise SkipError("yfinance not installed") from exc

    ticker = entry.get("yahoo") or f"{entry['symbol']}.KA"
    end_ts = pd.Timestamp(end).normalize()
    start_ts = max(pd.Timestamp(start).normalize(), end_ts - pd.Timedelta(days=MAX_1M_DAYS - 1))

    try:
        hist = yf.Ticker(ticker).history(
            start=start_ts.strftime("%Y-%m-%d"),
            end=(end_ts + pd.Timedelta(days=1)).strftime("%Y-%m-%d"),
            interval="1m",
            auto_adjust=False,
            actions=False,
        )
    except Exception as exc:
        msg = str(exc)
        if any(k in msg for k in ("429", "Too Many Requests", "503", "timed out", "Timeout")):
            raise RetryableError(msg) from exc
        raise SourceError(f"yfinance: {msg}") from exc

    if hist is None or hist.empty:
        return None
    hist = hist.rename(columns=str.lower)
    if not set(COLS).issubset(hist.columns):
        raise SourceError(f"yfinance returned unexpected columns: {list(hist.columns)}")
    return hist[COLS]
