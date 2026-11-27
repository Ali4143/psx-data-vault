"""Source 3: TradingView (pluggable, best effort).

TradingView has no official public historical API. This adapter uses the
community package `tvDatafeed` (optional):
    pip install git+https://github.com/rongardF/tvdatafeed.git
If the package is missing or TradingView refuses, the adapter raises SkipError
or SourceError and the next source runs.

Env overrides:
  TV_EXCHANGE   default PSX
  TV_N_BARS     default 5000 (about the most recent bars per request)
  TV_INDEX_TZ   timezone of the naive timestamps tvDatafeed returns. Default PKT.
                Verify this on your first run.
"""
from __future__ import annotations

from datetime import datetime
import os

import pandas as pd

from vault_core import PKT, RetryableError, SkipError, SourceError

NAME = "tradingview"

EXCHANGE = os.environ.get("TV_EXCHANGE", "PSX")
N_BARS = int(os.environ.get("TV_N_BARS", "5000"))
# tvDatafeed returns naive timestamps in the machine's local timezone (CET on PC, UTC on GitHub CI, PKT in Pakistan)
INDEX_TZ = os.environ.get("TV_INDEX_TZ") or datetime.now().astimezone().tzinfo
COLS = ["open", "high", "low", "close", "volume"]

_client = None


def _tv():
    global _client
    try:
        from tvDatafeed import Interval, TvDatafeed
    except ImportError as exc:
        raise SkipError("tvDatafeed not installed") from exc
    if _client is None:
        _client = TvDatafeed()
    return _client, Interval.in_1_minute


def fetch_1m(entry: dict, start: pd.Timestamp, end: pd.Timestamp) -> pd.DataFrame | None:
    symbol = entry.get("tv") or entry["symbol"]
    client, interval = _tv()
    try:
        df = client.get_hist(symbol=symbol, exchange=EXCHANGE, interval=interval, n_bars=N_BARS)
    except Exception as exc:
        msg = str(exc)
        if any(k in msg.lower() for k in ("429", "503", "timeout", "timed out", "too many")):
            raise RetryableError(msg) from exc
        raise SourceError(f"tvDatafeed: {msg}") from exc

    if df is None or df.empty:
        return None

    df = df.rename(columns=str.lower)
    if not set(COLS).issubset(df.columns):
        raise SourceError(f"tvDatafeed returned unexpected columns: {list(df.columns)}")
    df = df[COLS].copy()

    idx = pd.DatetimeIndex(df.index)
    if idx.tz is None:
        idx = idx.tz_localize(INDEX_TZ)   # normalize_bars converts tz-aware to PKT
    df.index = idx
    return df
