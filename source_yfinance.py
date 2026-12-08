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
        try:
            import requests
            r = requests.get(
                f"https://query1.finance.yahoo.com/v8/finance/chart/{ticker}",
                params={"range": "7d", "interval": "1m"},
                headers={"User-Agent": "Mozilla/5.0"},
                timeout=10,
            )
            if r.status_code == 200:
                res = ((r.json() or {}).get("chart") or {}).get("result") or []
                if res:
                    ts = res[0].get("timestamp") or []
                    q = ((res[0].get("indicators") or {}).get("quote") or [{}])[0]
                    if ts and q:
                        hist = pd.DataFrame(
                            {"open": q.get("open"), "high": q.get("high"), "low": q.get("low"), "close": q.get("close"), "volume": q.get("volume")},
                            index=pd.to_datetime(ts, unit="s", utc=True),
                        ).dropna(subset=["close"])
        except Exception:
            hist = None
    if hist is None or hist.empty:
        return None
    hist = hist.rename(columns=str.lower)
    if not set(COLS).issubset(hist.columns):
        raise SourceError(f"yfinance returned unexpected columns: {list(hist.columns)}")
    return hist[COLS]
