"""Source: SCS Trader UDF adapter (`chart.scstrade.com/history`) for 1-minute PSX bars."""
from __future__ import annotations

import os
import time

import pandas as pd
import requests

from vault_core import PKT, BlockedError, RetryableError, SkipError, SourceError

NAME = "scs"
BASE_URLS = [
    u.strip()
    for u in os.environ.get("SCS_BASE_URLS", "https://chart.scstrade.com").split(",")
    if u.strip()
]
HEADERS = {
    "Referer": "https://www.scstrade.com/",
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/140.0 Safari/537.36",
    "Accept": "application/json, text/plain, */*",
}
TIMEOUT = 15
CHUNK_BARS = 2000


def _to_unix(ts: pd.Timestamp) -> int:
    t = pd.Timestamp(ts)
    t = t.tz_convert(PKT) if t.tzinfo is not None else t.tz_localize(PKT)
    return int(t.tz_convert("UTC").timestamp())


def fetch_1m(entry: dict, start: pd.Timestamp, end: pd.Timestamp) -> pd.DataFrame | None:
    """entry: universe row (entry['symbol'], optional 'scs'). start/end: naive PKT."""
    raw_sym = str(entry.get("scs") or entry["symbol"]).strip()
    scs_sym = "KSE 100" if raw_sym.upper() == "KSE100" else raw_sym.upper()
    frm_all = _to_unix(start)
    cur_to = _to_unix(end)
    win_sec = 4 * 86400
    frames: list[pd.DataFrame] = []
    sess = requests.Session()
    sess.headers.update(HEADERS)

    reqs = 0
    while cur_to > frm_all and reqs < 8:
        cur_from = max(frm_all, cur_to - win_sec)
        params = {"symbol": scs_sym, "resolution": "1", "from": cur_from, "to": cur_to, "countback": CHUNK_BARS}
        payload = None
        last_err = None
        for base in BASE_URLS:
            try:
                r = sess.get(f"{base}/history", params=params, timeout=TIMEOUT)
                if r.status_code == 200:
                    payload = r.json()
                    break
                if r.status_code == 403:
                    raise BlockedError("SCS HTTP 403")
                if r.status_code in (429, 503):
                    raise RetryableError(f"SCS HTTP {r.status_code}")
                if r.status_code == 404:
                    raise SkipError("SCS HTTP 404")
                last_err = f"HTTP {r.status_code}"
            except (BlockedError, RetryableError, SkipError):
                raise
            except requests.Timeout as exc:
                last_err = f"timeout: {exc}"
            except Exception as exc:
                last_err = f"{type(exc).__name__}: {exc}"
        reqs += 1
        if payload is None:
            if not frames:
                raise RetryableError(last_err or "SCS no response")
            break
        if payload.get("s") != "ok" or not payload.get("t"):
            cur_to = cur_from - 1
            continue
        t = payload["t"]
        n = len(t)
        col = lambda k: payload.get(k) if isinstance(payload.get(k), list) and len(payload[k]) == n else [None] * n  # noqa: E731
        idx = pd.to_datetime(pd.Series(t, dtype="int64"), unit="s", utc=True).dt.tz_convert(PKT).dt.tz_localize(None)
        df = pd.DataFrame(
            {"open": col("o"), "high": col("h"), "low": col("l"), "close": col("c"), "volume": col("v")},
            index=pd.DatetimeIndex(idx),
        )
        frames.append(df)
        earliest = _to_unix(df.index.min())
        cur_to = (earliest - 1) if (earliest > cur_from + 3600 and len(df) >= int(CHUNK_BARS * 0.9)) else (cur_from - 1)
        time.sleep(0.25)

    if not frames:
        return None
    out = pd.concat(frames).sort_index()
    return out[~out.index.duplicated(keep="last")]
