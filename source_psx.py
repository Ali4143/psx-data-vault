"""Source 2: PSX market data portal (dps.psx.com.pk). Polite client.

Rules:
- Reads robots.txt first and obeys it.
- Identifies itself honestly in the User-Agent (set PSX_CONTACT in env or GitHub variables).
- No browser spoofing, no proxies, no CAPTCHA or WAF bypass.
- 403/429 -> BlockedError: the scraper pauses this source. It is not retried.
- 503 or timeout -> RetryableError: backoff in the scraper.
- Unknown response shape -> SourceError with a short sample in the log.

Expected JSON: {"data": [[unix_ms, price, volume], ...]}. Verify on first run.
"""
from __future__ import annotations

import logging
import os
import threading
import urllib.robotparser
from urllib.parse import urljoin

import pandas as pd
import requests

from vault_core import PKT, BlockedError, RetryableError, SkipError, SourceError

NAME = "psx"
log = logging.getLogger("vault.psx")
BASE = "https://dps.psx.com.pk"
CONTACT = os.environ.get("PSX_CONTACT", "not-set")
USER_AGENT = f"psx-data-vault/1.0 (personal research; contact: {CONTACT})"
TIMEOUT = 20

_robots: urllib.robotparser.RobotFileParser | None = None
_robots_lock = threading.Lock()


def _robots_allowed(url: str) -> bool:
    global _robots
    with _robots_lock:
        if _robots is None:
            rp = urllib.robotparser.RobotFileParser()
            try:
                r = requests.get(urljoin(BASE, "/robots.txt"),
                                 headers={"User-Agent": USER_AGENT}, timeout=TIMEOUT)
            except requests.RequestException as exc:
                # Not retried per symbol: a network outage would otherwise sleep
                # 45 s for every symbol. The next run tries again.
                raise SourceError(f"robots.txt unreachable: {exc}") from exc
            if r.status_code == 200:
                rp.parse(r.text.splitlines())
            elif r.status_code in (401, 403):
                rp.parse(["User-agent: *", "Disallow: /"])   # conservative
            else:
                rp.parse([])                                  # no rules published
            _robots = rp
    return _robots.can_fetch(USER_AGENT, url)


def _parse_ticks(rows: list) -> pd.DataFrame:
    try:
        df = pd.DataFrame([[r[0], r[1], r[2]] for r in rows],
                          columns=["ts", "price", "volume"])
    except (IndexError, TypeError) as exc:
        raise SourceError(f"unexpected row shape: {str(rows[:2])[:200]}") from exc
    ts = (pd.to_datetime(df["ts"].astype("int64"), unit="ms", utc=True)
            .dt.tz_convert(PKT).dt.tz_localize(None))
    df.index = pd.DatetimeIndex(ts)
    return df[["price", "volume"]].astype("float64").sort_index()


def _ticks_to_1m(ticks: pd.DataFrame, start, end) -> pd.DataFrame | None:
    t = ticks[(ticks.index >= pd.Timestamp(start)) & (ticks.index <= pd.Timestamp(end))]
    if t.empty:
        return None
    kw = dict(label="left", closed="left")
    bars = t["price"].resample("1min", **kw).ohlc()
    bars["volume"] = t["volume"].resample("1min", **kw).sum()
    bars = bars.dropna(subset=["open"])
    return bars[["open", "high", "low", "close", "volume"]] if len(bars) else None


def fetch_1m(entry: dict, start: pd.Timestamp, end: pd.Timestamp) -> pd.DataFrame | None:
    symbol = entry.get("psx") or entry["symbol"]
    url = f"{BASE}/timeseries/int/{symbol}"

    if not _robots_allowed(url):
        raise SkipError("disallowed by robots.txt")

    try:
        r = requests.get(url, headers={"User-Agent": USER_AGENT, "Accept": "application/json"},
                         timeout=TIMEOUT)
    except requests.Timeout as exc:
        raise RetryableError("timeout") from exc
    except requests.RequestException as exc:
        raise SourceError(f"request failed: {exc}") from exc

    if r.status_code in (403, 429):
        raise BlockedError(f"HTTP {r.status_code}")
    if r.status_code == 503:
        raise RetryableError("HTTP 503")
    if r.status_code == 404:
        raise SkipError("HTTP 404")
    if r.status_code != 200:
        raise SourceError(f"HTTP {r.status_code}")

    try:
        payload = r.json()
    except ValueError as exc:
        raise SourceError("response is not JSON") from exc

    rows = payload.get("data") if isinstance(payload, dict) else None
    if not rows:
        return None
    return _ticks_to_1m(_parse_ticks(rows), start, end)
