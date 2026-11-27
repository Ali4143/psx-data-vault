"""Source: SCS adapter. STUB. Plug in your existing working SCS fetcher.

Contract for fetch_1m:
  - Return a DataFrame with a DatetimeIndex (bar open time, naive PKT or tz-aware)
    and columns open, high, low, close, volume. Return None if there is no data.
  - Raise RetryableError on timeouts, HTTP 429 or HTTP 503.
  - Raise BlockedError on HTTP 403 (or 429 if you want the breaker to pause this source).
  - Raise SkipError on HTTP 404 or when unconfigured.
  - Raise SourceError for anything else.
"""
from __future__ import annotations

import pandas as pd

from vault_core import SkipError

NAME = "scs"


def fetch_1m(entry: dict, start: pd.Timestamp, end: pd.Timestamp) -> pd.DataFrame | None:
    """entry: universe row (entry['symbol'], optional overrides). start/end: naive PKT."""
    raise SkipError("SCS adapter not configured: implement fetch_1m in source_scs.py")
