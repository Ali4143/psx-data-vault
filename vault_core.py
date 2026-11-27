"""Shared core for psx_data_vault: paths, schema, PSX session filter, dedupe,
4-year trim, storage, state and exceptions used by source adapters."""
from __future__ import annotations

import json
import logging
import os
import sys
from datetime import date, datetime, time, timedelta
from pathlib import Path

import numpy as np
import pandas as pd

# ---------- constants ----------
PKT = "Asia/Karachi"
KEEP_YEARS = 4.0
OHLC = ["open", "high", "low", "close"]
OUTPUT_COLUMNS = ["open", "high", "low", "close", "volume", "source"]
DTYPES = {
    "open": "float32", "high": "float32", "low": "float32", "close": "float32",
    "volume": "int64", "source": "object",
}
INDEX_NAME = "datetime"
STALE_MISSING_WARN = 3        # more missing trading days than this -> WARN
STATE_RETENTION_DAYS = 30

# Bar timestamps are bar OPEN times. Each window is [start, end).
SESSION_MON_THU = ((9, 30), (15, 30))
SESSION_FRI = (((9, 15), (12, 0)), ((14, 30), (16, 30)))

ROOT = Path(__file__).resolve().parent
UNIVERSE_PATH = ROOT / "universe.json"
HOLIDAYS_PATH = ROOT / "holidays.json"


# ---------- exceptions used by source adapters ----------
class SourceError(Exception):
    """Source failed for this symbol. The next source is tried."""


class RetryableError(SourceError):
    """Timeout, HTTP 429 or HTTP 503. Back off and retry the same source."""


class SkipError(SourceError):
    """Source not configured, or symbol refused (HTTP 404). No retry."""


class BlockedError(SkipError):
    """Source blocked us (HTTP 403/429). Scraper opens a cooldown. No retry."""


# ---------- paths ----------
def vault_dir() -> Path:
    env = os.environ.get("PSX_VAULT_DIR")
    return Path(env).resolve() if env else ROOT


def data_dir(base: Path | None = None) -> Path:
    return (base or vault_dir()) / "data"


def health_dir(base: Path | None = None) -> Path:
    return (base or vault_dir()) / "health"


def state_path(base: Path | None = None) -> Path:
    return (base or vault_dir()) / "state.json"


def symbol_path(symbol: str, base: Path | None = None) -> Path:
    return data_dir(base) / f"{symbol}_1m.parquet"


def log_dir() -> Path:
    env = os.environ.get("PSX_LOG_DIR")
    return Path(env).resolve() if env else ROOT / "logs"


# ---------- time ----------
def now_pkt() -> pd.Timestamp:
    """Current wall-clock time in PKT, as a naive Timestamp."""
    return pd.Timestamp.now(tz=PKT).tz_localize(None)


def expected_last_session(now: pd.Timestamp, holidays: set[date]) -> date:
    """Most recent PSX trading day that should have data by `now`."""
    d = now.date()
    if now.time() < time(9, 15):
        d -= timedelta(days=1)
    while d.weekday() >= 5 or d in holidays:
        d -= timedelta(days=1)
    return d


# ---------- logging ----------
def setup_logging() -> None:
    root = logging.getLogger()
    if root.handlers:
        return
    log_dir().mkdir(parents=True, exist_ok=True)
    fmt = logging.Formatter("%(asctime)s %(levelname)-7s %(name)s: %(message)s")
    console = logging.StreamHandler(sys.stdout)
    console.setFormatter(fmt)
    file_handler = logging.FileHandler(log_dir() / "vault.log", encoding="utf-8")
    file_handler.setFormatter(fmt)
    root.setLevel(logging.INFO)
    root.addHandler(console)
    root.addHandler(file_handler)


# ---------- JSON ----------
def write_json_atomic(path: Path, obj) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.parent / (path.name + ".tmp")
    tmp.write_text(json.dumps(obj, indent=2, ensure_ascii=False), encoding="utf-8")
    os.replace(tmp, path)


# ---------- universe and holidays ----------
def read_universe_file(path: Path = UNIVERSE_PATH) -> dict:
    return json.loads(path.read_text(encoding="utf-8"))


def load_universe(path: Path = UNIVERSE_PATH) -> list[dict]:
    entries = read_universe_file(path)["entries"]
    seen: set[str] = set()
    for e in entries:
        e["symbol"] = str(e["symbol"]).strip().upper()
        if e["symbol"] in seen:
            raise ValueError(f"duplicate symbol in universe.json: {e['symbol']}")
        seen.add(e["symbol"])
    return entries


def save_universe(entries: list[dict], path: Path = UNIVERSE_PATH) -> None:
    doc = read_universe_file(path)
    doc["entries"] = entries
    write_json_atomic(path, doc)


def load_holidays(path: Path = HOLIDAYS_PATH) -> set[date]:
    if not path.exists():
        return set()
    raw = json.loads(path.read_text(encoding="utf-8")).get("holidays", [])
    return {datetime.strptime(d, "%Y-%m-%d").date() for d in raw}


# ---------- session filter ----------
def _minutes(hm: tuple[int, int]) -> int:
    return hm[0] * 60 + hm[1]


def session_mask(index: pd.DatetimeIndex) -> np.ndarray:
    """True for bars inside PSX trading hours. Mon-Thu 09:30-15:30;
    Fri 09:15-12:00 and 14:30-16:30. Weekends are excluded."""
    dow = np.asarray(index.dayofweek)
    minutes = np.asarray(index.hour * 60 + index.minute)
    start, end = SESSION_MON_THU
    mon_thu = (dow <= 3) & (minutes >= _minutes(start)) & (minutes < _minutes(end))
    fri = np.zeros(len(index), dtype=bool)
    for start, end in SESSION_FRI:
        fri |= (dow == 4) & (minutes >= _minutes(start)) & (minutes < _minutes(end))
    return mon_thu | fri


# ---------- schema and cleaning ----------
def empty_frame() -> pd.DataFrame:
    return pd.DataFrame(
        {c: pd.Series([], dtype=t) for c, t in DTYPES.items()},
        index=pd.DatetimeIndex([], name=INDEX_NAME),
    )


def normalize_bars(df: pd.DataFrame | None, source: str) -> pd.DataFrame:
    """Coerce any source frame to the vault schema.

    Input: DatetimeIndex (naive PKT, or tz-aware which is converted to PKT)
    and columns open/high/low/close/volume (case-insensitive).
    Output: sorted, deduplicated (keep last), session-filtered, naive PKT index.
    """
    if df is None or len(df) == 0:
        return empty_frame()

    out = df.copy()
    out.columns = [str(c).strip().lower() for c in out.columns]
    missing = [c for c in OHLC + ["volume"] if c not in out.columns]
    if missing:
        raise ValueError(f"source frame missing columns: {missing}")

    idx = pd.DatetimeIndex(pd.to_datetime(out.index))
    if idx.tz is not None:
        idx = idx.tz_convert(PKT).tz_localize(None)

    out = out[OHLC + ["volume"]]
    out.index = idx.floor("min")
    out = out[out.index.notna()].dropna(subset=OHLC).sort_index()
    out = out[~out.index.duplicated(keep="last")]
    out = out[session_mask(out.index)]
    if out.empty:
        return empty_frame()

    return pd.DataFrame(
        {
            "open": out["open"].astype("float32").to_numpy(),
            "high": out["high"].astype("float32").to_numpy(),
            "low": out["low"].astype("float32").to_numpy(),
            "close": out["close"].astype("float32").to_numpy(),
            "volume": out["volume"].fillna(0).clip(lower=0).astype("int64").to_numpy(),
            "source": np.full(len(out), source, dtype=object),
        },
        index=pd.DatetimeIndex(out.index, name=INDEX_NAME),
    )


def enforce_schema(df: pd.DataFrame) -> pd.DataFrame:
    out = df[OUTPUT_COLUMNS].copy()
    for col, dtype in DTYPES.items():
        out[col] = out[col].astype(dtype)
    out["source"] = out["source"].astype(str)
    out.index = pd.DatetimeIndex(out.index, name=INDEX_NAME)
    return out


def merge_bars(older: pd.DataFrame | None, newer: pd.DataFrame | None) -> pd.DataFrame:
    """Combine two normalized frames. On duplicate timestamps, `newer` wins."""
    if older is None or len(older) == 0:
        return newer.copy() if newer is not None else empty_frame()
    if newer is None or len(newer) == 0:
        return older.copy()
    combined = pd.concat([older, newer])
    combined = combined[~combined.index.duplicated(keep="last")].sort_index()
    combined.index.name = INDEX_NAME
    return combined


def trim_to_window(df: pd.DataFrame, keep_years: float = KEEP_YEARS) -> pd.DataFrame:
    """Drop bars older than `keep_years` before the latest timestamp."""
    if len(df) == 0:
        return df
    cutoff = df.index.max() - pd.Timedelta(days=round(keep_years * 365.25))
    return df[df.index >= cutoff]


# ---------- storage ----------
def read_symbol(symbol: str, base: Path | None = None) -> pd.DataFrame | None:
    path = symbol_path(symbol, base)
    if not path.exists():
        return None
    df = pd.read_parquet(path)
    if not isinstance(df.index, pd.DatetimeIndex):
        raise ValueError(f"{path.name}: index is not a DatetimeIndex")
    return df


def write_symbol(symbol: str, df: pd.DataFrame, base: Path | None = None) -> Path:
    """Write zstd parquet atomically (temp file, then replace)."""
    path = symbol_path(symbol, base)
    path.parent.mkdir(parents=True, exist_ok=True)
    out = enforce_schema(df)
    tmp = path.parent / (path.name + ".tmp")
    out.to_parquet(tmp, compression="zstd", engine="pyarrow")
    os.replace(tmp, path)
    return path


# ---------- coverage ----------
def expected_trading_days(first, last, holidays: set[date]) -> list[date]:
    return [d.date() for d in pd.bdate_range(first, last) if d.date() not in holidays]


def missing_trading_days(present: set[date], first, last, holidays: set[date]) -> list[date]:
    return [d for d in expected_trading_days(first, last, holidays) if d not in present]


# ---------- checkpoint state ----------
def load_state(base: Path | None = None) -> dict:
    path = state_path(base)
    if path.exists():
        return json.loads(path.read_text(encoding="utf-8"))
    return {"days": {}, "breakers": {}, "last_run": None, "last_sync_pkt": None}


def save_state(state: dict, base: Path | None = None) -> None:
    write_json_atomic(state_path(base), state)


def prune_state(state: dict, today: date) -> None:
    cutoff = (today - timedelta(days=STATE_RETENTION_DAYS)).isoformat()
    state["days"] = {d: v for d, v in state.get("days", {}).items() if d >= cutoff}
