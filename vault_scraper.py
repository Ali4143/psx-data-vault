"""Smart, polite 1-minute scraper for psx_data_vault.

- Market-hours guard: Mon-Fri 09:00-16:45 PKT, skipped on holidays (override: --force).
- Source order per symbol: scs -> psx -> tradingview -> yfinance.
- Circuit breaker per source: blocked (403/429) sources are paused in state.json
  with a growing cooldown and are NOT called during it. Repeated transport failures
  pause a source for 15 minutes. Block bypass is never attempted.
- Backoff 5s -> 15s -> 45s on timeouts and 503.
- Duplicate protection: timestamps deduped on merge; a symbol synced in the last
  5 minutes is skipped; a run lock stops overlapping runs.
- Time budget: after 40 minutes no new symbols start; the rest are deferred.
- data_cleaner runs on every write.

Usage:
  python vault_scraper.py                  normal run
  python vault_scraper.py --retry-failed   only today's failures
  python vault_scraper.py --symbols OGDC,HBL
  python vault_scraper.py --force          ignore market hours
"""
from __future__ import annotations

import argparse
import logging
import os
import random
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import time as dtime, timedelta

import pandas as pd

import data_cleaner
import health_check
import source_psx
import source_scs
import source_tradingview
import source_yfinance
import vault_core as vc
from vault_core import BlockedError, RetryableError, SkipError, SourceError

log = logging.getLogger("vault.scraper")

SOURCES = [source_scs, source_psx, source_tradingview, source_yfinance]
MAX_WORKERS = 2
JITTER_RANGE = (0.4, 1.0)
BACKOFF_SECONDS = (5, 15, 45)
NEW_SYMBOL_LOOKBACK_DAYS = 7
OVERLAP_DAYS = 2
MARKET_OPEN = dtime(9, 0)
MARKET_CLOSE = dtime(16, 45)
MAX_RUN_MINUTES = 40
DEDUPE_MINUTES = 5
LOCK_STALE_MINUTES = 60
STRIKES_TO_OPEN = 3
TRANSPORT_COOLDOWN_MIN = 15
BLOCK_COOLDOWN_MIN = 60
MAX_COOLDOWN_MIN = 360

_state_lock = threading.Lock()


@dataclass
class SymbolResult:
    symbol: str
    status: str          # ok | failed | skipped | deferred
    source: str | None
    rows: int
    reason: str


def _lock_path():
    return vc.log_dir() / "run.lock"


# ---------- market hours and lock ----------
def market_open(now: pd.Timestamp, holidays: set) -> bool:
    if now.weekday() >= 5 or now.date() in holidays:
        return False
    return MARKET_OPEN <= now.time() <= MARKET_CLOSE


def acquire_lock() -> bool:
    path = _lock_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.exists():
        age_min = (time.time() - path.stat().st_mtime) / 60
        if age_min < LOCK_STALE_MINUTES:
            return False
        log.warning("Removing stale lock (%.0f min old).", age_min)
        path.unlink(missing_ok=True)
    try:
        fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
    except FileExistsError:
        return False
    os.write(fd, str(os.getpid()).encode())
    os.close(fd)
    return True


def release_lock() -> None:
    _lock_path().unlink(missing_ok=True)


# ---------- circuit breaker ----------
def _breaker(state: dict, name: str) -> dict:
    return state.setdefault("breakers", {}).setdefault(
        name, {"blocks": 0, "strikes": 0, "open_until": None, "reason": ""})


def breaker_open(state: dict, name: str) -> str | None:
    b = state.get("breakers", {}).get(name)
    if not b or not b.get("open_until"):
        return None
    until = pd.Timestamp(b["open_until"])
    return b["open_until"] if vc.now_pkt() < until else None


def open_breaker(state: dict, name: str, reason: str, blocked: bool) -> None:
    b = _breaker(state, name)
    if blocked:
        minutes = min(BLOCK_COOLDOWN_MIN * (2 ** b["blocks"]), MAX_COOLDOWN_MIN)
        b["blocks"] += 1
    else:
        minutes = TRANSPORT_COOLDOWN_MIN
    b["strikes"] = 0
    b["open_until"] = (vc.now_pkt() + timedelta(minutes=minutes)).strftime("%Y-%m-%d %H:%M:%S")
    b["reason"] = reason
    log.error("Breaker OPEN for %s until %s (%s)", name, b["open_until"], reason)


def record_strike(state: dict, name: str, reason: str) -> None:
    b = _breaker(state, name)
    b["strikes"] += 1
    if b["strikes"] >= STRIKES_TO_OPEN:
        open_breaker(state, name, reason, blocked=False)


def record_success(state: dict, name: str) -> None:
    b = _breaker(state, name)
    b.update({"blocks": 0, "strikes": 0, "open_until": None, "reason": ""})


# ---------- fetch helpers ----------
def _fetch_with_backoff(src, entry: dict, start, end):
    last_exc: Exception | None = None
    for delay in (0, *BACKOFF_SECONDS):
        if delay:
            log.warning("%s %s: retryable (%s). Sleeping %ss.", src.NAME, entry["symbol"], last_exc, delay)
            time.sleep(delay)
        time.sleep(random.uniform(*JITTER_RANGE))
        try:
            return src.fetch_1m(entry, start, end)
        except RetryableError as exc:
            last_exc = exc
    raise SourceError(f"retries exhausted ({last_exc})")


def _window(existing: pd.DataFrame | None, now: pd.Timestamp):
    if existing is not None and len(existing):
        start = existing.index.max().normalize() - pd.Timedelta(days=OVERLAP_DAYS)
    else:
        start = now - pd.Timedelta(days=NEW_SYMBOL_LOOKBACK_DAYS)
    return start, now


def _recently_synced(day: dict, symbol: str) -> str | None:
    with _state_lock:
        last = day.get("last_ok", {}).get(symbol)
    if not last:
        return None
    age = vc.now_pkt() - pd.Timestamp(last["at"])
    return last["source"] if age < pd.Timedelta(minutes=DEDUPE_MINUTES) else None


# ---------- per-symbol work ----------
def process_symbol(entry: dict, state: dict, day: dict, deadline: float) -> SymbolResult:
    symbol = entry["symbol"]
    if time.monotonic() > deadline:
        return SymbolResult(symbol, "deferred", None, 0, "time budget used; next run")

    recent = _recently_synced(day, symbol)
    if recent:
        return SymbolResult(symbol, "skipped", recent, 0, "synced in last 5 min")

    try:
        existing = vc.read_symbol(symbol)
    except Exception as exc:
        return SymbolResult(symbol, "failed", None, 0, f"existing file unreadable: {exc}")

    now = vc.now_pkt()
    start, end = _window(existing, now)
    reasons: list[str] = []

    for src in SOURCES:
        name = src.NAME
        with _state_lock:
            paused = breaker_open(state, name)
        if paused:
            reasons.append(f"{name}: paused until {paused}")
            continue
        try:
            raw = _fetch_with_backoff(src, entry, start, end)
            bars = vc.normalize_bars(raw, name)
            if len(bars) == 0:
                reasons.append(f"{name}: no bars")
                continue
            merged = vc.trim_to_window(vc.merge_bars(existing, bars))
            cleaned, rep = data_cleaner.clean(merged)
            if len(cleaned) == 0:
                reasons.append(f"{name}: all bars rejected by cleaner")
                continue
            vc.write_symbol(symbol, cleaned)
            with _state_lock:
                record_success(state, name)
            if rep.total_dropped:
                log.info("%s: cleaner dropped %s", symbol, rep.dropped)
            log.info("%s: %d new bars from %s (file now %d rows)", symbol, len(bars), name, len(cleaned))
            return SymbolResult(symbol, "ok", name, len(bars), " | ".join(reasons))
        except BlockedError as exc:
            with _state_lock:
                open_breaker(state, name, str(exc), blocked=True)
            reasons.append(f"{name}: blocked ({exc})")
        except SkipError as exc:
            reasons.append(f"{name}: skipped ({exc})")
        except SourceError as exc:
            with _state_lock:
                record_strike(state, name, str(exc))
            reasons.append(f"{name}: {exc}")
        except Exception as exc:  # a broken adapter must never crash the run
            log.exception("%s: adapter %s raised", symbol, name)
            with _state_lock:
                record_strike(state, name, f"unexpected {type(exc).__name__}")
            reasons.append(f"{name}: unexpected {type(exc).__name__}: {exc}")

    reason = " | ".join(reasons) or "no sources"
    log.error("%s: FAILED. %s", symbol, reason)
    return SymbolResult(symbol, "failed", None, 0, reason)


# ---------- run ----------
def _apply(day: dict, results: list[SymbolResult]) -> None:
    stamp = vc.now_pkt().strftime("%Y-%m-%d %H:%M:%S")
    day.setdefault("last_ok", {})
    for r in results:
        if r.status == "ok":
            if r.symbol not in day["succeeded"]:
                day["succeeded"].append(r.symbol)
            day["failed"].pop(r.symbol, None)
            day["last_ok"][r.symbol] = {"at": stamp, "source": r.source}
        elif r.status == "failed":
            day["failed"][r.symbol] = r.reason
            if r.symbol in day["succeeded"]:
                day["succeeded"].remove(r.symbol)
    day["deferred"] = [r.symbol for r in results if r.status == "deferred"]


def _run(args, now: pd.Timestamp, today: str) -> int:
    state = vc.load_state()
    day = state["days"].setdefault(today, {"succeeded": [], "failed": {}, "last_ok": {}, "deferred": []})
    day.setdefault("last_ok", {})
    day.setdefault("deferred", [])

    universe = vc.load_universe()
    if args.symbols:
        wanted = {data_cleaner.canonical_symbol(s) for s in args.symbols.split(",") if s.strip()}
        universe = [e for e in universe if e["symbol"] in wanted]

    mode = "full"
    if args.retry_failed:
        mode = "retry-failed"
        universe = [e for e in universe if e["symbol"] in day["failed"]]

    log.info("Run start PKT=%s mode=%s symbols=%d", now.strftime("%Y-%m-%d %H:%M:%S"), mode, len(universe))

    deadline = time.monotonic() + MAX_RUN_MINUTES * 60
    results: list[SymbolResult] = []
    if universe:
        with ThreadPoolExecutor(max_workers=MAX_WORKERS) as pool:
            futures = [pool.submit(process_symbol, e, state, day, deadline) for e in universe]
            results = [f.result() for f in futures]

    _apply(day, results)
    ok = sum(r.status == "ok" for r in results)
    if ok:
        state["last_sync_pkt"] = vc.now_pkt().strftime("%Y-%m-%d %H:%M:%S")
    state["last_run"] = {
        "at": vc.now_pkt().strftime("%Y-%m-%d %H:%M:%S"), "mode": mode,
        "attempted": len(results), "ok": ok,
        "failed": sum(r.status == "failed" for r in results),
        "deferred": sum(r.status == "deferred" for r in results),
    }
    vc.prune_state(state, now.date())
    vc.save_state(state)

    health = health_check.build_health(state, now=vc.now_pkt())
    vc.write_json_atomic(vc.health_dir() / "vault_health.json", health)
    log.info("Run done: ok=%d failed=%d deferred=%d total_mb=%.2f",
             ok, len(day["failed"]), len(day["deferred"]), health["total_mb"])
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="PSX 1-minute vault scraper")
    parser.add_argument("--retry-failed", action="store_true")
    parser.add_argument("--symbols", default="")
    parser.add_argument("--force", action="store_true", help="ignore market hours")
    args = parser.parse_args(argv)

    vc.setup_logging()
    now = vc.now_pkt()
    holidays = vc.load_holidays()
    if not args.force and not market_open(now, holidays):
        log.info("Market closed at %s PKT (or holiday). Nothing to do.", now.strftime("%Y-%m-%d %H:%M"))
        return 0

    if not acquire_lock():
        log.warning("Another run holds the lock. Exiting.")
        return 0
    try:
        return _run(args, now, now.strftime("%Y-%m-%d"))
    finally:
        release_lock()


if __name__ == "__main__":
    raise SystemExit(main())
