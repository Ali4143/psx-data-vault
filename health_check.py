"""Build health/vault_health.json from the parquet files on disk (no network).

Usage: python health_check.py
vault_scraper.py calls build_health() at the end of every run.
"""
from __future__ import annotations

from datetime import date

import pandas as pd

import vault_core as vc


def _status(last: date, missing: int, expected: date, failed_today: bool) -> str:
    if last < expected or missing > vc.STALE_MISSING_WARN or failed_today:
        return "WARN"
    return "OK"


def symbol_health(entry: dict, failed: dict, holidays: set[date], expected: date, base=None) -> dict:
    sym = entry["symbol"]
    row = {
        "symbol": sym,
        "sector": entry.get("sector", "Unknown"),
        "note": entry.get("note", ""),
        "first_date": None,
        "last_date": None,
        "days": 0,
        "bars": 0,
        "missing_days": 0,
        "mb": 0.0,
        "source": "",
        "status": "ERROR",
        "last_error": failed.get(sym, ""),
    }
    path = vc.symbol_path(sym, base)
    if not path.exists():
        return row
    df = vc.read_symbol(sym, base)
    if df is None or df.empty:
        return row

    first = df.index.min().normalize()
    last = df.index.max().normalize()
    present = {d.date() for d in df.index.normalize().unique()}
    missing = vc.missing_trading_days(present, first, last, holidays)

    row.update({
        "first_date": first.strftime("%Y-%m-%d"),
        "last_date": last.strftime("%Y-%m-%d"),
        "days": len(present),
        "bars": int(len(df)),
        "missing_days": len(missing),
        "mb": round(path.stat().st_size / 1_000_000, 3),
        "source": ", ".join(sorted(str(s) for s in df["source"].unique())),
        "status": _status(last.date(), len(missing), expected, sym in failed),
    })
    return row


def build_health(state: dict, base=None, now: pd.Timestamp | None = None) -> dict:
    now = now or vc.now_pkt()
    holidays = vc.load_holidays()
    expected = vc.expected_last_session(now, holidays)
    today = now.strftime("%Y-%m-%d")
    failed = (state.get("days", {}).get(today) or {}).get("failed", {})
    last_run = state.get("last_run") or {}

    rows = [symbol_health(e, failed, holidays, expected, base) for e in vc.load_universe()]
    total_mb = round(sum(r["mb"] for r in rows), 3)
    ok_count = sum(1 for r in rows if r["status"] == "OK")

    return {
        "last_sync_pkt": state.get("last_sync_pkt") or last_run.get("at") or now.strftime("%Y-%m-%d %H:%M:%S"),
        "generated_pkt": now.strftime("%Y-%m-%d %H:%M:%S"),
        "expected_last_session": expected.isoformat(),
        "keep_years": vc.KEEP_YEARS,
        "total_stocks": len(rows),
        "total_mb": total_mb,
        "ok_count": ok_count,
        "failed_symbols": sorted(failed),
        "symbols": rows,
    }


def main() -> int:
    health = build_health(vc.load_state())
    vc.write_json_atomic(vc.health_dir() / "vault_health.json", health)
    print(f"{'SYMBOL':<12}{'STATUS':<8}{'BARS':>9}  {'FIRST':<11}{'LAST':<11}{'MISSING':>8}")
    for r in health["symbols"]:
        print(f"{r['symbol']:<12}{r['status']:<8}{r['bars']:>9}  "
              f"{(r['first_date'] or '-'):<11}{(r['last_date'] or '-'):<11}{r['missing_days']:>8}")
    print(f"\nOK {health['ok_count']}/{health['total_stocks']} | "
          f"{health['total_mb']} MB | last sync {health['last_sync_pkt']}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
