"""Import existing local 1-minute parquet files into data/<SYMBOL>_1m.parquet.

Examples:
  python seed_import.py "C:\\data\\seed_folder"
  python seed_import.py OGDC_1m.parquet HBL.parquet --input-tz UTC --dry-run

Rules:
  - Symbol comes from the filename: OGDC_1m.parquet or OGDC.parquet -> OGDC.
  - Seed bars are merged UNDER live data. Live fetches win on overlapping timestamps.
  - Result is cleaned by data_cleaner, deduplicated, and trimmed to KEEP_YEARS.
  - Naive timestamps are read as --input-tz (default Asia/Karachi).
"""
from __future__ import annotations

import argparse
import logging
import re
from pathlib import Path

import pandas as pd

import data_cleaner
import vault_core as vc

log = logging.getLogger("vault.seed")
TIME_COLUMNS = ["datetime", "timestamp", "date", "time"]
SUFFIX_RE = re.compile(r"(_1m|_1min|_1-minute)$", re.IGNORECASE)


def symbol_from_path(path: Path) -> str:
    return data_cleaner.canonical_symbol(SUFFIX_RE.sub("", path.stem))


def load_seed(path: Path, input_tz: str, source_name: str) -> pd.DataFrame:
    df = pd.read_parquet(path)
    df.columns = [str(c).strip().lower() for c in df.columns]
    if not isinstance(df.index, pd.DatetimeIndex):
        col = next((c for c in TIME_COLUMNS if c in df.columns), None)
        if col is None:
            raise ValueError("no DatetimeIndex and no datetime/timestamp/date/time column")
        df = df.set_index(col)
    idx = pd.DatetimeIndex(pd.to_datetime(df.index))
    if idx.tz is None:
        idx = idx.tz_localize(input_tz)
    df.index = idx.tz_convert(vc.PKT).tz_localize(None)
    return vc.normalize_bars(df, source_name)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Import local 1-minute parquet seeds")
    parser.add_argument("paths", nargs="+", help="parquet files or folders")
    parser.add_argument("--input-tz", default=vc.PKT,
                        help="timezone of naive timestamps in the seed files (default Asia/Karachi)")
    parser.add_argument("--source-name", default="seed", help="value written to the source column")
    parser.add_argument("--dry-run", action="store_true", help="report only, write nothing")
    args = parser.parse_args(argv)

    vc.setup_logging()
    files: list[Path] = []
    for raw in args.paths:
        p = Path(raw)
        if p.is_dir():
            files += sorted(p.glob("*.parquet"))
        elif p.is_file():
            files.append(p)
        else:
            log.error("not found: %s", p)
    if not files:
        log.error("no parquet files to import")
        return 1

    universe = {e["symbol"] for e in vc.load_universe()}
    imported = 0
    for f in files:
        try:
            sym = symbol_from_path(f)
        except ValueError as exc:
            log.error("%s: skipped (%s)", f.name, exc)
            continue
        if sym not in universe:
            log.warning("%s is not in universe.json. Importing anyway.", sym)
        try:
            seed = load_seed(f, args.input_tz, args.source_name)
        except Exception as exc:
            log.error("%s: skipped (%s)", f.name, exc)
            continue
        if seed.empty:
            log.warning("%s: no bars inside PSX sessions", f.name)
            continue

        live = vc.read_symbol(sym)
        before = 0 if live is None else len(live)
        merged = vc.trim_to_window(vc.merge_bars(seed, live))   # live is "newer" and wins
        cleaned, rep = data_cleaner.clean(merged)
        log.info("%s: seed=%d rows, existing=%d, merged+cleaned=%d (%s -> %s) dropped=%s%s",
                 sym, len(seed), before, len(cleaned),
                 cleaned.index.min(), cleaned.index.max(), rep.dropped or "{}",
                 " [dry run]" if args.dry_run else "")
        if not args.dry_run and len(cleaned):
            vc.write_symbol(sym, cleaned)
        imported += 1

    log.info("Imported %d of %d file(s). Run health_check.py to refresh health.", imported, len(files))
    return 0 if imported else 1


if __name__ == "__main__":
    raise SystemExit(main())
