"""Data cleaner for psx_data_vault.

Runs before every write (vault_scraper.py, seed_import.py). Can also run standalone:
  python data_cleaner.py                    clean all symbols
  python data_cleaner.py --dry-run          report only
  python data_cleaner.py --symbols OGDC,HBL

Rules, in order:
  1. Sort index, drop duplicate timestamps (keep last).
  2. Drop NaN/inf prices.
  3. Drop non-positive prices.
  4. Drop broken candles (high < low, or open/close outside high-low).
  5. Negative volume becomes 0 (counted, not dropped).
  6. Drop bars outside PSX trading hours.
  7. Drop spikes: close moves more than MAX_BAR_MOVE vs previous bar.
Every rule is counted in CleanReport, so nothing is dropped silently.
"""
from __future__ import annotations

import argparse
import logging
import re
from dataclasses import dataclass, field

import numpy as np

import vault_core as vc

log = logging.getLogger("vault.cleaner")

MAX_BAR_MOVE = 0.20
TOL = 1e-6
PRICE_COLS = ["open", "high", "low", "close"]
SYMBOL_ALIASES = {"KSE-100": "KSE100", "KSE_100": "KSE100", "KSE 100": "KSE100"}


@dataclass
class CleanReport:
    input_rows: int = 0
    output_rows: int = 0
    dropped: dict = field(default_factory=dict)
    adjusted: dict = field(default_factory=dict)

    def add(self, rule: str, count: int) -> None:
        if count:
            self.dropped[rule] = self.dropped.get(rule, 0) + int(count)

    @property
    def total_dropped(self) -> int:
        return sum(self.dropped.values())


def canonical_symbol(raw: str) -> str:
    """One spelling per symbol, so OGDC, ogdc and 'OGDC ' all map to the same file."""
    s = re.sub(r"\s+", " ", str(raw)).strip().upper()
    s = SYMBOL_ALIASES.get(s, s)
    if not re.fullmatch(r"[A-Z0-9]{1,15}", s):
        raise ValueError(f"invalid symbol: {raw!r}")
    return s


def clean(df, max_move: float = MAX_BAR_MOVE):
    """Return (cleaned_frame, CleanReport). Input must use the vault schema index."""
    rep = CleanReport(input_rows=0 if df is None else len(df))
    if df is None or len(df) == 0:
        return vc.empty_frame(), rep

    out = df.copy()
    out = out[out.index.notna()].sort_index()
    out[PRICE_COLS] = out[PRICE_COLS].astype("float64")

    dup = out.index.duplicated(keep="last")
    rep.add("duplicate_timestamp", int(dup.sum()))
    out = out[~dup]

    def keep(rule: str, mask) -> None:
        nonlocal out
        mask = np.asarray(mask, dtype=bool)
        rep.add(rule, int((~mask).sum()))
        out = out[mask]

    prices = out[PRICE_COLS].to_numpy()
    keep("nan_or_inf", np.isfinite(prices).all(axis=1))
    keep("non_positive_price", (out[PRICE_COLS] > 0).all(axis=1).to_numpy())

    hi, lo = out["high"].to_numpy(), out["low"].to_numpy()
    body_hi = out[["open", "close"]].max(axis=1).to_numpy()
    body_lo = out[["open", "close"]].min(axis=1).to_numpy()
    keep("broken_candle", (hi >= lo) & (hi + TOL >= body_hi) & (lo - TOL <= body_lo))

    neg = int((out["volume"] < 0).sum())
    if neg:
        rep.adjusted["negative_volume_set_zero"] = neg
    out = out.assign(volume=out["volume"].fillna(0).clip(lower=0).astype("int64"))

    keep("outside_session", vc.session_mask(out.index))

    prev_close = out["close"].shift(1)
    move = (out["close"] / prev_close - 1).abs().fillna(0).to_numpy()
    keep("spike", move <= max_move)

    rep.output_rows = len(out)
    return out, rep


def clean_symbol_file(symbol: str, dry_run: bool = False):
    df = vc.read_symbol(symbol)
    if df is None:
        return None
    cleaned, rep = clean(df)
    if rep.total_dropped and not dry_run:
        vc.write_symbol(symbol, cleaned)
    return rep


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Clean vault parquet files")
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--symbols", default="")
    args = parser.parse_args(argv)

    vc.setup_logging()
    universe = [e["symbol"] for e in vc.load_universe()]
    if args.symbols:
        universe = [canonical_symbol(s) for s in args.symbols.split(",") if s.strip()]

    for sym in universe:
        rep = clean_symbol_file(sym, dry_run=args.dry_run)
        if rep is None:
            log.info("%s: no file yet", sym)
            continue
        log.info("%s: in=%d out=%d dropped=%s adjusted=%s%s", sym, rep.input_rows,
                 rep.output_rows, rep.dropped or "{}", rep.adjusted or "{}",
                 " [dry run]" if args.dry_run else "")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
