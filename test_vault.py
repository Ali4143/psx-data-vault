"""Unit tests for psx_data_vault core: dedupe, 4-year trim, schema, session filter,
storage round trip, missing-day logic, cleaner rules and symbol canonicalization.

Run: python -m unittest test_vault -v
"""
import tempfile
import unittest
from datetime import date
from pathlib import Path

import pandas as pd
import pyarrow.parquet as pq

import data_cleaner
import vault_core as vc


def make_bars(timestamps, close=10.0):
    idx = pd.DatetimeIndex(timestamps)
    return pd.DataFrame(
        {"open": close, "high": close + 1, "low": close - 1, "close": close, "volume": 100},
        index=idx,
    )


class DedupeTests(unittest.TestCase):
    def test_duplicates_keep_last_row(self):
        raw = make_bars(["2026-11-23 10:00", "2026-11-23 10:00", "2026-11-23 10:01"])
        raw.iloc[0, raw.columns.get_loc("close")] = 1.0
        raw.iloc[1, raw.columns.get_loc("close")] = 2.0
        out = vc.normalize_bars(raw, "test")
        self.assertTrue(out.index.is_unique)
        self.assertEqual(len(out), 2)
        self.assertEqual(float(out.loc["2026-11-23 10:00", "close"]), 2.0)

    def test_merge_newer_wins(self):
        older = vc.normalize_bars(make_bars(["2026-11-23 10:00"], close=5.0), "scs")
        newer = vc.normalize_bars(make_bars(["2026-11-23 10:00", "2026-11-23 10:01"], close=6.0), "tradingview")
        merged = vc.merge_bars(older, newer)
        self.assertEqual(len(merged), 2)
        self.assertEqual(float(merged.loc["2026-11-23 10:00", "close"]), 6.0)
        self.assertEqual(merged.loc["2026-11-23 10:00", "source"], "tradingview")
        self.assertTrue(merged.index.is_unique)

    def test_tz_aware_input_converted_to_pkt(self):
        raw = make_bars(["2026-11-23 05:00"])          # UTC 05:00 = PKT 10:00
        raw.index = raw.index.tz_localize("UTC")
        out = vc.normalize_bars(raw, "yfinance")
        self.assertEqual(str(out.index[0]), "2026-11-23 10:00:00")
        self.assertIsNone(out.index.tz)


class TrimTests(unittest.TestCase):
    def test_trim_drops_bars_older_than_four_years(self):
        idx = pd.date_range("2020-01-01 10:00", "2026-11-27 10:00", freq="D")
        df = make_bars(idx)
        trimmed = vc.trim_to_window(df)
        latest = idx.max()
        cutoff = latest - pd.Timedelta(days=round(4 * 365.25))
        self.assertGreaterEqual(trimmed.index.min(), cutoff)
        self.assertEqual(trimmed.index.max(), latest)
        self.assertNotIn(cutoff - pd.Timedelta(days=1), trimmed.index)
        self.assertIn(latest - pd.Timedelta(days=3 * 365), trimmed.index)
        self.assertLess(len(trimmed), len(df))


class SchemaTests(unittest.TestCase):
    def test_output_schema(self):
        raw = make_bars(["2026-11-23 10:00", "2026-11-23 10:01", "2026-11-23 10:01"])
        out = vc.normalize_bars(raw, "scs")
        self.assertEqual(list(out.columns), vc.OUTPUT_COLUMNS)
        for col in ["open", "high", "low", "close"]:
            self.assertEqual(out[col].dtype, "float32", col)
        self.assertEqual(out["volume"].dtype, "int64")
        self.assertTrue(pd.api.types.is_string_dtype(out["source"]))
        self.assertIsInstance(out.index, pd.DatetimeIndex)
        self.assertIsNone(out.index.tz)
        self.assertEqual(out.index.name, "datetime")
        self.assertTrue(out.index.is_monotonic_increasing)
        self.assertTrue(out.index.is_unique)


class SessionTests(unittest.TestCase):
    def test_mon_thu_window(self):
        ts = ["2026-11-23 09:29", "2026-11-23 09:30", "2026-11-23 15:29", "2026-11-23 15:30"]
        out = vc.normalize_bars(make_bars(ts), "t")
        self.assertEqual([str(t) for t in out.index],
                         ["2026-11-23 09:30:00", "2026-11-23 15:29:00"])

    def test_friday_two_sessions(self):
        ts = ["2026-11-27 09:14", "2026-11-27 09:15", "2026-11-27 11:59", "2026-11-27 12:00",
              "2026-11-27 13:00", "2026-11-27 14:30", "2026-11-27 16:29", "2026-11-27 16:30"]
        out = vc.normalize_bars(make_bars(ts), "t")
        self.assertEqual([str(t) for t in out.index], [
            "2026-11-27 09:15:00", "2026-11-27 11:59:00",
            "2026-11-27 14:30:00", "2026-11-27 16:29:00",
        ])

    def test_weekend_excluded(self):
        out = vc.normalize_bars(make_bars(["2026-11-28 10:00", "2026-11-29 10:00"]), "t")
        self.assertEqual(len(out), 0)


class StorageTests(unittest.TestCase):
    def test_roundtrip_is_zstd_and_schema_stable(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            df = vc.normalize_bars(make_bars(["2026-11-23 10:00", "2026-11-23 10:01"]), "scs")
            path = vc.write_symbol("TEST", df, base=base)
            back = vc.read_symbol("TEST", base=base)
            pd.testing.assert_frame_equal(back, df, check_dtype=False, check_freq=False)
            self.assertEqual(back["open"].dtype, "float32")
            self.assertEqual(back["volume"].dtype, "int64")
            self.assertEqual(back.index.name, "datetime")
            compression = pq.ParquetFile(path).metadata.row_group(0).column(0).compression
            self.assertEqual(compression, "ZSTD")


class CoverageTests(unittest.TestCase):
    def test_missing_skips_weekends_and_holidays(self):
        first = pd.Timestamp("2026-11-23")   # Monday
        last = pd.Timestamp("2026-11-27")    # Friday
        present = {date(2026, 11, 23), date(2026, 11, 25)}
        holidays = {date(2026, 11, 26)}
        missing = vc.missing_trading_days(present, first, last, holidays)
        self.assertEqual(missing, [date(2026, 11, 24), date(2026, 11, 27)])


class CleanerTests(unittest.TestCase):
    def test_broken_candle_dropped(self):
        raw = make_bars(["2026-11-23 10:00", "2026-11-23 10:01"])
        raw = vc.normalize_bars(raw, "t")
        raw.iloc[0, raw.columns.get_loc("high")] = 5.0   # high below close (10)
        cleaned, rep = data_cleaner.clean(raw)
        self.assertEqual(len(cleaned), 1)
        self.assertEqual(rep.dropped.get("broken_candle"), 1)

    def test_spike_dropped(self):
        a = vc.normalize_bars(make_bars(["2026-11-23 10:00"], close=10.0), "t")
        b = vc.normalize_bars(make_bars(["2026-11-23 10:01"], close=13.0), "t")
        cleaned, rep = data_cleaner.clean(vc.merge_bars(a, b))
        self.assertEqual(len(cleaned), 1)
        self.assertEqual(rep.dropped.get("spike"), 1)

    def test_clean_input_unchanged(self):
        df = vc.normalize_bars(make_bars(["2026-11-23 10:00", "2026-11-23 10:01"]), "t")
        cleaned, rep = data_cleaner.clean(df)
        self.assertEqual(rep.total_dropped, 0)
        self.assertEqual(len(cleaned), len(df))

    def test_canonical_symbol(self):
        self.assertEqual(data_cleaner.canonical_symbol(" ogdc "), "OGDC")
        self.assertEqual(data_cleaner.canonical_symbol("KSE-100"), "KSE100")
        with self.assertRaises(ValueError):
            data_cleaner.canonical_symbol("BAD/SYM")


if __name__ == "__main__":
    unittest.main()
