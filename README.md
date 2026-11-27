# psx_data_vault

Rolling 4-year 1-minute OHLCV vault for the KSE-100 index and 64 PSX stocks.
GitHub Actions runs it every 15 minutes during PSX market hours and publishes
the data to an orphan `data` branch. A Streamlit dashboard monitors health.

## What it does

- Accumulates from the first run. Bars older than the earliest source fetch are never invented.
- Sources per symbol, in order: `scs` (your adapter), `psx` (PSX portal), `tradingview`, `yfinance`.
- Circuit breaker per source. A source that returns 403/429 is paused with a growing cooldown
  (60 min, 2 h, 4 h, max 6 h) and is not called during it. Block bypass is never attempted.
- Cleaner runs before every write. Every dropped row is counted in the log.
- Dedupe on timestamps, a 5-minute per-symbol sync guard, and a run lock.
- Market-hours guard: Mon–Fri 09:00–16:45 PKT, skipped on holidays unless `--force`.

## Setup (Windows)

```powershell
cd C:\Users\Ali\Music\psx_data_vault
py -3.11 -m venv .venv
.venv\Scripts\activate
pip install -r requirements.txt
```

Optional TradingView adapter:

```powershell
pip install git+https://github.com/rongardF/tvdatafeed.git
```

## Run

```powershell
python vault_scraper.py                  # normal run (only inside market hours)
python vault_scraper.py --force          # run outside market hours (testing)
python vault_scraper.py --retry-failed   # only today's failures
python vault_scraper.py --symbols OGDC,HBL
python data_cleaner.py --dry-run         # report what cleaner would drop
python health_check.py                   # rebuild health from disk, no network
python seed_import.py "C:\path\to\seed_folder"
python seed_import.py "C:\path\file.parquet" --input-tz UTC --dry-run
python -m unittest test_vault -v
streamlit run app.py --server.port 8504
```

Local runs write to `data/`, `health/`, and `state.json` in the project folder.
Set `PSX_VAULT_DIR` to write elsewhere.

## Output schema

Each symbol is stored at `data/<SYMBOL>_1m.parquet` with zstd compression.

| Column | Type |
|---|---|
| index `datetime` | naive `DatetimeIndex`, PKT, `YYYY-MM-DD HH:MM:SS` |
| `open`, `high`, `low`, `close` | `float32` |
| `volume` | `int64` |
| `source` | `str` (`scs`, `psx`, `tradingview`, `yfinance`, or the `--source-name` used for seeds) |

Rules applied to every write:

- Sorted ascending. Duplicates removed with `keep="last"`, so newer data wins.
- Timestamps are bar **open** times. Windows are `[start, end)`.
- Mon–Thu 09:30–15:30. Fri 09:15–12:00 and 14:30–16:30. Weekends are dropped.
- Cleaner drops NaN, non-positive prices, broken candles, and bars that move more than 20% from the previous bar.
- Trimmed to 4 years before the latest timestamp (`KEEP_YEARS = 4.0` in `vault_core.py`).

## Health

`health/vault_health.json` is rebuilt after every run. Per-symbol status:

- **ERROR**: no data file, or no bars.
- **WARN**: last bar older than the expected last session, more than 3 trading days missing,
  or the symbol failed in today's run.
- **OK**: otherwise.

Fill `holidays.json` to avoid false WARNs on market holidays.

## Checkpoint and state

`state.json` holds per-day `succeeded`, `failed` (with reasons), `last_ok`, the source
breakers, and the last run's summary. Scheduled runs process every symbol so new bars are
picked up. `--retry-failed` processes only today's failures.

## GitHub Actions

The workflow runs every 15 minutes Mon–Fri between 09:00 and 16:45 PKT, plus manual dispatch.
Each run:

1. Restores the current snapshot from the `data` branch with `git archive`.
2. Runs the scraper against that snapshot.
3. Creates a fresh orphan commit containing only the vault and force-pushes it to `data`.

History on `data` never grows past one commit. Earlier snapshots cannot be recovered from git.

Deploy steps:

1. Push all files to `main`.
2. Settings → Secrets and variables → Actions → Variables: add `PSX_CONTACT` (your email).
3. Settings → Actions → General → Workflow permissions: **Read and write**.
4. Actions tab → `psx-vault-market-hours` → Run workflow with `force: true` for a first test.
5. Check the logs. If PSX returns an unexpected JSON shape, `source_psx.py` needs its parser adjusted.

### Downstream access

```
https://raw.githubusercontent.com/<owner>/<repo>/data/data/<SYMBOL>_1m.parquet
https://raw.githubusercontent.com/<owner>/<repo>/data/health/vault_health.json
```

Works for public repositories. Private repositories need authenticated access.

To mirror the CI vault locally:

```powershell
git fetch origin data
git archive origin/data | tar -x -C .
```

## Seed import

`seed_import.py` accepts a folder or files. Symbol comes from the filename (`OGDC_1m.parquet`
or `OGDC.parquet`). Naive timestamps are read as `--input-tz`. Seed bars sit under live data,
so live fetches win on overlaps. The result is cleaned, deduplicated, and trimmed to 4 years.

## Universe

`universe.json` holds the entries. Dashboard edits write to the local file. Commit the change
to `main` so CI reads it. Removing a symbol stops fetching it but keeps its parquet file.
`tv`, `yahoo`, and `psx` fields override the default symbol mapping.

## Known limits

- PSX returning 403/429 to GitHub's IPs will pause the PSX source. The vault keeps running on the
  other sources. Bypassing a block is not supported. For reliable access, ask PSX for official data.
- TradingView (via `tvDatafeed`) and yfinance are unofficial. Check their terms before automated use.
- yfinance 1-minute data covers only the last 7 days, so it fills recent gaps only.
- TradingView timestamp timezone is an assumption. Set `TV_INDEX_TZ` if the first run shows a shift.
- Expected size is about 5 MB per stock at full 4 years. Check `total_mb` in the health report.
- GitHub can delay scheduled runs by minutes. Public repositories with no activity for 60 days
  may have scheduled workflows disabled. Keep an eye on the Actions tab.
