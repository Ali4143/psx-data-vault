"""PSX Data Vault dashboard.

Run:  streamlit run app.py --server.port 8504
"""
from __future__ import annotations

import json
import re
import subprocess
import sys

import pandas as pd
import plotly.graph_objects as go
import streamlit as st
from plotly.subplots import make_subplots

import vault_core as vc

st.set_page_config(page_title="PSX Data Vault", layout="wide")

VAULT_LIMIT_MB = 1000.0
LOG_FILE = vc.log_dir() / "last_run.log"
SYMBOL_RE = re.compile(r"^[A-Z0-9]{1,15}$")


# ---------- helpers ----------
def load_health() -> dict | None:
    path = vc.health_dir() / "vault_health.json"
    if not path.exists():
        return None
    return json.loads(path.read_text(encoding="utf-8"))


def flash(msg: str) -> None:
    st.session_state["flash"] = msg


def scraper_running() -> bool:
    proc = st.session_state.get("proc")
    return proc is not None and proc.poll() is None


def start_scraper(extra_args: list[str]) -> None:
    vc.log_dir().mkdir(parents=True, exist_ok=True)
    cmd = [sys.executable, "-u", str(vc.ROOT / "vault_scraper.py"), *extra_args]
    with open(LOG_FILE, "w", encoding="utf-8") as fh:
        st.session_state["proc"] = subprocess.Popen(
            cmd, cwd=str(vc.ROOT), stdout=fh, stderr=subprocess.STDOUT
        )


# ---------- sections ----------
def render_kpis(health: dict | None) -> None:
    total = health["total_stocks"] if health else 0
    ok = health["ok_count"] if health else 0
    size = health["total_mb"] if health else 0.0
    last = health["last_sync_pkt"] if health else "never"

    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Tracked stocks", total)
    c2.metric("Healthy", f"{(ok / total * 100) if total else 0:.1f}%")
    c3.metric("Vault size", f"{size:,.1f} MB / {VAULT_LIMIT_MB:,.0f} MB")
    c3.progress(min(size / VAULT_LIMIT_MB, 1.0))
    c4.metric("Last sync (PKT)", last)


def render_health_table(health: dict | None) -> pd.DataFrame | None:
    st.subheader("Data health")
    if not health:
        st.info("No health report yet. Run the scraper or `python health_check.py`.")
        return None
    df = pd.DataFrame(health["symbols"])
    sectors = sorted(df["sector"].unique())
    statuses = ["OK", "WARN", "ERROR"]
    c1, c2 = st.columns(2)
    sel_sectors = c1.multiselect("Sector", sectors, default=sectors)
    sel_status = c2.multiselect("Status", statuses, default=statuses)
    view = df[df["sector"].isin(sel_sectors) & df["status"].isin(sel_status)]
    st.dataframe(view, hide_index=True)
    return view


def render_inspector(view: pd.DataFrame | None) -> None:
    st.subheader("Stock inspector")
    if view is None or view.empty:
        st.write("No symbols match the current filters.")
        return
    symbol = st.selectbox("Symbol", view["symbol"].tolist())
    lookback = st.slider("Sessions to show", 1, 10, 3)

    df = vc.read_symbol(symbol)
    if df is None or df.empty:
        st.warning("No data file for this symbol yet.")
        return

    days = sorted(df.index.normalize().unique())[-lookback:]
    recent = df[df.index.normalize().isin(days)]

    fig = make_subplots(rows=2, cols=1, shared_xaxes=True,
                        row_heights=[0.75, 0.25], vertical_spacing=0.03)
    fig.add_trace(go.Candlestick(x=recent.index, open=recent["open"], high=recent["high"],
                                 low=recent["low"], close=recent["close"], name=symbol),
                  row=1, col=1)
    fig.add_trace(go.Bar(x=recent.index, y=recent["volume"], name="volume"), row=2, col=1)
    fig.update_layout(height=520, xaxis_rangeslider_visible=False,
                      margin=dict(l=10, r=10, t=30, b=10), showlegend=False)
    st.plotly_chart(fig, use_container_width=True)

    present = {d.date() for d in df.index.normalize().unique()}
    first, last = df.index.min().normalize(), df.index.max().normalize()
    missing = vc.missing_trading_days(present, first, last, vc.load_holidays())
    st.caption(f"{len(missing)} missing trading day(s) between {first.date()} and {last.date()}")
    if missing:
        st.write([d.isoformat() for d in missing[-50:]])


def render_scraper() -> None:
    st.subheader("Scraper")
    running = scraper_running()
    c1, c2, c3 = st.columns(3)
    if c1.button("Run scraper now", disabled=running, type="primary"):
        start_scraper([])
        running = True
    if c2.button("Retry failed only", disabled=running):
        start_scraper(["--retry-failed"])
        running = True
    c3.button("Refresh log")
    st.info("Scraper running..." if running else "Scraper idle. Outside market hours it does nothing unless forced.")

    lines = LOG_FILE.read_text(encoding="utf-8", errors="replace").splitlines() if LOG_FILE.exists() else []
    st.code("\n".join(lines[-200:]) or "(no log yet)", language="text")


def render_universe() -> None:
    st.subheader("Universe manager")
    msg = st.session_state.pop("flash", None)
    if msg:
        st.success(msg)

    entries = vc.load_universe()
    symbols = [e["symbol"] for e in entries]
    sectors = sorted({e.get("sector", "Other") for e in entries}) + ["Other"]

    with st.form("add_symbol", clear_on_submit=True):
        c1, c2, c3 = st.columns([1, 2, 3])
        new_symbol = c1.text_input("Symbol", placeholder="e.g. OGDC").strip().upper()
        new_sector = c2.selectbox("Sector", sectors)
        new_note = c3.text_input("Note (optional)")
        if st.form_submit_button("Add symbol"):
            if not SYMBOL_RE.match(new_symbol):
                st.error("Symbol must be 1 to 15 letters or digits.")
            elif new_symbol in symbols:
                st.error(f"{new_symbol} is already in the universe.")
            else:
                entries.append({"symbol": new_symbol, "sector": new_sector, "note": new_note})
                vc.save_universe(entries)
                flash(f"Added {new_symbol}. Commit universe.json to main so CI picks it up.")
                st.rerun()

    to_remove = st.multiselect("Remove symbols", symbols)
    if st.button("Remove selected", disabled=not to_remove):
        vc.save_universe([e for e in entries if e["symbol"] not in to_remove])
        flash(f"Removed {', '.join(to_remove)}. Existing parquet files are kept. Commit universe.json to main.")
        st.rerun()

    st.dataframe(pd.DataFrame(vc.load_universe()), hide_index=True)


# ---------- page ----------
st.title("PSX Data Vault")
health = load_health()
render_kpis(health)
view = render_health_table(health)
render_inspector(view)
render_scraper()
render_universe()
