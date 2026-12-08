"""Filing Shock Radar dashboard for the analyst (Streamlit).

Three views:
  Live alerts     the latest scored 8-Ks from MongoDB filing_radar.alerts, newest first
  What moves      the event study: impact by item and by session (gold tables)
  Watchlist       each watchlist stock's 2025 events and its earnings reactions

Usage:
  pip install streamlit
  export MONGODB_URI=...            # for the live view
  streamlit run code/app/dashboard.py
"""
import os
from pathlib import Path

import altair as alt
import pandas as pd
import streamlit as st

REPO = Path(__file__).resolve().parents[2]
RESULTS = REPO / "results" / "event_study_2025"
TEAL, GRAY = "#1F7A70", "#A9B8C0"

st.set_page_config(page_title="Filing Shock Radar", layout="wide")
st.title("Filing Shock Radar")
st.caption("Which SEC 8-K filings move stock prices, and which new one deserves a look now.")

watch = pd.read_csv(REPO / "config" / "watchlist.csv")["symbol"].tolist()
by_item = pd.read_csv(RESULTS / "by_item.csv", dtype={"item": str})
by_session = pd.read_csv(RESULTS / "by_session.csv")
events = pd.read_parquet(RESULTS / "events.parquet")

live, moves, wl = st.tabs(["Live alerts", "What moves prices", "Watchlist"])

with live:
    uri = os.environ.get("MONGODB_URI")
    if not uri:
        st.info("Set MONGODB_URI to see live alerts.")
    else:
        from pymongo import MongoClient

        @st.cache_resource
        def coll():
            return MongoClient(uri)["filing_radar"]["alerts"]

        c1, c2, c3 = st.columns(3)
        only_watch = c1.toggle("Watchlist only", value=False)
        min_sev = c2.selectbox("Minimum severity", ["LOW", "MEDIUM", "HIGH"], index=0)
        include_replay = c3.toggle("Include replays", value=True)
        q = {"severity": {"$in": ["LOW", "MEDIUM", "HIGH"][["LOW", "MEDIUM", "HIGH"].index(min_sev):]}}
        if only_watch:
            q["watchlist"] = True
        if not include_replay:
            q["replay"] = False
        docs = list(coll().find(q, {"_id": 1, "symbol": 1, "company": 1, "accepted_at": 1, "session": 1,
                                    "driver_item": 1, "driver_title": 1, "impact_ratio": 1,
                                    "expected_abs_move": 1, "severity": 1, "watchlist": 1, "url": 1,
                                    "latency_sec": 1, "replay": 1}).sort("accepted_at", -1).limit(200))
        if not docs:
            st.write("No alerts yet.")
        else:
            df = pd.DataFrame(docs).rename(columns={"_id": "accession"})
            df["accepted_at"] = pd.to_datetime(df["accepted_at"], utc=True).dt.tz_convert("America/New_York")
            df["expected_abs_move"] = (df["expected_abs_move"] * 100).round(1)
            k1, k2, k3 = st.columns(3)
            k1.metric("Alerts shown", f"{len(df):,}")
            k2.metric("On the watchlist", int(df["watchlist"].sum()))
            live_lat = df.loc[~df["replay"], "latency_sec"]
            k3.metric("Median minutes after filing", f"{live_lat.median() / 60:.1f}" if len(live_lat) else "-")
            st.dataframe(
                df[["accepted_at", "severity", "watchlist", "symbol", "company", "driver_item", "driver_title",
                    "session", "impact_ratio", "expected_abs_move", "url"]],
                column_config={"url": st.column_config.LinkColumn("filing"),
                               "impact_ratio": st.column_config.NumberColumn("x normal", format="%.1f"),
                               "expected_abs_move": st.column_config.NumberColumn("expected move %", format="%.1f"),
                               "accepted_at": st.column_config.DatetimeColumn("accepted (ET)", format="MMM D HH:mm")},
                hide_index=True, width="stretch")
        st.button("Refresh")

with moves:
    min_n = st.slider("Show items with at least this many events", 10, 500, 30, step=10)
    d = by_item[by_item["n"] >= min_n].copy()
    d["highlight"] = d["item"].isin(["2.02", "2.05"])
    bars = alt.Chart(d).mark_bar(cornerRadiusEnd=3).encode(
        x=alt.X("median_ratio_1d:Q", title="median |1-day abnormal return| ÷ the stock's normal day"),
        y=alt.Y("title:N", sort="-x", title=None),
        color=alt.condition("datum.highlight", alt.value(TEAL), alt.value(GRAY)),
        tooltip=["title", "n", alt.Tooltip("median_ratio_1d", format=".2f", title="x normal"),
                 alt.Tooltip("median_abs_ar_1d", format=".1%", title="median |AR| 1 day"),
                 alt.Tooltip("median_abs_ar_30m", format=".1%", title="median |AR| 30 min")])
    rule = alt.Chart(pd.DataFrame({"x": [1]})).mark_rule(strokeDash=[3, 3]).encode(x="x:Q")
    st.altair_chart(bars + rule, width="stretch")
    st.subheader("By when the filing was accepted")
    st.dataframe(by_session[["session", "n", "median_abs_ar_30m", "median_abs_ar_1d", "median_ratio_1d"]],
                 column_config={"median_abs_ar_30m": st.column_config.NumberColumn("median |AR| 30 min", format="%.3f"),
                                "median_abs_ar_1d": st.column_config.NumberColumn("median |AR| 1 day", format="%.3f"),
                                "median_ratio_1d": st.column_config.NumberColumn("x normal", format="%.1f")},
                 hide_index=True)

with wl:
    sym = st.selectbox("Stock", watch, index=watch.index("NVDA") if "NVDA" in watch else 0)
    e = events[(events["symbol"] == sym) & events["liquid"].fillna(False)].copy()
    if e.empty:
        st.write("No liquid 2025 events for this stock.")
    else:
        e["earnings"] = e["item_codes"].map(lambda x: "2.02" in list(x))
        e["items"] = e["item_codes"].map(lambda x: ", ".join(x))
        e["ar_1d_pct"] = (e["ar_1d"] * 100).round(2)
        e["react_day"] = pd.to_datetime(e["react_day"])
        k1, k2, k3 = st.columns(3)
        k1.metric("8-K events in 2025", len(e))
        k2.metric("Earnings events", int(e["earnings"].sum()))
        k3.metric("Normal daily |move|", f"{e['normal_abs_ar'].median():.1%}")
        dots = alt.Chart(e).mark_circle(size=90).encode(
            x=alt.X("react_day:T", title=None), y=alt.Y("ar_1d_pct:Q", title="1-day abnormal return (%)"),
            color=alt.condition("datum.earnings", alt.value(TEAL), alt.value(GRAY)),
            tooltip=["react_day:T", "items", "session", "ar_1d_pct", alt.Tooltip("ratio_1d", format=".1f")])
        st.altair_chart(dots, width="stretch")
        st.caption("Teal = earnings 8-K; gray = any other 8-K.")
        st.dataframe(e.sort_values("react_day", ascending=False)[
            ["react_day", "items", "session", "ar_30m", "ar_1d", "ratio_1d"]], hide_index=True,
            column_config={"ar_30m": st.column_config.NumberColumn("AR 30 min", format="%.3f"),
                           "ar_1d": st.column_config.NumberColumn("AR 1 day", format="%.3f"),
                           "ratio_1d": st.column_config.NumberColumn("x normal", format="%.1f")})
