#!/usr/bin/env python3
"""EDA over the full two years: every 8-K Spark extracted (2024-2025), their acceptance
times, and the event study's coverage and returns.

Profiles shape, distributions, missing values and outliers, and writes the charts and
summary to results/eda_full/. Everything is read with DuckDB straight from Parquet.

Usage:
  python code/analysis/eda_full.py
"""
import os
import sys
from pathlib import Path

import duckdb
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np

HERE = Path(__file__).resolve().parent
REPO = HERE.parents[1]
sys.path.insert(0, str(REPO / "code" / "ingest"))
from event_bars import cik_to_ticker  # noqa: E402

DATA = Path(os.environ.get("FSR_DATA", "~/Documents/filing-shock-radar/data")).expanduser()
FILINGS = DATA / "silver_cloud" / "filings_timed" / "filings_timed.parquet"
OUT = REPO / "results" / "eda_full"
TEAL, GRAY, INK, MUTED, GRID, RUST = "#1F7A70", "#A9B8C0", "#1D2733", "#5B6675", "#E3E8EC", "#C8553D"


def style(ax, title, xlabel=None, ylabel=None):
    ax.set_title(title, loc="left", fontsize=12, color=INK, pad=10)
    if xlabel:
        ax.set_xlabel(xlabel, color=MUTED, fontsize=9)
    if ylabel:
        ax.set_ylabel(ylabel, color=MUTED, fontsize=9)
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)
    for side in ("left", "bottom"):
        ax.spines[side].set_color(GRID)
    ax.tick_params(colors=MUTED, labelsize=9, length=0)
    ax.set_axisbelow(True)


def save(fig, name):
    fig.tight_layout()
    fig.savefig(OUT / name, dpi=200, facecolor="white")
    plt.close(fig)


def main():
    OUT.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect()
    con.execute("SET TimeZone = 'UTC'")
    t = cik_to_ticker(DATA)[["cik", "symbol"]].drop_duplicates("cik")
    con.register("tick_df", t)
    con.execute("CREATE TABLE tickers AS SELECT * FROM tick_df")
    # One row per filing (a local re-download left a few duplicate rows for three days).
    con.execute(f"""CREATE TABLE f AS
        SELECT accession, form, cik, company, sic, n_filers, item_codes, n_docs, raw_bytes, bytes_graphic,
               bytes_ex99, body_chars, ex99_chars, archive_date, accepted_utc, session,
               timezone('America/New_York', accepted_utc) AS et
        FROM read_parquet('{FILINGS}')
        WHERE year(archive_date) IN (2024, 2025)
        QUALIFY row_number() OVER (PARTITION BY accession ORDER BY archive_date) = 1""")
    ev = []
    for y in (2024, 2025):
        p = REPO / "results" / f"event_study_{y}" / "events.parquet"
        if p.exists():
            ev.append(f"SELECT {y} AS year, symbol, react_day, item_codes, session, ar_1d, ratio_1d, liquid, company FROM read_parquet('{p}')")
    con.execute("CREATE TABLE ev AS " + " UNION ALL ".join(ev))
    uni = DATA / "ref" / "liquid_universe.csv"
    q = lambda s: con.execute(s).fetchall()
    one = lambda s: con.execute(s).fetchone()[0]
    L = ["# EDA: every 8-K of 2024 and 2025", ""]

    # ---- shape
    n = one("SELECT count(*) FROM f")
    n8 = one("SELECT count(*) FROM f WHERE form = '8-K'")
    L += ["## Shape", "",
          f"- {n:,} filings ({n8:,} 8-K, {n - n8:,} 8-K/A), {one('SELECT count(DISTINCT cik) FROM f'):,} companies, "
          f"{one('SELECT count(DISTINCT archive_date) FROM f'):,} archive days",
          f"- {one('SELECT sum(raw_bytes) FROM f') / 2**30:,.0f} GB of 8-K submissions (out of 3.9 TB of all filings read by Spark)",
          f"- {one('SELECT sum(n_docs) FROM f'):,} documents inside them; {one('SELECT count(*) FROM f WHERE n_filers > 1'):,} filings list more than one filer",
          f"- 28 columns in silver.filings_timed: identifiers, items, document sizes by kind, 8-K body text, press-release text, acceptance time", ""]

    # ---- missing values
    rows = [
        ("acceptance time", "SELECT count(*) FROM f WHERE accepted_utc IS NULL"),
        ("item codes (empty list)", "SELECT count(*) FROM f WHERE item_codes IS NULL OR len(item_codes) = 0"),
        ("SIC industry code", "SELECT count(*) FROM f WHERE sic IS NULL OR sic = ''"),
        ("8-K body text", "SELECT count(*) FROM f WHERE coalesce(body_chars, 0) = 0"),
        ("press release (EX-99)", "SELECT count(*) FROM f WHERE coalesce(ex99_chars, 0) = 0"),
        ("stock ticker for the CIK", "SELECT count(*) FROM f WHERE cik NOT IN (SELECT cik FROM tickers)"),
    ]
    L += ["## Missing values", "", "| Field | Missing | Share of filings |", "|---|---:|---:|"]
    for name, sql in rows:
        m = one(sql)
        L.append(f"| {name} | {m:,} | {m / n:.1%} |")
    L += ["", "A missing press release is normal for many item types. A missing ticker means a private issuer, a fund, a debt-only filer or a delisted company: they file 8-Ks but have no stock to price.", ""]

    # ---- coverage funnel (missing at each step of the event study)
    steps = [("8-Ks (not amendments)", n8),
             ("with acceptance time", one("SELECT count(*) FROM f WHERE form = '8-K' AND accepted_utc IS NOT NULL")),
             ("with a stock ticker", one("SELECT count(*) FROM f WHERE form = '8-K' AND accepted_utc IS NOT NULL AND cik IN (SELECT cik FROM tickers)"))]
    evn = q("SELECT count(*), count(*) FILTER (WHERE liquid) FROM ev")[0]
    steps += [("events at the 1,000 most-traded stocks*", evn[0]), ("liquid events used", evn[1])]
    L += ["## Coverage funnel", "", "| Step | Count |", "|---|---:|"] + [f"| {a} | {b:,} |" for a, b in steps]
    L += ["", "*Same-day 8-Ks by one company are merged into one event at this step, so filings and events are not one to one.", ""]
    fig, ax = plt.subplots(figsize=(7.5, 3.2))
    y = np.arange(len(steps))[::-1]
    ax.barh(y, [b for _, b in steps], color=[GRAY, GRAY, GRAY, TEAL, TEAL], height=0.6)
    ax.set_yticks(y, [a.replace("*", "") for a, _ in steps])
    for yi, (_, b) in zip(y, steps):
        ax.text(b + max(s[1] for s in steps) * 0.01, yi, f"{b:,}", va="center", fontsize=9, color=MUTED)
    ax.set_xlim(0, max(s[1] for s in steps) * 1.15)
    ax.set_xticks([])
    style(ax, "From 8-Ks to events with prices, 2024–2025")
    ax.spines["bottom"].set_visible(False)
    save(fig, "eda_funnel.png")

    # ---- distributions: per day
    daily = con.execute("SELECT archive_date, count(*) FILTER (WHERE form = '8-K') FROM f GROUP BY 1 ORDER BY 1").fetchall()
    d_dates = [r[0] for r in daily]
    d_n = np.array([r[1] for r in daily])
    top = q("SELECT archive_date, count(*) c FROM f WHERE form = '8-K' GROUP BY 1 ORDER BY c DESC LIMIT 3")
    L += ["## Distributions", "",
          f"- 8-Ks per archive day: median {np.median(d_n):.0f}, 5th–95th percentile {np.percentile(d_n, 5):.0f}–{np.percentile(d_n, 95):.0f}, "
          f"max {d_n.max():,} ({top[0][0]}); the busiest days are in earnings season: " + ", ".join(f"{a} ({b:,})" for a, b in top)]
    fig, ax = plt.subplots(figsize=(9, 3.2))
    ax.plot(d_dates, d_n, color=TEAL, linewidth=1)
    ax.grid(axis="y", color=GRID, linewidth=0.8)
    style(ax, "8-Ks per business day: peaks in each earnings season", ylabel="8-Ks")
    save(fig, "eda_daily_volume.png")

    # ---- time of day
    tod = con.execute("""SELECT (hour(et) * 60 + minute(et)) // 15 AS b, count(*) FROM f
                         WHERE form = '8-K' AND accepted_utc IS NOT NULL GROUP BY 1 ORDER BY 1""").fetchall()
    bins = np.zeros(96)
    for b, c in tod:
        bins[int(b)] = c
    sess = dict(q("SELECT session, count(*) FROM f WHERE form = '8-K' AND accepted_utc IS NOT NULL GROUP BY 1"))
    tot = sum(sess.values())
    peak = int(np.argmax(bins))
    L.append(f"- Acceptance time (ET): after-hours {sess.get('after-hours', 0) / tot:.0%}, pre-market {sess.get('pre-market', 0) / tot:.0%}, "
             f"market {sess.get('market', 0) / tot:.0%}, overnight {sess.get('overnight', 0) / tot:.0%}; busiest 15 minutes start at "
             f"{peak // 4:02d}:{peak % 4 * 15:02d} ET, right after the close")
    weekend = one("SELECT count(*) FROM f WHERE accepted_utc IS NOT NULL AND dayofweek(et) IN (0, 6)")
    L.append(f"- {weekend:,} filings accepted on a weekend ({weekend / n:.2%})")
    fig, ax = plt.subplots(figsize=(9, 3.2))
    x = np.arange(96) / 4
    keep = (x >= 4) & (x < 22.25)
    ax.axvspan(9.5, 16, color=GRID, alpha=0.6, linewidth=0)
    ax.text(12.75, bins.max() * 0.92, "market open", ha="center", fontsize=9, color=MUTED)
    ax.bar(x[keep], bins[keep], width=0.23, align="edge", color=[TEAL if (v < 9.5 or v >= 16) else GRAY for v in x[keep]])
    ax.set_xticks(range(4, 23, 2), [f"{h}:00" for h in range(4, 23, 2)])
    ax.grid(axis="y", color=GRID, linewidth=0.8)
    style(ax, "When 8-Ks are accepted: most land outside market hours", xlabel="time of day (ET), 15-minute bins", ylabel="8-Ks")
    save(fig, "eda_time_of_day.png")

    # ---- items
    items = q("""SELECT item, count(*) c FROM (SELECT unnest(item_codes) AS item FROM f WHERE form = '8-K')
                 GROUP BY 1 ORDER BY c DESC LIMIT 12""")
    per = q("SELECT median(len(item_codes)), max(len(item_codes)) FROM f WHERE form = '8-K'")[0]
    L.append(f"- Items per 8-K: median {per[0]:.0f}, max {per[1]}; most common: " + ", ".join(f"{a} {b / n8:.0%}" for a, b in items[:6]))
    TITLES = {"9.01": "Exhibits", "2.02": "Earnings", "7.01": "Reg FD", "8.01": "Other events", "5.02": "Officer change",
              "1.01": "Material deal", "5.07": "Shareholder vote", "2.03": "New debt", "3.02": "Share sale",
              "5.03": "Bylaws", "1.02": "Deal ended", "2.01": "Acquisition", "3.01": "Delisting", "5.01": "Control change", "3.03": "Holder rights"}
    fig, ax = plt.subplots(figsize=(7.5, 3.6))
    yy = np.arange(len(items))[::-1]
    ax.barh(yy, [b / n8 for _, b in items], color=[TEAL if a == "2.02" else GRAY for a, _ in items], height=0.65)
    ax.set_yticks(yy, [f"{a} {TITLES.get(a, '')}" for a, _ in items])
    ax.xaxis.set_major_formatter(matplotlib.ticker.PercentFormatter(1, decimals=0))
    ax.grid(axis="x", color=GRID, linewidth=0.8)
    style(ax, "Share of 8-Ks that carry each item (a filing can carry several)")
    save(fig, "eda_items.png")

    # ---- sizes
    sz = q("SELECT median(raw_bytes), avg(raw_bytes), max(raw_bytes), sum(bytes_graphic) / sum(raw_bytes) FROM f")[0]
    top5 = one("""SELECT sum(raw_bytes) FILTER (WHERE r > 0.95) / sum(raw_bytes)
                  FROM (SELECT raw_bytes, percent_rank() OVER (ORDER BY raw_bytes) r FROM f)""")
    L.append(f"- Filing size: median {sz[0] / 1024:,.0f} KB, mean {sz[1] / 2**20:.1f} MB, max {sz[2] / 2**20:,.0f} MB; "
             f"the largest 5% of filings hold {top5:.0%} of all bytes; images are {sz[3]:.0%} of the bytes")

    # ---- returns distribution (outliers)
    ar = con.execute("SELECT abs(ar_1d), list_contains(item_codes, '2.02') FROM ev WHERE liquid AND ar_1d IS NOT NULL").fetchall()
    a = np.array([r[0] for r in ar])
    e = np.array([r[1] for r in ar])
    L.append(f"- |1-day abnormal return| over {len(a):,} liquid events: median {np.median(a):.1%}, mean {a.mean():.1%}, "
             f"99th percentile {np.percentile(a, 99):.0%}, max {a.max():.0%}: a heavy right tail, so the study reports medians")
    fig, ax = plt.subplots(figsize=(7.5, 3.4))
    edges = np.logspace(-4, 0.4, 45)
    ax.hist(a[~e], bins=edges, color=GRAY, label="other 8-Ks", alpha=0.95)
    ax.hist(a[e], bins=edges, color=TEAL, label="earnings 8-Ks", alpha=0.9)
    ax.set_xscale("log")
    ax.xaxis.set_major_formatter(matplotlib.ticker.FuncFormatter(lambda v, _: f"{v:.0%}" if v >= 0.01 else (f"{v:.1%}" if v >= 0.001 else f"{v:.2%}")))
    ax.legend(frameon=False, fontsize=9)
    ax.grid(axis="y", color=GRID, linewidth=0.8)
    style(ax, "Size of the 1-day abnormal move (log scale): earnings sit to the right", xlabel="|abnormal return|, 1 day", ylabel="events")
    save(fig, "eda_abs_ar.png")

    # ---- outliers
    L += ["", "## Outliers", "", "Largest filings:", "", "| Company | Size | Documents | Items |", "|---|---:|---:|---|"]
    for c, b, d, it in q("SELECT company, raw_bytes, n_docs, item_codes FROM f ORDER BY raw_bytes DESC LIMIT 5"):
        L.append(f"| {c} | {b / 2**20:,.0f} MB | {d:,} | {', '.join(it)} |")
    L += ["", "Largest 1-day abnormal moves (liquid events):", "", "| Year | Company | Symbol | Day | Items | 1-day AR |", "|---|---|---|---|---|---:|"]
    for yr, c, s_, d, it, x_ in q("SELECT year, company, symbol, react_day, item_codes, ar_1d FROM ev WHERE liquid ORDER BY abs(ar_1d) DESC LIMIT 8"):
        L.append(f"| {yr} | {c} | {s_} | {str(d)[:10]} | {', '.join(it)} | {x_:+.0%} |")
    L += ["", "These are real events (Corcept's trial result, Wolfspeed's bankruptcy), not data errors, so they are kept; medians keep them from dominating.", ""]

    # ---- surprises and what they changed
    L += ["## What surprised us, and what it changed", "",
          "| Finding | Design change |", "|---|---|",
          "| The bulk archives end lines with a bare carriage return; the first Spark test found zero 8-Ks | Normalise line endings in the shared parser |",
          "| The bulk archives carry the filing date but no acceptance time | Add acceptance times from the SEC submissions API (checked 114/114 against headers, as UTC) |",
          f"| {sess.get('after-hours', 0) / tot:.0%} of 8-Ks land after the close, {sess.get('pre-market', 0) / tot:.0%} before the open | Reaction starts at the next open; measure 30 minutes after it |",
          "| Companies often file several 8-Ks the same day | One event per company per reaction day |",
          f"| {one('SELECT count(*) FROM f WHERE cik NOT IN (SELECT cik FROM tickers)') / n:.0%} of 8-Ks come from companies with no stock ticker, and most tickers trade thinly | Minute bars only for the 1,000 most-traded stocks; liquidity filter |",
          "| Abnormal returns are heavy-tailed | Medians and 'x normal day' ratios, not means |",
          "| Missing archive days | Exactly the SEC holidays; the SEC answers 403, not 404 |",
          "| The SEC index lists co-registrants once per filer | Reconcile by distinct accession |"]
    (OUT / "summary.md").write_text("\n".join(L) + "\n")
    print("\n".join(L))
    print(f"\nCharts and summary in {OUT}")


if __name__ == "__main__":
    main()
