#!/usr/bin/env python3
"""Exploratory data analysis of the parsed 8-Ks.

Reads filings_8k.parquet and documents_8k.parquet (from parse_8k.py) and writes
charts plus a summary into <out>:

  eda_summary.md           shape, missing values, distributions, outliers, surprises
  items.png                share of filings that report each item code
  acceptance_time.png      when in the day 8-Ks are accepted (Eastern time)
  filings_per_day.png      filings per business day
  size_distribution.png    filing size, log scale
  bytes_by_kind.png        what the bytes are made of (main text, press release, XBRL, images ...)

Usage:
  python eda_8k.py --parsed ~/Documents/filing-shock-radar/data/parsed --out ../results/eda
"""
import argparse
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd

INK, MUTED, GRID = "#1D2733", "#5B6675", "#E3E8EC"
TEAL, AMBER, RED = "#1F7A70", "#E9A23B", "#C8553D"
FOCUS = {"2.02", "5.02", "1.01", "2.01", "2.05", "4.02"}  # event types we start with
TITLES = {
    "1.01": "Material agreement", "1.02": "Agreement terminated", "1.05": "Cybersecurity incident",
    "2.01": "Acquisition / disposal", "2.02": "Results (earnings)", "2.03": "New debt obligation",
    "2.05": "Restructuring", "2.06": "Impairment", "3.01": "Delisting notice",
    "3.02": "Unregistered share sale", "3.03": "Holder rights changed", "4.01": "Auditor change",
    "4.02": "Restatement", "5.01": "Change in control", "5.02": "Officer / director change",
    "5.03": "Bylaws / fiscal year", "5.07": "Shareholder vote", "7.01": "Reg FD disclosure",
    "8.01": "Other events", "9.01": "Exhibits",
}


def style(ax, title, xlabel=None, ylabel=None):
    ax.set_title(title, loc="left", fontsize=12, color=INK, pad=10)
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)
    for side in ("left", "bottom"):
        ax.spines[side].set_color(GRID)
    ax.tick_params(colors=MUTED, labelsize=9, length=0)
    ax.grid(axis="y", color=GRID, linewidth=0.8)
    ax.set_axisbelow(True)
    if xlabel:
        ax.set_xlabel(xlabel, color=MUTED, fontsize=9)
    if ylabel:
        ax.set_ylabel(ylabel, color=MUTED, fontsize=9)


def save(fig, path):
    fig.tight_layout()
    fig.savefig(path, dpi=200, facecolor="white")
    plt.close(fig)


def fmt_bytes(b):
    for unit in ("B", "KB", "MB", "GB"):
        if b < 1024:
            return f"{b:,.0f} {unit}"
        b /= 1024
    return f"{b:,.1f} TB"


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--parsed", required=True, help="folder with filings_8k.parquet and documents_8k.parquet")
    ap.add_argument("--out", required=True, help="folder for charts and eda_summary.md")
    args = ap.parse_args()
    src, out = Path(args.parsed).expanduser(), Path(args.out).expanduser()
    out.mkdir(parents=True, exist_ok=True)

    f = pd.read_parquet(src / "filings_8k.parquet")
    d = pd.read_parquet(src / "documents_8k.parquet")
    f["accepted"] = pd.to_datetime(f["accepted_utc"], utc=True).dt.tz_convert("America/New_York")
    f["n_items"] = f["item_codes"].str.len()
    n = len(f)
    lines = [f"# 8-K EDA: {f['accepted'].min():%b %d} to {f['accepted'].max():%b %d, %Y}", ""]

    # ---------- Shape ----------
    lines += ["## Shape", "",
              f"- {n:,} filings (unique accession numbers: {f['accession'].nunique():,})",
              f"- {len(d):,} documents inside them, {fmt_bytes(f['raw_bytes'].sum())} of raw text",
              f"- {f['cik'].nunique():,} distinct companies; "
              f"{(f['n_filers'] > 1).sum():,} filings list more than one filer",
              f"- forms: " + ", ".join(f"{k} {v:,}" for k, v in f['form'].value_counts().items()), ""]

    # ---------- Missing values ----------
    checks = {
        "acceptance time": f["accepted_et"].isna(),
        "item codes": f["n_items"] == 0,
        "item title not mapped to a code": f["unmapped_items"].str.len() > 0,
        "SIC industry code": f["sic"].isna(),
        "8-K body text": f["body_chars"] < 200,
        "press release (EX-99)": f["ex99_chars"] == 0,
    }
    lines += ["## Missing values", "", "| Field | Missing | Share |", "|---|---:|---:|"]
    lines += [f"| {k} | {v.sum():,} | {v.mean():.1%} |" for k, v in checks.items()]
    lines += ["", "A missing press release is expected for many item types; it is not an error.", ""]

    # ---------- Items ----------
    ex = f[["accession", "item_codes"]].explode("item_codes").dropna()
    share = ex["item_codes"].value_counts() / n
    top = share.head(15).iloc[::-1]
    fig, ax = plt.subplots(figsize=(7.5, 5))
    colors = [TEAL if c in FOCUS else "#A9B8C0" for c in top.index]
    ax.barh([f"{c}  {TITLES.get(c, '')}" for c in top.index], top.values, color=colors, height=0.65)
    for y, v in enumerate(top.values):
        ax.text(v + 0.005, y, f"{v:.0%}", va="center", fontsize=8.5, color=MUTED)
    style(ax, "Share of 8-Ks reporting each item (dark = event types we start with)")
    ax.grid(axis="x", color=GRID, linewidth=0.8)
    ax.grid(axis="y", visible=False)
    ax.xaxis.set_major_formatter(matplotlib.ticker.PercentFormatter(1.0, decimals=0))
    save(fig, out / "items.png")
    only_901 = (f["item_codes"].apply(lambda v: list(v) == ["9.01"])).mean()
    lines += ["## Item codes", "",
              f"- items per filing: median {f['n_items'].median():.0f}, max {f['n_items'].max()}",
              "- most common: " + ", ".join(f"{c} {s:.0%}" for c, s in share.head(6).items()),
              f"- event types we start with ({', '.join(sorted(FOCUS))}): "
              f"{f['item_codes'].apply(lambda v: bool(FOCUS & set(v))).mean():.0%} of filings have at least one",
              f"- {only_901:.1%} list only item 9.01 (exhibits), so the event itself is not labeled", ""]

    # ---------- Acceptance time ----------
    mins = f["accepted"].dt.hour * 60 + f["accepted"].dt.minute
    fig, ax = plt.subplots(figsize=(8, 3.8))
    bins = range(4 * 60, 22 * 60 + 15, 15)
    ax.axvspan(9.5 * 60, 16 * 60, color="#EAF2EF", zorder=0)
    ax.hist(mins.clip(4 * 60, 22 * 60), bins=bins, color=TEAL, edgecolor="white", linewidth=0.6)
    ax.set_xticks(range(4 * 60, 23 * 60, 120))
    ax.set_xticklabels([f"{h}:00" for h in range(4, 23, 2)])
    ax.text(12.75 * 60, ax.get_ylim()[1] * 0.92, "market hours", ha="center", fontsize=9, color=MUTED)
    style(ax, "When 8-Ks are accepted (Eastern time, 15-minute bins)", ylabel="filings")
    save(fig, out / "acceptance_time.png")
    sess = f["session"].value_counts(normalize=True)
    peak = mins.round(-1).value_counts().idxmax()
    lines += ["## Acceptance time", "",
              "- by session: " + ", ".join(f"{k} {v:.0%}" for k, v in sess.items()),
              f"- busiest 10-minute slot starts at {peak // 60}:{peak % 60:02d} ET",
              f"- {(f['accepted'].dt.second == 0).mean():.1%} have :00 seconds (no sign of rounded times)", ""]

    # ---------- Per day ----------
    per_day = f.groupby(f["accepted"].dt.date).size()
    fig, ax = plt.subplots(figsize=(8, 3.5))
    ax.bar([pd.Timestamp(x).strftime("%b %d") for x in per_day.index], per_day.values, color=TEAL, width=0.7)
    ax.tick_params(axis="x", rotation=60)
    style(ax, "8-Ks per day", ylabel="filings")
    save(fig, out / "filings_per_day.png")
    lines += ["## Filings per day", "",
              f"- mean {per_day.mean():.0f}, min {per_day.min()} ({per_day.idxmin()}), "
              f"max {per_day.max()} ({per_day.idxmax()})", ""]

    # ---------- Size ----------
    fig, ax = plt.subplots(figsize=(7.5, 3.8))
    kb = f["raw_bytes"] / 1024
    edges = [2 ** i for i in range(3, 19)]
    ax.hist(kb.clip(edges[0], edges[-1]), bins=edges, color=TEAL, edgecolor="white", linewidth=0.6)
    ax.set_xscale("log")
    ax.set_xticks([10, 100, 1000, 10000, 100000])
    ax.set_xticklabels(["10 KB", "100 KB", "1 MB", "10 MB", "100 MB"])
    ax.axvline(kb.median(), color=AMBER, linewidth=2)
    ax.text(kb.median() * 1.15, ax.get_ylim()[1] * 0.9, f"median {kb.median():,.0f} KB", fontsize=9, color=INK)
    style(ax, "Filing size (log scale)", ylabel="filings")
    save(fig, out / "size_distribution.png")

    kinds = ["main", "ex99", "other_exhibit", "xbrl", "graphic", "pdf", "other"]
    kb_tot = pd.Series({k: f[f"bytes_{k}"].sum() for k in kinds}).sort_values()
    labels = {"main": "8-K text", "ex99": "Press releases (EX-99)", "other_exhibit": "Other exhibits",
              "xbrl": "XBRL data", "graphic": "Images", "pdf": "PDF", "other": "Other"}
    fig, ax = plt.subplots(figsize=(7.5, 3.6))
    vals = kb_tot / kb_tot.sum()
    ax.barh([labels[k] for k in vals.index], vals.values,
            color=[RED if k == "graphic" else TEAL for k in vals.index], height=0.6)
    for y, v in enumerate(vals.values):
        ax.text(v + 0.005, y, f"{v:.0%}", va="center", fontsize=9, color=MUTED)
    style(ax, "What the bytes are: share of all text by document kind")
    ax.grid(axis="y", visible=False)
    ax.grid(axis="x", color=GRID, linewidth=0.8)
    ax.xaxis.set_major_formatter(matplotlib.ticker.PercentFormatter(1.0, decimals=0))
    save(fig, out / "bytes_by_kind.png")
    s = f["raw_bytes"].sort_values(ascending=False)
    top5 = s.head(max(1, n // 20)).sum() / s.sum()
    lines += ["## Size", "",
              f"- mean {fmt_bytes(f['raw_bytes'].mean())}, median {fmt_bytes(f['raw_bytes'].median())}, "
              f"max {fmt_bytes(f['raw_bytes'].max())}",
              f"- the largest 5% of filings hold {top5:.0%} of all bytes",
              "- bytes by kind: " + ", ".join(f"{labels[k]} {v:.0%}" for k, v in vals.iloc[::-1].items()),
              f"- 8-K body text: median {f['body_chars'].median():,.0f} characters; "
              f"press release: median {f.loc[f['ex99_chars'] > 0, 'ex99_chars'].median():,.0f} characters when present", ""]

    # ---------- Outliers ----------
    big = f.nlargest(10, "raw_bytes")
    lines += ["## Outliers: 10 largest filings", "", "| Company | Size | Documents | Images | Items |", "|---|---:|---:|---:|---|"]
    for _, r in big.iterrows():
        imgs = int((d[(d["accession"] == r["accession"]) & (d["kind"] == "graphic")]).shape[0])
        lines.append(f"| {r['company']} | {fmt_bytes(r['raw_bytes'])} | {r['n_docs']} | {imgs} | {', '.join(r['item_codes'])} |")
    lines.append("")

    # ---------- Surprises ----------
    earn = f[f["item_codes"].apply(lambda v: "2.02" in v)]
    lines += ["## What surprised us (check and edit)", "",
              f"- Images, not text, drive size: they are {vals.get('graphic', 0):.0%} of all bytes.",
              f"- {sess.get('after-hours', 0) + sess.get('pre-market', 0) + sess.get('overnight', 0):.0%} of 8-Ks "
              "arrive outside market hours, so for many the price reaction starts at the next open.",
              f"- {only_901:.1%} of filings label only item 9.01, hiding the event in the exhibit; "
              "a classifier has to read the text for these.",
              f"- {(earn['ex99_chars'] > 0).mean():.0%} of earnings 8-Ks (2.02) carry an EX-99 press release.",
              ""]
    (out / "eda_summary.md").write_text("\n".join(lines))
    print("\n".join(lines))
    print(f"Charts and summary written to {out}")


if __name__ == "__main__":
    main()
