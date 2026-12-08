#!/usr/bin/env python3
"""Out-of-sample check: does what moved prices in one year hold in the other?

Reads by_item.csv and by_session.csv from two event-study result folders, keeps the
items with at least --min events in both years, and reports each item's "x normal day"
ratio side by side, the rank correlation between the years, and a chart.

Usage:
  python code/analysis/compare_years.py --a results/event_study_2024 --b results/event_study_2025 \
      --out results/out_of_sample
"""
import argparse
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd

INK, MUTED, GRID = "#1D2733", "#5B6675", "#E3E8EC"
COLORS = ("#8FA9B8", "#1F7A70")   # earlier year light, later year teal


def load(folder: Path, name: str) -> pd.DataFrame:
    return pd.read_csv(folder / name, dtype={"item": str})


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--a", required=True)
    ap.add_argument("--b", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--min", type=int, default=30)
    args = ap.parse_args()
    a, b, out = Path(args.a), Path(args.b), Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    la, lb = a.name.split("_")[-1], b.name.split("_")[-1]

    ia, ib = load(a, "by_item.csv"), load(b, "by_item.csv")
    m = ia.merge(ib, on="item", suffixes=(f"_{la}", f"_{lb}"))
    m = m[(m[f"n_{la}"] >= args.min) & (m[f"n_{lb}"] >= args.min)].copy()
    m["title"] = m[f"title_{lb}"].fillna(m["item"])
    m = m.sort_values(f"median_ratio_1d_{lb}", ascending=False)
    rho = m[f"median_ratio_1d_{la}"].rank().corr(m[f"median_ratio_1d_{lb}"].rank())
    sa, sb = load(a, "by_session.csv"), load(b, "by_session.csv")
    s = sa.merge(sb, on="session", suffixes=(f"_{la}", f"_{lb}"))

    fig, ax = plt.subplots(figsize=(7.5, 0.5 * len(m) + 1.2))
    y = np.arange(len(m))[::-1]
    for k, (lab, col) in enumerate(zip((la, lb), COLORS)):
        ax.barh(y + (0.2 if k == 0 else -0.2), m[f"median_ratio_1d_{lab}"], height=0.38, color=col, label=lab)
    ax.set_yticks(y, m["title"])
    ax.axvline(1, color=INK, linewidth=1, linestyle=(0, (3, 3)))
    ax.set_title(f"Move after each 8-K item, {la} vs {lb} (rank correlation {rho:.2f})",
                 loc="left", fontsize=12, color=INK, pad=10)
    ax.set_xlabel("median |1-day abnormal return| ÷ the stock's normal day (dashed = normal)", color=MUTED, fontsize=9)
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)
    for side in ("left", "bottom"):
        ax.spines[side].set_color(GRID)
    ax.tick_params(colors=MUTED, labelsize=9, length=0)
    ax.grid(axis="x", color=GRID, linewidth=0.8)
    ax.set_axisbelow(True)
    ax.legend(frameon=False, fontsize=9, loc="lower right")
    fig.tight_layout()
    fig.savefig(out / "item_ratio_by_year.png", dpi=200, facecolor="white")
    plt.close(fig)

    pct = lambda x: f"{x:.1%}"
    lines = [f"# Out-of-sample check: {la} vs {lb}", "",
             f"Items with at least {args.min} liquid events in both years: {len(m)}. "
             f"Spearman rank correlation of the 'x normal day' ratio between years: **{rho:.2f}**.", "",
             f"| Item | n {la} | n {lb} | x normal {la} | x normal {lb} | median abs AR 1 day {la} | {lb} |",
             "|---|---:|---:|---:|---:|---:|---:|"]
    for _, r in m.iterrows():
        lines.append(f"| {r['title']} | {r[f'n_{la}']:,} | {r[f'n_{lb}']:,} | {r[f'median_ratio_1d_{la}']:.1f}× | "
                     f"{r[f'median_ratio_1d_{lb}']:.1f}× | {pct(r[f'median_abs_ar_1d_{la}'])} | {pct(r[f'median_abs_ar_1d_{lb}'])} |")
    lines += ["", "| Session | n " + la + " | n " + lb + " | x normal " + la + " | x normal " + lb + " |", "|---|---:|---:|---:|---:|"]
    for _, r in s.iterrows():
        lines.append(f"| {r['session']} | {r[f'n_{la}']:,} | {r[f'n_{lb}']:,} | {r[f'median_ratio_1d_{la}']:.1f}× | "
                     f"{r[f'median_ratio_1d_{lb}']:.1f}× |")
    (out / "summary.md").write_text("\n".join(lines) + "\n")
    print("\n".join(lines))
    print(f"\nWritten to {out}")


if __name__ == "__main__":
    main()
