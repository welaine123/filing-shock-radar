#!/usr/bin/env python3
"""Event study: how do stock prices move after each kind of 8-K?

For every 8-K with a ticker and minute bars:

  t0        acceptance time from the SEC header (to the second)
  ref       last regular-session price before t0 (for an after-hours filing,
            that is the previous close)
  t_react   when the market can first react: t0 itself during market hours,
            otherwise the next 9:30 open. Trading days come from SPY's bars, so
            an SEC holiday that is a market day (Oct 13, 2025) is handled.
  r_30m     return from ref to 30 minutes after t_react (capped at 16:00)
  r_1d      return from ref to the close of the reaction day
  ar_*      the same minus SPY over the same interval (market-adjusted)
  normal    the stock's typical |daily abnormal return| on the other days in the
            window; ratio_1d = |ar_1d| / normal says how unusual the move is
  liquid    bars on most minutes of the reaction day and a fresh reference price

Writes into <out>: events.parquet, by_item.csv, by_session.csv, summary.md,
event_by_item.png, event_by_session.png.

Usage:
  python event_study.py --parsed ~/Documents/filing-shock-radar/data/parsed \
      --bars ~/Documents/filing-shock-radar/data/bars_events/bars_<start>_<end>.parquet \
      --tickers ~/Documents/filing-shock-radar/data/ref/cik_ticker.csv \
      --out ../results/event_study
"""
import argparse
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd

ET = "America/New_York"
OPEN_MIN, CLOSE_MIN = 9 * 60 + 30, 16 * 60
ONE_MIN = np.int64(60 * 10**9)
FOCUS = ["2.02", "5.02", "1.01", "2.01", "2.05", "4.02"]
TITLES = {"1.01": "Material agreement", "1.02": "Agreement terminated", "2.01": "Acquisition / disposal",
          "2.02": "Results (earnings)", "2.03": "New debt", "2.05": "Restructuring", "3.01": "Delisting notice",
          "3.02": "Unregistered share sale", "3.03": "Holder rights changed", "4.02": "Restatement",
          "5.02": "Officer / director change", "5.03": "Bylaws / fiscal year", "5.07": "Shareholder vote",
          "7.01": "Reg FD disclosure", "8.01": "Other events", "9.01": "Exhibits"}
INK, MUTED, GRID, TEAL, GRAY = "#1D2733", "#5B6675", "#E3E8EC", "#1F7A70", "#A9B8C0"


class Series:
    """Regular-session minute bars for one symbol, as sorted numpy arrays."""

    def __init__(self, g: pd.DataFrame):
        g = g.sort_values("ts")
        self.start = g["ts"].values.astype("datetime64[ns]").astype(np.int64)
        self.open = g["open"].to_numpy(float)
        self.close = g["close"].to_numpy(float)
        self.day = g["day"].to_numpy()
        days, first = np.unique(self.day, return_index=True)
        last = np.r_[first[1:], len(self.day)] - 1
        self.day_close = dict(zip(days, self.close[last]))
        self.day_count = dict(zip(days, np.r_[first[1:], len(self.day)] - first))

    def last_before(self, t_ns):
        """Close and start time of the last bar that ended by t (start <= t - 1 min)."""
        i = np.searchsorted(self.start, t_ns - ONE_MIN, side="right") - 1
        return (self.close[i], self.start[i], self.day[i]) if i >= 0 else (np.nan, None, None)


def dint(t) -> int:
    """A date as an int like 20251013 (much lighter than date objects on 20M+ rows)."""
    return t.year * 10000 + t.month * 100 + t.day


def dstr(d: int) -> str:
    return f"{d // 10000}-{d // 100 % 100:02d}-{d % 100:02d}"


def regular_session(bars: pd.DataFrame) -> pd.DataFrame:
    et = bars["ts"].dt.tz_convert(ET)
    mins = et.dt.hour * 60 + et.dt.minute
    keep = (mins >= OPEN_MIN) & (mins < CLOSE_MIN) & (et.dt.weekday < 5)
    out = bars.loc[keep].copy()
    e = et[keep]
    out["day"] = (e.dt.year * 10000 + e.dt.month * 100 + e.dt.day).astype("int32")
    return out


def reaction_start(t0: pd.Timestamp, trading_days: list, td_set: set):
    """t0 in market hours -> t0; otherwise the next 9:30 open. Returns (t_react, intraday?)."""
    t = t0.tz_convert(ET)
    m = t.hour * 60 + t.minute
    today = dint(t)
    if today in td_set and OPEN_MIN <= m < CLOSE_MIN:
        return t0, True
    for d in trading_days:
        if d > today or (d == today and m < OPEN_MIN):
            return pd.Timestamp(f"{dstr(d)} 09:30", tz=ET).tz_convert("UTC"), False
    return None, False


def measure(s: Series, t0, t_react):
    """Reference price, 30-minute and reaction-day-close prices for one series."""
    t0n, trn = t0.value, t_react.value
    ref, ref_t, _ = s.last_before(t0n)
    if ref_t is None:
        return None
    rday = dint(pd.Timestamp(trn).tz_localize("UTC").tz_convert(ET))
    close_ns = pd.Timestamp(f"{dstr(rday)} 16:00", tz=ET).value
    p30, t30, d30 = s.last_before(min(trn + 30 * ONE_MIN, close_ns))
    if t30 is None or d30 != rday:
        return None
    pclose = s.day_close.get(rday, np.nan)
    return {"ref": ref, "ref_age_min": (t0n - ref_t) / ONE_MIN, "p30": p30, "pclose": pclose,
            "react_day": rday, "react_day_bars": s.day_count.get(rday, 0)}


def daily_abnormal(s: Series, spy: Series) -> pd.Series:
    a = pd.Series(s.day_close).sort_index()
    b = pd.Series(spy.day_close).reindex(a.index)
    return (a.pct_change() - b.pct_change()).dropna()


def bar_chart(df, label_col, value_col, n_col, title, path, highlight=()):
    df = df[np.isfinite(df[value_col])].iloc[::-1]
    if df.empty:
        print(f"  (no data for {path.name})")
        return
    fig, ax = plt.subplots(figsize=(7.5, max(2.5, 0.38 * len(df) + 1)))
    colors = [TEAL if k in highlight else GRAY for k in df.index]
    ax.barh(df[label_col], df[value_col], color=colors, height=0.62)
    for y, (v, n) in enumerate(zip(df[value_col], df[n_col])):
        ax.text(max(v, 1) + 0.05, y, f"{v:.1f}×  (n={n})", va="center", fontsize=8.5, color=MUTED,
                bbox=dict(facecolor="white", edgecolor="none", pad=1))
    ax.axvline(1, color=INK, linewidth=1, linestyle=(0, (3, 3)))
    ax.set_title(title, loc="left", fontsize=12, color=INK, pad=10)
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)
    for side in ("left", "bottom"):
        ax.spines[side].set_color(GRID)
    ax.tick_params(colors=MUTED, labelsize=9, length=0)
    ax.grid(axis="x", color=GRID, linewidth=0.8)
    ax.set_axisbelow(True)
    ax.set_xlabel("median |1-day abnormal return| ÷ the stock's normal day (dashed = normal)", color=MUTED, fontsize=9)
    ax.set_xlim(0, df[value_col].max() * 1.35)
    fig.tight_layout()
    fig.savefig(path, dpi=200, facecolor="white")
    plt.close(fig)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--parsed", required=True)
    ap.add_argument("--bars", required=True)
    ap.add_argument("--tickers", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--min-items", type=int, default=20, help="show items with at least this many events")
    args = ap.parse_args()
    out = Path(args.out).expanduser()
    out.mkdir(parents=True, exist_ok=True)

    f = pd.read_parquet(Path(args.parsed).expanduser() / "filings_8k.parquet",
                        columns=["accession", "cik", "company", "accepted_utc", "session", "item_codes"])
    f["accepted_utc"] = pd.to_datetime(f["accepted_utc"], utc=True)
    tick = pd.read_csv(Path(args.tickers).expanduser(), dtype=str)[["accession", "symbol"]]
    f = f.merge(tick, on="accession", how="left")

    need = set(f["symbol"].dropna()) | {"SPY"}
    bars = pd.read_parquet(Path(args.bars).expanduser(), columns=["symbol", "ts", "open", "close"])
    bars = bars[bars["symbol"].isin(need)]
    bars["ts"] = pd.to_datetime(bars["ts"], utc=True)
    reg = regular_session(bars)
    del bars
    series = {sym: Series(g) for sym, g in reg.groupby("symbol", sort=False)}
    del reg
    spy = series["SPY"]
    trading_days = sorted(spy.day_close)
    td_set = set(trading_days)
    print(f"{len(series):,} symbols with regular-session bars; {len(trading_days)} trading days "
          f"{dstr(trading_days[0])} to {dstr(trading_days[-1])}")

    normal = {}
    rows = []
    for r in f.itertuples(index=False):
        rec = {"accession": r.accession, "symbol": r.symbol, "company": r.company,
               "accepted_utc": r.accepted_utc, "session": r.session, "item_codes": list(r.item_codes)}
        s = series.get(r.symbol) if isinstance(r.symbol, str) else None
        rec["status"] = "no ticker" if not isinstance(r.symbol, str) else "no bars" if s is None else "ok"
        if s is not None:
            t_react, intraday = reaction_start(r.accepted_utc, trading_days, td_set)
            stock = measure(s, r.accepted_utc, t_react) if t_react is not None else None
            mkt = measure(spy, r.accepted_utc, t_react) if t_react is not None else None
            if stock is None or mkt is None:
                rec["status"] = "no price around event"
            else:
                if r.symbol not in normal:
                    normal[r.symbol] = daily_abnormal(s, spy)
                da = normal[r.symbol]
                base = da[da.index != stock["react_day"]].abs().median()
                r30 = stock["p30"] / stock["ref"] - 1
                r1d = stock["pclose"] / stock["ref"] - 1
                m30 = mkt["p30"] / mkt["ref"] - 1
                m1d = mkt["pclose"] / mkt["ref"] - 1
                rec.update({
                    "t_react": t_react, "intraday": intraday, "react_day": stock["react_day"],
                    "ref_age_min": stock["ref_age_min"], "react_day_bars": stock["react_day_bars"],
                    "r_30m": r30, "r_1d": r1d, "spy_30m": m30, "spy_1d": m1d,
                    "ar_30m": r30 - m30, "ar_1d": r1d - m1d, "normal_abs_ar": base,
                    "ratio_1d": abs(r1d - m1d) / base if base and base > 0 else np.nan,
                })
                max_age = 60 if intraday else 60 * 24 * 4  # stale reference = thin trading
                rec["liquid"] = bool(stock["react_day_bars"] >= 300 and stock["ref_age_min"] <= max_age)
        rows.append(rec)

    ev = pd.DataFrame(rows)
    ev.to_parquet(out / "events.parquet", index=False)
    ok = ev[ev["status"] == "ok"]
    liq = ok[ok["liquid"]]

    ex = liq.explode("item_codes").rename(columns={"item_codes": "item"})
    by_item = (ex.groupby("item")
                 .agg(n=("accession", "size"),
                      median_ar_1d=("ar_1d", "median"),
                      median_abs_ar_30m=("ar_30m", lambda x: x.abs().median()),
                      median_abs_ar_1d=("ar_1d", lambda x: x.abs().median()),
                      share_abs_ar_1d_over_5pct=("ar_1d", lambda x: (x.abs() > 0.05).mean()),
                      median_ratio_1d=("ratio_1d", "median"))
                 .sort_values("median_ratio_1d", ascending=False))
    by_item["title"] = [f"{k}  {TITLES.get(k, '')}" for k in by_item.index]
    by_item.to_csv(out / "by_item.csv")
    by_sess = (liq.groupby("session")
                  .agg(n=("accession", "size"),
                       median_abs_ar_30m=("ar_30m", lambda x: x.abs().median()),
                       median_abs_ar_1d=("ar_1d", lambda x: x.abs().median()),
                       median_ratio_1d=("ratio_1d", "median"))
                  .sort_values("median_ratio_1d", ascending=False))
    by_sess["title"] = by_sess.index
    by_sess.to_csv(out / "by_session.csv")

    shown = by_item[by_item["n"] >= args.min_items]
    bar_chart(shown, "title", "median_ratio_1d", "n",
              "How unusual is the stock's move after each kind of 8-K?", out / "event_by_item.png", FOCUS)
    bar_chart(by_sess, "title", "median_ratio_1d", "n",
              "Move after the filing, by when it was filed", out / "event_by_session.png")

    status = ev["status"].value_counts()
    pct = lambda x: f"{x:.1%}"
    lines = ["# Event study: October 2025 8-Ks", "",
             "## Coverage", "",
             f"- {len(ev):,} filings: " + ", ".join(f"{k} {v:,}" for k, v in status.items()),
             f"- {len(liq):,} liquid events used below ({len(ok) - len(liq):,} thinly traded left out)", "",
             "## By item (liquid events; dashed line in the chart = a normal day)", "",
             "| Item | n | median 1-day AR | median abs AR 30 min | median abs AR 1 day | abs AR > 5% | vs normal day |",
             "|---|---:|---:|---:|---:|---:|---:|"]
    for k, r in shown.iterrows():
        lines.append(f"| {r['title']} | {r['n']:,} | {pct(r['median_ar_1d'])} | {pct(r['median_abs_ar_30m'])} | "
                     f"{pct(r['median_abs_ar_1d'])} | {pct(r['share_abs_ar_1d_over_5pct'])} | {r['median_ratio_1d']:.1f}× |")
    lines += ["", "## By session", "", "| Session | n | median abs AR 30 min | median abs AR 1 day | vs normal day |",
              "|---|---:|---:|---:|---:|"]
    for k, r in by_sess.iterrows():
        lines.append(f"| {k} | {r['n']:,} | {pct(r['median_abs_ar_30m'])} | {pct(r['median_abs_ar_1d'])} | "
                     f"{r['median_ratio_1d']:.1f}× |")
    big = liq.reindex(liq["ar_1d"].abs().sort_values(ascending=False).index).head(10)
    lines += ["", "## Largest 1-day abnormal moves", "", "| Company | Symbol | Items | Session | 1-day AR |",
              "|---|---|---|---|---:|"]
    for _, r in big.iterrows():
        lines.append(f"| {r['company']} | {r['symbol']} | {', '.join(r['item_codes'])} | {r['session']} | {pct(r['ar_1d'])} |")
    (out / "summary.md").write_text("\n".join(lines) + "\n")
    print("\n".join(lines))
    print(f"\nWritten to {out}")


if __name__ == "__main__":
    main()
