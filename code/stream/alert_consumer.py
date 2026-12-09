#!/usr/bin/env python3
"""Live alerts: read new 8-Ks from Pub/Sub, score them with the event-study results,
write alerts to MongoDB, print the ones that matter.

For each filing message (published by code/ingest/edgar_live.py --pubsub, or by
code/stream/replay.py for a demo):

  1. ticker     CIK -> symbol with the SEC's list (data/ref/company_tickers.json)
  2. session    pre-market / market / after-hours / overnight, from the acceptance time
  3. impact     the strongest item in the filing (9.01 "exhibits" ignored), looked up in
                results/event_study_2025/by_item.csv: how much larger than a normal day the
                stock's 1-day abnormal move has been after that item (items with < 30
                past events are not trusted and count as 1x)
  4. expected   impact x the stock's own normal |daily abnormal return| (last 60 trading
                days in the gold DuckDB) = the size of move to expect, in percent
  5. severity   HIGH (impact >= 3x), MEDIUM (>= 1.5x), LOW
  6. watchlist  is the symbol in config/watchlist.csv?

Every scored filing is upserted into MongoDB filing_radar.alerts (keyed by accession,
so a redelivered message changes nothing); watchlist names and HIGH alerts are printed.

Usage:
  export MONGODB_URI=...                       # optional; without it alerts are only printed
  gcloud auth application-default login        # once, so Python can reach Pub/Sub
  python code/stream/alert_consumer.py         # runs until Ctrl+C
  python code/stream/alert_consumer.py --file $FSR_DATA/edgar_live/filings.jsonl  # offline test
"""
import argparse
import json
import os
import sys
import threading
from datetime import datetime, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

import pandas as pd

HERE = Path(__file__).resolve().parent
REPO = HERE.parents[1]
sys.path.insert(0, str(REPO / "code" / "ingest"))
from event_bars import cik_to_ticker  # noqa: E402

DATA = Path(os.environ.get("FSR_DATA", "~/Documents/filing-shock-radar/data")).expanduser()
ET = ZoneInfo("America/New_York")
MIN_EVENTS = 30
TITLES = {"1.01": "Material agreement", "1.02": "Agreement terminated", "1.03": "Bankruptcy",
          "2.01": "Acquisition / disposal", "2.02": "Earnings", "2.03": "New debt",
          "2.05": "Restructuring", "2.06": "Impairment", "3.01": "Delisting notice",
          "3.02": "Unregistered share sale", "3.03": "Holder rights changed", "4.01": "Auditor change",
          "4.02": "Restatement", "5.01": "Change in control", "5.02": "Officer / director change",
          "5.03": "Bylaws / fiscal year", "5.07": "Shareholder vote", "7.01": "Reg FD disclosure",
          "8.01": "Other events", "9.01": "Exhibits"}


def session_of(t: datetime) -> str:
    m = t.astimezone(ET)
    mins = m.hour * 60 + m.minute
    if m.weekday() >= 5:
        return "overnight"
    if 240 <= mins < 570:
        return "pre-market"
    if 570 <= mins < 960:
        return "market"
    if 960 <= mins < 1200:
        return "after-hours"
    return "overnight"


class Scorer:
    """Everything needed to score a filing, loaded once at start-up."""

    def __init__(self, results: Path, db: Path, watchlist: Path):
        bi = pd.read_csv(results / "by_item.csv", dtype={"item": str}).set_index("item")
        self.items = bi[(bi["n"] >= MIN_EVENTS) & (bi.index != "9.01")]
        self.by_session = pd.read_csv(results / "by_session.csv").set_index("session")
        t = cik_to_ticker(DATA)
        self.ticker = dict(zip(t["cik"], t["symbol"]))
        self.watch = set(pd.read_csv(watchlist)["symbol"].str.upper())
        self.normal = {}
        if db.exists():
            import duckdb
            try:
                con = duckdb.connect(str(db), read_only=True)
                self.normal = dict(con.execute("""
                    SELECT symbol, median(abs(ar)) FROM daily_ar
                    WHERE idx > (SELECT max(idx) FROM daily_ar) - 60 GROUP BY symbol""").fetchall())
                con.close()
            except duckdb.Error as exc:
                print(f"(no per-stock normal moves: {exc})")
        print(f"Scorer: {len(self.items)} item profiles, {len(self.ticker):,} tickers, "
              f"{len(self.normal):,} stocks with a normal move, {len(self.watch)} on the watchlist")

    def score(self, f: dict) -> dict:
        acc = f["accession"]
        cik = str(f.get("cik") or "").zfill(10)
        sym = self.ticker.get(cik)
        codes = [i["item"] if isinstance(i, dict) else str(i) for i in f.get("items") or []]
        accepted = datetime.fromisoformat(f["accepted_at"]).astimezone(timezone.utc)
        sess = session_of(accepted)
        known = [c for c in codes if c in self.items.index]
        driver = max(known, key=lambda c: self.items.at[c, "median_ratio_1d"]) if known else None
        ratio = float(self.items.at[driver, "median_ratio_1d"]) if driver else 1.0
        normal = self.normal.get(sym)
        now = datetime.now(timezone.utc)
        return {
            "_id": acc, "symbol": sym, "company": f.get("company"), "cik": cik, "form": f.get("form"),
            "item_codes": codes, "item_titles": [TITLES.get(c, "") for c in codes],
            "accepted_at": accepted, "session": sess,
            "driver_item": driver, "driver_title": TITLES.get(driver, "") if driver else None,
            "impact_ratio": round(ratio, 2),
            "hist_abs_move_1d": float(self.items.at[driver, "median_abs_ar_1d"]) if driver else None,
            "hist_abs_move_30m": float(self.items.at[driver, "median_abs_ar_30m"]) if driver else None,
            "stock_normal_abs_ar": float(normal) if normal is not None else None,
            "expected_abs_move": float(ratio * normal) if normal is not None else None,
            "severity": "HIGH" if ratio >= 3 else "MEDIUM" if ratio >= 1.5 else "LOW",
            "watchlist": sym in self.watch,
            "url": f.get("url"), "replay": bool(f.get("replay")),
            "alerted_at": now, "latency_sec": round((now - accepted).total_seconds(), 1),
        }


def describe(a: dict) -> str:
    exp = f"expect ~{a['expected_abs_move']:.1%} move" if a["expected_abs_move"] else "no price history"
    what = f"{a['driver_item']} {a['driver_title']}" if a["driver_item"] else ", ".join(a["item_codes"]) or "-"
    tag = "WATCH " if a["watchlist"] else "      "
    return (f"[{a['severity']:<6}] {tag}{(a['symbol'] or '?'):<6} {(a['company'] or '')[:32]:<32} "
            f"{what[:30]:<30} {a['session']:<11} {a['impact_ratio']:.1f}x normal, {exp}"
            + ("  (replay)" if a["replay"] else f"  ({a['latency_sec'] / 60:.1f} min after filing)"))


class Sink:
    def __init__(self, show_all=False):
        self.show_all = show_all
        self.coll = None
        uri = os.environ.get("MONGODB_URI")
        if uri:
            from pymongo import MongoClient
            db = MongoClient(uri)["filing_radar"]
            if "alerts" not in db.list_collection_names():
                db.create_collection("alerts", validator={"$jsonSchema": {
                    "bsonType": "object",
                    "required": ["_id", "accepted_at", "session", "severity", "impact_ratio", "watchlist"],
                    "properties": {
                        "_id": {"bsonType": "string", "pattern": r"^\d{10}-\d{2}-\d{6}$"},
                        "accepted_at": {"bsonType": "date"},
                        "severity": {"enum": ["HIGH", "MEDIUM", "LOW"]},
                        "impact_ratio": {"bsonType": "double"},
                        "watchlist": {"bsonType": "bool"}}}})
            self.coll = db["alerts"]
            self.coll.create_index([("watchlist", 1), ("accepted_at", -1)])
            self.coll.create_index([("severity", 1), ("accepted_at", -1)])
            print("MongoDB: writing to filing_radar.alerts")
        self.lock = threading.Lock()
        self.count = 0

    def write(self, a: dict):
        if self.coll is not None:
            if a["replay"]:
                # A replay never overwrites the live alert for the same filing (and its real latency).
                self.coll.update_one({"_id": a["_id"]}, {"$setOnInsert": a}, upsert=True)
            else:
                self.coll.replace_one({"_id": a["_id"]}, a, upsert=True)
        with self.lock:
            self.count += 1
        if self.show_all or a["watchlist"] or a["severity"] == "HIGH":
            print(describe(a), flush=True)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--project", default=os.environ.get("GCP_PROJECT", "filing-shock-radar"))
    ap.add_argument("--subscription", default="filings-8k-alerts")
    ap.add_argument("--results", default=str(REPO / "results" / "event_study_2025"))
    ap.add_argument("--db", default=str(DATA / "gold" / "fsr.duckdb"))
    ap.add_argument("--watchlist", default=str(REPO / "config" / "watchlist.csv"))
    ap.add_argument("--file", help="score filings from a JSONL file instead of Pub/Sub (offline test)")
    ap.add_argument("--all", action="store_true", help="print every alert, not just watchlist/HIGH")
    args = ap.parse_args()

    scorer = Scorer(Path(args.results), Path(args.db).expanduser(), Path(args.watchlist))
    sink = Sink(show_all=args.all)

    if args.file:
        for line in open(Path(args.file).expanduser()):
            f = json.loads(line)
            if (f.get("form") or "").startswith("8-K"):
                sink.write(scorer.score(f))
        print(f"\nScored {sink.count:,} filings from {args.file}")
        return

    from google.cloud import pubsub_v1
    sub = pubsub_v1.SubscriberClient()
    path = sub.subscription_path(args.project, args.subscription)

    def callback(msg):
        try:
            sink.write(scorer.score(json.loads(msg.data)))
            msg.ack()
        except Exception as exc:  # leave it un-acked: Pub/Sub redelivers it
            print(f"could not score {msg.attributes.get('accession')}: {exc}", flush=True)
            msg.nack()

    future = sub.subscribe(path, callback=callback,
                           flow_control=pubsub_v1.types.FlowControl(max_messages=50))
    print(f"Listening on {path} (Ctrl+C to stop)")
    try:
        future.result()
    except KeyboardInterrupt:
        future.cancel()
        future.result()
        print(f"\nStopped after {sink.count:,} alerts.")


if __name__ == "__main__":
    main()
