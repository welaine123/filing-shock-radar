#!/usr/bin/env python3
"""Live EDGAR 8-K feed.

Polls SEC EDGAR's "latest filings" Atom feed once a minute, keeps each new
filing once (keyed by accession number), and stores it:
  * always: one line per filing in data/edgar_live/filings.jsonl
  * always: one small JSON file per filing in data/landing/edgar/
            (a folder Spark Structured Streaming can read as a file stream)
  * optional: MongoDB, when MONGODB_URI is set (db filing_radar, collection filings_live)
  * optional: Google Cloud Pub/Sub, with --pubsub (topic filings-8k); the alert
            consumer (code/stream/alert_consumer.py) reads it from a subscription

EDGAR accepts filings 6:00 am - 10:00 pm Eastern on business days, so the feed
is quiet outside those hours.

Usage:
  export SEC_USER_AGENT="Your Name your@email"     # required by the SEC
  python edgar_live.py --once        # one poll, print what it found
  python edgar_live.py               # keep polling every 60 s (Ctrl+C to stop)
  python edgar_live.py --pubsub      # also publish each new filing to Pub/Sub
"""
import argparse
import html
import json
import os
import re
import sys
import time
import xml.etree.ElementTree as ET
from datetime import datetime, timezone
from pathlib import Path

import requests

FEED_URL = "https://www.sec.gov/cgi-bin/browse-edgar"
NS = {"a": "http://www.w3.org/2005/Atom"}
TITLE_RE = re.compile(
    r"^(?P<form>\S+)\s+-\s+(?P<name>.*?)\s+\((?P<cik>\d{10})\)\s+\((?P<role>[^)]*)\)\s*$"
)
ITEM_RE = re.compile(r"Item\s+(\d+\.\d+)\s*:?\s*([^<\n]*)")
HERE = Path(__file__).resolve().parent
REPO = HERE.parents[1]
DATA = Path(os.environ.get("FSR_DATA", "~/Documents/filing-shock-radar/data")).expanduser()  # bronze data lives outside the repo


def user_agent() -> str:
    ua = os.environ.get("SEC_USER_AGENT", "").strip()
    if not ua:
        sys.exit('Set SEC_USER_AGENT first, e.g.  export SEC_USER_AGENT="Your Name your@email"')
    if not ua.isascii() or "@" not in ua:
        sys.exit("SEC_USER_AGENT must be your name and real email in plain English characters, "
                 'e.g. export SEC_USER_AGENT="Yiran Wang name@school.edu" (no Chinese placeholder text).')
    return ua


def parse_feed(xml_bytes: bytes) -> list[dict]:
    """Turn the EDGAR Atom feed into one dict per entry."""
    root = ET.fromstring(xml_bytes)
    rows = []
    for e in root.findall("a:entry", NS):
        title = (e.findtext("a:title", "", NS) or "").strip()
        summary = html.unescape(e.findtext("a:summary", "", NS) or "")
        link = e.find("a:link", NS)
        cat = e.find("a:category", NS)
        acc = re.search(r"accession-number=([\d-]+)", e.findtext("a:id", "", NS) or "")
        m = TITLE_RE.match(title)
        filed = re.search(r"Filed:\s*(?:</b>)?\s*([\d-]{10})", summary)
        size = re.search(r"Size:\s*(?:</b>)?\s*([^<]+)", summary)
        rows.append({
            "accession": acc.group(1) if acc else None,
            "form": (cat.get("term") if cat is not None else None) or (m.group("form") if m else None),
            "company": m.group("name") if m else title,
            "cik": m.group("cik") if m else None,
            "role": m.group("role") if m else None,
            "items": [{"item": i, "desc": d.strip()} for i, d in ITEM_RE.findall(summary)],
            "filed_date": filed.group(1) if filed else None,
            "size": size.group(1).strip() if size else None,
            "accepted_at": e.findtext("a:updated", "", NS),
            "url": link.get("href") if link is not None else None,
        })
    return rows


class Publisher:
    """Publishes each new filing to a Pub/Sub topic (JSON body, accession as attribute)."""

    def __init__(self, project: str, topic: str):
        from google.cloud import pubsub_v1  # only needed with --pubsub
        self.client = pubsub_v1.PublisherClient()
        self.topic = self.client.topic_path(project, topic)
        print(f"Pub/Sub: publishing to {self.topic}")

    def send(self, row: dict, **attrs) -> str:
        future = self.client.publish(self.topic, json.dumps(row).encode(), accession=row["accession"] or "",
                                     form=row.get("form") or "", **attrs)
        return future.result(timeout=30)


class Store:
    def __init__(self, out_dir: Path, publisher=None):
        self.publisher = publisher
        self.out_dir = out_dir
        self.landing = DATA / "landing" / "edgar"
        out_dir.mkdir(parents=True, exist_ok=True)
        self.landing.mkdir(parents=True, exist_ok=True)
        self.jsonl = out_dir / "filings.jsonl"
        self.seen = set()
        if self.jsonl.exists():
            with self.jsonl.open() as f:
                for line in f:
                    try:
                        self.seen.add(json.loads(line)["accession"])
                    except (ValueError, KeyError):
                        pass
        self.mongo = None
        uri = os.environ.get("MONGODB_URI")
        if uri:
            from pymongo import MongoClient  # only needed when MongoDB is used
            coll = MongoClient(uri)["filing_radar"]["filings_live"]
            coll.create_index("accepted_at")
            self.mongo = coll
            print("MongoDB: writing to filing_radar.filings_live")

    def add(self, row: dict) -> bool:
        acc = row["accession"]
        if not acc or acc in self.seen:
            return False
        self.seen.add(acc)
        row["seen_at"] = datetime.now(timezone.utc).isoformat()
        with self.jsonl.open("a") as f:
            f.write(json.dumps(row) + "\n")
        (self.landing / f"{acc}.json").write_text(json.dumps(row))
        if self.mongo is not None:
            doc = dict(row, _id=acc)
            self.mongo.update_one({"_id": acc}, {"$setOnInsert": doc}, upsert=True)
        if self.publisher is not None:
            self.publisher.send(row)
        return True


def poll(session, store, form, count) -> int:
    r = session.get(FEED_URL, params={"action": "getcurrent", "type": form,
                                      "count": count, "output": "atom"}, timeout=(10, 90))
    r.raise_for_status()
    new = 0
    for row in parse_feed(r.content):
        if form and row["form"] and not row["form"].startswith(form):
            continue
        if store.add(row):
            new += 1
            lag = ""
            try:
                acc_t = datetime.fromisoformat(row["accepted_at"])
                lag = f"  (+{(datetime.now(timezone.utc) - acc_t).total_seconds() / 60:.0f} min)"
            except (TypeError, ValueError):
                pass
            items = ", ".join(i["item"] for i in row["items"]) or "-"
            print(f"{row['accepted_at'][:19]}  {row['form']:<7} {row['company'][:45]:<45} items {items}{lag}")
    return new


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--form", default="8-K", help="form type to watch (default 8-K)")
    ap.add_argument("--interval", type=int, default=60, help="seconds between polls (default 60)")
    ap.add_argument("--count", type=int, default=100, help="entries per poll (max 100)")
    ap.add_argument("--once", action="store_true", help="poll once and exit")
    ap.add_argument("--pubsub", action="store_true", help="also publish new filings to Pub/Sub")
    ap.add_argument("--project", default=os.environ.get("GCP_PROJECT", "filing-shock-radar"))
    ap.add_argument("--topic", default="filings-8k")
    args = ap.parse_args()

    session = requests.Session()
    session.headers.update({"User-Agent": user_agent(), "Accept-Encoding": "gzip, deflate"})
    store = Store(DATA / "edgar_live", Publisher(args.project, args.topic) if args.pubsub else None)
    print(f"Watching EDGAR for {args.form} filings; {len(store.seen)} already stored.")

    backoff = args.interval
    while True:
        try:
            n = poll(session, store, args.form, args.count)
            print(f"[{datetime.now():%H:%M:%S}] poll ok, {n} new, {len(store.seen)} total")
            backoff = args.interval
        except (requests.RequestException, ET.ParseError) as exc:
            backoff = min(backoff * 2, 120)
            print(f"[{datetime.now():%H:%M:%S}] poll failed ({exc}); retrying in {backoff}s")
        if args.once:
            break
        time.sleep(backoff)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("\nStopped.")
