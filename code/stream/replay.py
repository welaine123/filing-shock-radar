#!/usr/bin/env python3
"""Replay saved live filings into Pub/Sub, for a demo outside EDGAR's hours.

Reads data/edgar_live/filings.jsonl (what edgar_live.py captured), takes the last N
8-Ks, marks each "replay": true, and publishes them to the same topic the live poller
uses, one every --gap seconds. The alert consumer treats them like live filings.

Usage:
  python code/stream/replay.py --last 30 --gap 1
"""
import argparse
import json
import os
import time
from pathlib import Path

DATA = Path(os.environ.get("FSR_DATA", "~/Documents/filing-shock-radar/data")).expanduser()


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--file", default=str(DATA / "edgar_live" / "filings.jsonl"))
    ap.add_argument("--last", type=int, default=30)
    ap.add_argument("--gap", type=float, default=1.0, help="seconds between messages")
    ap.add_argument("--project", default=os.environ.get("GCP_PROJECT", "filing-shock-radar"))
    ap.add_argument("--topic", default="filings-8k")
    args = ap.parse_args()

    from google.cloud import pubsub_v1
    pub = pubsub_v1.PublisherClient()
    topic = pub.topic_path(args.project, args.topic)
    rows = [json.loads(l) for l in open(Path(args.file).expanduser())]
    rows = [r for r in rows if (r.get("form") or "").startswith("8-K")][-args.last:]
    for r in rows:
        r["replay"] = True
        mid = pub.publish(topic, json.dumps(r).encode(), accession=r["accession"], form=r["form"],
                          replay="1").result(timeout=30)
        print(f"published {mid}  {r['accepted_at'][:19]}  {r['company'][:40]}")
        time.sleep(args.gap)
    print(f"\n{len(rows)} filings replayed to {topic}")


if __name__ == "__main__":
    main()
