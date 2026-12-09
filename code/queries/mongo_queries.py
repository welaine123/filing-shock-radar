#!/usr/bin/env python3
"""MongoDB queries (MQL aggregation pipelines) over the live side of the system.

M0  alerts      all alerts by severity (the number to compare with Claude's MCP answer)
M1  alerts      the last 24 hours of live alerts by severity: how many, how many on the
                watchlist, how fast (seconds from SEC acceptance to alert)
M2  alerts      watchlist feed: the latest alert per watchlist symbol
M3  filings_8k  October 2025 8-Ks: items by session, using $unwind and $group

Usage:
  export MONGODB_URI=...
  python code/queries/mongo_queries.py
"""
import os
import sys
from datetime import datetime, timedelta, timezone
from pprint import pprint

from pymongo import MongoClient

uri = os.environ.get("MONGODB_URI")
if not uri:
    sys.exit("Set MONGODB_URI first.")
db = MongoClient(uri)["filing_radar"]
since = datetime.now(timezone.utc) - timedelta(hours=24)

m0 = [
    {"$group": {"_id": "$severity", "alerts": {"$sum": 1},
                "watchlist": {"$sum": {"$cond": ["$watchlist", 1, 0]}},
                "replays": {"$sum": {"$cond": ["$replay", 1, 0]}}}},
    {"$sort": {"alerts": -1}},
]
m1 = [
    {"$match": {"accepted_at": {"$gte": since}, "replay": False}},
    {"$group": {"_id": "$severity", "alerts": {"$sum": 1},
                "watchlist": {"$sum": {"$cond": ["$watchlist", 1, 0]}},
                "median_latency_s": {"$median": {"input": "$latency_sec", "method": "approximate"}},
                "max_latency_s": {"$max": "$latency_sec"}}},
    {"$sort": {"alerts": -1}},
]
m2 = [
    {"$match": {"watchlist": True}},
    {"$sort": {"accepted_at": -1}},
    {"$group": {"_id": "$symbol", "latest": {"$first": "$accepted_at"}, "items": {"$first": "$item_titles"},
                "severity": {"$first": "$severity"}, "expected_move": {"$first": "$expected_abs_move"},
                "alerts": {"$sum": 1}}},
    {"$sort": {"latest": -1}},
]
m3 = [
    {"$unwind": "$item_codes"},
    {"$match": {"item_codes": {"$ne": "9.01"}}},
    {"$group": {"_id": {"item": "$item_codes", "session": "$session"}, "n": {"$sum": 1}}},
    {"$group": {"_id": "$_id.item", "total": {"$sum": "$n"},
                "by_session": {"$push": {"k": "$_id.session", "v": "$n"}}}},
    {"$project": {"total": 1, "by_session": {"$arrayToObject": "$by_session"}}},
    {"$sort": {"total": -1}},
    {"$limit": 10},
]
for name, coll, pipe in [("M0 all alerts by severity", "alerts", m0),
                         ("M1 alerts, last 24 h, by severity", "alerts", m1),
                         ("M2 latest alert per watchlist stock", "alerts", m2),
                         ("M3 Oct 2025 8-K items by session", "filings_8k", m3)]:
    print(f"\n== {name}  (db.{coll}.aggregate)")
    for doc in db[coll].aggregate(pipe):
        pprint(doc, width=120, sort_dicts=False)
