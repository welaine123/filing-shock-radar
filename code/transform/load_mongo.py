#!/usr/bin/env python3
"""Load parsed 8-Ks into MongoDB Atlas behind a $jsonSchema contract.

Database filing_radar, collection filings_8k: one document per filing, keyed by
accession number, so reloading is idempotent (an upsert, never a duplicate).

The collection carries a $jsonSchema validator (the schema contract):
  * accession, cik, company, form, accepted_at, session and item_codes are required
  * accession must look like 0000000000-00-000000, cik like 10 digits
  * item_codes must be codes like "2.02"; session one of four values
  * accepted_at must be a real date
Documents that break the contract are rejected by the server, not by this script.

Text is capped so the free 512 MB cluster holds it; full text stays in Parquet.

Usage:
  export MONGODB_URI="mongodb+srv://..."
  python load_mongo.py --parsed ~/Documents/filing-shock-radar/data/parsed
  python load_mongo.py --parsed ... --check      # also show the contract rejecting a bad document
"""
import argparse
import os
import sys
from pathlib import Path

import pandas as pd
from pymongo import ASCENDING, MongoClient, ReplaceOne
from pymongo.errors import OperationFailure, WriteError

DB, COLL = "filing_radar", "filings_8k"
TEXT_CAP = 30_000  # characters per text field

SCHEMA = {
    "bsonType": "object",
    "required": ["_id", "cik", "company", "form", "accepted_at", "session", "item_codes"],
    "properties": {
        "_id": {"bsonType": "string", "pattern": r"^\d{10}-\d{2}-\d{6}$",
                "description": "EDGAR accession number"},
        "cik": {"bsonType": "string", "pattern": r"^\d{10}$"},
        "company": {"bsonType": "string", "minLength": 1},
        "form": {"enum": ["8-K", "8-K/A"]},
        "accepted_at": {"bsonType": "date", "description": "SEC acceptance time, UTC"},
        "accepted_et": {"bsonType": "string"},
        "session": {"enum": ["pre-market", "market", "after-hours", "overnight"]},
        "item_codes": {"bsonType": "array", "minItems": 1,
                       "items": {"bsonType": "string", "pattern": r"^\d\.\d{2}$"}},
        "sic": {"bsonType": ["string", "null"]},
        "raw_bytes": {"bsonType": ["int", "long"], "minimum": 0},
        "body_text": {"bsonType": "string", "maxLength": TEXT_CAP},
        "press_release": {"bsonType": "string", "maxLength": TEXT_CAP},
    },
}


def to_doc(r) -> dict:
    return {
        "_id": r["accession"],
        "cik": r["cik"],
        "company": r["company"],
        "form": r["form"],
        "accepted_at": r["accepted_utc"].to_pydatetime(),
        "accepted_et": r["accepted_et"],
        "session": r["session"],
        "item_codes": list(r["item_codes"]),
        "item_titles": list(r["item_titles"]),
        "sic": r["sic"] if isinstance(r["sic"], str) else None,
        "sic_desc": r["sic_desc"] if isinstance(r["sic_desc"], str) else None,
        "state_inc": r["state_inc"] if isinstance(r["state_inc"], str) else None,
        "n_filers": int(r["n_filers"]),
        "n_docs": int(r["n_docs"]),
        "raw_bytes": int(r["raw_bytes"]),
        "bytes": {k[6:]: int(r[k]) for k in r.index if k.startswith("bytes_")},
        "body_text": r["main_body"][:TEXT_CAP],
        "press_release": r["ex99_text"][:TEXT_CAP],
        "text_truncated": len(r["main_body"]) > TEXT_CAP or len(r["ex99_text"]) > TEXT_CAP,
        "source": "edgar-full-submission",
    }


def ensure_collection(db):
    if COLL in db.list_collection_names():
        db.command("collMod", COLL, validator={"$jsonSchema": SCHEMA},
                   validationLevel="strict", validationAction="error")
    else:
        db.create_collection(COLL, validator={"$jsonSchema": SCHEMA},
                             validationLevel="strict", validationAction="error")
    c = db[COLL]
    c.create_index([("accepted_at", ASCENDING)])
    c.create_index([("cik", ASCENDING), ("accepted_at", ASCENDING)])
    c.create_index([("item_codes", ASCENDING)])
    return c


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--parsed", required=True, help="folder with filings_8k.parquet")
    ap.add_argument("--check", action="store_true", help="show the schema rejecting a bad document")
    args = ap.parse_args()
    uri = os.environ.get("MONGODB_URI")
    if not uri:
        sys.exit("Set MONGODB_URI first.")

    f = pd.read_parquet(Path(args.parsed).expanduser() / "filings_8k.parquet")
    f["accepted_utc"] = pd.to_datetime(f["accepted_utc"], utc=True)
    db = MongoClient(uri)[DB]
    coll = ensure_collection(db)

    ops = [ReplaceOne({"_id": d["_id"]}, d, upsert=True) for d in (to_doc(r) for _, r in f.iterrows())]
    inserted = updated = 0
    for i in range(0, len(ops), 500):
        res = coll.bulk_write(ops[i:i + 500], ordered=False)
        inserted += res.upserted_count
        updated += res.modified_count
        print(f"  {min(i + 500, len(ops)):,}/{len(ops):,}")
    stats = db.command("collStats", COLL)
    print(f"\nLoaded {len(ops):,} filings into {DB}.{COLL}: {inserted:,} new, {updated:,} replaced. "
          f"Collection now holds {stats['count']:,} documents, {stats['size'] / 2**20:.0f} MB "
          f"({stats['storageSize'] / 2**20:.0f} MB on disk).")

    # Ask it twice: one number from pandas, the same number from MQL.
    n_pandas = int(f["item_codes"].apply(lambda v: "2.02" in v).sum())
    n_mql = coll.count_documents({"item_codes": "2.02", "_id": {"$in": f["accession"].tolist()}})
    print(f"Earnings 8-Ks (item 2.02): pandas {n_pandas:,}  |  MQL {n_mql:,}  ->  "
          f"{'agree' if n_pandas == n_mql else 'DISAGREE'}")

    if args.check:
        bad = {"_id": "not-an-accession", "cik": "123", "company": "Test", "form": "8-K",
               "accepted_at": "2025-10-01", "session": "lunch", "item_codes": ["2.2"]}
        try:
            coll.insert_one(bad)
            print("Contract check: the bad document was ACCEPTED (validator not active?)")
            coll.delete_one({"_id": bad["_id"]})
        except (WriteError, OperationFailure) as exc:
            details = getattr(exc, "details", {}) or {}
            print("Contract check: the server rejected a bad document, as it should.")
            print("  reason:", details.get("errmsg", str(exc))[:200])


if __name__ == "__main__":
    main()
