# How AI was used

This project was built with Claude (Anthropic) as a coding and analysis agent, working under the rules in [`../CLAUDE.md`](../CLAUDE.md). I chose the problem, the data sources, and the scope, ran every script on my own machine and accounts, and reviewed the results. This page records what the agent did and how its work was controlled.

## What the agent did

| Area | Agent's part | My part |
|---|---|---|
| Scoping | Proposed project options; sized data sources | Picked the finance problem and the analyst user; responded to instructor feedback |
| Ingest | Wrote `measure_edgar.py`, `edgar_live.py`, `alpaca_bars.py`, `event_bars.py` | Registered Alpaca and MongoDB Atlas accounts; set keys; ran downloads (102 min for one month of 8-Ks) |
| Transform | Wrote `parse_8k.py`, `load_mongo.py` with a `$jsonSchema` contract | Ran them; checked the Atlas collection |
| Cloud batch | Wrote `edgar_daily_8k.py` (PySpark), `setup_gcp.sh`, `run_dataproc.sh` with cost guards | Created the GCP project, budget and billing; approved each Dataproc run (2024, 2025) |
| Streaming | Wrote the Pub/Sub publisher in `edgar_live.py`, `alert_consumer.py`, `replay.py`, `setup_pubsub.sh` | Ran the setup, signed in, kept the poller running |
| Analysis | Wrote `eda_8k.py`, `event_study.py`, the SQL event study (`event_windows.sql`), the five queries; drafted interpretations | Reviewed findings; picked the watchlist; decided what goes in the report |
| Slides | Built proposal and check-in decks from measured numbers | Chose the style; edited wording |

## How its work was controlled

- **Written instructions.** `CLAUDE.md` sets the ground rules: no secrets in code, data outside the repo, SEC and Alpaca rate limits, idempotent writes, bronze/silver/gold naming, GCP cost limits, test before full runs.
- **Small tests with known answers.** The event-study logic was tested on synthetic bars with hand-computed returns, covering after-hours, weekend, pre-market, intraday and an SEC-holiday-but-market-open day (Oct 13, 2025). The parser was tested on 18 real filings, including the two largest and one with a cybersecurity item (1.05).
- **Independent cross-checks.** Earnings 8-K count: 1,527 from the SEC headers, 1,527 from the parsed Parquet (pandas), 1,527 from MongoDB (MQL). Spark's 2025 8-Ks against the SEC quarterly index: 67,562 of 67,563 match. The SQL event study against the pandas pilot on the same synthetic bars: identical returns.
- **Measured, not quoted.** After the instructor's feedback, every size in the deck was measured from sec.gov or Alpaca rather than taken from a vendor page.
- **Mistakes caught and fixed.** Examples: the agent's first guess that the SEC submissions API reports acceptance times in US/Eastern was wrong; the `--check` step compared 114 filings against their header times and found the API is UTC (100% vs 0%), so the default was changed before any data used it; placeholder text left in environment variables (scripts now refuse to run with it); a feed timeout too short for SEC's slow listing (raised to 90 s); the event study running out of memory on 23M bars (dates stored as integers); an early 200-filing sample that overstated average filing size (replaced by the full month); the bulk-archive feed ending lines with a bare carriage return, so the first Spark test found zero 8-Ks (lines are now normalised); Dataproc 2.2 workers having no internet route to sec.gov (`--public-ip-address`); a summary that picked the failed first attempt for three days that later succeeded; holidays recorded as failures because the SEC answers 403, not 404, for a missing archive; a first reconciliation that showed a 2.3% gap because it counted index rows (one per co-registrant) instead of distinct filings; and the same company filing two 8-Ks on one day counting as two events (now merged).
- **Human approval** for anything that costs money, creates accounts, publishes, or deletes data.
