# EDA: every 8-K of 2024 and 2025

## Shape

- 136,256 filings (133,234 8-K, 3,022 8-K/A), 7,590 companies, 497 archive days
- 208 GB of 8-K submissions (out of 3.9 TB of all filings read by Spark)
- 2,314,201 documents inside them; 2,347 filings list more than one filer
- 28 columns in silver.filings_timed: identifiers, items, document sizes by kind, 8-K body text, press-release text, acceptance time

## Missing values

| Field | Missing | Share of filings |
|---|---:|---:|
| acceptance time | 1 | 0.0% |
| item codes (empty list) | 0 | 0.0% |
| SIC industry code | 4,881 | 3.6% |
| 8-K body text | 0 | 0.0% |
| press release (EX-99) | 59,512 | 43.7% |
| stock ticker for the CIK | 29,827 | 21.9% |

A missing press release is normal for many item types. A missing ticker means a private issuer, a fund, a debt-only filer or a delisted company: they file 8-Ks but have no stock to price.

## Coverage funnel

| Step | Count |
|---|---:|
| 8-Ks (not amendments) | 133,234 |
| with acceptance time | 133,234 |
| with a stock ticker | 104,101 |
| events at the 1,000 most-traded stocks* | 23,439 |
| liquid events used | 20,500 |

*Same-day 8-Ks by one company are merged into one event at this step, so filings and events are not one to one.

## Distributions

- 8-Ks per archive day: median 241, 5th–95th percentile 161–492, max 750 (2024-11-07); the busiest days are in earnings season: 2024-11-07 (750), 2025-08-07 (727), 2025-05-08 (714)
- Acceptance time (ET): after-hours 59%, pre-market 28%, market 12%, overnight 2%; busiest 15 minutes start at 16:00 ET, right after the close
- 0 filings accepted on a weekend (0.00%)
- Items per 8-K: median 2, max 14; most common: 9.01 76%, 2.02 26%, 8.01 25%, 7.01 25%, 5.02 17%, 1.01 16%
- Filing size: median 283 KB, mean 1.6 MB, max 269 MB; the largest 5% of filings hold 58% of all bytes; images are 69% of the bytes
- |1-day abnormal return| over 20,500 liquid events: median 1.7%, mean 3.7%, 99th percentile 26%, max 122%: a heavy right tail, so the study reports medians

## Outliers

Largest filings:

| Company | Size | Documents | Items |
|---|---:|---:|---|
| ALBEMARLE CORP | 269 MB | 502 | 8.01, 9.01 |
| Oncotelic Therapeutics, Inc. | 247 MB | 132 | 1.01, 2.03, 3.02, 9.01 |
| Cornerstone Building Brands, Inc. | 244 MB | 194 | 1.01, 2.03, 9.01 |
| SINGING MACHINE CO INC | 238 MB | 39 | 7.01, 9.01 |
| Nuveen Churchill Private Capital Income Fund | 237 MB | 396 | 1.01, 2.03, 9.01 |

Largest 1-day abnormal moves (liquid events):

| Year | Company | Symbol | Day | Items | 1-day AR |
|---|---|---|---|---|---:|
| 2024 | Viking Therapeutics, Inc. | VKTX | 2024-02-27 | 7.01, 9.01 | +122% |
| 2024 | INSMED Inc | INSM | 2024-05-28 | 7.01, 8.01, 9.01 | +119% |
| 2025 | CORCEPT THERAPEUTICS INC | CORT | 2025-03-31 | 8.01, 9.01 | +109% |
| 2025 | WOLFSPEED, INC. | WOLF | 2025-07-01 | 1.03, 2.04, 7.01, 9.01 | +102% |
| 2025 | WOLFSPEED, INC. | WOLF | 2025-07-07 | 5.02, 7.01, 9.01 | +101% |
| 2024 | NOVAVAX INC | NVAX | 2024-05-10 | 2.02, 9.01 | +99% |
| 2025 | Opendoor Technologies Inc. | OPEN | 2025-09-11 | 3.02, 5.02, 7.01, 8.01, 9.01 | +77% |
| 2025 | SharpLink Gaming, Inc. | SBET | 2025-06-13 | 7.01, 8.01 | -71% |

These are real events (Corcept's trial result, Wolfspeed's bankruptcy), not data errors, so they are kept; medians keep them from dominating.

## What surprised us, and what it changed

| Finding | Design change |
|---|---|
| The bulk archives end lines with a bare carriage return; the first Spark test found zero 8-Ks | Normalise line endings in the shared parser |
| The bulk archives carry the filing date but no acceptance time | Add acceptance times from the SEC submissions API (checked 114/114 against headers, as UTC) |
| 59% of 8-Ks land after the close, 28% before the open | Reaction starts at the next open; measure 30 minutes after it |
| Companies often file several 8-Ks the same day | One event per company per reaction day |
| 22% of 8-Ks come from companies with no stock ticker, and most tickers trade thinly | Minute bars only for the 1,000 most-traded stocks; liquidity filter |
| Abnormal returns are heavy-tailed | Medians and 'x normal day' ratios, not means |
| Missing archive days | Exactly the SEC holidays; the SEC answers 403, not 404 |
| The SEC index lists co-registrants once per filer | Reconcile by distinct accession |
