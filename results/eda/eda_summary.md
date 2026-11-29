# 8-K EDA: Sep 30 to Nov 03, 2025

## Shape

- 5,369 filings (unique accession numbers: 5,369)
- 91,491 documents inside them, 9 GB of raw text
- 3,233 distinct companies; 107 filings list more than one filer
- forms: 8-K 5,369

## Missing values

| Field | Missing | Share |
|---|---:|---:|
| acceptance time | 0 | 0.0% |
| item codes | 0 | 0.0% |
| item title not mapped to a code | 0 | 0.0% |
| SIC industry code | 204 | 3.8% |
| 8-K body text | 0 | 0.0% |
| press release (EX-99) | 2,092 | 39.0% |

A missing press release is expected for many item types; it is not an error.

## Item codes

- items per filing: median 2, max 11
- most common: 9.01 79%, 8.01 29%, 2.02 28%, 7.01 27%, 1.01 18%, 5.02 15%
- event types we start with (1.01, 2.01, 2.02, 2.05, 4.02, 5.02): 60% of filings have at least one
- 0.3% list only item 9.01 (exhibits), so the event itself is not labeled

## Acceptance time

- by session: after-hours 56%, pre-market 31%, market 12%, overnight 2%
- busiest 10-minute slot starts at 16:20 ET
- 1.7% have :00 seconds (no sign of rounded times)

## Filings per day

- mean 224, min 1 (2025-11-03), max 491 (2025-10-30)

## Size

- mean 2 MB, median 319 KB, max 164 MB
- the largest 5% of filings hold 52% of all bytes
- bytes by kind: Images 68%, Press releases (EX-99) 13%, XBRL data 10%, Other exhibits 7%, 8-K text 2%, Other 0%, PDF 0%
- 8-K body text: median 2,419 characters; press release: median 14,982 characters when present

## Outliers: 10 largest filings

| Company | Size | Documents | Images | Items |
|---|---:|---:|---:|---|
| Driven Brands Holdings Inc. | 164 MB | 507 | 491 | 1.01, 2.03, 7.01, 9.01 |
| CLEAN HARBORS INC | 125 MB | 382 | 369 | 1.01, 2.03, 9.01 |
| Adient plc | 95 MB | 86 | 73 | 1.01, 2.03, 9.01 |
| Celsius Holdings, Inc. | 90 MB | 258 | 245 | 1.01, 2.03, 9.01 |
| Avantor, Inc. | 83 MB | 247 | 234 | 1.01, 1.02, 2.03, 8.01, 9.01 |
| AIM ImmunoTech Inc. | 71 MB | 203 | 191 | 1.01, 9.01 |
| VIRTUS INVESTMENT PARTNERS, INC. | 71 MB | 61 | 49 | 1.01, 1.02, 2.03, 9.01 |
| Hennessy Capital Investment Corp. VII | 67 MB | 57 | 40 | 1.01, 7.01, 9.01 |
| FLAGSTAR BANK, NATIONAL ASSOCIATION | 60 MB | 231 | 199 | 1.01, 2.01, 2.03, 3.01, 3.02, 3.03, 5.01, 5.02, 8.01, 9.01 |
| NexPoint Residential Trust, Inc. | 59 MB | 24 | 14 | 2.02, 9.01 |

## What surprised us (check and edit)

- Images, not text, drive size: they are 68% of all bytes.
- 88% of 8-Ks arrive outside market hours, so for many the price reaction starts at the next open.
- 0.3% of filings label only item 9.01, hiding the event in the exhibit; a classifier has to read the text for these.
- 97% of earnings 8-Ks (2.02) carry an EX-99 press release.
