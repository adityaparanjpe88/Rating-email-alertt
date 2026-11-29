# How to run

## Setup
```bash
gcloud auth application-default login     # your own Google login — BigQuery read access
```
In production (Composer/Airflow), both scripts run under the Composer environment's own service
account — you don't need to run anything by hand for the live email to go out.

## The live pipeline (what actually runs every Monday)
Schedule: `dag/rating_alerts_dag.py` — DAG id `rating_monitoring_alerts`, cron `30 10 * * 1`
(10:30 IST every Monday, IST-aware so it doesn't drift with Composer's UTC clock). Runs after the
8:00 IST Monday scrape DAG (a different pipeline, not in this folder) so it compares this Monday's
scrape against last Monday's.

Two steps, in order:
1. `rating_alerts_staging.py` → rebuilds the staging table from the raw Amazon/Flipkart scrape.
2. `raitng_alerts_email.py` → reads that table, applies the flagging rule, emails BI/CX.

## Running a preview yourself (reads BigQuery, does NOT send an email)
```bash
python -c "
import sys; sys.path.insert(0, 'Python')
from raitng_alerts_email import get_bq_client, load_latest_staging_rows, find_alerts
client = get_bq_client()
flagged = find_alerts(load_latest_staging_rows(client))
print(flagged[['platform','product_title','current_rating','rating_diff','low_star_pct_change','alert_reason']])
"
```
`send_email()` is a separate, explicit call inside `main()` — the above never reaches it, so this
is safe to run any time.

## Actually sending a test email
`main()` in `raitng_alerts_email.py` calls `send_email(...)` using `Variable.get("EMAIL_PASSWORD")`
— an Airflow Variable, so this only works inside the Composer environment (or with that variable
set some other way locally). Don't call `main()` from a laptop unless you've set that up and you
mean to actually send mail to the real recipient list.

## Rebuilding the staging table by hand
```bash
python Python/rating_alerts_staging.py
```
This queries the raw Amazon/Flipkart rating tables, computes weekly deltas, and overwrites
`Amazon_Market_Sizing.Rating_Monitoring_Staging` (see docs/03_DATA_AND_TABLES.md). Only do this if
you specifically need a fresh staging table outside the Monday schedule — it's a real write.

## Re-running the exploratory "per-product ratio" comparison (Option 3)
```bash
cd rating_alerts_handover/exploratory
python per_product_calc.py     # 5 sample products
python per_product_calc2.py    # remaining 7 testable products
```
Both scripts have the BigQuery staging + sales pulls hard-coded as dicts inside them (not live
queries) — they were snapshot results from 2026-11-24/25 (compared 02-11-2026 vs 09-11-2026). To
re-run against *current* data, replace the hard-coded `staging`/`sales_raw` dicts with fresh
BigQuery pulls using the same join pattern described in docs/03_DATA_AND_TABLES.md.

## Traps / things that will bite you
- **Don't guess BigQuery column names** on `Rating_Monitoring_Staging` — the bad-review count
  column is `current_low_star_ratings`, not `low_star_count` (an early guess that errored).
- `extraction_date` is a `DATETIME`, not a plain date string — format it
  (`FORMAT_DATETIME('%Y-%m-%d', extraction_date)`) before comparing to a string date.
- `Rating_Monitoring_Staging` is in BigQuery location `US`; `Master_SKU_mapping` and the sales
  table are in `asia-south1` — you cannot `JOIN` them in one query across regions. Query each
  separately and merge in pandas (see `load_category_map()` in `raitng_alerts_email.py`).
- The production file is named `raitng_alerts_email.py` — yes, "raitng" is a real typo in the
  filename, not a mistake in this doc. Don't rename it without updating the DAG import.
