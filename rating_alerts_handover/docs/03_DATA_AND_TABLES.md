# Data and BigQuery tables

All tables are in project `shopify-pubsub-project`. Row counts pulled live 2026-11-26.

## 1. `Amazon_Market_Sizing.Rating_Monitoring_Staging`
- **Location:** `US`
- **Rows:** 1,913 · **Distinct products:** 46 · **Date range:** 2024-11-18 → 2026-11-23
- **Written by:** `../Python/rating_alerts_staging.py` (overwrites it every Monday with the
  current week's snapshot computed from the raw Amazon/Flipkart rating pulls).
- **Read by:** `../Python/raitng_alerts_email.py` (`load_latest_staging_rows()`,
  `load_trend_history()`) — this is the alert's main input.
- **Real columns (confirmed via schema, not guessed):**
  `platform, product_title, product_url, extraction_date (DATETIME), current_rating,
  current_total_ratings, current_low_star_ratings, previous_extraction_date, previous_rating,
  previous_total_ratings, previous_low_star_ratings, rating_diff, total_ratings_pct_change,
  low_star_pct_change, ingestion_datetime`
- **Gotcha:** the bad-review count column is `current_low_star_ratings` — not `low_star_count`
  (an early guess while exploring Option 3 that errored with "Unrecognized name"). Also note the
  live email script (`load_latest_staging_rows()`) **recomputes** `rating_diff` /
  `*_pct_change` itself from a strict calendar-week pairing — it does not trust this table's own
  `previous_*` columns, because those are just `shift(1)` against whatever row came before, which
  isn't necessarily exactly 7 days earlier if a product has a scrape gap.

## 2. `Product_SKU_Mapping.Master_SKU_mapping`
- **Location:** `asia-south1`
- **Rows:** 13,243 · **Distinct SKUs:** 1,108
- **Read by:** `raitng_alerts_email.py` (`load_category_map()`, joined on `Channel = platform` +
  `Master_Title` to get category labels for the email) and the Option 3 exploration (joined the
  same way to bridge a product's Amazon/Flipkart title to its `Master_SKU`, to then find its sales).
- **Join bridge used throughout:** staging's `product_title` ↔ this table's `Master_Title`
  (filtered on `Channel AS platform`).

## 3. `SOB_Tertiary.Tertiary_Master_Sales_Component_day_level_projection`
- **Location:** `asia-south1`
- **Rows:** 1,494,181 · **Date range:** 2024-01-01 → 2026-11-25
- **Used only for the Option 3 exploration** (per-product units-sold history) — not read by the
  live email pipeline today.
- **Join bridge used:** `Master_SKU_mapping.Master_SKU` ↔ this table's `Component_SKU`, via
  `Component_SKU LIKE CONCAT(Master_SKU, '%')` (a SKU can have multiple component variants).
  Grouped by `DATE_TRUNC(Order_date, WEEK(MONDAY))` to get weekly units sold per product.
- **Known gap:** Pilgrim Kit's sales are recorded under its shared component SKUs (Day Cream,
  Toner, Face Wash) — those also get sold standalone and in other combos, so there is no clean
  "kit-only" sales number in this table. Excluded from all Option 3 calculations for that reason.

## Why two BigQuery locations matter
`Rating_Monitoring_Staging` is `US`; the other two are `asia-south1`. BigQuery can't `JOIN` across
locations in one query — every script here queries each location separately and merges the results
in pandas. See `load_category_map()` in `raitng_alerts_email.py` for the existing, live example of
this pattern; the Option 3 scripts in `exploratory/` follow the same approach.
