# Every file — current vs. exploratory

## Live / production (do not change without a team decision)
| File | What it does |
|---|---|
| `../Python/rating_alerts_staging.py` | Rebuilds `Rating_Monitoring_Staging` every Monday from the raw Amazon/Flipkart rating pulls. Imports: none from this project (standalone). |
| `../Python/raitng_alerts_email.py` | Reads that table, applies the flagging rule (Option 1, flat %), builds the HTML email, sends it. Imports: none from this project (standalone). |
| `../dag/rating_alerts_dag.py` | Airflow DAG wiring the two scripts above into the Monday 10:30 IST schedule. **Checked the imports:** it manually inserts `../Python` onto `sys.path` before importing `rating_alerts_staging` and `raitng_alerts_email` — Composer only puts the DAGs-bucket root on `sys.path`, not subfolders, so this is required, not a leftover. |

Note the filename typo — it's really `raitng_alerts_email.py` (not "rating"). Confirmed by reading
the file directly; not a typo introduced by this doc. Don't "fix" it without updating the DAG's
import line too.

## This handover (documentation only — doesn't run anything)
`CLAUDE.md`, `README.md`, `HANDOVER.md`, `docs/*.md` — written 2026-11-26.

## Exploratory — copied here so they survive past the chat session that made them
None of these are imported by, or affect, the live pipeline. They're read-only reference material
for whoever evaluates Option 2 / Option 3 next.

| File | What it is | Status |
|---|---|---|
| `exploratory/raitng_alerts_email_option2.py` | Full copy of the live script with rule 3 changed to the calibrated severity-bar rule (Option 2). Diffed directly against production — only `find_alerts()` differs (selection rule + sort key); everything else is identical. | Reference only, not live |
| `exploratory/raitng_alerts_email_option1_sort2.py` | Full copy of the live script, selection rule **unchanged** (still flat %), only the count-only sort key changed to "rise ÷ severity bar" instead of raw %. Diffed directly against production — confirms production itself still sorts by raw %, this file doesn't. | Reference only, not live |
| `exploratory/per_product_calc.py` | The Option 3 per-product-ratio calculation, hard-coded with real BigQuery data for 5 sample products (2026-11-24 snapshot). | Reference only |
| `exploratory/per_product_calc2.py` | Same calculation, hard-coded with real BigQuery data for the remaining 7 testable products (2026-11-25 snapshot). | Reference only |
| `exploratory/rating_email_artifact.html` | Mail-style preview of the live email (Option 1) with an added experimental section showing the Option 3 ratio idea for 5 sample products. | Preview only |
| `exploratory/rating_email_artifact_option2.html` | Mail-style preview of what the email would look like under Option 2. | Preview only |
| `exploratory/rating_email_artifact_option3_ratio.html` | Mail-style preview of what the email would look like under Option 3 (per-product ratio), all 6 flagged products from the full 12-product run. | Preview only |
| `exploratory/per_product_ratio_artifact.html` | Standalone (non-mail) comparison page: method explanation + full old-rule-vs-new-rule table for all 12 testable products + caveats. | Preview only |

## Left out of this handover on purpose
Earlier, smaller scratch iterations (e.g. `build_preview*.py`, `raitng_alerts_email_option2_4b.py`
and `*_4b.py` variants using the alternate 4-bracket severity bar, `splice_option2_table.py`,
`find_high_severity_example*.py`) were working drafts superseded by the files listed above — their
useful conclusions are already folded into HANDOVER.md §3, so they weren't copied in to avoid
clutter. They still exist only in that chat session's temp scratchpad and will not persist.

## Other scripts in this `Alerts` repo (out of scope for this handover)
`Freshness_Alert.py`, `b2c_marketplace_pendency.py`, `handover_pending.py`,
`pendency_snapshots.py`, `pilgrim_overshooting_alert.py`, `regionalisation_metric.py`,
`rto_delivered_email.py`, `source_freshness.py`, and their matching DAGs — unrelated alert
pipelines that happen to live in the same folder. Not covered here.
