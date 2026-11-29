# CLAUDE.md — Rating Monitoring Alert

You are working on the **Rating Monitoring Alert**: a weekly email that watches Amazon + Flipkart
product ratings and tells BI/CX which products need attention. Read this first.

## What this project is
- Every Monday it compares **this week's** rating/review snapshot to **last week's**, for every
  product on Amazon and Flipkart, and emails a table of the products worth looking at.
- It runs on a schedule (Airflow/Composer), not by hand. See "Where things live" below.
- This folder (`rating_alerts_handover/`) is **documentation only** — it does not change how the
  live pipeline runs. It was written on 2026-11-26 to capture context from exploring a possible
  redesign of the alert logic (Option 2 / Option 3 below), before presenting it to the team.

## Where things live
| What | File |
|---|---|
| Builds the weekly staging table (pulls ratings, computes week-over-week deltas) | `../Python/rating_alerts_staging.py` |
| Builds + sends the actual email (the live rule) | `../Python/raitng_alerts_email.py` |
| Schedule (Airflow DAG: staging → email, Mon 10:30 IST) | `../dag/rating_alerts_dag.py` |
| Full story of what this project is, what's live, what's exploratory | [HANDOVER.md](HANDOVER.md) |
| Exact commands / how the schedule works | [docs/02_HOW_TO_RUN.md](docs/02_HOW_TO_RUN.md) |
| Every BigQuery table this project touches | [docs/03_DATA_AND_TABLES.md](docs/03_DATA_AND_TABLES.md) |
| Every file — live vs exploratory — and which are superseded | [docs/04_FILES.md](docs/04_FILES.md) |
| Why things are the way they are; what was tried and dropped | [docs/05_DECISIONS_AND_LEARNINGS.md](docs/05_DECISIONS_AND_LEARNINGS.md) |
| Known problems + what's still undecided | [docs/06_OPEN_ITEMS.md](docs/06_OPEN_ITEMS.md) |
| Copies of the exploratory "per-product ratio" calculation scripts | `exploratory/per_product_calc.py`, `exploratory/per_product_calc2.py` |

**Note on the folder this sits in:** `Alerts/Python/` and `Alerts/dag/` hold *several unrelated*
alert pipelines (Freshness_Alert, b2c_marketplace_pendency, handover_pending, pendency_snapshots,
pilgrim_overshooting_alert, regionalisation_metric, rto_delivered_email, source_freshness). This
handover covers **only** the rating-monitoring alert — don't assume anything here applies to those.

## Rules (keep these)
1. **Never change the live email logic** (`../Python/raitng_alerts_email.py`) **without the team
   deciding first.** Three options exist (today's rule, a calibrated-bar rule, and an exploratory
   per-product rule) — see HANDOVER.md. Nothing except today's rule is live. Don't flip it on your
   own judgment.
2. **Never commit data, credentials, or BigQuery service-account keys.** Access is via Composer's
   service account in production, and `gcloud auth application-default login` for ad-hoc/local runs.
3. **Explain things in simple words, with real numbers**, when writing to BI/CX about this —
   they care about "which product, why flagged," not the statistics behind it.
4. **Read before you touch**: `rating_alerts_staging.py` writes the table `raitng_alerts_email.py`
   reads — a change to one can silently break the other's column assumptions.
5. **BigQuery note:** `Rating_Monitoring_Staging` lives in location `US`; `Master_SKU_mapping` (and
   the sales table used for the per-product ratio idea) live in `asia-south1`. They can't be joined
   in one BigQuery query across regions — pull each separately and join in pandas (see
   `load_category_map()` in `raitng_alerts_email.py` for the existing pattern).

## Current state (2026-11-26)
- **Live today:** the flat-rule version (below, "Option 1"). Nothing else is deployed.
- **Explored, not decided:** a calibrated "severity bar" rule (Option 2) and a per-product
  "personal ratio" rule (Option 3, newest idea) — both only exist as previews/artifacts, to be
  shown to the team. See HANDOVER.md for what each one is and why.
