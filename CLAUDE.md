# CLAUDE.md — Rating Monitoring Alert

You are working on the **Rating Monitoring Alert**: a weekly email that watches Amazon + Flipkart
product ratings and tells BI/CX which products need attention. Read this first.

## What this project is
- Every Monday it compares **this week's** rating/review snapshot to **last week's**, for every
  product on Amazon and Flipkart, and emails a table of the products worth looking at.
- It runs on a schedule (Airflow/Composer). See `rating_alerts_handover/docs/02_HOW_TO_RUN.md` for
  exactly how a code change reaches that schedule — this is flagged there as a real open question,
  not something fully confirmed yet.

## Where things live
| What | File |
|---|---|
| Builds the weekly staging table | `Python/rating_alerts_staging.py` |
| Builds + sends the actual email (the live rule) | `Python/raitng_alerts_email.py` |
| Schedule (Airflow DAG) | `dag/rating_alerts_dag.py` |
| Full story of what's live, what's exploratory | [rating_alerts_handover/HANDOVER.md](rating_alerts_handover/HANDOVER.md) |
| Exact commands | [rating_alerts_handover/docs/02_HOW_TO_RUN.md](rating_alerts_handover/docs/02_HOW_TO_RUN.md) |
| Every BigQuery table | [rating_alerts_handover/docs/03_DATA_AND_TABLES.md](rating_alerts_handover/docs/03_DATA_AND_TABLES.md) |
| Every file — live vs exploratory | [rating_alerts_handover/docs/04_FILES.md](rating_alerts_handover/docs/04_FILES.md) |
| Why things are the way they are | [rating_alerts_handover/docs/05_DECISIONS_AND_LEARNINGS.md](rating_alerts_handover/docs/05_DECISIONS_AND_LEARNINGS.md) |
| Known problems + what's open | [rating_alerts_handover/docs/06_OPEN_ITEMS.md](rating_alerts_handover/docs/06_OPEN_ITEMS.md) |
| Saved test scripts + email previews for the redesign ideas | `rating_alerts_handover/exploratory/` |

## Rules (keep these)
1. **Never change the live email logic** (`Python/raitng_alerts_email.py`) **without the team
   deciding first.** Three options exist (today's rule, a calibrated-bar rule, and an exploratory
   per-product rule) — see HANDOVER.md. Nothing except today's rule is live.
2. **Never commit data, credentials, or BigQuery service-account keys.**
3. **Explain things in simple words, with real numbers**, when writing to BI/CX about this.
4. **Read before you touch**: `rating_alerts_staging.py` writes the table `raitng_alerts_email.py`
   reads — a change to one can silently break the other's column assumptions.
5. **BigQuery note:** `Rating_Monitoring_Staging` lives in location `US`; `Master_SKU_mapping` and
   the sales table used for the per-product ratio idea live in `asia-south1`. They can't be joined
   in one BigQuery query across regions — pull each separately and join in pandas.

## Current state
- **Live today:** the flat-rule version ("Option 1"). Nothing else is deployed.
- **Explored, not decided:** a calibrated "severity bar" rule (Option 2) and a per-product
  "personal ratio" rule (Option 3) — both only exist as previews/artifacts in
  `rating_alerts_handover/exploratory/`, waiting on a team decision.

## This repo vs. the laptop it came from
This repo is a focused copy of just the rating-alert code + docs, pulled out of a larger
`Alerts` folder that also holds several unrelated alert pipelines (not included here — out of
scope for this project).
