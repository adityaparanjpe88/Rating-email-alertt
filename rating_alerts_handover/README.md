# Rating Monitoring Alert

A weekly email that flags Amazon/Flipkart products whose ratings or bad-review counts moved
in a way worth looking at — sent every Monday after the week's ratings are scraped.

## 🚩 If you just opened this from GitHub — read this first
**This repo is a copy, for history and reference.** The email actually goes out from a live
Airflow/Composer schedule that is set up separately (ask whoever manages BI's Composer/Airflow
access where that is — not written down anywhere yet, that's a real gap, see
[docs/06_OPEN_ITEMS.md](docs/06_OPEN_ITEMS.md)).

**To actually work on this, do these in order:**
1. Find the real working folder — on the BI team's machine, it's `Alerts/` (this project sits
   inside it at `Alerts/rating_alerts_handover/`, alongside the real `Alerts/Python/` and
   `Alerts/dag/` that Composer uses).
2. Open that `Alerts/` folder in Claude Code — it auto-reads `Alerts/CLAUDE.md`, which points
   straight back into this same `rating_alerts_handover/` folder for everything below.
3. Make any code change **inside `Alerts/Python/raitng_alerts_email.py`** (the real file) —
   never inside this `rating_alerts_handover/` folder, which is notes + saved drafts only.
4. Also push that same change here, to this GitHub repo, so there's a record of it.
5. Separately — ask how the change gets from that folder into the live Composer schedule.
   Nobody has written that part down yet; find out and add it to
   [docs/02_HOW_TO_RUN.md](docs/02_HOW_TO_RUN.md) once you know.

## Start here
1. **[HANDOVER.md](HANDOVER.md)** — the whole story: what's live, what was explored, what's open.
2. **[docs/02_HOW_TO_RUN.md](docs/02_HOW_TO_RUN.md)** — exact commands, including how to run a
   one-off preview without sending a real email.
3. **[docs/03_DATA_AND_TABLES.md](docs/03_DATA_AND_TABLES.md)** — every BigQuery table involved.
4. **[docs/04_FILES.md](docs/04_FILES.md)** — every file, marked live vs exploratory.
5. **[docs/05_DECISIONS_AND_LEARNINGS.md](docs/05_DECISIONS_AND_LEARNINGS.md)** and
   **[docs/06_OPEN_ITEMS.md](docs/06_OPEN_ITEMS.md)**.

Using Claude Code? Open the `Alerts` folder and start it — it reads [CLAUDE.md](CLAUDE.md)
automatically.

## What it does, in one picture
```
Monday 8:00 IST          Monday 10:30 IST (Airflow DAG: rating_monitoring_alerts)
 scrape DAG         ┌──────────────────────────────────────────────────────┐
 (elsewhere)  ─────► │ rating_alerts_staging.py  →  raitng_alerts_email.py │ ──► email to BI/CX
 writes ratings      │ (rebuild staging table)      (flag + send)          │
                      └──────────────────────────────────────────────────────┘
```

## Quick start (read-only preview, no email sent)
This project runs on Airflow/Composer, not by hand — but you can still pull the same data it
uses and look at it yourself:
```bash
gcloud auth application-default login     # your own Google login, BigQuery access
python -c "
import sys; sys.path.insert(0, 'Python')
from raitng_alerts_email import get_bq_client, load_latest_staging_rows, find_alerts
df = find_alerts(load_latest_staging_rows(get_bq_client()))
print(df[['platform','product_title','current_rating','rating_diff','low_star_pct_change','alert_reason']])
"
```
This only reads from BigQuery — it does not send mail (`send_email()` is never called).

## Not decided yet
Two alternative versions of the flagging rule were explored (see HANDOVER.md) but are **not live**:
nothing in `rating_alerts_handover/exploratory/` or the artifact previews changes production
behavior on their own — someone has to decide and then edit `../Python/raitng_alerts_email.py`.
