import os
import sys
from datetime import timedelta

import pendulum
from airflow import DAG
from airflow.operators.python import PythonOperator

# This DAG file lives in .../Alerts/dag/, while the two scripts it calls
# live in the sibling .../Alerts/Python/ folder. Composer only puts the
# dags/ bucket root on sys.path, not arbitrary subfolders, so a plain
# `import rating_alerts_staging` fails with ModuleNotFoundError unless
# that sibling folder is added to sys.path first.
_PYTHON_DIR = os.path.normpath(
    os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "Python")
)
if _PYTHON_DIR not in sys.path:
    sys.path.insert(0, _PYTHON_DIR)

import rating_alerts_staging
import raitng_alerts_email

default_args = {
    "owner": "bi-team",
    "retries": 2,
    "retry_delay": timedelta(minutes=15),
}

with DAG(
    dag_id="rating_monitoring_alerts",
    description="Rebuild the rating monitoring staging table, then email BI about flagged products.",
    default_args=default_args,
    # 10:30 IST every Monday — runs after the 8:00 IST Monday scrape DAG, so
    # each run compares this Monday's scrape vs last Monday's. The tz-aware
    # start_date below keeps the cron in IST rather than Composer's UTC.
    schedule_interval="30 10 * * 1",
    # Aligned to a Monday 10:30 IST tick so the first scheduled run is
    # Mon 2 Nov 2026 (interval 26 Oct -> 2 Nov). An earlier start_date would
    # make Airflow fire the most recent missed interval immediately on
    # deploy and re-send the 26 Oct email that already went out manually.
    start_date=pendulum.datetime(2026, 10, 26, 10, 30, tz="Asia/Kolkata"),
    catchup=False,
    max_active_runs=1,
    tags=["ratings", "amazon", "flipkart", "bigquery"],
) as dag:

    build_staging_table = PythonOperator(
        task_id="build_staging_table",
        python_callable=rating_alerts_staging.main,
    )

    send_rating_alert_email = PythonOperator(
        task_id="send_rating_alert_email",
        python_callable=raitng_alerts_email.main,
    )

    build_staging_table >> send_rating_alert_email
