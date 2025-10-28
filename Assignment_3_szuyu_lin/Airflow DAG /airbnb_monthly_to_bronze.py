# airbnb_monthly_to_bronze.py
# Loads listings 05_2020..04_2021 from GCS -> Postgres bronze,
# pausing after each month 

import os
import csv
import tempfile
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.providers.google.cloud.hooks.gcs import GCSHook
from airflow.providers.postgres.hooks.postgres import PostgresHook

# --------- CONFIG (edit if needed) ----------
GCP_CONN_ID   = "google_cloud_default"   # Airflow GCP connection
PG_CONN_ID    = "postgres"               # Airflow Postgres connection
BRONZE_SCHEMA = "bronze"

# If your bucket is different, replace this value:
BUCKET        = os.environ.get(
    "COMPOSER_BUCKET", "australia-southeast1-bde-abf4030d-bucket"
)

# GCS folder and files (chronological order)
LISTINGS_PREFIX = "data/AT3/listings/"
MONTH_FILES = [
    "06_2020.csv", "07_2020.csv", "08_2020.csv",
    "09_2020.csv", "10_2020.csv", "11_2020.csv", "12_2020.csv",
    "01_2021.csv", "02_2021.csv", "03_2021.csv", "04_2021.csv",
]

# One table per month for clarity. (Change to a constant if you want one big table.)
def _tbl_name(month_file: str) -> str:
    return f"listings_{month_file.replace('.csv','')}_raw"

# --------- DAG settings ----------
default_args = {
    "owner": "airflow",
    "start_date": datetime(2024, 5, 1, 6, 0),
    "retries": 1,
    "retry_delay": timedelta(minutes=30),
    "depends_on_past": False,
}

dag = DAG(
    dag_id="airbnb_monthly_to_bronze",
    default_args=default_args,
    schedule_interval=None,     # manual trigger
    catchup=False,
    max_active_runs=1,
    description="Load Airbnb listings month by month to Postgres bronze, pausing for manual dbt.",
)

# --------- Loader: GCS -> Postgres (idempotent per file) ----------
def ensure_table_and_copy(schema: str, table: str, bucket: str, object_path: str, **_):
    """
    Download CSV from GCS -> create table (TEXT columns) if missing ->
    delete any old rows for this 'source_file' -> COPY load into Postgres.
    """
    gcs = GCSHook(gcp_conn_id=GCP_CONN_ID)
    pg  = PostgresHook(postgres_conn_id=PG_CONN_ID)

    # Download the file
    with tempfile.NamedTemporaryFile(mode="wb", delete=False) as tmp:
        gcs.download(bucket_name=bucket, object_name=object_path, filename=tmp.name)
        local_path = tmp.name

    # Read header to build a TEXT table
    with open(local_path, "r", newline="", encoding="utf-8") as f:
        header = next(csv.reader(f))

    # Create table DDL (all TEXT) + metadata columns
    col_defs = ",\n  ".join([f'"{c}" TEXT' for c in header])
    col_defs += ",\n  source_file TEXT,\n  load_ts TIMESTAMPTZ DEFAULT NOW()"
    create_sql = f'CREATE TABLE IF NOT EXISTS "{schema}"."{table}" (\n  {col_defs}\n);'

    # Idempotent delete based on file path
    source_uri = f"gs://{bucket}/{object_path}"
    delete_sql = f'DELETE FROM "{schema}"."{table}" WHERE source_file = %s;'

    # Add source_file column to a temp CSV so COPY can populate it
    tmp_with_src = local_path + "_src.csv"
    with open(local_path, "r", newline="", encoding="utf-8") as fin, \
         open(tmp_with_src, "w", newline="", encoding="utf-8") as fout:
        r, w = csv.reader(fin), csv.writer(fout)
        hdr = next(r)
        w.writerow(hdr + ["source_file"])
        for row in r:
            w.writerow(row + [source_uri])

    conn = pg.get_conn()
    conn.autocommit = True
    with conn.cursor() as cur:
        cur.execute(create_sql)
        cur.execute(delete_sql, (source_uri,))
        copy_sql = (
            f'COPY "{schema}"."{table}" ('
            + ", ".join([f'"{c}"' for c in header])
            + ', "source_file") FROM STDIN WITH (FORMAT CSV, HEADER TRUE, DELIMITER \',\', QUOTE \'"\');'
        )
        with open(tmp_with_src, "r", encoding="utf-8") as fin2:
            cur.copy_expert(copy_sql, fin2)

    # Cleanup temp files
    try:
        os.remove(local_path)
        os.remove(tmp_with_src)
    except Exception:
        pass

# --------- Build the month-by-month chain ----------
previous = None
for month_file in MONTH_FILES:
    table_name  = _tbl_name(month_file)
    object_path = f"{LISTINGS_PREFIX}{month_file}"

    load_task = PythonOperator(
        task_id=f"load__{table_name}",
        python_callable=ensure_table_and_copy,
        op_kwargs={
            "schema": BRONZE_SCHEMA,
            "table": table_name,
            "bucket": BUCKET,
            "object_path": object_path,
        },
        dag=dag,
    )

    # Pause task: after loading this month, u manually run dbt, then mark this "Success".
    gate = EmptyOperator(
        task_id=f"pause_for_dbt__{month_file.replace('.csv','')}",
        dag=dag,
    )

    if previous:
        previous >> load_task
    load_task >> gate
    previous = gate
