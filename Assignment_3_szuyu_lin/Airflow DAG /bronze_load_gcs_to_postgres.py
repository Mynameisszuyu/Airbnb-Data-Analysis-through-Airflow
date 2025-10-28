# === Bronze loader DAG (fits the dag_template.py layout) ===
import os
import csv
import tempfile
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator   # Airflow 2 import
from airflow.providers.google.cloud.hooks.gcs import GCSHook
from airflow.providers.postgres.hooks.postgres import PostgresHook


#########################################################
#   Load Environment Variables / Constants
#########################################################
GCP_CONN_ID     = "google_cloud_default"
PG_CONN_ID      = "postgres"   
BRONZE_SCHEMA   = "bronze"
COMPOSER_BUCKET = os.environ.get(
    "COMPOSER_BUCKET",
    "australia-southeast1-bde-abf4030d-bucket"
)
# GCS files to load (path within bucket)
FILES = [
    ("listings_05_2020_raw", "data/AT3/listings/05_2020.csv"),
    ("census_g01_raw",       "data/AT3/Census LGA/2016Census_G01_NSW_LGA.csv"),
    ("census_g02_raw",       "data/AT3/Census LGA/2016Census_G02_NSW_LGA.csv"),
    ("nsw_lga_code_raw",     "data/AT3/NSW_LGA/NSW_LGA_CODE.csv")
]


########################################################
#   DAG Settings (mirrors your template’s fields)
########################################################
dag_default_args = {
    "owner": "airflow",
    "start_date": datetime(2024, 5, 1, 6, 0),
    "email": [],
    "email_on_failure": True,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=30),
    "depends_on_past": False,
    "wait_for_downstream": False,
}

dag = DAG(
    dag_id="bronze_load_gcs_to_postgres",
    default_args=dag_default_args,
    schedule_interval=None,   # manual trigger only (as required)
    catchup=False,
    max_active_runs=1,
    concurrency=5,
    description="Load raw CSVs from GCS into Postgres bronze schema (AT3)"
)


#########################################################
#   Custom Logic for Operator
#########################################################
def ensure_table_and_copy(schema: str, table: str, bucket: str, object_path: str, **kwargs):
    """
    Download CSV from GCS -> read header -> create bronze table (all TEXT) if missing ->
    delete old batch (same source_file) -> COPY load.
    """
    gcs_hook = GCSHook(gcp_conn_id=GCP_CONN_ID)
    pg_hook  = PostgresHook(postgres_conn_id=PG_CONN_ID)

    # --- download to temp file ---
    with tempfile.NamedTemporaryFile(mode="wb", delete=False) as tmp:
        gcs_hook.download(bucket_name=bucket, object_name=object_path, filename=tmp.name)
        local_path = tmp.name

    # --- read header ---
    with open(local_path, "r", newline="", encoding="utf-8") as f:
        reader = csv.reader(f)
        header = next(reader)

    # --- create table (all TEXT) + metadata cols ---
    col_defs = ",\n  ".join([f'"{c}" TEXT' for c in header])
    col_defs += ",\n  source_file TEXT,\n  load_ts TIMESTAMPTZ DEFAULT NOW()"
    create_sql = f'CREATE TABLE IF NOT EXISTS "{schema}"."{table}" (\n  {col_defs}\n);'

    # --- idempotency: remove old batch for same source_file ---
    source_uri = f"gs://{bucket}/{object_path}"
    delete_sql = f'DELETE FROM "{schema}"."{table}" WHERE source_file = %s;'

    # --- add source_file column into temp csv and COPY ---
    tmp_with_src = local_path + "_src.csv"
    with open(local_path, "r", newline="", encoding="utf-8") as fin, \
         open(tmp_with_src, "w", newline="", encoding="utf-8") as fout:
        r, w = csv.reader(fin), csv.writer(fout)
        hdr = next(r)
        w.writerow(hdr + ["source_file"])
        for row in r:
            w.writerow(row + [source_uri])

    pg = pg_hook.get_conn()
    pg.autocommit = True
    with pg.cursor() as cur:
        cur.execute(create_sql)
        cur.execute(delete_sql, (source_uri,))
        copy_sql = (
            f'COPY "{schema}"."{table}" ('
            + ", ".join([f'"{c}"' for c in header])
            + ', "source_file") FROM STDIN WITH (FORMAT CSV, HEADER TRUE, DELIMITER \',\', QUOTE \'"\');'
        )
        with open(tmp_with_src, "r", encoding="utf-8") as fin2:
            cur.copy_expert(copy_sql, fin2)

    # --- cleanup temp files ---
    try:
        os.remove(local_path)
        os.remove(tmp_with_src)
    except Exception:
        pass


#########################################################
#   DAG Operator Setup (template-style)
#########################################################
# Create one PythonOperator per file; chain them to run in order
previous = None
for tbl, obj in FILES:
    task = PythonOperator(
        task_id=f"load__{tbl}",
        python_callable=ensure_table_and_copy,
        op_kwargs={
            "schema": BRONZE_SCHEMA,
            "table": tbl,
            "bucket": COMPOSER_BUCKET,
            "object_path": obj,
        },
        dag=dag,
    )
    if previous:
        previous >> task
    previous = task
