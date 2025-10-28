# dags/bronze_nsw_lga_suburb_raw.py
import os
import csv
import re
import tempfile
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python_operator import PythonOperator  
from airflow.providers.google.cloud.hooks.gcs import GCSHook
from airflow.providers.postgres.hooks.postgres import PostgresHook


#########################################################
#
#   Load Environment Variables
#
#########################################################
# These can be overridden via Composer environment variables if desired.
GCP_CONN_ID     = os.environ.get("GCP_CONN_ID", "google_cloud_default")
PG_CONN_ID      = os.environ.get("PG_CONN_ID", "postgres")   
BRONZE_SCHEMA   = os.environ.get("BRONZE_SCHEMA", "bronze")
COMPOSER_BUCKET = os.environ.get("COMPOSER_BUCKET", "australia-southeast1-bde-abf4030d-bucket")

TABLE_NAME = os.environ.get("TABLE_NAME", "nsw_lga_suburb_raw")
GCS_OBJECT = os.environ.get("GCS_OBJECT", "data/AT3/NSW_LGA/NSW_LGA_SUBURB.csv")


########################################################
#
#   DAG Settings
#
########################################################

dag_default_args = {
    'owner': 'your name',
    'start_date': datetime(2021, 2, 16, hour=6, minute=0),
    'email': [],
    'email_on_failure': True,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=60),
    'depends_on_past': False,
    'wait_for_downstream': False,
}

dag = DAG(
    dag_id='bronze_nsw_lga_suburb_raw',
    default_args=dag_default_args,
    schedule_interval=None,     
    catchup=False,
    max_active_runs=1,
    concurrency=5
)


#########################################################
#
#   Custom Logics for Operator
#
#########################################################

def _sanitize_header(raw_header):
    """
    Make CSV headers safe Postgres identifiers:
    - trim BOM/whitespace
    - empty -> col_<n>
    - spaces/illegal chars -> _
    - leading digit -> prefix c_
    - de-duplicate with _2/_3...
    """
    safe, seen = [], set()
    for i, h in enumerate(raw_header):
        name = (h or "").lstrip("\ufeff").strip() or f"col_{i+1}"
        name = re.sub(r"\s+", "_", name)
        name = re.sub(r"[^A-Za-z0-9_]", "_", name)
        if name[0].isdigit():
            name = f"c_{name}"
        name = re.sub(r"_+", "_", name).strip("_") or f"col_{i+1}"
        base, k = name, 1
        while name.lower() in seen:
            k += 1
            name = f"{base}_{k}"
        seen.add(name.lower())
        safe.append(name)
    return safe

def _sniff_csv(path):
    """Detect delimiter and quotechar; fallback to comma + double-quote."""
    try:
        with open(path, "r", encoding="utf-8") as f:
            sample = f.read(10240)
        dialect = csv.Sniffer().sniff(sample, delimiters=[",", ";", "\t", "|"])
        delim = getattr(dialect, "delimiter", ",") or ","
        quote = getattr(dialect, "quotechar", '"') or '"'
    except Exception:
        delim, quote = ",", '"'
    return delim, quote

def _sql_char_literal(ch: str) -> str:
    """Escape a single character for SQL literal context."""
    return "''" if ch == "'" else ch


def load_nsw_lga_suburb_func(**kwargs):
    """
    GCS -> local temp (sniff CSV) -> sanitize header ->
    CREATE target (TEXT + metadata) ->
    CREATE TEMP staging (no ON COMMIT DROP) ->
    COPY -> idempotent DELETE by source_file -> INSERT with source_file -> DROP TEMP.
    """
    gcs = GCSHook(gcp_conn_id=GCP_CONN_ID)
    pg  = PostgresHook(postgres_conn_id=PG_CONN_ID)
    source_uri = f"gs://{COMPOSER_BUCKET}/{GCS_OBJECT}"

    # 1) Download to temp
    with tempfile.NamedTemporaryFile(mode="wb", delete=False) as tmp:
        gcs.download(bucket_name=COMPOSER_BUCKET, object_name=GCS_OBJECT, filename=tmp.name)
        local_path = tmp.name

    # 2) Sniff CSV + read header
    delimiter, quotechar = _sniff_csv(local_path)
    with open(local_path, "r", newline="", encoding="utf-8") as f:
        reader = csv.reader(f, delimiter=delimiter, quotechar=quotechar)
        raw_header = next(reader)
    cols = _sanitize_header(raw_header)

    # 3) Build DDL & DML
    cols_text = ", ".join([f'"{c}" TEXT' for c in cols])
    create_target = f'''
    CREATE TABLE IF NOT EXISTS "{BRONZE_SCHEMA}"."{TABLE_NAME}" (
      {cols_text},
      "source_file" TEXT,
      "load_ts" TIMESTAMPTZ DEFAULT NOW()
    );'''
    temp_table = f"tmp_{TABLE_NAME}"
    create_temp = f'CREATE TEMP TABLE {temp_table} ({cols_text});'

    delim_sql = _sql_char_literal(delimiter)
    quote_sql = _sql_char_literal(quotechar)
    copy_sql = (
        f'COPY {temp_table} ('
        + ", ".join([f'"{c}"' for c in cols])
        + f") FROM STDIN WITH (FORMAT CSV, HEADER TRUE, DELIMITER '{delim_sql}', QUOTE '{quote_sql}');"
    )
    delete_old = f'DELETE FROM "{BRONZE_SCHEMA}"."{TABLE_NAME}" WHERE source_file = %s;'
    insert_sql = (
        f'INSERT INTO "{BRONZE_SCHEMA}"."{TABLE_NAME}" ('
        + ", ".join([f'"{c}"' for c in cols])
        + ', "source_file") SELECT '
        + ", ".join([f'"{c}"' for c in cols])
        + ", %s FROM "
        + temp_table
        + ";"
    )
    drop_temp = f'DROP TABLE IF EXISTS {temp_table};'

    # 4) Execute (autocommit=True; TEMP persists for the session)
    conn = pg.get_conn()
    conn.autocommit = True
    with conn.cursor() as cur:
        cur.execute(create_target)
        cur.execute(create_temp)
        with open(local_path, "r", encoding="utf-8") as fin:
            cur.copy_expert(copy_sql, fin)
        cur.execute(delete_old, (source_uri,))
        cur.execute(insert_sql, (source_uri,))
        cur.execute(drop_temp)

        # optional diagnostics
        cur.execute(f'SELECT COUNT(*) FROM "{BRONZE_SCHEMA}"."{TABLE_NAME}";')
        print("Rows now in target:", cur.fetchone()[0])

    try:
        os.remove(local_path)
    except Exception:
        pass


#########################################################
#
#   DAG Operator Setup
#
#########################################################

load_nsw_lga_suburb_task = PythonOperator(
    task_id='bronze_nsw_lga_suburb_raw',
    python_callable=load_nsw_lga_suburb_func,
    op_kwargs={'execution_date': '{{ execution_date }}'},
    provide_context=True,
    dag=dag
)



