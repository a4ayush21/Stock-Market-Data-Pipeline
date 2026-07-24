"""
DAG: minio_to_snowflake_stock_data
-----------------------------------
Every 5 minutes, for BOTH data types (quotes and profiles):
  1. List unprocessed batch files under that type's prefix in MinIO
     (skip anything already under <prefix>processed/)
  2. Download each file, PUT it into that type's Snowflake internal stage,
     COPY INTO that type's bronze table
  3. If the load was clean, REMOVE the stage contents (cleanup)
  4. Move successfully loaded files to <prefix>processed/ so they're never re-picked up
 
Both branches run independently and in parallel (separate data, separate tables).
dbt transformation runs in its own separate DAG, not wired in here.


"""

import os
import tempfile
from datetime import datetime, timedelta

import boto3
import snowflake.connector
from airflow.sdk import dag, task
from botocore.client import Config
from dotenv import load_dotenv

load_dotenv()

# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------

# Airflow runs inside Docker on the same compose network as minio,
# so we use the internal service name + internal port here (NOT localhost).
MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY")
BUCKET_NAME = "stocks"  # same bucket for both data types, just different prefixes
PROCESSED_PREFIX = "processed/"

SNOWFLAKE_CONN = {
    "account": os.getenv("SNOWFLAKE_ACCOUNT"),
    "user": os.getenv("SNOWFLAKE_USER"),
    "password": os.getenv("SNOWFLAKE_PASSWORD"),
    "warehouse": os.getenv("SNOWFLAKE_WAREHOUSE"),
    "database": os.getenv("SNOWFLAKE_DATABASE"),
    "schema": os.getenv("SNOWFLAKE_SCHEMA"),
    "role": os.getenv("SNOWFLAKE_ROLE"),
}

STAGE_NAME = os.getenv("SNOWFLAKE_STAGE")
TARGET_TABLE = os.getenv("SNOWFLAKE_TABLE")

# One entry per data type produced by the consumer. Each gets its own
# MinIO prefix, its own processed/ marker (scoped under that prefix so
# the two types never interfere with each other), its own Snowflake
# stage, and its own bronze table.
DATASETS = {
    "quotes": {
        "source_prefix": "quotes/",
        "processed_prefix": "quotes/processed/",
        "stage_name": os.getenv("STOCK_QUOTES_STAGE"),
        "target_table": os.getenv("STOCK_QUOTES_TABLE"),
    },
    "profiles": {
        "source_prefix": "profiles/",
        "processed_prefix": "profiles/processed/",
        "stage_name": os.getenv("STOCK_PROFILE_STAGE"),
        "target_table": os.getenv("STOCK_PROFILE_TABLE"),
    },
}

default_args = {
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
}


def get_s3_client():
    return boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_ACCESS_KEY,
        aws_secret_access_key=MINIO_SECRET_KEY,
        config=Config(signature_version="s3v4"),
    )


# ---------------------------------------------------------------------------
# DAG
# ---------------------------------------------------------------------------

@dag(
    dag_id="minio_to_snowflake_stock_data",
    schedule="*/5 * * * *",   # every 5 minutes
    start_date=datetime(2026, 7, 1),
    catchup=False,
    default_args=default_args,
    tags=["stock-quotes", "symbol-profiles", "minio", "snowflake"],
)
def minio_to_snowflake_pipeline():
 
    @task(task_id="list_new_files")
    def list_new_files(source_prefix: str, processed_prefix: str) -> list[str]:
        """List unprocessed files under this dataset's prefix in MinIO."""
        s3 = get_s3_client()
        response = s3.list_objects_v2(Bucket=BUCKET_NAME, Prefix=source_prefix)
 
        if "Contents" not in response:
            print(f"No files found under prefix {source_prefix}.")
            return []
 
        new_files = [
            obj["Key"]
            for obj in response["Contents"]
            if not obj["Key"].startswith(processed_prefix)
        ]
        print(f"Found {len(new_files)} new file(s) under {source_prefix}: {new_files}")
        return new_files
 
    @task(task_id="load_files_to_snowflake")
    def load_files_to_snowflake(
        file_keys: list[str], stage_name: str, target_table: str
    ) -> list[str]:
        """Download each file from MinIO, PUT to Snowflake internal stage,
        COPY INTO the target table, then clean up the stage if the load was clean."""
        if not file_keys:
            print("No new files to process.")
            return []
 
        s3 = get_s3_client()
        conn = snowflake.connector.connect(**SNOWFLAKE_CONN)
        cs = conn.cursor()
 
        successfully_loaded: list[str] = []
 
        try:
            with tempfile.TemporaryDirectory() as tmp_dir:
                for key in file_keys:
                    local_path = os.path.join(tmp_dir, os.path.basename(key))
                    s3.download_file(BUCKET_NAME, key, local_path)
 
                    put_sql = (
                        f"PUT file://{local_path} @{stage_name} "
                        f"AUTO_COMPRESS=TRUE OVERWRITE=TRUE"
                    )
                    cs.execute(put_sql)
                    successfully_loaded.append(key)
 
                copy_sql = f"""
                    COPY INTO {target_table}
                    FROM @{stage_name}
                    FILE_FORMAT = (TYPE = 'JSON')
                    ON_ERROR = 'CONTINUE'
                """
                cs.execute(copy_sql)
                result = cs.fetchall()
                columns = [desc[0] for desc in cs.description]
                print(f"COPY INTO into {target_table} result: {result}")
 
                status_idx = columns.index("status") if "status" in columns else None
                all_clean = True
                if status_idx is not None:
                    statuses = [row[status_idx] for row in result]
                    all_clean = all(s == "LOADED" for s in statuses)
                    print(f"Load statuses: {statuses}")
                else:
                    all_clean = False
 
                if all_clean:
                    cs.execute(f"REMOVE @{stage_name}")
                    print(f"Stage @{stage_name} cleaned up after successful load.")
                else:
                    print(
                        f"Load into {target_table} was not fully clean — "
                        f"leaving @{stage_name} in place for manual review."
                    )
 
        finally:
            cs.close()
            conn.close()
 
        return successfully_loaded
 
    @task(task_id="mark_files_processed")
    def mark_files_processed(file_keys: list[str], processed_prefix: str, source_prefix: str):
        """Move successfully loaded files under <source_prefix>processed/ so they
        aren't re-picked up by list_new_files() on the next run."""
        if not file_keys:
            print("Nothing to mark as processed.")
            return
 
        s3 = get_s3_client()
 
        for key in file_keys:
            # key already starts with source_prefix, e.g. "quotes/year=.../batch_x.json"
            # -> becomes "quotes/processed/year=.../batch_x.json"
            suffix = key[len(source_prefix):]
            new_key = f"{processed_prefix}{suffix}"
            s3.copy_object(
                Bucket=BUCKET_NAME,
                CopySource={"Bucket": BUCKET_NAME, "Key": key},
                Key=new_key,
            )
            s3.delete_object(Bucket=BUCKET_NAME, Key=key)
            print(f"Moved {key} -> {new_key}")
 
    # ---- Build one parallel branch per dataset ----
    for dataset_name, cfg in DATASETS.items():
        files = list_new_files.override(task_id=f"list_new_files_{dataset_name}")(
            source_prefix=cfg["source_prefix"],
            processed_prefix=cfg["processed_prefix"],
        )
        loaded = load_files_to_snowflake.override(
            task_id=f"load_to_snowflake_{dataset_name}"
        )(
            file_keys=files,
            stage_name=cfg["stage_name"],
            target_table=cfg["target_table"],
        )
        mark_files_processed.override(
            task_id=f"mark_processed_{dataset_name}"
        )(
            file_keys=loaded,
            processed_prefix=cfg["processed_prefix"],
            source_prefix=cfg["source_prefix"],
        )
 
 
minio_to_snowflake_pipeline()