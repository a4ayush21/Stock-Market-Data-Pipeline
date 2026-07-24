"""
DAG: dbt_stocks_hourly
-----------------------
Runs the dbt project end-to-end, once an hour, as a strict linear chain
of stages. Airflow's default trigger_rule ('all_success') means if any
task fails, every downstream task is skipped automatically — no extra
config needed to get "one failure blocks everything after it" behavior.

Stage order:
  1. dbt deps            — make sure packages (dbt_utils) are installed
  2. source freshness     — is bronze data actually fresh right now?
  3. source tests          — validate raw bronze data itself
  4. run silver models     — fact_stocks, symbol_profiles
  5. test silver models    — all silver-layer tests
  6. snapshot dim_symbol   — SCD2 update
  7. test dim_symbol       — snapshot-specific tests + singular SCD2 check
  8. run gold models       — all four marts
  9. test gold models      — all gold-layer tests

Requires the dbt project mounted into the Airflow containers:
  volumes:
    - ./src/dbt_stocks:/opt/airflow/dbt_stocks
and dbt-snowflake installed in the Airflow image, plus Snowflake
credentials available via env_file (referenced through env_var() in
profiles.yml).
"""

from datetime import datetime, timedelta

from airflow.decorators import dag
from airflow.operators.bash import BashOperator

DBT_PROJECT_DIR = "/opt/airflow/dbt_stocks"
DBT_PROFILES_DIR = "/opt/airflow/dbt_stocks"
DBT_TARGET = "prod"

DBT_BASE_CMD = (
    f"cd {DBT_PROJECT_DIR} && dbt {{command}} "
    f"--profiles-dir {DBT_PROFILES_DIR} --target {DBT_TARGET}"
)

default_args = {
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}


@dag(
    dag_id="dbt_stocks_hourly",
    schedule="@hourly",
    start_date=datetime(2026, 7, 1),
    catchup=False,
    default_args=default_args,
    tags=["dbt", "stocks", "hourly"],
)
def dbt_stocks_hourly():

    dbt_deps = BashOperator(
        task_id="dbt_deps",
        bash_command=DBT_BASE_CMD.format(command="deps"),
    )

    source_freshness = BashOperator(
        task_id="source_freshness",
        bash_command=DBT_BASE_CMD.format(command="source freshness"),
    )

    test_sources = BashOperator(
        task_id="test_sources",
        bash_command=DBT_BASE_CMD.format(command="test --select source:*"),
    )

    run_silver = BashOperator(
        task_id="run_silver",
        bash_command=DBT_BASE_CMD.format(
            command="run --select path:models/silver"
        ),
    )

    test_silver = BashOperator(
        task_id="test_silver",
        bash_command=DBT_BASE_CMD.format(
            command="test --select path:models/silver"
        ),
    )

    snapshot_dim_symbol = BashOperator(
        task_id="snapshot_dim_symbol",
        bash_command=DBT_BASE_CMD.format(command="snapshot --select dim_symbol"),
    )

    test_dim_symbol = BashOperator(
        task_id="test_dim_symbol",
        bash_command=DBT_BASE_CMD.format(command="test --select dim_symbol"),
    )

    run_gold = BashOperator(
        task_id="run_gold",
        bash_command=DBT_BASE_CMD.format(command="run --select path:models/gold"),
    )

    test_gold = BashOperator(
        task_id="test_gold",
        bash_command=DBT_BASE_CMD.format(command="test --select path:models/gold"),
    )

    (
        dbt_deps
        >> source_freshness
        >> test_sources
        >> run_silver
        >> test_silver
        >> snapshot_dim_symbol
        >> test_dim_symbol
        >> run_gold
        >> test_gold
    )


dbt_stocks_hourly()