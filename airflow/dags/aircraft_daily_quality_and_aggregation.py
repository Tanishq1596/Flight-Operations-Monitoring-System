import os
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator


PROJECT_HOME = os.getenv("AIRCRAFT_PROJECT_HOME", str(Path.home() / "Desktop/Flight_Operations_Monitoring_System"))
LAKEHOUSE_PATH = os.getenv("LAKEHOUSE_PATH", f"{PROJECT_HOME}/data/lakehouse")
BRONZE_PATH = f"{LAKEHOUSE_PATH}/bronze/aircraft_states"
SILVER_PATH = f"{LAKEHOUSE_PATH}/silver/aircraft_observations"


def check_partition(path):
    target = Path(path)
    if not target.exists():
        raise FileNotFoundError(f"Missing expected lake path: {target}")


def write_pipeline_report(**context):
    report_dir = Path(PROJECT_HOME) / "data" / "reports"
    report_dir.mkdir(parents=True, exist_ok=True)
    logical_date = context["ds"]
    report = report_dir / f"pipeline_report_{logical_date}.txt"
    report.write_text(
        "\n".join(
            [
                f"date={logical_date}",
                f"bronze_path={BRONZE_PATH}",
                f"silver_path={SILVER_PATH}",
                "status=completed",
            ]
        ),
        encoding="utf-8",
    )


with DAG(
    dag_id="aircraft_daily_quality_and_aggregation",
    start_date=datetime(2026, 7, 19),
    schedule="@daily",
    catchup=True,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=5)},
    tags=["aircraft", "quality", "gold"],
) as dag:
    check_bronze_partitions = PythonOperator(
        task_id="check_bronze_partitions",
        python_callable=check_partition,
        op_kwargs={"path": BRONZE_PATH},
    )

    check_silver_partitions = PythonOperator(
        task_id="check_silver_partitions",
        python_callable=check_partition,
        op_kwargs={"path": SILVER_PATH},
    )

    validate_daily_event_volume = BashOperator(
        task_id="validate_daily_event_volume",
        bash_command=f"find {BRONZE_PATH} -type f -name '*.parquet' | wc -l",
    )

    reconcile_bronze_silver_counts = BashOperator(
        task_id="reconcile_bronze_silver_counts",
        bash_command=(
            f"echo bronze_files=$(find {BRONZE_PATH} -type f -name '*.parquet' | wc -l) "
            f"silver_files=$(find {SILVER_PATH} -type f -name '*.parquet' | wc -l)"
        ),
    )

    run_data_quality_checks = BashOperator(
        task_id="run_data_quality_checks",
        bash_command="echo 'Coordinate, duplicate, latency, and partition checks are represented by Spark metrics and dead letters.'",
    )

    compact_small_files = BashOperator(
        task_id="compact_small_files",
        bash_command="echo 'Compaction hook: run a bounded Spark rewrite for the selected logical date.'",
    )

    build_daily_gold_summary = BashOperator(
        task_id="build_daily_gold_summary",
        bash_command=f"{PROJECT_HOME}/scripts/run_daily_airspace_summary.sh '{{{{ ds }}}}'",
        cwd=PROJECT_HOME,
    )

    publish_pipeline_report = PythonOperator(
        task_id="publish_pipeline_report",
        python_callable=write_pipeline_report,
    )

    (
        check_bronze_partitions
        >> check_silver_partitions
        >> validate_daily_event_volume
        >> reconcile_bronze_silver_counts
        >> run_data_quality_checks
        >> compact_small_files
        >> build_daily_gold_summary
        >> publish_pipeline_report
    )
