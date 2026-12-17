"""DAG manuel pour analyser le dataset Intel Berkeley complet."""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

SPARK = (
    "docker exec atmos-spark /opt/spark/bin/spark-submit "
    "--master local[2] --driver-memory 3g --conf spark.jars.ivy=/tmp/.ivy2"
)
BRONZE = (
    "s3a://bronze/datasets/intel-berkeley/measurements/"
    "21d156880db48eb140390beffc18b017282777cdc41e30e665072544ecf0913e/"
)
SILVER = "s3a://silver/datasets/intel-berkeley/meteo/"
GOLD = "s3a://gold/datasets/intel-berkeley/meteo/"
QUALITY_OUT = "s3a://silver/quality/datasets/intel-berkeley"

default_args = {
    "owner": "atmosiq",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="meteo_full_dataset",
    description="Analyser le dataset Intel Berkeley complet et actualiser Grafana",
    default_args=default_args,
    start_date=datetime(2026, 11, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["atmosiq", "meteo", "intel-berkeley"],
) as dag:

    check_full_dataset = BashOperator(
        task_id="check_full_dataset",
        bash_command=(
            "set -e; "
            "docker exec atmosiq-minio sh -c '"
            "mc alias set local http://localhost:9000 \"$MINIO_ROOT_USER\" \"$MINIO_ROOT_PASSWORD\" "
            "> /dev/null || { echo \"Cannot configure MinIO alias\" >&2; exit 1; }; "
            "test -n \"$(mc ls --recursive "
            "\"local/bronze/datasets/intel-berkeley/measurements/"
            "21d156880db48eb140390beffc18b017282777cdc41e30e665072544ecf0913e/\" "
            "| head -n 1)\" || { echo \"Dataset complet Bronze introuvable\" >&2; exit 1; }; "
            "test -n \"$(mc ls --recursive "
            "\"local/silver/datasets/intel-berkeley/meteo/.hoodie/\" | head -n 1)\" "
            "|| { echo \"Table Hudi Silver complète introuvable\" >&2; exit 1; }; "
            "test -n \"$(mc ls --recursive "
            "\"local/gold/datasets/intel-berkeley/meteo/.hoodie/\" | head -n 1)\" "
            "|| { echo \"Table Hudi Gold complète introuvable\" >&2; exit 1; }'"
        ),
    )

    quality_and_stats = BashOperator(
        task_id="quality_and_stats",
        bash_command=(
            f"{SPARK} /opt/atmosiq/data_processing/quality_and_processing.py "
            f"--source bronze --input {BRONZE} --output-base {QUALITY_OUT}"
        ),
    )

    forecast = BashOperator(
        task_id="forecast",
        bash_command=(
            f"{SPARK} /opt/atmosiq/data_processing/temperature_forecast.py "
            f"--source silver --input {SILVER} --output-base {QUALITY_OUT} "
            f"--model-path {QUALITY_OUT}/temperature_model"
        ),
    )

    load_postgres = BashOperator(
        task_id="load_postgres",
        bash_command=(
            "docker exec "
            f'-e QUALITY_BASE="{QUALITY_OUT}" '
            f'-e BRONZE_PATH="{BRONZE}" '
            f'-e GOLD_HUDI_PATH="{GOLD}" '
            "atmos-spark /opt/spark/bin/spark-submit "
            "--master local[2] --driver-memory 3g --conf spark.jars.ivy=/tmp/.ivy2 "
            "--packages org.postgresql:postgresql:42.7.4 "
            "/opt/atmosiq/orchestration/spark_jobs/load_postgres.py"
        ),
    )

    create_views = BashOperator(
        task_id="create_views",
        bash_command=(
            "docker exec atmos-postgres psql -U atmos -d meteo "
            "-v ON_ERROR_STOP=1 -f /sql/views_real.sql"
        ),
    )

    check_full_dataset >> quality_and_stats >> forecast >> load_postgres >> create_views
