"""DAG manuel pour publier les résultats d'un rejeu Kafka dans le dashboard."""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.bash import BashOperator

SPARK = (
    "docker exec atmos-spark /opt/spark/bin/spark-submit "
    "--master local[2] --conf spark.jars.ivy=/tmp/.ivy2"
)
REPLAY_ID = "{{ params.replay_id }}"

default_args = {
    "owner": "atmosiq",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="meteo_replay",
    description="Publier un rejeu Kafka Silver/Gold dans PostgreSQL et Grafana",
    default_args=default_args,
    params={
        "replay_id": Param(
            "",
            type="string",
            pattern=r"^([A-Za-z0-9_-]{1,80})?$",
            description="Identifiant affiché par storage.ps1 kafka",
        )
    },
    start_date=datetime(2026, 11, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["atmosiq", "meteo", "kafka"],
) as dag:

    check_replay = BashOperator(
        task_id="check_replay",
        env={"REPLAY_ID": REPLAY_ID},
        append_env=True,
        bash_command=(
            "set -e; "
            "case \"$REPLAY_ID\" in "
            "''|*[!A-Za-z0-9_-]*) "
            "echo 'Invalid replay_id; use 1-80 letters, digits, underscores or hyphens' >&2; "
            "exit 2 ;; "
            "esac; "
            "docker exec -e REPLAY_ID=\"$REPLAY_ID\" atmosiq-minio sh -c '"
            "mc alias set local http://localhost:9000 \"$MINIO_ROOT_USER\" \"$MINIO_ROOT_PASSWORD\" "
            "> /dev/null || { echo \"Cannot configure MinIO alias\" >&2; exit 1; }; "
            "test -n \"$(mc ls --recursive \"local/bronze/replays/$REPLAY_ID/meteo/\" | head -n 1)\" "
            "|| { echo \"Replay Bronze vide\" >&2; exit 1; }'"
        ),
    )

    quality_and_stats = BashOperator(
        task_id="quality_and_stats",
        env={"REPLAY_ID": REPLAY_ID},
        append_env=True,
        bash_command=(
            f"{SPARK} /opt/atmosiq/data_processing/quality_and_processing.py "
            '--source bronze --input "s3a://bronze/replays/$REPLAY_ID/meteo/" '
            '--output-base "s3a://silver/quality/replays/$REPLAY_ID"'
        ),
    )

    forecast = BashOperator(
        task_id="forecast",
        env={"REPLAY_ID": REPLAY_ID},
        append_env=True,
        bash_command=(
            f"{SPARK} /opt/atmosiq/data_processing/temperature_forecast.py "
            '--source silver --input "s3a://silver/replays/$REPLAY_ID/meteo/" '
            '--output-base "s3a://silver/quality/replays/$REPLAY_ID" '
            '--model-path "s3a://silver/quality/replays/$REPLAY_ID/temperature_model"'
        ),
    )

    load_postgres = BashOperator(
        task_id="load_postgres",
        env={"REPLAY_ID": REPLAY_ID},
        append_env=True,
        bash_command=(
            "set -e; docker exec "
            '-e QUALITY_BASE="s3a://silver/quality/replays/$REPLAY_ID" '
            '-e BRONZE_PATH="s3a://bronze/replays/$REPLAY_ID/meteo/" '
            '-e GOLD_HUDI_PATH="s3a://gold/replays/$REPLAY_ID/meteo/" '
            "atmos-spark /opt/spark/bin/spark-submit "
            "--master local[2] --conf spark.jars.ivy=/tmp/.ivy2 "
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

    check_replay >> quality_and_stats >> forecast >> load_postgres >> create_views
