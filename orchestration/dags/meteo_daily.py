"""DAG quotidien AtmosIQ : du Bronze (MinIO) au dashboard Grafana.

Chaque tache lance un script Spark dans le conteneur atmos-spark
(Airflow pilote Docker via /var/run/docker.sock).
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

SPARK = (
    "docker exec atmos-spark /opt/spark/bin/spark-submit "
    "--master local[2] --conf spark.jars.ivy=/tmp/.ivy2"
)
BRONZE = "s3a://bronze/meteo/"
SILVER = "s3a://silver/meteo/"
QUALITY_OUT = "s3a://silver/quality/"

default_args = {
    "owner": "atmosiq",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="meteo_daily",
    description="Bronze -> Silver -> Gold -> qualite/previsions -> PostgreSQL -> Grafana",
    default_args=default_args,
    start_date=datetime(2026, 11, 1),
    schedule="@daily",
    catchup=False,
    tags=["atmosiq", "meteo"],
) as dag:

    check_bronze = BashOperator(
        task_id="check_bronze",
        bash_command=(
            "docker exec atmosiq-minio sh -c '"
            "mc alias set local http://localhost:9000 \"$MINIO_ROOT_USER\" \"$MINIO_ROOT_PASSWORD\" > /dev/null && "
            "test -n \"$(mc ls --recursive local/bronze/meteo/ | head -n 1)\" "
            "|| (echo Bronze vide && exit 1)'"
        ),
    )

    bronze_to_silver = BashOperator(
        task_id="bronze_to_silver",  # M3
        bash_command=f"{SPARK} /opt/atmosiq/data-storage/jobs/bronze_to_silver.py",
    )

    silver_to_gold = BashOperator(
        task_id="silver_to_gold",  # M3
        bash_command=f"{SPARK} /opt/atmosiq/data-storage/jobs/silver_to_gold.py",
    )

    quality_and_stats = BashOperator(
        task_id="quality_and_stats",  # M4
        bash_command=(
            f"{SPARK} /opt/atmosiq/data_processing/quality_and_processing.py "
            f"--source bronze --input {BRONZE} --output-base {QUALITY_OUT}"
        ),
    )

    forecast = BashOperator(
        task_id="forecast",  # M4 (ne bloque pas si historique insuffisant)
        bash_command=(
            f"{SPARK} /opt/atmosiq/data_processing/temperature_forecast.py "
            f"--source silver --input {SILVER} --output-base {QUALITY_OUT} "
            f"--model-path {QUALITY_OUT}temperature_model "
            "|| echo 'Prevision ignoree (historique insuffisant ou erreur)'"
        ),
    )

    load_postgres = BashOperator(
        task_id="load_postgres",  # M5
        bash_command=(
            f"{SPARK} --packages org.postgresql:postgresql:42.7.4 "
            "/opt/atmosiq/orchestration/spark_jobs/load_postgres.py"
        ),
    )

    create_views = BashOperator(
        task_id="create_views",  # M5
        bash_command="docker exec atmos-postgres psql -U atmos -d meteo -v ON_ERROR_STOP=1 -f /sql/views_real.sql",
    )

    (
        check_bronze
        >> bronze_to_silver
        >> silver_to_gold
        >> quality_and_stats
        >> forecast
        >> load_postgres
        >> create_views
    )