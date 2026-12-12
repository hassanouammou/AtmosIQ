"""Pipeline AtmosIQ : Bronze -> Silver -> Gold -> qualite/previsions -> Grafana."""
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator

SPARK = "docker exec atmos-spark /opt/spark/bin/spark-submit --master 'local[2]' --conf spark.jars.ivy=/tmp/.ivy2"
BRONZE = "s3a://bronze/meteo/"
QUALITY_OUT = "s3a://silver/quality/"
DEFAULT_ARGS = {"owner": "atmosiq", "retries": 1, "retry_delay": timedelta(minutes=2)}

with DAG(
    dag_id="meteo_daily",
    description="M1 Intel/NOAA -> MQTT -> Kafka -> MinIO Bronze -> Hudi/M4 -> PostgreSQL/Grafana",
    default_args=DEFAULT_ARGS,
    start_date=datetime(2026, 11, 1),
    schedule="@daily",
    catchup=False,
    tags=["atmosiq", "meteo"],
) as dag:
    check_spark_jobs = BashOperator(
        task_id="check_spark_jobs",
        bash_command=(
            "docker exec atmos-spark sh -lc 'for f in "
            "/opt/atmosiq/storage/spark_to_hudi.py "
            "/opt/atmosiq/storage/spark_gold.py "
            "/opt/atmosiq/data_processing/quality_and_processing.py "
            "/opt/atmosiq/data_processing/temperature_forecast.py "
            "/opt/atmosiq/orchestration/spark_jobs/load_postgres.py "
            "/opt/atmosiq/orchestration/spark_jobs/check_bronze.py; do "
            "test -r \"$f\" || { echo \"Script absent dans atmos-spark: $f\"; exit 1; }; done'"
        ),
    )
    check_ingestion_services = BashOperator(
        task_id="check_ingestion_services",
        bash_command=(
            "set -e; for c in kafka mosquitto atmosiq-mqtt-kafka-bridge atmosiq-kafka-to-minio; do "
            "state=$(docker inspect --format '{{.State.Status}}' \"$c\") || "
            "{ echo \"Service membre 1/2/3 absent: $c. Démarrez ingestion et storage.\"; exit 1; }; "
            "test \"$state\" = running || { echo \"Service arrêté: $c ($state).\"; exit 1; }; done; "
            "state=$(docker inspect --format '{{.State.Status}} {{.State.ExitCode}}' meteo-simulator) || "
            "{ echo 'Simulateur M1 absent; démarrez ingestion.'; exit 1; }; "
            "case \"$state\" in 'exited 0'|running*) ;; *) echo \"Simulateur M1 non terminé: $state\"; exit 1;; esac"
        ),
    )
    check_bronze = BashOperator(
        task_id="check_bronze",
        bash_command=f"{SPARK} /opt/atmosiq/orchestration/spark_jobs/check_bronze.py",
    )
    bronze_to_silver = BashOperator(
        task_id="bronze_to_silver",
        bash_command=f"{SPARK} /opt/atmosiq/storage/spark_to_hudi.py",
    )
    silver_to_gold = BashOperator(
        task_id="silver_to_gold",
        bash_command=f"{SPARK} /opt/atmosiq/storage/spark_gold.py",
    )
    quality_and_stats = BashOperator(
        task_id="quality_and_stats",
        bash_command=f"{SPARK} /opt/atmosiq/data_processing/quality_and_processing.py --source bronze --input {BRONZE} --output-base {QUALITY_OUT}",
    )
    forecast = BashOperator(
        task_id="forecast",
        bash_command=f"{SPARK} /opt/atmosiq/data_processing/temperature_forecast.py --source bronze --input {BRONZE} --output-base {QUALITY_OUT} --model-path {QUALITY_OUT}temperature_model",
    )
    prepare_postgres = BashOperator(
        task_id="prepare_postgres",
        bash_command="docker exec atmos-postgres psql -U atmos -d meteo -v ON_ERROR_STOP=1 -f /sql/schema_real.sql",
    )
    load_postgres = BashOperator(
        task_id="load_postgres",
        bash_command=(
            "if docker exec atmos-spark test -r /opt/spark/jars/postgresql-42.7.4.jar; then "
            "JDBC_ARGS='--jars /opt/spark/jars/postgresql-42.7.4.jar'; "
            "else JDBC_ARGS='--packages org.postgresql:postgresql:42.7.4'; fi; "
            f"{SPARK} $JDBC_ARGS /opt/atmosiq/orchestration/spark_jobs/load_postgres.py"
        ),
    )
    create_views = BashOperator(
        task_id="create_views",
        bash_command="docker exec atmos-postgres psql -U atmos -d meteo -v ON_ERROR_STOP=1 -f /sql/views_real.sql",
    )
    check_spark_jobs >> check_ingestion_services >> check_bronze
    check_bronze >> bronze_to_silver >> silver_to_gold
    silver_to_gold >> quality_and_stats >> forecast >> prepare_postgres >> load_postgres >> create_views
