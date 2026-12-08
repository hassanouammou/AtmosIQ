"""Charge les resultats Spark (M3 Gold Hudi + M4 Parquet) dans PostgreSQL pour Grafana.

Lance dans le conteneur atmos-spark :
  spark-submit --packages org.postgresql:postgresql:42.7.4 load_postgres.py
"""
import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

QUALITY_BASE = os.getenv("QUALITY_BASE", "s3a://silver/quality").rstrip("/")
BRONZE_PATH = os.getenv("BRONZE_PATH", "s3a://bronze/meteo/")
GOLD_HUDI_PATH = os.getenv("GOLD_HUDI_PATH", "s3a://gold/meteo/")
PG_URL = os.getenv("PG_URL", "jdbc:postgresql://atmos-postgres:5432/meteo")
PG_PROPS = {
    "user": os.getenv("PG_USER", "atmos"),
    "password": os.getenv("PG_PASSWORD", "atmos"),
    "driver": "org.postgresql.Driver",
}

spark = (
    SparkSession.builder.appName("AtmosIQ-Load-Postgres")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
    .config(
        "spark.sql.extensions",
        "org.apache.spark.sql.hudi.HoodieSparkSessionExtension",
    )
    .getOrCreate()
)

# Acces MinIO (S3A)
hconf = spark.sparkContext._jsc.hadoopConfiguration()
hconf.set("fs.s3a.endpoint", os.getenv("MINIO_ENDPOINT", "http://atmosiq-minio:9000"))
hconf.set("fs.s3a.access.key", os.environ["MINIO_ROOT_USER"])
hconf.set("fs.s3a.secret.key", os.environ["MINIO_ROOT_PASSWORD"])
hconf.set("fs.s3a.path.style.access", "true")
hconf.set("fs.s3a.connection.ssl.enabled", "false")
hconf.set(
    "fs.s3a.aws.credentials.provider",
    "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
)


def write_pg(df, table):
    """Ecrit dans PostgreSQL (truncate + insert : la table et les vues restent)."""
    n = df.count()
    (
        df.write.mode("overwrite")
        .option("truncate", "true")
        .jdbc(PG_URL, table, properties=PG_PROPS)
    )
    print(f"[OK] {table} : {n} ligne(s)")


def read_quality(name):
    return spark.read.parquet(f"{QUALITY_BASE}/{name}")


# 1) Sorties de M4 (obligatoires)
write_pg(read_quality("hourly_statistics"), "atmos_hourly")
station_stats = read_quality("station_statistics")
write_pg(station_stats, "atmos_station_stats")
write_pg(read_quality("quality_metrics"), "atmos_quality")

# 2) Previsions de M4 (optionnelles : table vide si le modele n'a pas tourne)
forecast_schema = StructType(
    [
        StructField("station_id", StringType()),
        StructField("measurement_ts", TimestampType()),
        StructField("target_time", TimestampType()),
        StructField("label", DoubleType()),
        StructField("prediction", DoubleType()),
        StructField("baseline_prediction", DoubleType()),
    ]
)
try:
    forecast = read_quality("forecast_predictions").select(
        "station_id",
        "measurement_ts",
        "target_time",
        "label",
        "prediction",
        "baseline_prediction",
    )
except Exception as exc:  # pas encore de previsions
    print("[INFO] pas de previsions, table vide :", str(exc)[:120])
    forecast = spark.createDataFrame([], forecast_schema)
write_pg(forecast, "atmos_forecast")

# 3) Stations (nom + coordonnees) lues dans le Bronze
bronze_schema = StructType(
    [
        StructField("station_id", StringType()),
        StructField("station_name", StringType()),
        StructField("latitude", DoubleType()),
        StructField("longitude", DoubleType()),
    ]
)
try:
    stations = (
        spark.read.schema(bronze_schema)
        .option("recursiveFileLookup", "true")
        .option("multiLine", "true")
        .json(BRONZE_PATH)
        .where(F.col("station_id").isNotNull())
        .groupBy("station_id")
        .agg(
            F.first("station_name", ignorenulls=True).alias("station_name"),
            F.first("latitude", ignorenulls=True).alias("latitude"),
            F.first("longitude", ignorenulls=True).alias("longitude"),
        )
    )
except Exception as exc:
    print("[INFO] Bronze illisible, stations sans coordonnees :", str(exc)[:120])
    stations = station_stats.select("station_id").distinct().select(
        "station_id",
        F.lit(None).cast("string").alias("station_name"),
        F.lit(None).cast("double").alias("latitude"),
        F.lit(None).cast("double").alias("longitude"),
    )
write_pg(stations, "atmos_stations")

# 4) Gold de M3 (Hudi) : resume par station (optionnel)
try:
    gold = (
        spark.read.format("hudi")
        .load(GOLD_HUDI_PATH)
        .select(
            "station_id",
            "avg_temperature",
            "avg_humidity",
            "total_measures",
            "updated_at",
        )
    )
    write_pg(gold, "atmos_gold_summary")
except Exception as exc:
    print("[INFO] Gold Hudi de M3 non charge :", str(exc)[:120])

spark.stop()
print("SUCCESS: chargement PostgreSQL termine")