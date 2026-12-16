"""Validate Bronze JSON messages and upsert the Silver Hudi table."""
import os
from spark_storage import BRONZE_SCHEMA, create_spark, hudi_options, prepare_silver


def main():
    spark = create_spark("AtmosIQ-Bronze-to-Silver")
    try:
        bronze = (spark.read.schema(BRONZE_SCHEMA)
                  .option("multiLine", "true")
                  .option("recursiveFileLookup", "true")
                  .option("pathGlobFilter", "*.json")
                  .json(os.getenv("BRONZE_PATH", "s3a://bronze/meteo/")))
        silver = prepare_silver(bronze).cache()
        count = silver.count()
        if count == 0:
            raise RuntimeError("No valid measurements in Bronze; Silver was not changed")
        (silver.write.format("hudi")
         .options(**hudi_options("meteo_silver", "record_id", "timestamp"))
         .mode("append").save(os.getenv("SILVER_PATH", "s3a://silver/meteo/")))
        print(f"SUCCESS: {count} valid input measurements -> Hudi Silver (upsert)")
        silver.unpersist()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
