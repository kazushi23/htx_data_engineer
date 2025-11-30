import json
from pyspark.sql import SparkSession


def get_spark_session(config_path="config/config.json"):
    with open(config_path) as f:
        cfg = json.load(f)

    # 3. Build Spark session
    builder = (
        SparkSession.builder
        .appName(cfg["app_name"])
        .master(cfg["master"])
    )

    for k, v in cfg["configs"].items():
        builder = builder.config(k, v)

    spark = builder.getOrCreate()

    print("Spark session created with master:", spark.sparkContext.master)

    return spark
