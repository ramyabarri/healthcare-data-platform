
import os
import sys

from pyspark.sql import SparkSession


def get_spark(cfg: dict) -> SparkSession:
    active = SparkSession.getActiveSession()
    # Check if Spark is already running. If yes, reuse the existing session.
    if active is not None:
        return active
    
    # Import Delta Lake support and set the Python interpreter for Spark.
    from delta import configure_spark_with_delta_pip
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    # Get the Spark settings from the configuration file.
    s = cfg["spark"]
    builder = (
        SparkSession.builder.appName(s["app_name"])
        .master(s["master"])
        .config("spark.driver.memory", s["driver_memory"])
        .config("spark.sql.shuffle.partitions", s["shuffle_partitions"])
        .config("spark.sql.session.timeZone", s["timezone"])
        .config("spark.driver.bindAddress", s["bind_address"])
        .config("spark.driver.host", s["bind_address"])
        # Enable Delta Lake so we can work with Delta tables.
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
    )
    # Create the Spark session with Delta Lake support.
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
