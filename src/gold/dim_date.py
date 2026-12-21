"""dim_date: one row per calendar day, generated (not loaded from a source).

date_key is an integer like 20261219. Facts store this key instead of a date,
the standard Kimball approach: reports join to dim_date for year, month,
weekday etc. without recalculating them in every query.
"""
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src.common.config import table_path

# Kimball "unknown member": facts whose date isn't known yet (e.g. a PENDING
# claim has no settlement date) point here instead of holding a NULL key,
# so inner joins to dim_date never silently drop those facts.
UNKNOWN_DATE_KEY = -1


def build_dim_date(spark: SparkSession, start: str, end: str) -> DataFrame:
    d = F.col("full_date")
    days = spark.range(1).select(
        F.explode(F.sequence(F.to_date(F.lit(start)), F.to_date(F.lit(end)))).alias("full_date"))
    dates = days.select(
        F.date_format(d, "yyyyMMdd").cast("int").alias("date_key"),
        d,
        F.year(d).alias("year"),
        F.quarter(d).alias("quarter"),
        F.month(d).alias("month"),
        F.date_format(d, "MMMM").alias("month_name"),
        F.date_format(d, "yyyy-MM").alias("year_month"),
        F.dayofmonth(d).alias("day_of_month"),
        # Spark's dayofweek is 1 = Sunday (US style); convert to ISO, 1 = Monday ... 7 = Sunday.
        ((F.dayofweek(d) + 5) % 7 + 1).alias("day_of_week"),
        F.date_format(d, "EEEE").alias("day_name"),
        F.dayofweek(d).isin(1, 7).alias("is_weekend"),
        F.weekofyear(d).alias("iso_week"),
    )
    # Its own schema: Spark marks the generated columns above as NOT NULL, so
    # reusing dates.schema would reject this row's NULL date fields.
    unknown = spark.createDataFrame(
        [(UNKNOWN_DATE_KEY, None, None, None, None, "Unknown", "Unknown", None, None, "Unknown", None, None)],
        "date_key int, full_date date, year int, quarter int, month int, month_name string, "
        "year_month string, day_of_month int, day_of_week int, day_name string, "
        "is_weekend boolean, iso_week int")
    return dates.unionByName(unknown)


def write_dim_date(spark: SparkSession, cfg: dict) -> int:
    """Rebuild the whole table. It's small (about 1,500 rows) and fully derived
    from config, so overwriting is the simplest idempotent option."""
    df = build_dim_date(spark, cfg["gold"]["dim_date_start"], cfg["gold"]["dim_date_end"])
    df.write.format("delta").mode("overwrite").save(table_path(cfg, "gold", "dim_date"))
    return df.count()
