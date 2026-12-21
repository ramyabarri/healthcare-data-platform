
from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def clean_strings(df: DataFrame, ds: dict) -> DataFrame:
    # Get the columns that need to be converted to uppercase.
    uppercase = set(ds.get("clean", {}).get("uppercase", []))

    # Clean each column defined in the dataset schema.
    for col in ds["schema"]:
        # Remove unnecessary spaces from the beginning and end.
        value = F.trim(F.col(col))

        # Replace empty strings with NULL so missing values are handled consistently.
        value = F.when(value == "", None).otherwise(value)

        # Convert only the configured columns to uppercase.
        if col in uppercase:
            value = F.upper(value)

        # Update the column with its cleaned values.
        df = df.withColumn(col, value)

    return df


def typed(col: str, spark_type: str):
    # Keep string columns as they are and safely convert all other data types.
    return F.col(col) if spark_type == "string" else F.col(col).try_cast(spark_type)
