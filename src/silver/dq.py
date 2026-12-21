
"""
Data quality checks: split Bronze records into valid and quarantined records.

Each failed rule adds a reason to the row. If a row fails multiple checks,
all the reasons are saved. Rows with no failure reasons are considered valid.

The rules are read from datasets.yaml, so the same validation logic
can be reused for different datasets.
"""

from functools import reduce
from operator import add

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from src.common.config import table_path
from src.silver.clean import clean_strings, typed


# Keep the Bronze ingestion metadata in both Silver and quarantine.
METADATA_COLS = ["_ingest_ts", "_source_file", "_batch_id"]


def npi_is_valid(col: str) -> Column:
    """Check whether an NPI is a valid 10-digit number using the Luhn algorithm."""

    # Add the healthcare identifier prefix before checking the NPI.
    full = F.concat(F.lit("80840"), F.col(col))

    # Extract all 15 digits, starting from the right.
    # Spark substring positions start at 1.
    digits = [
        F.substring(full, 15 - i, 1).try_cast("int")
        for i in range(15)
    ]

    # Double every second digit from the right.
    # If the result is greater than 9, subtract 9.
    terms = [
        d if i % 2 == 0
        else F.when(d * 2 > 9, d * 2 - 9).otherwise(d * 2)
        for i, d in enumerate(digits)
    ]

    # The NPI must contain exactly 10 digits and the calculated total
    # must be divisible by 10.
    return (
        F.col(col).rlike(r"^[0-9]{10}$")
        & (reduce(add, terms) % 10 == 0)
    )


def load_reference_keys(
    spark: SparkSession,
    cfg: dict,
    ds: dict,
    batch_id: str
) -> dict:
    """Load reference IDs needed for the dataset's referential integrity checks."""

    refs = {}

    # Only load reference datasets for rules that need them.
    for rule in ds["dq_rules"]:
        if rule["rule"] != "references":
            continue

        # Read the referenced dataset from Bronze.
        bronze = spark.read.format("delta").load(
            table_path(cfg, "bronze", rule["dataset"])
        )

        # Only use records available up to the batch being processed.
        # This prevents an older batch from depending on future data.
        refs[rule["dataset"]] = (
            bronze
            .filter(F.col("_batch_id") <= batch_id)
            .select(
                F.trim(F.col(rule["ref_column"])).alias("key")
            )
            .where(F.col("key").isNotNull())
            .distinct()
        )

    return refs


def validate(
    bronze_df: DataFrame,
    ds: dict,
    ref_keys: dict
) -> tuple[DataFrame, DataFrame]:
    """Clean and validate Bronze records, then separate valid and failed rows."""

    schema = ds["schema"]

    # Keep a copy of the original values before making any changes.
    # These values will be used if the record needs to be quarantined.
    df = bronze_df.withColumn("_raw", F.struct(*schema))

    # Apply the standard string cleaning rules before validation.
    df = clean_strings(df, ds)

    # Store every validation failure reason for each row.
    reasons = []

    # Check whether values can be converted to their expected data types.
    # A value that was present but cannot be converted should fail validation.
    for col, spark_type in schema.items():
        if spark_type != "string":
            reasons.append(
                F.when(
                    F.col(col).isNotNull() & typed(col, spark_type).isNull(),
                    F.lit(f"{col}: not a valid {spark_type}")
                )
            )

    # Apply the data quality rules defined in datasets.yaml.
    for rule in ds["dq_rules"]:
        kind = rule["rule"]

        # Check that mandatory columns are not NULL.
        if kind == "not_null":
            for col in rule["columns"]:
                reasons.append(
                    F.when(
                        F.col(col).isNull(),
                        F.lit(f"{col}: is null")
                    )
                )

        # Check that numeric columns do not contain negative values.
        elif kind == "non_negative":
            for col in rule["columns"]:
                reasons.append(
                    F.when(
                        typed(col, schema[col]) < 0,
                        F.lit(f"{col}: is negative")
                    )
                )

        # Check that a column contains only the configured allowed values.
        elif kind == "allowed_values":
            col = rule["column"]
            reasons.append(
                F.when(
                    F.col(col).isNotNull()
                    & ~F.col(col).isin(rule["values"]),
                    F.lit(f"{col}: not an allowed value")
                )
            )

        # Check whether an ID exists in its referenced dataset.
        elif kind == "references":
            col = rule["column"]
            found = f"_found_in_{rule['dataset']}"

            # Prepare the reference keys and add a marker for matching records.
            keys = ref_keys[rule["dataset"]].select(
                F.col("key").alias(col),
                F.lit(True).alias(found)
            )

            # Use a left join so that records without a match are not dropped.
            # Broadcasting helps avoid shuffling the larger DataFrame
            # when the reference DataFrame is small enough.
            df = df.join(
                F.broadcast(keys),
                on=col,
                how="left"
            )

            # If the ID is present but no match was found, add a failure reason.
            reasons.append(
                F.when(
                    F.col(col).isNotNull() & F.col(found).isNull(),
                    F.lit(f"{col}: not found in {rule['dataset']}")
                )
            )

        # Validate provider NPI numbers using the Luhn check.
        elif kind == "valid_npi":
            col = rule["column"]
            reasons.append(
                F.when(
                    F.col(col).isNotNull() & ~npi_is_valid(col),
                    F.lit(f"{col}: not a valid NPI")
                )
            )

        # Stop the pipeline if an unsupported rule is added to the YAML file.
        else:
            raise ValueError(f"Unknown DQ rule '{kind}' in datasets.yaml")

    # Combine all failure messages into an array and remove NULL entries.
    # Only the rules that failed will have a message in this array.
    df = df.withColumn(
        "dq_reasons",
        F.array_compact(F.array(*reasons))
    )

    # A record is considered failed if it has at least one failure reason.
    failed = F.size("dq_reasons") > 0

    # Keep only records that passed all checks and convert them to the
    # data types defined in the dataset schema.
    valid = df.filter(~failed).select(
        *[
            typed(col, spark_type).alias(col)
            for col, spark_type in schema.items()
        ],
        *METADATA_COLS
    )

    # Keep the original Bronze values for failed records so we can
    # investigate exactly what was received from the source.
    quarantine = df.filter(failed).select(
        "_raw.*",
        *METADATA_COLS,
        "dq_reasons",
        F.current_timestamp().alias("_quarantined_ts")
    )

    return valid, quarantine


def write_quarantine(
    cfg: dict,
    dataset: str,
    quarantine: DataFrame,
    batch_id: str
) -> None:
    """Write quarantined records without duplicating rows when a batch is rerun."""

    # Replace only the quarantine records belonging to this batch.
    # Other batches in the quarantine table will remain unchanged.
    (
        quarantine.write
        .format("delta")
        .mode("overwrite")
        .option("replaceWhere", f"_batch_id = '{batch_id}'")
        .save(
            table_path(cfg, "silver", f"{dataset}_quarantine")
        )
    )
