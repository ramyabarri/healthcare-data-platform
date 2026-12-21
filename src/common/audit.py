
import uuid
from contextlib import contextmanager
from datetime import datetime, timezone

from pyspark.sql import SparkSession

from src.common.config import table_path


# Define the structure of the pipeline run log table.
RUN_LOG_SCHEMA = (
    "run_id string, batch_id string, dataset string, layer string, "
    "rows_in long, rows_out long, rows_quarantined long, "
    "status string, start_ts timestamp, end_ts timestamp, error string"
)

# Limit error messages so that the log table doesn't get filled with long stack traces.
MAX_ERROR_CHARS = 2000


def new_run_id() -> str:
    # Generate a unique ID for each pipeline execution.
    return str(uuid.uuid4())


@contextmanager
def audit_step(spark: SparkSession, cfg: dict, run_id: str, batch_id: str,
               dataset: str, layer: str):

    # Keep track of the records processed and the status of this step.
    step = {
        "rows_in": None,
        "rows_out": None,
        "rows_quarantined": None,
        "status": "SUCCESS"
    }

    # Capture when this pipeline step starts.
    start = datetime.now(timezone.utc)

    status, error = None, None

    try:
        # Let the caller execute the processing logic and update the row counts.
        yield step
        status = step["status"]

    except Exception as e:
        # Capture the error details if something goes wrong.
        status, error = "FAILED", f"{type(e).__name__}: {e}"[:MAX_ERROR_CHARS]
        raise

    finally:
        # Create a log record with all the execution details.
        row = (
            run_id, batch_id, dataset, layer,
            step["rows_in"], step["rows_out"], step["rows_quarantined"],
            status, start, datetime.now(timezone.utc), error
        )

        # Save the execution details to the Delta run log table.
        (spark.createDataFrame([row], RUN_LOG_SCHEMA)
            .write.format("delta").mode("append")
            .save(table_path(cfg, "control", "run_log")))
