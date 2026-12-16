# Databricks notebook source
# MAGIC %md
# MAGIC Load project configuration

# COMMAND ----------

# MAGIC %run ../00_Configuration/00_Project_Configuration

# COMMAND ----------

# MAGIC %md
# MAGIC Configure failure logging

# COMMAND ----------

from pyspark.sql import functions as F
from datetime import datetime, timezone
import uuid

AUDIT_DATABASE = f"{CATALOG_NAME}.{AUDIT_SCHEMA}"

FAILURE_LOG_TABLE = (
    f"{AUDIT_DATABASE}.pipeline_failure_log"
)

assert spark.catalog.tableExists(
    FAILURE_LOG_TABLE
), "Failure log table does not exist"

print("FAILURE LOGGING UTILITIES: CONFIGURED")

# COMMAND ----------

# MAGIC %md
# MAGIC Define the reusable logging function

# COMMAND ----------

def log_pipeline_failure(
    pipeline_run_id,
    batch_id,
    pipeline_name,
    task_name,
    processing_layer,
    error,
    is_test_failure=False
):

    failure_record = [(
        str(uuid.uuid4()),
        pipeline_run_id,
        batch_id,
        pipeline_name,
        task_name,
        processing_layer,
        type(error).__name__,
        str(error)[:4000],
        datetime.now(timezone.utc),
        "FAILED",
        is_test_failure
    )]

    df_failure = spark.createDataFrame(
        failure_record,
        schema=spark.table(FAILURE_LOG_TABLE).schema
    )

    (
        df_failure.write
        .format("delta")
        .mode("append")
        .saveAsTable(FAILURE_LOG_TABLE)
    )

    print(f"Failure logged: {task_name}")
    print(f"Error type: {type(error).__name__}")

print("FAILURE LOGGING UTILITIES: READY")

# COMMAND ----------

# MAGIC %md
# MAGIC Validate utility availability

# COMMAND ----------

assert callable(log_pipeline_failure)

print("FAILURE LOGGING UTILITY VALIDATION: PASSED")