# Databricks notebook source
# MAGIC %md
# MAGIC Load project configuration

# COMMAND ----------

# MAGIC %run ../00_Configuration/00_Project_Configuration

# COMMAND ----------

# MAGIC %md
# MAGIC Failure logging configuration

# COMMAND ----------

from pyspark.sql import functions as F
from datetime import datetime, timezone
import uuid

AUDIT_DATABASE = f"{CATALOG_NAME}.{AUDIT_SCHEMA}"

FAILURE_LOG_TABLE = (
    f"{AUDIT_DATABASE}.pipeline_failure_log"
)

print("Project:", PROJECT_NAME)
print("Failure log table:", FAILURE_LOG_TABLE)

print("FAILURE LOGGING CONFIGURATION: LOADED")

# COMMAND ----------

# MAGIC %md
# MAGIC Create the failure log Delta table

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {FAILURE_LOG_TABLE} (

    FailureID STRING,
    PipelineRunID STRING,
    BatchID STRING,
    PipelineName STRING,
    TaskName STRING,
    ProcessingLayer STRING,
    ErrorType STRING,
    ErrorMessage STRING,
    FailureTimestamp TIMESTAMP,
    FailureStatus STRING,
    IsTestFailure BOOLEAN

)
USING DELTA
""")

print("PIPELINE FAILURE LOG TABLE: CREATED")

# COMMAND ----------

# MAGIC %md
# MAGIC Validate table creation

# COMMAND ----------

assert spark.catalog.tableExists(
    FAILURE_LOG_TABLE
), "Failure log table does not exist"

df_failure_log = spark.table(
    FAILURE_LOG_TABLE
)

df_failure_log.printSchema()

print("Existing failure records:", df_failure_log.count())

print("FAILURE LOG TABLE VALIDATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Define reusable failure logging function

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

    failure_schema = spark.table(
        FAILURE_LOG_TABLE
    ).schema

    df_failure = spark.createDataFrame(
        failure_record,
        schema=failure_schema
    )

    (
        df_failure.write
        .format("delta")
        .mode("append")
        .saveAsTable(FAILURE_LOG_TABLE)
    )

    print(f"Failure logged: {task_name}")
    print(f"Error type: {type(error).__name__}")

print("FAILURE LOGGING FUNCTION: DEFINED")

# COMMAND ----------

# MAGIC %md
# MAGIC Simulate a controlled pipeline failure

# COMMAND ----------

test_run_id = f"TEST-{uuid.uuid4()}"

try:

    raise ValueError(
        "Simulated Silver data quality failure"
    )

except Exception as error:

    log_pipeline_failure(
        pipeline_run_id=test_run_id,
        batch_id="TEST_BATCH",
        pipeline_name="PL_HealthcareFlow_End_To_End",
        task_name="03_Silver_Facts",
        processing_layer="Silver",
        error=error,
        is_test_failure=True
    )

print("CONTROLLED FAILURE TEST: EXECUTED")

# COMMAND ----------

# MAGIC %md
# MAGIC Validate failure log persistence

# COMMAND ----------

df_test_failure = (
    spark.table(FAILURE_LOG_TABLE)
    .filter(
        F.col("PipelineRunID") == test_run_id
    )
)

display(df_test_failure)

assert df_test_failure.count() == 1

failure = df_test_failure.first()

assert failure["FailureStatus"] == "FAILED"
assert failure["ErrorType"] == "ValueError"
assert failure["ProcessingLayer"] == "Silver"
assert failure["IsTestFailure"] is True

print("FAILURE LOG PERSISTENCE: PASSED")
print("CONTROLLED FAILURE VALIDATION: PASSED")