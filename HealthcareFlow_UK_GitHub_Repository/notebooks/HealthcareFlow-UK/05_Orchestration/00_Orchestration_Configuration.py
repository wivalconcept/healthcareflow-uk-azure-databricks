# Databricks notebook source
# MAGIC %md
# MAGIC Load project configuration

# COMMAND ----------

# MAGIC %run ../00_Configuration/00_Project_Configuration

# COMMAND ----------

# MAGIC %md
# MAGIC Import required libraries

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import *
from delta.tables import DeltaTable
from datetime import datetime, date, timezone
import json
import uuid
import time

# COMMAND ----------

# MAGIC %md
# MAGIC Configure pipeline parameters

# COMMAND ----------

dbutils.widgets.text("batch_id", "MANUAL_RUN")

dbutils.widgets.dropdown(
    "processing_mode",
    "incremental",
    ["initial", "incremental"]
)

dbutils.widgets.text("reference_date", "2026-11-30")

dbutils.widgets.text("pipeline_run_id", "")

# Retrieve runtime parameters

BATCH_ID = (
    dbutils.widgets.get("batch_id")
    .strip()
    .upper()
)

PROCESSING_MODE = (
    dbutils.widgets.get("processing_mode")
    .strip()
    .lower()
)

REFERENCE_DATE = date.fromisoformat(
    dbutils.widgets.get("reference_date")
)

ADF_PIPELINE_RUN_ID = (
    dbutils.widgets.get("pipeline_run_id").strip()
)

PIPELINE_RUN_ID = (
    ADF_PIPELINE_RUN_ID or str(uuid.uuid4())
)

# Validate runtime parameters

assert BATCH_ID, "Batch ID cannot be empty"

assert PROCESSING_MODE in [
    "initial",
    "incremental"
], "Invalid processing mode"

if ADF_PIPELINE_RUN_ID:
    assert BATCH_ID != "MANUAL_RUN", (
        "ADF did not supply a valid batch ID"
    )

# Pipeline configuration

PIPELINE_NAME = "PL_HealthcareFlow_End_To_End"

JOB_NAME = "JOB_HealthcareFlow_End_To_End"

PIPELINE_START_TIME = datetime.now(timezone.utc)

NOTEBOOK_TIMEOUT_SECONDS = 3600

BRONZE_DATABASE = f"{CATALOG_NAME}.{BRONZE_SCHEMA}"
SILVER_DATABASE = f"{CATALOG_NAME}.{SILVER_SCHEMA}"
GOLD_DATABASE = f"{CATALOG_NAME}.{GOLD_SCHEMA}"
AUDIT_DATABASE = f"{CATALOG_NAME}.{AUDIT_SCHEMA}"

# Display runtime configuration

print("=" * 60)
print("HEALTHCAREFLOW UK - RUNTIME CONFIGURATION")
print("=" * 60)

print("Pipeline:", PIPELINE_NAME)
print("Job:", JOB_NAME)
print("Batch ID:", BATCH_ID)
print("Processing Mode:", PROCESSING_MODE)
print("Reference Date:", REFERENCE_DATE)
print("Pipeline Run ID:", PIPELINE_RUN_ID)
print("Start Time:", PIPELINE_START_TIME)

print("=" * 60)
print("RUNTIME PARAMETER VALIDATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Configure Norebook paths

# COMMAND ----------

CURRENT_NOTEBOOK_PATH = (
    dbutils.notebook.entry_point
    .getDbutils()
    .notebook()
    .getContext()
    .notebookPath()
    .get()
)

PROJECT_NOTEBOOK_ROOT = CURRENT_NOTEBOOK_PATH.rsplit("/", 2)[0]

NOTEBOOK_PATHS = {
    "bronze": f"{PROJECT_NOTEBOOK_ROOT}/02_Bronze",
    "silver": f"{PROJECT_NOTEBOOK_ROOT}/03_Silver",
    "gold": f"{PROJECT_NOTEBOOK_ROOT}/04_Gold",
    "orchestration": f"{PROJECT_NOTEBOOK_ROOT}/05_Orchestration",
    "monitoring": f"{PROJECT_NOTEBOOK_ROOT}/06_Monitoring",
    "testing": f"{PROJECT_NOTEBOOK_ROOT}/07_Testing",
    "incremental": f"{PROJECT_NOTEBOOK_ROOT}/08_Incremental"
}

for layer, path in NOTEBOOK_PATHS.items():
    print(f"{layer.upper()}: {path}")

# COMMAND ----------

# MAGIC %md
# MAGIC Validate orchestration configuration

# COMMAND ----------

assert BATCH_ID.strip(), "Batch ID is missing"

assert PROCESSING_MODE in [
    "initial", "incremental"
], "Invalid processing mode"

assert PIPELINE_RUN_ID.strip(), "Pipeline Run ID is missing"

assert NOTEBOOK_TIMEOUT_SECONDS > 0

assert PROJECT_NOTEBOOK_ROOT.endswith(
    "HealthcareFlow-UK"
), "Incorrect project notebook root"

assert len(NOTEBOOK_PATHS) == 7

print("=" * 60)
print("HEALTHCAREFLOW UK")
print("ORCHESTRATION CONFIGURATION: PASSED")
print("=" * 60)

# COMMAND ----------

# MAGIC %run ../06_Monitoring/03_Failure_Logging_Utilities

# COMMAND ----------

def execute_pipeline_notebook(
    notebook_path,
    task_name,
    processing_layer,
    arguments=None,
    is_test_failure=False
):

    start_time = time.time()

    print(f"Starting task: {task_name}")

    try:

        result = dbutils.notebook.run(
            notebook_path,
            NOTEBOOK_TIMEOUT_SECONDS,
            arguments or {}
        )

        duration = round(
            time.time() - start_time, 2
        )

        print(f"Task: {task_name}")
        print(f"Duration: {duration} seconds")
        print("Status: SUCCESS")

        return result

    except Exception as error:

        try:

            log_pipeline_failure(
                pipeline_run_id=PIPELINE_RUN_ID,
                batch_id=BATCH_ID,
                pipeline_name=PIPELINE_NAME,
                task_name=task_name,
                processing_layer=processing_layer,
                error=error,
                is_test_failure=is_test_failure
            )

        except Exception as logging_error:

            print(
                f"Failure logging unsuccessful: "
                f"{logging_error}"
            )

        print(f"Task failed: {task_name}")

        raise

print("ORCHESTRATION EXECUTION UTILITY: READY")

# COMMAND ----------

import time
import uuid

PIPELINE_NAME = "PL_HealthcareFlow_End_To_End"
JOB_NAME = "JOB_HealthcareFlow_UK_End_To_End"

print("Pipeline:", PIPELINE_NAME)
print("Job:", JOB_NAME)

# COMMAND ----------

assert callable(log_pipeline_failure)
assert callable(execute_pipeline_notebook)

print("Pipeline:", PIPELINE_NAME)
print("Pipeline Run ID:", PIPELINE_RUN_ID)
print("Batch ID:", BATCH_ID)
print("Timeout:", NOTEBOOK_TIMEOUT_SECONDS)

print("ORCHESTRATION FAILURE INTEGRATION: PASSED")

# COMMAND ----------

required_variables = [
    "PIPELINE_NAME",
    "PIPELINE_RUN_ID",
    "BATCH_ID",
    "NOTEBOOK_TIMEOUT_SECONDS",
    "PROCESSING_MODE",
    "REFERENCE_DATE"
]

for variable in required_variables:
    if variable in globals():
        print(f"{variable}: {globals()[variable]}")
    else:
        print(f"{variable}: NOT DEFINED")

# COMMAND ----------

# MAGIC %md
# MAGIC