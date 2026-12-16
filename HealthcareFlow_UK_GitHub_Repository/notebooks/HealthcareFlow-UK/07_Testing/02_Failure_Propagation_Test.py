# Databricks notebook source
# MAGIC %md
# MAGIC Load orchestration configuration

# COMMAND ----------

# MAGIC %run ../05_Orchestration/00_Orchestration_Configuration

# COMMAND ----------

# MAGIC %md
# MAGIC Configure the controlled test

# COMMAND ----------

import uuid

PIPELINE_RUN_ID = f"TEST-{uuid.uuid4()}"
BATCH_ID = "TEST_BATCH"

TEST_NOTEBOOK_PATH = (
    dbutils.notebook.entry_point
    .getDbutils()
    .notebook()
    .getContext()
    .notebookPath()
    .get()
    .rsplit("/", 1)[0]
    + "/01_Controlled_Pipeline_Failure"
)

print("Test Run ID:", PIPELINE_RUN_ID)
print("Test Notebook:", TEST_NOTEBOOK_PATH)

print("FAILURE PROPAGATION TEST: CONFIGURED")

# COMMAND ----------

# MAGIC %md
# MAGIC Execute the controlled failure

# COMMAND ----------

failure_propagated = False
downstream_executed = False
captured_error = None

try:

    execute_pipeline_notebook(
        notebook_path=TEST_NOTEBOOK_PATH,
        task_name="01_Controlled_Pipeline_Failure",
        processing_layer="Testing",
        is_test_failure=True
    )

    downstream_executed = True

except Exception as error:

    failure_propagated = True
    captured_error = str(error)

    print("Exception successfully propagated")

assert failure_propagated is True, (
    "Exception was not propagated"
)

assert downstream_executed is False, (
    "Downstream execution was not prevented"
)

print("FAILURE PROPAGATION: PASSED")
print("DOWNSTREAM EXECUTION PREVENTION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Validate persisted failure records

# COMMAND ----------

df_propagation_failure = (
    spark.table(FAILURE_LOG_TABLE)
    .filter(
        F.col("PipelineRunID") == PIPELINE_RUN_ID
    )
)

display(df_propagation_failure)

assert df_propagation_failure.count() == 1, (
    "Expected exactly one failure record"
)

failure_record = df_propagation_failure.first()

assert failure_record["FailureStatus"] == "FAILED"

assert failure_record["IsTestFailure"] is True

assert failure_record["BatchID"] == "TEST_BATCH"

assert failure_record["ProcessingLayer"] == "Testing"

assert (
    failure_record["TaskName"]
    == "01_Controlled_Pipeline_Failure"
)

assert failure_record["ErrorMessage"] is not None, (
    "Error message was not captured"
)

assert failure_record["ErrorMessage"].strip(), (
    "Captured error message is empty"
)

assert failure_record["ErrorMessage"] == captured_error[:4000], (
    "Persisted error differs from captured exception"
)

print("Captured error type:", failure_record["ErrorType"])

print("FAILURE ERROR CAPTURE: PASSED")
print("FAILURE AUDIT PERSISTENCE: PASSED")
print("CONTROLLED FAILURE PROPAGATION TEST: PASSED")