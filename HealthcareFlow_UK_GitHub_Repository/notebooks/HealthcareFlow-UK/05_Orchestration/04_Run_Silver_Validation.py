# Databricks notebook source
# MAGIC %md
# MAGIC Load orchestration configuration

# COMMAND ----------

# MAGIC %run ./00_Orchestration_Configuration

# COMMAND ----------

# MAGIC %md
# MAGIC Execute consolidated Silver validation

# COMMAND ----------

silver_validation_path = (
    f"{NOTEBOOK_PATHS['silver']}/08_Silver_Validation"
)

start_time = time.time()

print("Starting consolidated Silver validation")

execute_pipeline_notebook(
    notebook_path=silver_validation_path,
    task_name="08_Silver_Validation",
    processing_layer="Silver"
)

duration = round(
    time.time() - start_time, 2
)

print("Silver validation completed")
print(f"Execution duration: {duration} seconds")

# COMMAND ----------

# MAGIC %md
# MAGIC Validate consolidated audit results

# COMMAND ----------

df_silver_audit = spark.table(
    f"{AUDIT_DATABASE}.silver_reconciliation"
)

display(df_silver_audit)

assert df_silver_audit.count() == 6, (
    "Missing Silver dataset validation results"
)

assert df_silver_audit.filter(
    F.col("ValidationStatus") != "PASSED"
).count() == 0, "Silver dataset validation failed"

assert df_silver_audit.filter(
    F.col("Difference") != 0
).count() == 0, "Silver reconciliation failed"

print("CONSOLIDATED SILVER RECONCILIATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Display consolidated quality metrics

# COMMAND ----------

df_silver_summary = spark.table(
    f"{AUDIT_DATABASE}.silver_summary"
)

display(df_silver_summary)

summary = df_silver_summary.first()

assert summary["TotalDifference"] == 0

assert summary["ReconciliationRatePct"] == 100

print("HEALTHCAREFLOW UK")
print("SILVER VALIDATION ORCHESTRATION: PASSED")

# COMMAND ----------

assert callable(execute_pipeline_notebook)
assert callable(log_pipeline_failure)

print("SILVER VALIDATION FAILURE HANDLING: READY")