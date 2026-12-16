# Databricks notebook source
# MAGIC %md
# MAGIC Load orchestration configuration

# COMMAND ----------

# MAGIC %run ./00_Orchestration_Configuration

# COMMAND ----------

# MAGIC %md
# MAGIC Execute Bronze ingestion

# COMMAND ----------

bronze_start_time = time.time()

bronze_result = execute_pipeline_notebook(
    notebook_path=(
        f"{NOTEBOOK_PATHS['bronze']}/01_Bronze_Auto_Loader"
    ),
    task_name="01_Run_Bronze",
    processing_layer="Bronze"
)

bronze_duration = round(
    time.time() - bronze_start_time, 2
)

print("Bronze execution completed")
print("Execution duration:", bronze_duration, "seconds")

# COMMAND ----------

# MAGIC %md
# MAGIC Validate persisted Bronze tables

# COMMAND ----------

bronze_validation_results = []

for dataset_name in DATASETS:

    table_name = f"{BRONZE_DATABASE}.{dataset_name}"

    assert spark.catalog.tableExists(table_name), (
        f"Missing Bronze table: {table_name}"
    )

    df_bronze = spark.table(table_name)

    record_count = df_bronze.count()

    rescued_count = df_bronze.filter(
        F.col("_rescued_data").isNotNull()
    ).count()

    passed = (
        record_count > 0
        and rescued_count == 0
    )

    bronze_validation_results.append((
        dataset_name,
        record_count,
        rescued_count,
        "PASSED" if passed else "FAILED"
    ))

df_bronze_orchestration = spark.createDataFrame(
    bronze_validation_results,
    [
        "Dataset",
        "BronzeRecords",
        "RescuedRecords",
        "ValidationStatus"
    ]
)

display(df_bronze_orchestration)

assert (
    df_bronze_orchestration
    .filter(F.col("ValidationStatus") != "PASSED")
    .count() == 0
), "Bronze orchestration validation failed"

print("BRONZE ORCHESTRATION: PASSED")

# COMMAND ----------



# COMMAND ----------

assert callable(execute_pipeline_notebook)
assert callable(log_pipeline_failure)

print("BRONZE FAILURE HANDLING INTEGRATION: READY")