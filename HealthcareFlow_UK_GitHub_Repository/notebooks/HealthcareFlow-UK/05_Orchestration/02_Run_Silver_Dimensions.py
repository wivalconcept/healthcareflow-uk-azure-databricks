# Databricks notebook source
# MAGIC %md
# MAGIC Load orchestration configuration

# COMMAND ----------

# MAGIC %run ./00_Orchestration_Configuration

# COMMAND ----------

# MAGIC %md
# MAGIC Define dimension execution sequence

# COMMAND ----------

silver_dimension_tasks = [
    ("patients", "02_Silver_Patients"),
    ("hospitals", "03_Silver_Hospitals"),
    ("practitioners", "04_Silver_Practitioners")
]

print("SILVER DIMENSION EXECUTION PLAN")

for position, (dataset, notebook) in enumerate(
    silver_dimension_tasks, start=1
):
    print(f"{position}. {dataset}: {notebook}")

# COMMAND ----------

# MAGIC %md
# MAGIC Execute Silver dimension notebooks

# COMMAND ----------

dimension_execution_results = []

for dataset_name, notebook_name in silver_dimension_tasks:

    notebook_path = (
        f"{NOTEBOOK_PATHS['silver']}/{notebook_name}"
    )

    start_time = time.time()

    print(f"Starting: {dataset_name}")

    execute_pipeline_notebook(
        notebook_path=notebook_path,
        task_name=notebook_name,
        processing_layer="Silver"
    )

    duration = round(
        time.time() - start_time, 2
    )

    dimension_execution_results.append((
        dataset_name,
        notebook_name,
        duration,
        "PASSED"
    ))

    print(
        f"Completed: {dataset_name} "
        f"in {duration} seconds"
    )

df_dimension_execution = spark.createDataFrame(
    dimension_execution_results,
    [
        "Dataset",
        "Notebook",
        "DurationSeconds",
        "ExecutionStatus"
    ]
)

display(df_dimension_execution)

print("SILVER DIMENSION EXECUTION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Validate persisted dimension records

# COMMAND ----------

dimension_validation_results = []

for dataset_name, _ in silver_dimension_tasks:

    bronze_count = spark.table(
        f"{BRONZE_DATABASE}.{dataset_name}"
    ).count()

    clean_count = spark.table(
        f"{SILVER_DATABASE}.{dataset_name}"
    ).count()

    rejected_count = spark.table(
        f"{SILVER_DATABASE}.{dataset_name}_rejected"
    ).count()

    duplicate_count = spark.table(
        f"{SILVER_DATABASE}.{dataset_name}_duplicates"
    ).count()

    difference = bronze_count - (
        clean_count + rejected_count + duplicate_count
    )

    dimension_validation_results.append((
        dataset_name,
        bronze_count,
        clean_count,
        rejected_count,
        duplicate_count,
        difference,
        "PASSED" if difference == 0 else "FAILED"
    ))

df_dimension_validation = spark.createDataFrame(
    dimension_validation_results,
    [
        "Dataset",
        "BronzeRecords",
        "CleanRecords",
        "RejectedRecords",
        "DuplicateRecords",
        "Difference",
        "ValidationStatus"
    ]
)

display(df_dimension_validation)

assert df_dimension_validation.filter(
    F.col("ValidationStatus") != "PASSED"
).count() == 0, "Silver dimension reconciliation failed"

print("SILVER DIMENSION ORCHESTRATION: PASSED")

# COMMAND ----------

assert callable(execute_pipeline_notebook)
assert callable(log_pipeline_failure)

print("SILVER DIMENSION FAILURE HANDLING: READY")