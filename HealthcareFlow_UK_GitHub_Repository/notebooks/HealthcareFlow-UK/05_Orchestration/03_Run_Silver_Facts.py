# Databricks notebook source
# MAGIC %md
# MAGIC Load orchestration configuration

# COMMAND ----------

# MAGIC %run ./00_Orchestration_Configuration

# COMMAND ----------

# MAGIC %md
# MAGIC Define fact execution sequence

# COMMAND ----------

silver_fact_tasks = [
    ("appointments", "05_Silver_Appointments"),
    ("admissions", "06_Silver_Admissions"),
    ("waiting_lists", "07_Silver_Waiting_Lists")
]

print("SILVER FACT EXECUTION PLAN")

for position, (dataset, notebook) in enumerate(
    silver_fact_tasks, start=1
):
    print(f"{position}. {dataset}: {notebook}")

# COMMAND ----------

# MAGIC %md
# MAGIC Execute Silver fact notebooks

# COMMAND ----------

fact_execution_results = []

for dataset_name, notebook_name in silver_fact_tasks:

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

    fact_execution_results.append((
        dataset_name,
        notebook_name,
        duration,
        "PASSED"
    ))

    print(
        f"Completed: {dataset_name} "
        f"in {duration} seconds"
    )

df_fact_execution = spark.createDataFrame(
    fact_execution_results,
    [
        "Dataset",
        "Notebook",
        "DurationSeconds",
        "ExecutionStatus"
    ]
)

display(df_fact_execution)

print("SILVER FACT EXECUTION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Validate persisted fact records

# COMMAND ----------

fact_validation_results = []

for dataset_name, _ in silver_fact_tasks:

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

    fact_validation_results.append((
        dataset_name,
        bronze_count,
        clean_count,
        rejected_count,
        duplicate_count,
        difference,
        "PASSED" if difference == 0 else "FAILED"
    ))

df_fact_validation = spark.createDataFrame(
    fact_validation_results,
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

display(df_fact_validation)

assert df_fact_validation.filter(
    F.col("ValidationStatus") != "PASSED"
).count() == 0, "Silver fact reconciliation failed"

print("SILVER FACT ORCHESTRATION: PASSED")

# COMMAND ----------

assert callable(execute_pipeline_notebook)
assert callable(log_pipeline_failure)

print("SILVER FACT FAILURE HANDLING: READY")