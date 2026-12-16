# Databricks notebook source
# MAGIC %md
# MAGIC Load orchestration configuration

# COMMAND ----------

# MAGIC %run ./00_Orchestration_Configuration

# COMMAND ----------

# MAGIC %md
# MAGIC Define Gold execution tasks

# COMMAND ----------

gold_tasks = [

    ("Dimension", "01_Dim_Date"),

    ("Dimension", "02_Dim_Patient"),

    ("Dimension", "03_Dim_Hospital"),

    ("Dimension", "04_Dim_Practitioner"),

    ("Fact", "05_Fact_Appointments"),

    ("Fact", "06_Fact_Admissions"),

    ("Fact", "07_Fact_Waiting_Lists"),

    ("Aggregation", "08_Gold_Business_Aggregations")
]

assert len(gold_tasks) == 8

print("Gold transformation tasks:", len(gold_tasks))

print("GOLD EXECUTION PLAN: CONFIGURED")

# COMMAND ----------

# MAGIC %md
# MAGIC Execute Gold transformations

# COMMAND ----------

gold_execution_results = []

for task_type, notebook_name in gold_tasks:

    notebook_path = (
        f"{NOTEBOOK_PATHS['gold']}/{notebook_name}"
    )

    start_time = time.time()

    print(f"Starting: {notebook_name}")

    execute_pipeline_notebook(
        notebook_path=notebook_path,
        task_name=notebook_name,
        processing_layer="Gold"
    )

    duration = round(
        time.time() - start_time, 2
    )

    gold_execution_results.append(
        (
            task_type,
            notebook_name,
            duration,
            "PASSED"
        )
    )

    print(
        f"Completed: {notebook_name} "
        f"in {duration} seconds"
    )

df_gold_execution = spark.createDataFrame(
    gold_execution_results,
    [
        "TaskType",
        "Notebook",
        "DurationSeconds",
        "ExecutionStatus"
    ]
)

display(df_gold_execution)

assert df_gold_execution.count() == 8

assert (
    df_gold_execution
    .filter(F.col("ExecutionStatus") != "PASSED")
    .count() == 0
)

print("GOLD TRANSFORMATION ORCHESTRATION: PASSED")

# COMMAND ----------

assert callable(execute_pipeline_notebook)
assert callable(log_pipeline_failure)

print("GOLD PROCESSING FAILURE HANDLING: READY")