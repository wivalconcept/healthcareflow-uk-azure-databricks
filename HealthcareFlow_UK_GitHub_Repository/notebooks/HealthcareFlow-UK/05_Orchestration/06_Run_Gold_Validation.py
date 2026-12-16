# Databricks notebook source
# MAGIC %md
# MAGIC Load configuration

# COMMAND ----------

# MAGIC %run ./00_Orchestration_Configuration

# COMMAND ----------

# MAGIC %md
# MAGIC Execute Gold validation

# COMMAND ----------

gold_validation_path = (
    f"{NOTEBOOK_PATHS['gold']}/09_Gold_Validation"
)

start_time = time.time()

execute_pipeline_notebook(
    notebook_path=gold_validation_path,
    task_name="09_Gold_Validation",
    processing_layer="Gold"
)

duration = round(
    time.time() - start_time, 2
)

print(
    f"Gold validation completed "
    f"in {duration} seconds"
)

print("GOLD VALIDATION EXECUTION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Verify persisted Gold audit results

# COMMAND ----------

gold_audit_tables = [

    "gold_inventory",

    "gold_reconciliation",

    "gold_key_validation",

    "gold_fk_validation",

    "gold_grain_validation",

    "gold_measure_validation",

    "gold_privacy_validation",

    "gold_summary",

    "gold_quality_gate"
]

gold_audit_results = []

for table_name in gold_audit_tables:

    full_table_name = (
        f"{AUDIT_DATABASE}.{table_name}"
    )

    assert spark.catalog.tableExists(
        full_table_name
    ), f"Missing audit table: {table_name}"

    record_count = spark.table(
        full_table_name
    ).count()

    assert record_count > 0, (
        f"Empty audit table: {table_name}"
    )

    gold_audit_results.append(
        (
            table_name,
            record_count,
            "PASSED"
        )
    )

df_gold_audit_verification = spark.createDataFrame(
    gold_audit_results,
    [
        "AuditTable",
        "RecordCount",
        "PersistenceStatus"
    ]
)

display(df_gold_audit_verification)

assert df_gold_audit_verification.count() == 9

print("GOLD AUDIT PERSISTENCE: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Display the Gold quality gate

# COMMAND ----------

df_gold_quality_gate = spark.table(
    f"{AUDIT_DATABASE}.gold_quality_gate"
)

display(df_gold_quality_gate)

df_gold_summary = spark.table(
    f"{AUDIT_DATABASE}.gold_summary"
)

display(df_gold_summary)

# COMMAND ----------

# MAGIC %md
# MAGIC Enforce persisted validation results

# COMMAND ----------

expected_gold_audits = set(gold_audit_tables) - {
    "gold_quality_gate"
}

actual_gold_audits = {
    row["AuditTable"]
    for row in df_gold_quality_gate
    .select("AuditTable")
    .collect()
}

assert actual_gold_audits == expected_gold_audits, (
    "Gold validation inventory mismatch"
)

assert df_gold_quality_gate.count() == len(
    expected_gold_audits
), "Missing or duplicate validation categories"

failed_gold_checks = (
    df_gold_quality_gate
    .filter(
        F.col("ValidationStatus").isNull()
        | (F.col("ValidationStatus") != "PASSED")
        | F.col("FailedChecks").isNull()
        | (F.col("FailedChecks") != 0)
        | F.col("ExpectedRecords").isNull()
        | F.col("ActualRecords").isNull()
        | (
            F.col("ExpectedRecords")
            != F.col("ActualRecords")
        )
    )
)

assert failed_gold_checks.count() == 0, (
    "Gold quality gate failed"
)

assert df_gold_summary.count() == 1, (
    "Invalid Gold executive summary"
)

print("=" * 55)

print("HEALTHCAREFLOW UK - GOLD ORCHESTRATION")

print("=" * 55)

print("Gold audit inventory: PASSED")

print("Gold record reconciliation: PASSED")

print("Gold validation checks: PASSED")

print("Gold executive summary: PASSED")

print("=" * 55)

print("GOLD QUALITY GATE: PASSED")

print("GOLD VALIDATION ORCHESTRATION: PASSED")

print("APPROVED FOR REPORTING")

# COMMAND ----------

assert callable(execute_pipeline_notebook)
assert callable(log_pipeline_failure)

print("GOLD VALIDATION FAILURE HANDLING: READY")