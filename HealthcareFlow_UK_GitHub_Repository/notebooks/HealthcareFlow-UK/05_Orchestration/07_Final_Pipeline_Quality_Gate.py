# Databricks notebook source
# MAGIC %md
# MAGIC Load configuration

# COMMAND ----------

# MAGIC %run ./00_Orchestration_Configuration

# COMMAND ----------

# MAGIC %md
# MAGIC End-to-end record reconciliation

# COMMAND ----------

pipeline_datasets = [

    ("patients", "dim_patient"),

    ("hospitals", "dim_hospital"),

    ("practitioners", "dim_practitioner"),

    ("appointments", "fact_appointments"),

    ("admissions", "fact_admissions"),

    ("waiting_lists", "fact_waiting_lists")
]

pipeline_results = []

for dataset_name, gold_table in pipeline_datasets:

    bronze_count = spark.table(
        f"{BRONZE_DATABASE}.{dataset_name}"
    ).count()

    silver_count = spark.table(
        f"{SILVER_DATABASE}.{dataset_name}"
    ).count()

    rejected_count = spark.table(
        f"{SILVER_DATABASE}.{dataset_name}_rejected"
    ).count()

    duplicate_count = spark.table(
        f"{SILVER_DATABASE}.{dataset_name}_duplicates"
    ).count()

    gold_count = spark.table(
        f"{GOLD_DATABASE}.{gold_table}"
    ).count()

    accounted_count = (
        silver_count
        + rejected_count
        + duplicate_count
    )

    bronze_difference = (
        bronze_count - accounted_count
    )

    gold_difference = silver_count - gold_count

    status = (
        "PASSED"
        if bronze_difference == 0
        and gold_difference == 0
        else "FAILED"
    )

    pipeline_results.append(
        (
            dataset_name,
            bronze_count,
            silver_count,
            rejected_count,
            duplicate_count,
            gold_count,
            bronze_difference,
            gold_difference,
            status
        )
    )

df_pipeline_reconciliation = spark.createDataFrame(
    pipeline_results,
    [
        "Dataset",
        "BronzeRecords",
        "SilverRecords",
        "RejectedRecords",
        "DuplicateRecords",
        "GoldRecords",
        "BronzeDifference",
        "GoldDifference",
        "ValidationStatus"
    ]
)

display(df_pipeline_reconciliation)

assert df_pipeline_reconciliation.count() == 6

assert (
    df_pipeline_reconciliation
    .filter(F.col("ValidationStatus") != "PASSED")
    .count() == 0
), "End-to-end reconciliation failed"

print("END-TO-END RECORD RECONCILIATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Consolidated Silver and Gold audit checks

# COMMAND ----------

try:

    df_silver_audit = spark.table(
        f"{AUDIT_DATABASE}.silver_reconciliation"
    )

    df_gold_audit = spark.table(
        f"{AUDIT_DATABASE}.gold_quality_gate"
    )

    assert df_silver_audit.count() == 6, (
        "Incomplete Silver validation"
    )

    assert df_gold_audit.count() == 8, (
        "Incomplete Gold validation"
    )

    for layer, df_audit in [
        ("Silver", df_silver_audit),
        ("Gold", df_gold_audit)
    ]:

        failed_checks = df_audit.filter(
            F.col("ValidationStatus").isNull()
            | (F.col("ValidationStatus") != "PASSED")
        ).count()

        assert failed_checks == 0, (
            f"{layer} audit validation failed"
        )

        print(
            f"{layer.upper()} AUDIT VALIDATION: PASSED"
        )

    assert df_silver_audit.filter(
        F.col("Difference").isNull()
        | (F.col("Difference") != 0)
    ).count() == 0, "Silver reconciliation failed"

    assert df_gold_audit.filter(
        F.col("FailedChecks").isNull()
        | (F.col("FailedChecks") != 0)
        | F.col("ExpectedRecords").isNull()
        | F.col("ActualRecords").isNull()
        | (
            F.col("ExpectedRecords")
            != F.col("ActualRecords")
        )
    ).count() == 0, "Gold quality gate failed"

    print("CONSOLIDATED AUDIT VALIDATION: PASSED")

except Exception as error:

    try:

        log_pipeline_failure(
            pipeline_run_id=PIPELINE_RUN_ID,
            batch_id=BATCH_ID,
            pipeline_name=PIPELINE_NAME,
            task_name="07_Final_Pipeline_Quality_Gate",
            processing_layer="Quality Gate",
            error=error,
            is_test_failure=False
        )

    except Exception as logging_error:

        print(
            f"Failure logging unsuccessful: "
            f"{logging_error}"
        )

    print("FINAL PIPELINE QUALITY GATE: FAILED")

    raise

# COMMAND ----------

# MAGIC %md
# MAGIC Generate final pipeline summary

# COMMAND ----------

df_pipeline_summary = (
    df_pipeline_reconciliation
    .agg(

        F.count("*").alias("TotalDatasets"),

        F.sum("BronzeRecords").alias(
            "TotalBronzeRecords"
        ),

        F.sum("SilverRecords").alias(
            "TotalSilverRecords"
        ),

        F.sum("RejectedRecords").alias(
            "TotalRejectedRecords"
        ),

        F.sum("DuplicateRecords").alias(
            "TotalDuplicateRecords"
        ),

        F.sum("GoldRecords").alias(
            "TotalGoldRecords"
        ),

        F.sum(
            F.abs(F.col("BronzeDifference"))
        ).alias("TotalBronzeDifference"),

        F.sum(
            F.abs(F.col("GoldDifference"))
        ).alias("TotalGoldDifference")
    )

    .withColumn(
        "CleanRatePct",
        F.round(
            F.col("TotalSilverRecords")
            / F.col("TotalBronzeRecords") * 100,
            2
        )
    )

    .withColumn(
        "PipelineStatus",
        F.lit("PASSED")
    )

    .withColumn(
        "ProjectName",
        F.lit("HealthcareFlow UK")
    )

    .withColumn(
        "ExecutionTimestamp",
        F.current_timestamp()
    )
)

display(df_pipeline_summary)

pipeline_summary = df_pipeline_summary.first()

assert pipeline_summary["TotalBronzeDifference"] == 0

assert pipeline_summary["TotalGoldDifference"] == 0

assert (
    pipeline_summary["TotalSilverRecords"]
    == pipeline_summary["TotalGoldRecords"]
)

print("FINAL PIPELINE SUMMARY: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Persist pipeline execution audit

# COMMAND ----------

from datetime import datetime, timezone

pipeline_run_id = PIPELINE_RUN_ID

execution_timestamp = datetime.now(timezone.utc)

try:

    df_pipeline_reconciliation_audit = (
        df_pipeline_reconciliation
        .withColumn(
            "PipelineRunID",
            F.lit(pipeline_run_id)
        )
        .withColumn(
            "ExecutionTimestamp",
            F.lit(execution_timestamp)
        )
    )

    df_pipeline_execution_audit = (
        df_pipeline_summary
        .withColumn(
            "PipelineRunID",
            F.lit(pipeline_run_id)
        )
        .withColumn(
            "ExecutionTimestamp",
            F.lit(execution_timestamp)
        )
    )

    df_pipeline_reconciliation_audit.write \
        .format("delta") \
        .mode("append") \
        .saveAsTable(
            f"{AUDIT_DATABASE}.pipeline_reconciliation"
        )

    df_pipeline_execution_audit.write \
        .format("delta") \
        .mode("append") \
        .saveAsTable(
            f"{AUDIT_DATABASE}.pipeline_execution_history"
        )

    print("Pipeline Run ID:", pipeline_run_id)

    print("PIPELINE AUDIT PERSISTENCE: COMPLETED")

except Exception as error:

    try:

        log_pipeline_failure(
            pipeline_run_id=PIPELINE_RUN_ID,
            batch_id=BATCH_ID,
            pipeline_name=PIPELINE_NAME,
            task_name="Final_Audit_Persistence",
            processing_layer="Audit",
            error=error,
            is_test_failure=False
        )

    except Exception as logging_error:

        print(
            f"Failure logging unsuccessful: "
            f"{logging_error}"
        )

    print("PIPELINE AUDIT PERSISTENCE: FAILED")

    raise

# COMMAND ----------

# MAGIC %md
# MAGIC Final quality gate

# COMMAND ----------

reconciliation_audit_count = (
    spark.table(
        f"{AUDIT_DATABASE}.pipeline_reconciliation"
    )
    .filter(
        F.col("PipelineRunID") == pipeline_run_id
    )
    .count()
)

execution_audit_count = (
    spark.table(
        f"{AUDIT_DATABASE}.pipeline_execution_history"
    )
    .filter(
        F.col("PipelineRunID") == pipeline_run_id
    )
    .count()
)

assert reconciliation_audit_count == 6

assert execution_audit_count == 1

print("=" * 60)

print("HEALTHCAREFLOW UK - FINAL PIPELINE QUALITY GATE")

print("=" * 60)

print("Bronze ingestion: PASSED")

print("Silver transformations: PASSED")

print("Silver quality validation: PASSED")

print("Gold transformations: PASSED")

print("Gold quality validation: PASSED")

print("End-to-end reconciliation: PASSED")

print("Pipeline audit persistence: PASSED")

print("=" * 60)

print("FINAL PIPELINE QUALITY GATE: PASSED")

print("PIPELINE STATUS: SUCCESS")

print("APPROVED FOR BUSINESS REPORTING")

print("=" * 60)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM healthcareflow.audit.silver_reconciliation;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM healthcareflow.audit.silver_summary;

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW TABLES IN healthcareflow.audit;

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW TABLES IN healthcareflow.audit LIKE '*pipeline*';

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM healthcareflow.audit.pipeline_execution_history;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM healthcareflow.audit.pipeline_reconciliation;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM healthcareflow.audit.pipeline_execution_history;

# COMMAND ----------

assert callable(log_pipeline_failure)

assert PIPELINE_RUN_ID.strip()
assert BATCH_ID.strip()
assert PIPELINE_NAME.strip()

print("FINAL QUALITY GATE FAILURE HANDLING: READY")

# COMMAND ----------

assert callable(log_pipeline_failure)
assert PIPELINE_RUN_ID.strip()
assert BATCH_ID.strip()

print("AUDIT PERSISTENCE FAILURE HANDLING: READY")