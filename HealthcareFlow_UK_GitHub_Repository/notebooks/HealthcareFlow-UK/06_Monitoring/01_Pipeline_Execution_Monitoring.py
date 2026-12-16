# Databricks notebook source
# MAGIC %md
# MAGIC Load project configuration

# COMMAND ----------

# MAGIC %run ../00_Configuration/00_Project_Configuration

# COMMAND ----------

# MAGIC %md
# MAGIC Monitoring configuration

# COMMAND ----------

from pyspark.sql import functions as F
from datetime import datetime, timezone

AUDIT_DATABASE = f"{CATALOG_NAME}.{AUDIT_SCHEMA}"

PIPELINE_HISTORY_TABLE = (
    f"{AUDIT_DATABASE}.pipeline_execution_history"
)

PIPELINE_RECONCILIATION_TABLE = (
    f"{AUDIT_DATABASE}.pipeline_reconciliation"
)

MONITORING_TIMESTAMP = datetime.now(timezone.utc)

print("Project:", PROJECT_NAME)
print("Audit database:", AUDIT_DATABASE)
print("Monitoring timestamp:", MONITORING_TIMESTAMP)

print("MONITORING CONFIGURATION: LOADED")

# COMMAND ----------

# MAGIC %md
# MAGIC Load existing pipeline audit records

# COMMAND ----------

df_pipeline_history = spark.table(
    PIPELINE_HISTORY_TABLE
)

df_pipeline_reconciliation = spark.table(
    PIPELINE_RECONCILIATION_TABLE
)

print(
    "Execution history records:",
    df_pipeline_history.count()
)

print(
    "Reconciliation records:",
    df_pipeline_reconciliation.count()
)

df_pipeline_history.printSchema()

display(df_pipeline_history)

print("PIPELINE AUDIT DATA: LOADED")

# COMMAND ----------

# MAGIC %md
# MAGIC Inspect execution metadata

# COMMAND ----------

df_pipeline_history.printSchema()

print("\nAvailable columns:")

for column in df_pipeline_history.columns:
    print(column)

# COMMAND ----------

# MAGIC %md
# MAGIC Validate historical reconciliation

# COMMAND ----------

df_execution_monitoring = (
    df_pipeline_history

    .withColumn(
        "UnaccountedRecords",
        F.col("TotalBronzeRecords") - (
            F.col("TotalSilverRecords") +
            F.col("TotalRejectedRecords") +
            F.col("TotalDuplicateRecords")
        )
    )

    .withColumn(
        "SilverGoldDifference",
        F.col("TotalSilverRecords") -
        F.col("TotalGoldRecords")
    )

    .withColumn(
        "CleanRatePct",
        F.round(
            F.col("TotalSilverRecords") /
            F.col("TotalBronzeRecords") * 100,
            2
        )
    )

    .withColumn(
        "ReconciliationStatus",
        F.when(
            (F.col("UnaccountedRecords") == 0) &
            (F.col("SilverGoldDifference") == 0),
            "PASSED"
        ).otherwise("FAILED")
    )
)

display(df_execution_monitoring)

print("PIPELINE RECONCILIATION MONITORING: COMPLETED")

# COMMAND ----------

# MAGIC %md
# MAGIC Generate pipeline health status

# COMMAND ----------

df_pipeline_health = (

    df_execution_monitoring

    .withColumn(
        "HealthStatus",
        F.when(
            F.col("PipelineStatus").isNull() |
            (F.upper(F.trim(F.col("PipelineStatus"))) != "SUCCESS"),
            "CRITICAL"
        )
        .when(
            F.col("ReconciliationStatus") != "PASSED",
            "CRITICAL"
        )
        .when(
            F.col("CleanRatePct").isNull(),
            "CRITICAL"
        )
        .when(
            F.col("CleanRatePct") < 95,
            "WARNING"
        )
        .otherwise("HEALTHY")
    )

    .select(
        "PipelineRunID",
        "ExecutionTimestamp",
        "PipelineStatus",
        "TotalDatasets",
        "TotalBronzeRecords",
        "TotalSilverRecords",
        "TotalGoldRecords",
        "CleanRatePct",
        "UnaccountedRecords",
        "SilverGoldDifference",
        "ReconciliationStatus",
        "HealthStatus"
    )

    .orderBy(F.desc("ExecutionTimestamp"))
)

display(df_pipeline_health)

print("PIPELINE HEALTH MONITORING: COMPLETED")

# COMMAND ----------

# MAGIC %md
# MAGIC Generate monitoring summary

# COMMAND ----------

df_pipeline_health = (

    df_execution_monitoring

    .withColumn(
        "HealthStatus",
        F.when(
            F.col("PipelineStatus").isNull() |
            ~F.upper(
                F.trim(F.col("PipelineStatus"))
            ).isin("PASSED", "SUCCESS", "SUCCEEDED"),
            "CRITICAL"
        )
        .when(
            F.col("ReconciliationStatus") != "PASSED",
            "CRITICAL"
        )
        .when(
            F.col("CleanRatePct").isNull(),
            "CRITICAL"
        )
        .when(
            F.col("CleanRatePct") < 95,
            "WARNING"
        )
        .otherwise("HEALTHY")
    )

    .select(
        "PipelineRunID",
        "ExecutionTimestamp",
        "PipelineStatus",
        "TotalDatasets",
        "TotalBronzeRecords",
        "TotalSilverRecords",
        "TotalGoldRecords",
        "CleanRatePct",
        "UnaccountedRecords",
        "SilverGoldDifference",
        "ReconciliationStatus",
        "HealthStatus"
    )

    .orderBy(F.desc("ExecutionTimestamp"))
)

display(df_pipeline_health)

print("PIPELINE HEALTH MONITORING: COMPLETED")

# COMMAND ----------

# MAGIC %md
# MAGIC Persist pipeline health monitoring

# COMMAND ----------

df_pipeline_health_output = (
    df_pipeline_health
    .withColumn(
        "MonitoringTimestamp",
        F.current_timestamp()
    )
)

(
    df_pipeline_health_output.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(
        f"{AUDIT_DATABASE}.pipeline_health_monitoring"
    )
)

print("PIPELINE HEALTH MONITORING: PERSISTED")

# COMMAND ----------

# MAGIC %md
# MAGIC Persist monitoring summary

# COMMAND ----------

(
    df_health_summary
    .withColumn(
        "MonitoringTimestamp",
        F.current_timestamp()
    )
    .write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(
        f"{AUDIT_DATABASE}.pipeline_health_summary"
    )
)

print("PIPELINE HEALTH SUMMARY: PERSISTED")

# COMMAND ----------

# MAGIC %md
# MAGIC Validate monitoring persistence

# COMMAND ----------

df_health_readback = spark.table(
    f"{AUDIT_DATABASE}.pipeline_health_monitoring"
)

df_summary_readback = spark.table(
    f"{AUDIT_DATABASE}.pipeline_health_summary"
)

assert (
    df_health_readback.count()
    == df_pipeline_history.count()
), "Monitoring record count mismatch"

assert (
    df_summary_readback
    .agg(F.sum("AuditEntries"))
    .first()[0]
    == df_health_readback.count()
), "Monitoring summary mismatch"

display(df_summary_readback)

print("MONITORING PERSISTENCE: PASSED")
print("PIPELINE EXECUTION MONITORING: COMPLETED")