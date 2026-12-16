# Databricks notebook source
# MAGIC %md
# MAGIC Load project configuration

# COMMAND ----------

# MAGIC %run ../00_Configuration/00_Project_Configuration

# COMMAND ----------

# MAGIC %md
# MAGIC Load monitoring tables

# COMMAND ----------

from pyspark.sql import functions as F

AUDIT_DATABASE = f"{CATALOG_NAME}.{AUDIT_SCHEMA}"

df_health = spark.table(
    f"{AUDIT_DATABASE}.pipeline_health_monitoring"
)

df_failures = spark.table(
    f"{AUDIT_DATABASE}.pipeline_failure_log"
)

print("OPERATIONAL MONITORING TABLES: LOADED")

# COMMAND ----------

# MAGIC %md
# MAGIC Execution health summary

# COMMAND ----------

df_operational_health = df_health.agg(

    F.count("*").alias("TotalAuditEntries"),

    F.countDistinct("PipelineRunID")
    .alias("DistinctRunIDs"),

    F.count(
        F.when(F.col("HealthStatus") == "HEALTHY", 1)
    ).alias("HealthyExecutions"),

    F.count(
        F.when(F.col("HealthStatus") == "WARNING", 1)
    ).alias("WarningExecutions"),

    F.count(
        F.when(F.col("HealthStatus") == "CRITICAL", 1)
    ).alias("CriticalExecutions"),

    F.round(
        F.avg("CleanRatePct"), 2
    ).alias("AverageCleanRatePct")
)

display(df_operational_health)

print("OPERATIONAL HEALTH SUMMARY: COMPLETED")

# COMMAND ----------

# MAGIC %md
# MAGIC Failure monitoring summary

# COMMAND ----------

df_failure_summary = df_failures.agg(

    F.count("*").alias("TotalLoggedFailures"),

    F.count(
        F.when(F.col("IsTestFailure") == True, 1)
    ).alias("ControlledTestFailures"),

    F.count(
        F.when(F.col("IsTestFailure") == False, 1)
    ).alias("OperationalFailures"),

    F.count(
        F.when(F.col("IsTestFailure").isNull(), 1)
    ).alias("UnclassifiedFailures"),

    F.max("FailureTimestamp")
    .alias("LatestLoggedFailure")
)

display(df_failure_summary)

print("FAILURE MONITORING SUMMARY: COMPLETED")

# COMMAND ----------

# MAGIC %md
# MAGIC Consolidate operational monitoring

# COMMAND ----------

df_operational_summary = (
    df_operational_health
    .crossJoin(df_failure_summary)
    .withColumn(
        "MonitoringTimestamp",
        F.current_timestamp()
    )
    .withColumn(
        "ProjectName",
        F.lit(PROJECT_NAME)
    )
)

display(df_operational_summary)

(
    df_operational_summary.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(
        f"{AUDIT_DATABASE}.operational_monitoring_summary"
    )
)

print("OPERATIONAL MONITORING SUMMARY: PERSISTED")

# COMMAND ----------

# MAGIC %md
# MAGIC Final validation

# COMMAND ----------

df_monitoring_readback = spark.table(
    f"{AUDIT_DATABASE}.operational_monitoring_summary"
)

assert df_monitoring_readback.count() == 1

summary = df_monitoring_readback.first()

assert summary["TotalAuditEntries"] == (
    summary["HealthyExecutions"]
    + summary["WarningExecutions"]
    + summary["CriticalExecutions"]
)

assert summary["TotalLoggedFailures"] == (
    summary["ControlledTestFailures"]
    + summary["OperationalFailures"]
    + summary["UnclassifiedFailures"]
)

assert summary["ControlledTestFailures"] >= 2

display(df_monitoring_readback)

print("OPERATIONAL MONITORING VALIDATION: PASSED")
print("STEP 18 - MONITORING: COMPLETED")