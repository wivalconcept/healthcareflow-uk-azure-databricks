# Databricks notebook source
# MAGIC %md
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC Load Configuration
# MAGIC

# COMMAND ----------

# MAGIC %run ../00_Configuration/00_Project_Configuration

# COMMAND ----------

# MAGIC %md
# MAGIC Define Gold settings

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import *
from pyspark.sql.window import Window
from delta.tables import DeltaTable
from datetime import date, datetime, timedelta

SILVER_DATABASE = f"{CATALOG_NAME}.{SILVER_SCHEMA}"
GOLD_DATABASE = f"{CATALOG_NAME}.{GOLD_SCHEMA}"
AUDIT_DATABASE = f"{CATALOG_NAME}.{AUDIT_SCHEMA}"

REFERENCE_DATE = date(2026, 11, 30)
PROCESSING_MODE = "incremental"

DATE_DIM_START = date(2025, 1, 1)
DATE_DIM_END = date(2027, 12, 31)

TARGET_WAITING_DAYS = 126

print("GOLD CONFIGURATION: LOADED")

# COMMAND ----------

# MAGIC %md
# MAGIC Configure source and target table

# COMMAND ----------

SILVER_TABLES = {
    name: f"{SILVER_DATABASE}.{name}"
    for name in DATASETS
}

GOLD_TABLE_NAMES = [
    "dim_date",
    "dim_patient",
    "dim_hospital",
    "dim_practitioner",
    "fact_appointments",
    "fact_admissions",
    "fact_waiting_lists",
    "agg_hospital_performance",
    "agg_appointment_demand",
    "agg_inpatient_activity",
    "agg_waiting_performance"
]

GOLD_TABLES = {
    name: f"{GOLD_DATABASE}.{name}"
    for name in GOLD_TABLE_NAMES
}

assert len(SILVER_TABLES) == 6
assert len(GOLD_TABLES) == 11

print("GOLD SOURCE AND TARGET TABLES: CONFIGURED")

# COMMAND ----------

# MAGIC %md
# MAGIC Define reuseable utility functions

# COMMAND ----------

def read_silver(dataset_name):
    return spark.table(SILVER_TABLES[dataset_name])


def read_gold(table_name):
    return spark.table(GOLD_TABLES[table_name])


def generate_date_key(column_name):
    return F.date_format(
        F.col(column_name),
        "yyyyMMdd"
    ).cast("int")


def write_gold_table(df, table_name):

    df_output = (
        df
        .withColumn(
            "_gold_processed_at",
            F.current_timestamp()
        )
        .withColumn(
            "_processing_mode",
            F.lit(PROCESSING_MODE)
        )
    )

    (
        df_output.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(GOLD_TABLES[table_name])
    )

    print(f"Persisted: {GOLD_TABLES[table_name]}")


def validate_gold_key(df, key_column):

    metrics = df.agg(
        F.count("*").alias("TotalRecords"),
        F.countDistinct(key_column).alias("UniqueKeys"),
        F.count(
            F.when(F.col(key_column).isNull(), 1)
        ).alias("NullKeys")
    ).first()

    assert metrics["TotalRecords"] == metrics["UniqueKeys"]
    assert metrics["NullKeys"] == 0

    print(f"{key_column}: KEY VALIDATION PASSED")

    return metrics

# COMMAND ----------

# MAGIC %md
# MAGIC Retrieve Actual Silver Baseline

# COMMAND ----------

df_silver_baseline = spark.table(
    f"{AUDIT_DATABASE}.silver_reconciliation"
)

display(df_silver_baseline)

assert df_silver_baseline.count() == 6

assert (
    df_silver_baseline.filter(
        ~F.col("ValidationStatus").eqNullSafe("PASSED")
    ).count() == 0
)

EXPECTED_GOLD_COUNTS = {
    row["Dataset"]: row["CleanRecords"]
    for row in df_silver_baseline.collect()
}

assert set(EXPECTED_GOLD_COUNTS) == set(SILVER_TABLES)

print("SILVER BASELINE: LOADED")

# COMMAND ----------

# MAGIC %md
# MAGIC Validate Gold processing readiness

# COMMAND ----------

for dataset_name, table_name in SILVER_TABLES.items():

    assert spark.catalog.tableExists(table_name)

    actual_count = spark.table(table_name).count()

    expected_count = EXPECTED_GOLD_COUNTS[dataset_name]

    assert actual_count == expected_count

    print(f"{dataset_name}: {actual_count:,} - PASSED")


assert DATE_DIM_START <= REFERENCE_DATE <= DATE_DIM_END

print("=" * 50)

print("HEALTHCAREFLOW UK - GOLD CONFIGURATION")

print(f"Silver sources: {len(SILVER_TABLES)}")

print(f"Gold target tables: {len(GOLD_TABLES)}")

print(
    f"Total clean source records: "
    f"{sum(EXPECTED_GOLD_COUNTS.values()):,}"
)

print("=" * 50)

print("GOLD PROCESSING ENVIRONMENT: READY")