# Databricks notebook source
# MAGIC %md
# MAGIC Load project configuration

# COMMAND ----------

# MAGIC %run ../00_Configuration/00_Project_Configuration

# COMMAND ----------

# MAGIC %md
# MAGIC Import libraries

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import *
from pyspark.sql.window import Window
from delta.tables import DeltaTable
from datetime import date, datetime

print("SILVER LIBRARIES: LOADED")

# COMMAND ----------

# MAGIC %md
# MAGIC Define Silver settings
# MAGIC

# COMMAND ----------

BRONZE_DATABASE = f"{CATALOG_NAME}.{BRONZE_SCHEMA}"

SILVER_DATABASE = f"{CATALOG_NAME}.{SILVER_SCHEMA}"

AUDIT_DATABASE = f"{CATALOG_NAME}.{AUDIT_SCHEMA}"

REFERENCE_DATE = date(2026, 11, 30)

dbutils.widgets.dropdown(
    "processing_mode",
    "initial",
    ["initial", "incremental"]
)

PROCESSING_MODE = dbutils.widgets.get(
    "processing_mode"
)

print(f"Processing mode: {PROCESSING_MODE}")

VALID_GENDERS = [
    "Male", "Female", "Unknown"
]

VALID_BLOOD_GROUPS = [
    "A+", "A-", "B+", "B-",
    "AB+", "AB-", "O+", "O-"
]

VALID_PATIENT_STATUSES = [
    "Active", "Inactive"
]

VALID_APPOINTMENT_STATUSES = [
    "Completed", "Cancelled", "No Show"
]

VALID_ADMISSION_STATUSES = [
    "Admitted", "Discharged"
]

VALID_REFERRAL_STATUSES = [
    "Waiting", "Treated", "Cancelled"
]

VALID_PRIORITIES = [
    "Routine", "Urgent"
]

TARGET_WAITING_DAYS = 126

print(f"Bronze database: {BRONZE_DATABASE}")
print(f"Silver database: {SILVER_DATABASE}")
print(f"Audit database: {AUDIT_DATABASE}")
print(f"Reference date: {REFERENCE_DATE}")
print(f"Processing mode: {PROCESSING_MODE}")

# COMMAND ----------

# MAGIC %md
# MAGIC Define metadata-driven Silver configuration

# COMMAND ----------

SILVER_CONFIG = {}

for dataset_name, settings in DATASETS.items():

    SILVER_CONFIG[dataset_name] = {

        "primary_key": settings["primary_key"],

        "bronze_table":
            f"{BRONZE_DATABASE}.{dataset_name}",

        "silver_table":
            f"{SILVER_DATABASE}.{dataset_name}",

        "rejected_table":
            f"{SILVER_DATABASE}.{dataset_name}_rejected",

        "duplicate_table":
            f"{SILVER_DATABASE}.{dataset_name}_duplicates"
    }

print("SILVER DATASET CONFIGURATION: CREATED")

# COMMAND ----------

# MAGIC %md
# MAGIC Validate actual Bronze availability

# COMMAND ----------

silver_configuration_results = []

for dataset_name, config in SILVER_CONFIG.items():

    table_exists = spark.catalog.tableExists(
        config["bronze_table"]
    )

    assert table_exists, (
        f"Missing Bronze table: {dataset_name}"
    )

    df = spark.table(config["bronze_table"])

    actual_count = df.count()

    assert config["primary_key"] in df.columns

    silver_configuration_results.append((
        dataset_name,
        config["primary_key"],
        actual_count,
        config["silver_table"],
        "PASSED"
    ))

df_silver_configuration = spark.createDataFrame(
    silver_configuration_results,
    [
        "Dataset",
        "PrimaryKey",
        "ActualBronzeRecords",
        "SilverTarget",
        "Status"
    ]
)

display(df_silver_configuration)

print("SILVER CONFIGURATION VALIDATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Validate the initial processing baseline

# COMMAND ----------

expected_datasets = len(DATASETS)

actual_datasets = df_silver_configuration.count()

assert actual_datasets == expected_datasets, (
    "Dataset configuration mismatch"
)

actual_bronze_records = (
    df_silver_configuration

    .agg(
        F.sum("ActualBronzeRecords")
        .alias("TotalRecords")
    )

    .first()["TotalRecords"]
)

invalid_datasets = (
    df_silver_configuration

   .filter(~F.col("Status").eqNullSafe("PASSED"))

    .count()
)

assert invalid_datasets == 0, (
    "One or more Bronze datasets are not ready"
)

print(f"Processing mode: {PROCESSING_MODE}")

print(f"Configured datasets: {expected_datasets}")

print(f"Available datasets: {actual_datasets}")

print(f"Total Bronze records: {actual_bronze_records}")

print("SILVER CONFIGURATION VALIDATION: PASSED")

# COMMAND ----------

display(df_silver_configuration)

display(
    df_silver_configuration
    .groupBy("Status")
    .count()
)

print(f"Processing mode: {PROCESSING_MODE}")

# COMMAND ----------

# MAGIC %md
# MAGIC

# COMMAND ----------

