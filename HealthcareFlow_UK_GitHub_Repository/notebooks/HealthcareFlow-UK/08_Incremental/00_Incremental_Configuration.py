# Databricks notebook source
# MAGIC %md
# MAGIC Load Configuration

# COMMAND ----------

# MAGIC %run ../00_Configuration/00_Project_Configuration

# COMMAND ----------

# MAGIC %md
# MAGIC Import libraries and define processing parameters

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import *
from pyspark.sql.window import Window
from delta.tables import DeltaTable

from datetime import date, datetime, timedelta
import random

PROCESSING_MODE = "incremental"

BATCH_ID = "BATCH_002"

REFERENCE_DATE = date(2026, 11, 30)

INCREMENTAL_RANDOM_SEED = 84

TARGET_WAITING_DAYS = 126

BRONZE_DATABASE = f"{CATALOG_NAME}.{BRONZE_SCHEMA}"

SILVER_DATABASE = f"{CATALOG_NAME}.{SILVER_SCHEMA}"

GOLD_DATABASE = f"{CATALOG_NAME}.{GOLD_SCHEMA}"

AUDIT_DATABASE = f"{CATALOG_NAME}.{AUDIT_SCHEMA}"

UPSTREAM_PATH = f"/Volumes/{CATALOG_NAME}/{RAW_SCHEMA}/upstream_files"

BRONZE_CHECKPOINT_PATH = f"{CHECKPOINT_PATH}/bronze"

SCHEMA_STORAGE_PATH = f"{CHECKPOINT_PATH}/schemas"

print("INCREMENTAL PARAMETERS: CONFIGURED")

# COMMAND ----------

# MAGIC %md
# MAGIC Define incremental batch volumes

# COMMAND ----------

INCREMENTAL_BATCH = {

    "patients": {
        "new_records": 200,
        "updated_records": 50
    },

    "hospitals": {
        "new_records": 0,
        "updated_records": 5
    },

    "practitioners": {
        "new_records": 20,
        "updated_records": 20
    },

    "appointments": {
        "new_records": 2000,
        "updated_records": 100
    },

    "admissions": {
        "new_records": 1000,
        "updated_records": 100
    },

    "waiting_lists": {
        "new_records": 500,
        "updated_records": 100
    }
}

INITIAL_BRONZE_COUNTS = {

    "patients": 5050,

    "hospitals": 30,

    "practitioners": 500,

    "appointments": 30150,

    "admissions": 15100,

    "waiting_lists": 10100
}

INITIAL_DUPLICATE_COUNTS = {

    "patients": 50,

    "hospitals": 0,

    "practitioners": 0,

    "appointments": 150,

    "admissions": 100,

    "waiting_lists": 100
}

print("INCREMENTAL BATCH VOLUMES: CONFIGURED")

# COMMAND ----------

# MAGIC %md
# MAGIC Build reusable dataset configuration

# COMMAND ----------

INCREMENTAL_CONFIG = {}

for dataset_name, settings in DATASETS.items():

    batch_settings = INCREMENTAL_BATCH[dataset_name]

    new_records = batch_settings["new_records"]

    updated_records = batch_settings["updated_records"]

    INCREMENTAL_CONFIG[dataset_name] = {

        "format": settings["format"],

        "primary_key": settings["primary_key"],

        "upstream_path":
            f"{UPSTREAM_PATH}/{dataset_name}/incremental",

        "landing_path":
            f"{SOURCE_PATH}/{dataset_name}/incremental",

        "checkpoint_path":
            f"{BRONZE_CHECKPOINT_PATH}/{dataset_name}",

        "schema_path":
            f"{SCHEMA_STORAGE_PATH}/{dataset_name}",

        "bronze_table":
            f"{BRONZE_DATABASE}.{dataset_name}",

        "silver_table":
            f"{SILVER_DATABASE}.{dataset_name}",

        "rejected_table":
            f"{SILVER_DATABASE}.{dataset_name}_rejected",

        "duplicate_table":
            f"{SILVER_DATABASE}.{dataset_name}_duplicates",

        "initial_bronze_count":
            INITIAL_BRONZE_COUNTS[dataset_name],

        "new_records":
            new_records,

        "updated_records":
            updated_records,

        "incremental_records":
            new_records + updated_records,

        "expected_bronze_count":
            INITIAL_BRONZE_COUNTS[dataset_name]
            + new_records
            + updated_records
    }

print("INCREMENTAL DATASET CONFIGURATION: CREATED")

# COMMAND ----------

# MAGIC %md
# MAGIC Generate expected batch reconciliation

# COMMAND ----------

batch_results = []

for dataset_name, config in INCREMENTAL_CONFIG.items():

    batch_results.append((

        dataset_name,

        config["initial_bronze_count"],

        config["new_records"],

        config["updated_records"],

        config["incremental_records"],

        config["expected_bronze_count"]
    ))

df_incremental_plan = spark.createDataFrame(

    batch_results,

    [
        "Dataset",
        "InitialBronzeRecords",
        "NewRecords",
        "UpdatedRecords",
        "IncrementalRecords",
        "ExpectedBronzeRecords"
    ]
)

display(df_incremental_plan)

df_incremental_summary = df_incremental_plan.agg(

    F.sum("InitialBronzeRecords").alias("InitialRecords"),

    F.sum("NewRecords").alias("NewRecords"),

    F.sum("UpdatedRecords").alias("UpdatedRecords"),

    F.sum("IncrementalRecords").alias("IncrementalRecords"),

    F.sum("ExpectedBronzeRecords").alias("ExpectedBronzeRecords")
)

display(df_incremental_summary)

summary = df_incremental_summary.first()

assert summary["InitialRecords"] == 60930

assert summary["NewRecords"] == 3720

assert summary["UpdatedRecords"] == 375

assert summary["IncrementalRecords"] == 4095

assert summary["ExpectedBronzeRecords"] == 65025

print("INCREMENTAL BATCH PLAN: VALIDATED")

# COMMAND ----------

# MAGIC %md
# MAGIC Validate storage, tables and existing checkpoints

# COMMAND ----------

environment_results = []

for dataset_name, config in INCREMENTAL_CONFIG.items():

    upstream_exists = True

    landing_exists = True

    checkpoint_exists = True

    try:

        dbutils.fs.ls(config["upstream_path"])

    except Exception:

        upstream_exists = False

    try:

        dbutils.fs.ls(config["landing_path"])

    except Exception:

        landing_exists = False

    try:

        checkpoint_files = dbutils.fs.ls(
            config["checkpoint_path"]
        )

        checkpoint_exists = len(checkpoint_files) > 0

    except Exception:

        checkpoint_exists = False

    bronze_exists = spark.catalog.tableExists(
        config["bronze_table"]
    )

    silver_exists = spark.catalog.tableExists(
        config["silver_table"]
    )

    status = (

        "PASSED"

        if all([

            upstream_exists,

            landing_exists,

            checkpoint_exists,

            bronze_exists,

            silver_exists
        ])

        else "FAILED"
    )

    environment_results.append((

        dataset_name,

        upstream_exists,

        landing_exists,

        checkpoint_exists,

        bronze_exists,

        silver_exists,

        status
    ))

df_incremental_environment = spark.createDataFrame(

    environment_results,

    [
        "Dataset",
        "UpstreamExists",
        "LandingExists",
        "CheckpointExists",
        "BronzeExists",
        "SilverExists",
        "ValidationStatus"
    ]
)

display(df_incremental_environment)

assert (

    df_incremental_environment

    .filter(F.col("ValidationStatus") != "PASSED")

    .count() == 0
)

print("INCREMENTAL STORAGE: VERIFIED")

print("EXISTING CHECKPOINTS: VERIFIED")

print("INCREMENTAL ENVIRONMENT: READY")