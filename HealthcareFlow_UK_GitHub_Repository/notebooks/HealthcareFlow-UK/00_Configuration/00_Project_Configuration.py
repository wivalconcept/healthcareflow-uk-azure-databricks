# Databricks notebook source
# MAGIC %md
# MAGIC Project settings

# COMMAND ----------

# HealthcareFlow UK - Project Configuration

PROJECT_NAME = "HealthcareFlow UK"
ENVIRONMENT = "Development"
CATALOG_NAME = "healthcareflow"

BASE_COUNTRY = "United Kingdom"
TIMEZONE = "UTC"
RANDOM_SEED = 42

DATA_CLASSIFICATION = "Synthetic Healthcare Data"

spark.conf.set("spark.sql.session.timeZone", TIMEZONE)

# COMMAND ----------

# MAGIC %md
# MAGIC Unity Catalog schemas

# COMMAND ----------

RAW_SCHEMA = "raw"
BRONZE_SCHEMA = "bronze"
SILVER_SCHEMA = "silver"
GOLD_SCHEMA = "gold"
AUDIT_SCHEMA = "audit"
SANDBOX_SCHEMA = "sandbox"

SCHEMAS = [
    RAW_SCHEMA,
    BRONZE_SCHEMA,
    SILVER_SCHEMA,
    GOLD_SCHEMA,
    AUDIT_SCHEMA,
    SANDBOX_SCHEMA
]

# COMMAND ----------

# MAGIC %md
# MAGIC Storage configuration

# COMMAND ----------

STORAGE_ACCOUNT = "REPLACE_WITH_STORAGE_ACCOUNT"
CONTAINER_NAME = "REPLACE_WITH_CONTAINER"

assert STORAGE_ACCOUNT != "REPLACE_WITH_STORAGE_ACCOUNT", "Configure your storage account"
assert CONTAINER_NAME != "REPLACE_WITH_CONTAINER", "Configure your ADLS container"

BASE_STORAGE_PATH = (
    f"abfss://{CONTAINER_NAME}@"
    f"{STORAGE_ACCOUNT}.dfs.core.windows.net"
)

PROJECT_STORAGE_PATH = f"{BASE_STORAGE_PATH}/healthcareflow"

UPSTREAM_STORAGE_PATH = f"{PROJECT_STORAGE_PATH}/upstream"
LANDING_STORAGE_PATH = f"{PROJECT_STORAGE_PATH}/landing"
MANAGED_STORAGE_PATH = f"{PROJECT_STORAGE_PATH}/managed"

SOURCE_VOLUME = "source_files"
CHECKPOINT_VOLUME = "checkpoints"

SOURCE_PATH = f"/Volumes/{CATALOG_NAME}/{RAW_SCHEMA}/{SOURCE_VOLUME}"

CHECKPOINT_PATH = (
    f"/Volumes/{CATALOG_NAME}/{RAW_SCHEMA}/{CHECKPOINT_VOLUME}"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Dataset configuration

# COMMAND ----------

DATASETS = {
    "patients": {
        "format": "csv",
        "records": 5000,
        "primary_key": "PatientID"
    },
    "hospitals": {
        "format": "csv",
        "records": 30,
        "primary_key": "HospitalID"
    },
    "practitioners": {
        "format": "parquet",
        "records": 500,
        "primary_key": "PractitionerID"
    },
    "appointments": {
        "format": "json",
        "records": 30000,
        "primary_key": "AppointmentID"
    },
    "admissions": {
        "format": "parquet",
        "records": 15000,
        "primary_key": "AdmissionID"
    },
    "waiting_lists": {
        "format": "csv",
        "records": 10000,
        "primary_key": "ReferralID"
    }
}

# COMMAND ----------

# MAGIC %md
# MAGIC Validate Configuration

# COMMAND ----------

assert CATALOG_NAME != "financeflow"
assert PROJECT_STORAGE_PATH.endswith("/healthcareflow")
assert len(DATASETS) == 6

total_records = sum(
    dataset["records"]
    for dataset in DATASETS.values()
)

print("=" * 65)
print("HEALTHCAREFLOW UK - PROJECT CONFIGURATION")
print("=" * 65)

print(f"Project:          {PROJECT_NAME}")
print(f"Environment:      {ENVIRONMENT}")
print(f"Catalog:          {CATALOG_NAME}")
print(f"Classification:   {DATA_CLASSIFICATION}")
print(f"Project Path:     {PROJECT_STORAGE_PATH}")
print(f"Upstream Path:    {UPSTREAM_STORAGE_PATH}")
print(f"Landing Path:     {LANDING_STORAGE_PATH}")
print(f"Source Volume:    {SOURCE_PATH}")
print(f"Checkpoint Path:  {CHECKPOINT_PATH}")
print(f"Total Datasets:   {len(DATASETS)}")
print(f"Planned Records:  {total_records:,}")

print("=" * 65)
print("CONFIGURATION VALIDATION: PASSED")