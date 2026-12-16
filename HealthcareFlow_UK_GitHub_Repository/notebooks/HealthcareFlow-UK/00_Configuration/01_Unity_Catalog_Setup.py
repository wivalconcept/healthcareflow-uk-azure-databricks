# Databricks notebook source
# MAGIC %md
# MAGIC Load Project Configuration

# COMMAND ----------

# MAGIC %run ./00_Project_Configuration

# COMMAND ----------

# MAGIC %md
# MAGIC Verify existing external locations

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE EXTERNAL LOCATION REPLACE_WITH_EXTERNAL_LOCATION;

# COMMAND ----------

# MAGIC %md
# MAGIC Create HealthFlow Catalog

# COMMAND ----------

spark.sql(f"""
    CREATE CATALOG IF NOT EXISTS {CATALOG_NAME}
    MANAGED LOCATION '{MANAGED_STORAGE_PATH}'
    COMMENT 'HealthcareFlow UK synthetic healthcare data platform'
""")

spark.sql(f"USE CATALOG {CATALOG_NAME}")

print(f"Catalog {CATALOG_NAME} created or already exists.")

# COMMAND ----------

# MAGIC %md
# MAGIC Create project Schemas

# COMMAND ----------

for schema in SCHEMAS:
    spark.sql(f"""
        CREATE SCHEMA IF NOT EXISTS
        {CATALOG_NAME}.{schema}
    """)

    print(f"Schema ready: {CATALOG_NAME}.{schema}")

# COMMAND ----------

# MAGIC %md
# MAGIC Create Storage Volumes

# COMMAND ----------

# Upstream source volume
spark.sql(f"""
    CREATE EXTERNAL VOLUME IF NOT EXISTS
    {CATALOG_NAME}.{RAW_SCHEMA}.upstream_files
    LOCATION '{UPSTREAM_STORAGE_PATH}'
""")

# Landing zone volume
spark.sql(f"""
    CREATE EXTERNAL VOLUME IF NOT EXISTS
    {CATALOG_NAME}.{RAW_SCHEMA}.{SOURCE_VOLUME}
    LOCATION '{LANDING_STORAGE_PATH}'
""")

# Managed checkpoint volume
spark.sql(f"""
    CREATE VOLUME IF NOT EXISTS
    {CATALOG_NAME}.{RAW_SCHEMA}.{CHECKPOINT_VOLUME}
""")

UPSTREAM_PATH = (
    f"/Volumes/{CATALOG_NAME}/{RAW_SCHEMA}/upstream_files"
)

print("STORAGE VOLUMES: CREATED")

# COMMAND ----------

# MAGIC %md
# MAGIC Initialise dataset directories

# COMMAND ----------

for dataset in DATASETS:

    for batch_type in ["initial", "incremental"]:

        dbutils.fs.mkdirs(
            f"{UPSTREAM_PATH}/{dataset}/{batch_type}"
        )

        dbutils.fs.mkdirs(
            f"{SOURCE_PATH}/{dataset}/{batch_type}"
        )

    dbutils.fs.mkdirs(
        f"{CHECKPOINT_PATH}/{dataset}"
    )

    print(f"Directories initialised: {dataset}")

print("\nDIRECTORY INITIALISATION: COMPLETED")

# COMMAND ----------

# MAGIC %md
# MAGIC Validate the environment

# COMMAND ----------

display(
    spark.sql(f"SHOW SCHEMAS IN {CATALOG_NAME}")
)

display(
    spark.sql(
        f"SHOW VOLUMES IN {CATALOG_NAME}.{RAW_SCHEMA}"
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Validate storage accesibility

# COMMAND ----------

for path in [
    UPSTREAM_PATH,
    SOURCE_PATH,
    CHECKPOINT_PATH
]:

    directories = dbutils.fs.ls(path)

    actual = {
        item.name.rstrip("/")
        for item in directories
        if item.isDir()
    }

    assert set(DATASETS).issubset(actual), (
        f"Missing dataset directories in {path}"
    )

    print(f"PASSED: {path}")
    print(f"Dataset directories: {len(DATASETS)}")

print("\nHEALTHCAREFLOW ENVIRONMENT: READY")