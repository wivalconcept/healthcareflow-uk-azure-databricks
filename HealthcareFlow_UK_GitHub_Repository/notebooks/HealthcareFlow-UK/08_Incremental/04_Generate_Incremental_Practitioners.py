# Databricks notebook source
# MAGIC %md
# MAGIC Load incremental configuration

# COMMAND ----------

# MAGIC %run ./00_Incremental_Configuration

# COMMAND ----------

# MAGIC %md
# MAGIC Load existing practitioner records

# COMMAND ----------

practitioner_config = INCREMENTAL_CONFIG["practitioners"]

df_practitioners_bronze = spark.table(
    practitioner_config["bronze_table"]
)

df_practitioners_silver = spark.table(
    practitioner_config["silver_table"]
)

practitioner_source_columns = [
    c for c in df_practitioners_bronze.columns
    if not c.startswith("_")
]

df_existing_practitioners = (
    df_practitioners_bronze
    .select(*practitioner_source_columns)
    .dropDuplicates(["PractitionerID"])
)

practitioner_source_schema = (
    df_existing_practitioners.schema
)

assert df_existing_practitioners.count() == 500

display(df_existing_practitioners.limit(5))

print("INITIAL PRACTITIONER RECORDS: LOADED")

# COMMAND ----------

# MAGIC %md
# MAGIC Load existing practitioner records

# COMMAND ----------

practitioner_config = INCREMENTAL_CONFIG["practitioners"]

df_practitioners_bronze = spark.table(
    practitioner_config["bronze_table"]
)

df_practitioners_silver = spark.table(
    practitioner_config["silver_table"]
)

practitioner_source_columns = [
    c for c in df_practitioners_bronze.columns
    if not c.startswith("_")
]

df_existing_practitioners = (
    df_practitioners_bronze
    .select(*practitioner_source_columns)
    .dropDuplicates(["PractitionerID"])
)

practitioner_source_schema = (
    df_existing_practitioners.schema
)

assert df_existing_practitioners.count() == 500

display(df_existing_practitioners.limit(5))

print("INITIAL PRACTITIONER RECORDS: LOADED")

# COMMAND ----------

# MAGIC %md
# MAGIC Generate 20 new practitioners

# COMMAND ----------

df_practitioner_templates = (
    df_existing_practitioners
    .join(
        df_practitioners_silver.select("PractitionerID"),
        "PractitionerID",
        "inner"
    )
    .filter(F.col("PractitionerStatus") == "Active")
    .orderBy("PractitionerID")
    .limit(practitioner_config["new_records"])
)

practitioner_window = Window.orderBy("PractitionerID")

df_new_practitioners = (
    df_practitioner_templates

    .withColumn(
        "_sequence",
        F.row_number().over(practitioner_window)
    )

    .withColumn(
        "PractitionerID",
        F.concat(
            F.lit("PRAC"),
            F.lpad(
                (F.col("_sequence") + 500).cast("string"),
                6,
                "0"
            )
        )
    )

    .withColumn(
        "HireDate",
        F.lit(REFERENCE_DATE).cast("date")
    )

    .withColumn(
        "LastUpdated",
        F.lit(REFERENCE_DATE).cast("date")
    )

    .drop("_sequence")

    .select(*practitioner_source_columns)
)

assert df_new_practitioners.count() == 20

display(df_new_practitioners)

print("20 NEW PRACTITIONERS: GENERATED")

# COMMAND ----------

# MAGIC %md
# MAGIC Generate 20 existing practitioner updates

# COMMAND ----------

df_practitioner_update_candidates = (
    df_existing_practitioners

    .join(
        df_practitioners_silver.select("PractitionerID"),
        "PractitionerID",
        "inner"
    )

    .filter(
        (F.col("PractitionerStatus") == "Active") &
        (F.col("EmploymentType") == "Full Time")
    )

    .orderBy("PractitionerID")

    .limit(practitioner_config["updated_records"])
)

df_updated_practitioners = (
    df_practitioner_update_candidates

    .withColumn(
        "EmploymentType",
        F.lit("Part Time")
    )

    .withColumn(
        "LastUpdated",
        F.lit(REFERENCE_DATE).cast("date")
    )

    .select(*practitioner_source_columns)
)

assert df_updated_practitioners.count() == 20

display(df_updated_practitioners)

print("20 PRACTITIONER UPDATES: GENERATED")

# COMMAND ----------

# MAGIC %md
# MAGIC Validate inserts and updates

# COMMAND ----------

# New identifiers must not already exist

new_key_conflicts = (
    df_new_practitioners
    .join(
        df_existing_practitioners.select("PractitionerID"),
        "PractitionerID",
        "inner"
    )
    .count()
)

assert new_key_conflicts == 0


# Updated identifiers must already exist

missing_update_keys = (
    df_updated_practitioners
    .join(
        df_existing_practitioners.select("PractitionerID"),
        "PractitionerID",
        "left_anti"
    )
    .count()
)

assert missing_update_keys == 0


# Compare old and new employment arrangements

df_practitioner_update_comparison = (
    df_practitioner_update_candidates.alias("old")

    .join(
        df_updated_practitioners.alias("new"),
        "PractitionerID",
        "inner"
    )

    .select(
        "PractitionerID",
        F.col("old.EmploymentType").alias("OldEmploymentType"),
        F.col("new.EmploymentType").alias("NewEmploymentType"),
        F.col("old.LastUpdated").alias("OldLastUpdated"),
        F.col("new.LastUpdated").alias("NewLastUpdated")
    )
)

assert df_practitioner_update_comparison.count() == 20

assert (
    df_practitioner_update_comparison
    .filter(
        F.col("OldEmploymentType").eqNullSafe(
            F.col("NewEmploymentType")
        )
    )
    .count() == 0
)

display(df_practitioner_update_comparison)

print("NEW PRACTITIONER KEYS: PASSED")
print("EXISTING PRACTITIONER KEYS: PASSED")
print("EMPLOYMENT UPDATE VALIDATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Dynamic incremental validation

# COMMAND ----------

df_incremental_practitioners = (
    df_new_practitioners
    .unionByName(df_updated_practitioners)
)

# Retrieve expected counts dynamically

expected_count = practitioner_config["incremental_records"]

primary_key = practitioner_config["primary_key"]

# Calculate actual metrics

metrics = df_incremental_practitioners.agg(

    F.count("*").alias("TotalRecords"),

    F.countDistinct(primary_key).alias("UniqueKeys"),

    F.count(
        F.when(F.col(primary_key).isNull(), 1)
    ).alias("NullKeys")

).first()

# Validate record counts and key integrity

assert metrics["TotalRecords"] == expected_count, (
    f"Expected {expected_count} records, "
    f"received {metrics['TotalRecords']}"
)

assert metrics["UniqueKeys"] == expected_count, (
    "Duplicate practitioner keys detected"
)

assert metrics["NullKeys"] == 0, (
    "Null practitioner keys detected"
)

# Validate schema

assert (
    df_incremental_practitioners.schema.simpleString()
    == practitioner_source_schema.simpleString()
), "Practitioner schema mismatch"

# Validate hospital references

df_valid_hospitals = spark.table(
    f"{SILVER_DATABASE}.hospitals"
).select("HospitalID")

invalid_hospital_references = (
    df_incremental_practitioners
    .join(
        df_valid_hospitals,
        "HospitalID",
        "left_anti"
    )
    .count()
)

assert invalid_hospital_references == 0

print(f"EXPECTED RECORD COUNT: {expected_count}")
print(f"ACTUAL RECORD COUNT: {metrics['TotalRecords']}")
print(f"UNIQUE KEYS: {metrics['UniqueKeys']}")
print(f"NULL KEYS: {metrics['NullKeys']}")

print("PRACTITIONER KEY INTEGRITY: PASSED")
print("PRACTITIONER SCHEMA: PASSED")
print("HOSPITAL REFERENTIAL INTEGRITY: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Persist incremental practitioner Parquet file

# COMMAND ----------

practitioner_output_path = (
    practitioner_config["upstream_path"]
)

practitioner_filename = (
    f"practitioners_{BATCH_ID}.parquet"
)

practitioner_final_path = (
    f"{practitioner_output_path}/{practitioner_filename}"
)

practitioner_temp_path = (
    f"{UPSTREAM_PATH}/_staging/practitioners_{BATCH_ID}"
)

existing_files = [
    file.name
    for file in dbutils.fs.ls(practitioner_output_path)
]

assert practitioner_filename not in existing_files, (
    "Incremental practitioner file already exists."
)

(
    df_incremental_practitioners

    .coalesce(1)

    .write

    .mode("errorifexists")

    .option("compression", "snappy")

    .parquet(practitioner_temp_path)
)

parquet_files = [
    file.path
    for file in dbutils.fs.ls(practitioner_temp_path)
    if file.name.startswith("part-")
    and file.name.endswith(".parquet")
]

assert len(parquet_files) == 1

assert dbutils.fs.mv(
    parquet_files[0],
    practitioner_final_path
)

dbutils.fs.rm(practitioner_temp_path, True)

display(dbutils.fs.ls(practitioner_output_path))

print("INCREMENTAL PRACTITIONER FILE: PERSISTED")

# COMMAND ----------

# MAGIC %md
# MAGIC Validate persisted practitioner records

# COMMAND ----------

df_incremental_practitioners_readback = (
    spark.read
    .schema(practitioner_source_schema)
    .parquet(practitioner_final_path)
)

assert df_incremental_practitioners_readback.count() == 40

missing_records = (
    df_incremental_practitioners
    .exceptAll(df_incremental_practitioners_readback)
    .count()
)

unexpected_records = (
    df_incremental_practitioners_readback
    .exceptAll(df_incremental_practitioners)
    .count()
)

assert missing_records == 0
assert unexpected_records == 0

print("=" * 60)
print("HEALTHCAREFLOW UK - INCREMENTAL PRACTITIONERS")
print("=" * 60)

print(f"Batch ID: {BATCH_ID}")
print("New Practitioners: 20")
print("Updated Practitioners: 20")
print("Total Incremental Records: 40")
print(f"Missing Records: {missing_records}")
print(f"Unexpected Records: {unexpected_records}")

print("=" * 60)

print("INCREMENTAL PRACTITIONER STORAGE VALIDATION: PASSED")
print("INCREMENTAL PRACTITIONER GENERATION: COMPLETED")