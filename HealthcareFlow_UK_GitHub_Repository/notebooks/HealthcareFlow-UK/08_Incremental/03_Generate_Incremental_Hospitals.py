# Databricks notebook source
# MAGIC %md
# MAGIC Load incremental configuration

# COMMAND ----------

# MAGIC %run ./00_Incremental_Configuration

# COMMAND ----------

# MAGIC %md
# MAGIC Load existing hospital records

# COMMAND ----------

hospital_config = INCREMENTAL_CONFIG["hospitals"]

df_hospitals_bronze = spark.table(
    hospital_config["bronze_table"]
)

hospital_source_columns = [

    c for c in df_hospitals_bronze.columns

    if not c.startswith("_")
]

df_existing_hospitals = (

    df_hospitals_bronze

    .select(*hospital_source_columns)

    .dropDuplicates(["HospitalID"])
)

hospital_source_schema = df_existing_hospitals.schema

assert df_existing_hospitals.count() == 30

display(df_existing_hospitals.limit(5))

print("INITIAL HOSPITAL RECORDS: LOADED")

# COMMAND ----------

# MAGIC %md
# MAGIC Generate five hospital capacity updates

# COMMAND ----------

df_hospital_update_candidates = (

    df_existing_hospitals

    .orderBy("HospitalID")

    .limit(hospital_config["updated_records"])
)

df_incremental_hospitals = (

    df_hospital_update_candidates

    .withColumn(

        "BedCapacity",

        F.col("BedCapacity") + 50
    )

    .withColumn(

        "LastUpdated",

        F.lit(REFERENCE_DATE).cast("date")
    )

    .select(*hospital_source_columns)
)

assert df_incremental_hospitals.count() == 5

display(df_incremental_hospitals)

print("FIVE HOSPITAL UPDATES: GENERATED")

# COMMAND ----------

# MAGIC %md
# MAGIC Validate hospital updates

# COMMAND ----------

df_hospital_update_comparison = (

    df_hospital_update_candidates.alias("old")

    .join(

        df_incremental_hospitals.alias("new"),

        "HospitalID",

        "inner"
    )

    .select(

        "HospitalID",

        F.col("old.BedCapacity").alias("OldBedCapacity"),

        F.col("new.BedCapacity").alias("NewBedCapacity"),

        F.col("old.LastUpdated").alias("OldLastUpdated"),

        F.col("new.LastUpdated").alias("NewLastUpdated")
    )

    .withColumn(

        "CapacityIncrease",

        F.col("NewBedCapacity") -
        F.col("OldBedCapacity")
    )
)

display(df_hospital_update_comparison)

assert df_hospital_update_comparison.count() == 5

assert (

    df_hospital_update_comparison

    .filter(F.col("CapacityIncrease") != 50)

    .count() == 0
)

assert (

    df_hospital_update_comparison

    .agg(F.sum("CapacityIncrease"))

    .first()[0] == 250
)

assert (

    df_incremental_hospitals

    .select("HospitalID")

    .distinct()

    .count() == 5
)

assert (
    df_incremental_hospitals.schema.simpleString()
    == hospital_source_schema.simpleString()
), "Hospital schema names or data types do not match"

print("HOSPITAL KEY VALIDATION: PASSED")

print("HOSPITAL CAPACITY VALIDATION: PASSED")

print("TOTAL CAPACITY INCREASE: 250 BEDS")

print("HOSPITAL SCHEMA VALIDATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Write incremental hospital CSV

# COMMAND ----------

hospital_output_path = hospital_config["upstream_path"]

hospital_filename = f"hospitals_{BATCH_ID}.csv"

hospital_final_path = (

    f"{hospital_output_path}/{hospital_filename}"
)

hospital_temp_path = (

    f"{UPSTREAM_PATH}/_staging/hospitals_{BATCH_ID}"
)

existing_files = [

    file.name

    for file in dbutils.fs.ls(hospital_output_path)
]

assert hospital_filename not in existing_files, (

    "Incremental hospital file already exists. "

    "Do not overwrite it."
)

(

    df_incremental_hospitals

    .coalesce(1)

    .write

    .mode("errorifexists")

    .option("header", "true")

    .option("dateFormat", "yyyy-MM-dd")

    .option("ignoreLeadingWhiteSpace", "false")

    .option("ignoreTrailingWhiteSpace", "false")

    .csv(hospital_temp_path)
)

csv_files = [

    file.path

    for file in dbutils.fs.ls(hospital_temp_path)

    if file.name.startswith("part-")

    and file.name.endswith(".csv")
]

assert len(csv_files) == 1

assert dbutils.fs.mv(

    csv_files[0],

    hospital_final_path
)

dbutils.fs.rm(hospital_temp_path, True)

display(dbutils.fs.ls(hospital_output_path))

print("INCREMENTAL HOSPITAL FILE: PERSISTED")

# COMMAND ----------

# MAGIC %md
# MAGIC Validate persisted hospital records

# COMMAND ----------

df_incremental_hospitals_readback = (

    spark.read

    .schema(hospital_source_schema)

    .option("header", "true")

    .option("mode", "FAILFAST")

    .option("dateFormat", "yyyy-MM-dd")

    .option("ignoreLeadingWhiteSpace", "false")

    .option("ignoreTrailingWhiteSpace", "false")

    .csv(hospital_final_path)
)

assert df_incremental_hospitals_readback.count() == 5

missing_records = (

    df_incremental_hospitals

    .exceptAll(df_incremental_hospitals_readback)

    .count()
)

unexpected_records = (

    df_incremental_hospitals_readback

    .exceptAll(df_incremental_hospitals)

    .count()
)

assert missing_records == 0

assert unexpected_records == 0

print("=" * 60)

print("HEALTHCAREFLOW UK - INCREMENTAL HOSPITALS")

print("=" * 60)

print("Batch ID: BATCH_002")

print("New Hospitals: 0")

print("Updated Hospitals: 5")

print("Additional Bed Capacity: 250")

print(f"Missing Records: {missing_records}")

print(f"Unexpected Records: {unexpected_records}")

print("=" * 60)

print("INCREMENTAL HOSPITAL STORAGE VALIDATION: PASSED")

print("INCREMENTAL HOSPITAL GENERATION: COMPLETED")