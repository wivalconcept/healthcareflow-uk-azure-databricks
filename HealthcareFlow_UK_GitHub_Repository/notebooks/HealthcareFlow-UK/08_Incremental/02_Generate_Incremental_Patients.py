# Databricks notebook source
# MAGIC %md
# MAGIC Load Incremental Configuration

# COMMAND ----------

# MAGIC %run ./00_Incremental_Configuration

# COMMAND ----------

# MAGIC %md
# MAGIC Load initial patient records

# COMMAND ----------

patient_config = INCREMENTAL_CONFIG["patients"]

df_patients_bronze = spark.table(
    patient_config["bronze_table"]
)

df_patients_silver = spark.table(
    patient_config["silver_table"]
)

patient_source_columns = [

    c for c in df_patients_bronze.columns

    if not c.startswith("_")
]

patient_source_schema = (

    df_patients_bronze
    .select(*patient_source_columns)
    .schema
)

df_existing_patients = (

    df_patients_bronze

    .select(*patient_source_columns)

    .dropDuplicates(["PatientID"])
)

assert df_existing_patients.count() == 5000

print("INITIAL PATIENT RECORDS: LOADED")

print("PATIENT SOURCE SCHEMA: PRESERVED")

display(df_existing_patients.limit(5))

# COMMAND ----------

# MAGIC %md
# MAGIC Generate 200 new patients

# COMMAND ----------

new_patient_count = patient_config["new_records"]

df_patient_templates = (

    df_existing_patients

    .join(

        df_patients_silver.select("PatientID"),

        "PatientID",

        "inner"
    )

    .filter(

        F.col("FirstName").isNotNull() &

        F.col("LastName").isNotNull() &

        F.col("Postcode").isNotNull() &

        F.col("PatientStatus").eqNullSafe("Active") &

        F.col("Gender").isin(
            "Male", "Female", "Unknown"
        )
    )

    .orderBy("PatientID")

    .limit(new_patient_count)
)

patient_window = Window.orderBy("PatientID")

df_new_patients = (

    df_patient_templates

    .withColumn(
        "_sequence",
        F.row_number().over(patient_window)
    )

    .withColumn(

        "PatientID",

        F.concat(

            F.lit("PAT"),

            F.lpad(

                (F.col("_sequence") + 5000)
                .cast("string"),

                7,

                "0"
            )
        )
    )

    .withColumn(

        "RegistrationDate",

        F.lit(REFERENCE_DATE).cast("date")
    )

    .withColumn(

        "LastUpdated",

        F.to_timestamp(
            F.lit("2026-11-30 23:59:59")
        )
    )

    .drop("_sequence")

    .select(*patient_source_columns)
)

assert df_new_patients.count() == 200

display(df_new_patients.limit(10))

print("200 NEW PATIENT RECORDS: GENERATED")

# COMMAND ----------

# MAGIC %md
# MAGIC Generate 50 existing patient updates

# COMMAND ----------

updated_patient_count = patient_config["updated_records"]

df_update_candidates = (

    df_existing_patients

    .join(

        df_patients_silver.select("PatientID"),

        "PatientID",

        "inner"
    )

    .filter(

        F.col("Postcode").isNotNull() &

        F.col("Gender").isin(
            "Male", "Female", "Unknown"
        ) &

        (
            F.col("LastUpdated") <

            F.to_timestamp(
                F.lit("2026-11-30 23:59:59")
            )
        )
    )

    .orderBy("PatientID")

    .limit(updated_patient_count)
)

df_updated_patients = (

    df_update_candidates

    .withColumn(

        "Postcode",

        F.regexp_replace(
            F.col("Postcode"),
            "0ZZ$",
            "1ZZ"
        )
    )

    .withColumn(

        "LastUpdated",

        F.to_timestamp(
            F.lit("2026-11-30 23:59:59")
        )
    )

    .select(*patient_source_columns)
)

assert df_updated_patients.count() == 50

display(df_updated_patients.limit(10))

print("50 PATIENT UPDATES: GENERATED")

# COMMAND ----------

# MAGIC %md
# MAGIC Validate inserts and updates

# COMMAND ----------

# New patient IDs must not already exist

existing_key_conflicts = (

    df_new_patients

    .join(

        df_existing_patients.select("PatientID"),

        "PatientID",

        "inner"
    )

    .count()
)

assert existing_key_conflicts == 0


# Updated patient IDs must already exist

missing_update_keys = (

    df_updated_patients

    .join(

        df_existing_patients.select("PatientID"),

        "PatientID",

        "left_anti"
    )

    .count()
)

assert missing_update_keys == 0


# Verify that updates contain actual changes

df_patient_update_comparison = (

    df_update_candidates.alias("old")

    .join(

        df_updated_patients.alias("new"),

        "PatientID",

        "inner"
    )

    .select(

        "PatientID",

        F.col("old.Postcode").alias("OldPostcode"),

        F.col("new.Postcode").alias("NewPostcode"),

        F.col("old.LastUpdated").alias("OldLastUpdated"),

        F.col("new.LastUpdated").alias("NewLastUpdated")
    )
)

invalid_updates = (

    df_patient_update_comparison

    .filter(

        F.col("OldPostcode").eqNullSafe(
            F.col("NewPostcode")
        ) |

        (
            F.col("NewLastUpdated") <=
            F.col("OldLastUpdated")
        )
    )

    .count()
)

assert invalid_updates == 0

display(df_patient_update_comparison.limit(10))

print("NEW PATIENT KEY VALIDATION: PASSED")

print("EXISTING PATIENT KEY VALIDATION: PASSED")

print("PATIENT UPDATE VALIDATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Combine and validate incremental records

# COMMAND ----------

df_incremental_patients = (

    df_new_patients

    .unionByName(df_updated_patients)
)

patient_batch_metrics = df_incremental_patients.agg(

    F.count("*").alias("TotalRecords"),

    F.countDistinct("PatientID").alias("UniquePatientIDs"),

    F.count(

        F.when(F.col("PatientID").isNull(), 1)

    ).alias("NullPatientIDs")

).first()

assert patient_batch_metrics["TotalRecords"] == 250

assert patient_batch_metrics["UniquePatientIDs"] == 250

assert patient_batch_metrics["NullPatientIDs"] == 0

assert (

    df_incremental_patients.schema

    == patient_source_schema
)

display(df_incremental_patients)

print("INCREMENTAL PATIENT SCHEMA: PASSED")

print("INCREMENTAL PATIENT KEY INTEGRITY: PASSED")

print("INCREMENTAL PATIENT BATCH: VALIDATED")

# COMMAND ----------

# MAGIC %md
# MAGIC Write incremental patient CSV

# COMMAND ----------

patient_output_path = patient_config["upstream_path"]

patient_filename = f"patients_{BATCH_ID}.csv"

patient_final_path = (

    f"{patient_output_path}/{patient_filename}"
)

patient_temp_path = (

    f"{UPSTREAM_PATH}/_staging/patients_{BATCH_ID}"
)

existing_files = [

    file.name

    for file in dbutils.fs.ls(patient_output_path)
]

assert patient_filename not in existing_files, (

    "Incremental batch file already exists. "

    "Do not overwrite it."
)

(

    df_incremental_patients

    .coalesce(1)

    .write

    .mode("errorifexists")

    .option("header", "true")

    .option("dateFormat", "yyyy-MM-dd")

    .option("timestampFormat", "yyyy-MM-dd HH:mm:ss")

    .option("ignoreLeadingWhiteSpace", "false")

    .option("ignoreTrailingWhiteSpace", "false")

    .csv(patient_temp_path)
)

csv_files = [

    file.path

    for file in dbutils.fs.ls(patient_temp_path)

    if file.name.startswith("part-")

    and file.name.endswith(".csv")
]

assert len(csv_files) == 1

assert dbutils.fs.mv(
    csv_files[0],
    patient_final_path
)

dbutils.fs.rm(patient_temp_path, True)

display(dbutils.fs.ls(patient_output_path))

print(f"Incremental file: {patient_final_path}")

print("INCREMENTAL PATIENT FILE: PERSISTED")

# COMMAND ----------

# MAGIC %md
# MAGIC Validate persisted patient data

# COMMAND ----------

df_incremental_patients_readback = (

    spark.read

    .schema(patient_source_schema)

    .option("header", "true")

    .option("mode", "FAILFAST")

    .option("dateFormat", "yyyy-MM-dd")

    .option("timestampFormat", "yyyy-MM-dd HH:mm:ss")

    .option("ignoreLeadingWhiteSpace", "false")

    .option("ignoreTrailingWhiteSpace", "false")

    .csv(patient_final_path)
)

assert df_incremental_patients_readback.count() == 250

missing_records = (

    df_incremental_patients

    .exceptAll(df_incremental_patients_readback)

    .count()
)

unexpected_records = (

    df_incremental_patients_readback

    .exceptAll(df_incremental_patients)

    .count()
)

assert missing_records == 0

assert unexpected_records == 0

print("=" * 60)

print("HEALTHCAREFLOW UK - INCREMENTAL PATIENTS")

print("=" * 60)

print("Batch ID: BATCH_002")

print("New Patients: 200")

print("Updated Patients: 50")

print("Total Incremental Records: 250")

print(f"Missing Records: {missing_records}")

print(f"Unexpected Records: {unexpected_records}")

print("=" * 60)

print("INCREMENTAL PATIENT STORAGE VALIDATION: PASSED")

print("INCREMENTAL PATIENT GENERATION: COMPLETED")