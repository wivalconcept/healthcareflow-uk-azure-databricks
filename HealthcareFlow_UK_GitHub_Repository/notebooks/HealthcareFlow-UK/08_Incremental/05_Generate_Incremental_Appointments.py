# Databricks notebook source
# MAGIC %md
# MAGIC Load Configuration

# COMMAND ----------

# MAGIC %run ./00_Incremental_Configuration

# COMMAND ----------

# MAGIC %md
# MAGIC Load source records and configuration

# COMMAND ----------

dataset_name = "appointments"

appointment_config = INCREMENTAL_CONFIG[dataset_name]

primary_key = appointment_config["primary_key"]

new_count = appointment_config["new_records"]

update_count = appointment_config["updated_records"]

expected_count = appointment_config["incremental_records"]

df_appointments_bronze = spark.table(
    appointment_config["bronze_table"]
)

df_appointments_silver = spark.table(
    appointment_config["silver_table"]
)

appointment_source_columns = [
    c for c in df_appointments_bronze.columns
    if not c.startswith("_")
]

appointment_source_schema = (
    df_appointments_bronze
    .select(*appointment_source_columns)
    .schema
)

df_existing_appointments = (
    df_appointments_bronze
    .select(*appointment_source_columns)
    .dropDuplicates([primary_key])
)

assert (
    df_existing_appointments.count()
    == DATASETS[dataset_name]["records"]
)

print(f"Planned inserts: {new_count}")
print(f"Planned updates: {update_count}")
print(f"Expected incremental records: {expected_count}")

print("APPOINTMENT SOURCE CONFIGURATION: READY")

# COMMAND ----------

# MAGIC %md
# MAGIC Load source records and configuration

# COMMAND ----------

dataset_name = "appointments"

appointment_config = INCREMENTAL_CONFIG[dataset_name]

primary_key = appointment_config["primary_key"]

new_count = appointment_config["new_records"]

update_count = appointment_config["updated_records"]

expected_count = appointment_config["incremental_records"]

df_appointments_bronze = spark.table(
    appointment_config["bronze_table"]
)

df_appointments_silver = spark.table(
    appointment_config["silver_table"]
)

appointment_source_columns = [
    c for c in df_appointments_bronze.columns
    if not c.startswith("_")
]

appointment_source_schema = (
    df_appointments_bronze
    .select(*appointment_source_columns)
    .schema
)

df_existing_appointments = (
    df_appointments_bronze
    .select(*appointment_source_columns)
    .dropDuplicates([primary_key])
)

assert (
    df_existing_appointments.count()
    == DATASETS[dataset_name]["records"]
)

print(f"Planned inserts: {new_count}")
print(f"Planned updates: {update_count}")
print(f"Expected incremental records: {expected_count}")

print("APPOINTMENT SOURCE CONFIGURATION: READY")

# COMMAND ----------

# MAGIC %md
# MAGIC Dynamically determine the next appointment ID

# COMMAND ----------

max_appointment_id = (

    df_existing_appointments

    .select(

        F.regexp_extract(
            F.col(primary_key),
            r"(\d+)$",
            1
        ).cast("long").alias("NumericID")
    )

    .agg(F.max("NumericID"))

    .first()[0]
)

assert max_appointment_id is not None

print(f"Maximum existing ID: {max_appointment_id}")

print(f"Next available ID: {max_appointment_id + 1}")

# COMMAND ----------

# MAGIC %md
# MAGIC Generate new appointments

# COMMAND ----------

df_appointment_templates = (

    df_existing_appointments

    .join(
        df_appointments_silver.select(primary_key),
        primary_key,
        "inner"
    )

    .filter(

        F.col("AppointmentDetails.Status").isin(
            "Completed",
            "Cancelled",
            "No Show"
        )
    )

    .orderBy(primary_key)

    .limit(new_count)
)

appointment_window = Window.orderBy(primary_key)

batch_update_timestamp = F.to_timestamp(

    F.concat(
        F.lit(REFERENCE_DATE.isoformat()),
        F.lit(" 23:59:59")
    )
)

df_new_appointments = (

    df_appointment_templates

    .withColumn(
        "_sequence",
        F.row_number().over(appointment_window)
    )

    .withColumn(

        primary_key,

        F.concat(

            F.lit("APT"),

            F.lpad(

                (
                    F.col("_sequence") + max_appointment_id
                ).cast("string"),

                8,

                "0"
            )
        )
    )

    .withColumn(
        "LastUpdated",
        batch_update_timestamp
    )

    .drop("_sequence")

    .select(*appointment_source_columns)
)

assert df_new_appointments.count() == new_count

display(df_new_appointments.limit(5))

print(f"{new_count} NEW APPOINTMENTS: GENERATED")

# COMMAND ----------

# MAGIC %md
# MAGIC Generate new appointments

# COMMAND ----------

df_appointment_templates = (

    df_existing_appointments

    .join(
        df_appointments_silver.select(primary_key),
        primary_key,
        "inner"
    )

    .filter(

        F.col("AppointmentDetails.Status").isin(
            "Completed",
            "Cancelled",
            "No Show"
        )
    )

    .orderBy(primary_key)

    .limit(new_count)
)

appointment_window = Window.orderBy(primary_key)

batch_update_timestamp = F.to_timestamp(

    F.concat(
        F.lit(REFERENCE_DATE.isoformat()),
        F.lit(" 23:59:59")
    )
)

df_new_appointments = (

    df_appointment_templates

    .withColumn(
        "_sequence",
        F.row_number().over(appointment_window)
    )

    .withColumn(

        primary_key,

        F.concat(

            F.lit("APT"),

            F.lpad(

                (
                    F.col("_sequence") + max_appointment_id
                ).cast("string"),

                8,

                "0"
            )
        )
    )

    .withColumn(
        "LastUpdated",
        batch_update_timestamp
    )

    .drop("_sequence")

    .select(*appointment_source_columns)
)

assert df_new_appointments.count() == new_count

display(df_new_appointments.limit(5))

print(f"{new_count} NEW APPOINTMENTS: GENERATED")

# COMMAND ----------

# MAGIC %md
# MAGIC Generate existing appointment updates

# COMMAND ----------

df_appointment_update_candidates = (

    df_existing_appointments

    .join(
        df_appointments_silver.select(primary_key),
        primary_key,
        "inner"
    )

    .filter(

        (F.col("AppointmentDetails.Status") == "No Show") &

        (F.col("LastUpdated") < batch_update_timestamp)
    )

    .orderBy(primary_key)

    .limit(update_count)
)

df_updated_appointments = (

    df_appointment_update_candidates

    .withColumn(

        "AppointmentDetails",

        F.col("AppointmentDetails").withField(
            "Status",
            F.lit("Completed")
        )
    )

    .withColumn(
        "LastUpdated",
        batch_update_timestamp
    )

    .select(*appointment_source_columns)
)

assert df_updated_appointments.count() == update_count

display(df_updated_appointments.limit(5))

print(f"{update_count} APPOINTMENT UPDATES: GENERATED")

# COMMAND ----------

# MAGIC %md
# MAGIC Validate new and updated records

# COMMAND ----------

existing_keys = df_existing_appointments.select(
    primary_key
)

new_key_conflicts = (

    df_new_appointments

    .join(existing_keys, primary_key, "inner")

    .count()
)

missing_update_keys = (

    df_updated_appointments

    .join(existing_keys, primary_key, "left_anti")

    .count()
)

assert new_key_conflicts == 0

assert missing_update_keys == 0


df_appointment_update_comparison = (

    df_appointment_update_candidates.alias("old")

    .join(
        df_updated_appointments.alias("new"),
        primary_key,
        "inner"
    )

    .select(

        primary_key,

        F.col("old.AppointmentDetails.Status")
        .alias("OldStatus"),

        F.col("new.AppointmentDetails.Status")
        .alias("NewStatus"),

        F.col("old.LastUpdated")
        .alias("OldLastUpdated"),

        F.col("new.LastUpdated")
        .alias("NewLastUpdated")
    )
)

assert (
    df_appointment_update_comparison.count()
    == update_count
)

invalid_updates = (

    df_appointment_update_comparison

    .filter(

        F.col("OldStatus").eqNullSafe(
            F.col("NewStatus")
        ) |

        (
            F.col("NewLastUpdated")
            <= F.col("OldLastUpdated")
        )
    )

    .count()
)

assert invalid_updates == 0

display(df_appointment_update_comparison.limit(10))

print("NEW APPOINTMENT KEYS: PASSED")
print("EXISTING APPOINTMENT KEYS: PASSED")
print("APPOINTMENT STATUS UPDATES: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Dynamic batch and referential integrity validation

# COMMAND ----------

df_incremental_appointments = (

    df_new_appointments

    .unionByName(df_updated_appointments)
)

metrics = df_incremental_appointments.agg(

    F.count("*").alias("TotalRecords"),

    F.countDistinct(primary_key).alias("UniqueKeys"),

    F.count(
        F.when(F.col(primary_key).isNull(), 1)
    ).alias("NullKeys")

).first()

assert metrics["TotalRecords"] == expected_count

assert metrics["UniqueKeys"] == expected_count

assert metrics["NullKeys"] == 0

assert (

    df_incremental_appointments.schema.simpleString()

    == appointment_source_schema.simpleString()

), "Appointment schema mismatch"


# Validate foreign key relationships

relationships = {

    "PatientID": "patients",

    "HospitalID": "hospitals",

    "PractitionerID": "practitioners"
}

for foreign_key, parent_dataset in relationships.items():

    df_parent = spark.table(

        INCREMENTAL_CONFIG[parent_dataset]["silver_table"]

    ).select(foreign_key)

    orphan_records = (

        df_incremental_appointments

        .join(
            df_parent,
            foreign_key,
            "left_anti"
        )

        .count()
    )

    assert orphan_records == 0, (
        f"Invalid {foreign_key} references"
    )

    print(f"{foreign_key} validation: PASSED")


print(f"Expected records: {expected_count}")

print(f"Actual records: {metrics['TotalRecords']}")

print(f"Unique keys: {metrics['UniqueKeys']}")

print("NESTED APPOINTMENT SCHEMA: PASSED")

print("INCREMENTAL APPOINTMENT BATCH: VALIDATED")

# COMMAND ----------

# MAGIC %md
# MAGIC Persist incremental JSON file

# COMMAND ----------

appointment_output_path = appointment_config["upstream_path"]

appointment_filename = f"{dataset_name}_{BATCH_ID}.json"

appointment_final_path = (
    f"{appointment_output_path}/{appointment_filename}"
)

appointment_temp_path = (
    f"{UPSTREAM_PATH}/_staging/{dataset_name}_{BATCH_ID}"
)

existing_files = [
    file.name
    for file in dbutils.fs.ls(appointment_output_path)
]

assert appointment_filename not in existing_files, (
    "Incremental appointment file already exists"
)

(

    df_incremental_appointments

    .coalesce(1)

    .write

    .mode("errorifexists")

    .option("ignoreNullFields", "false")

    .option(
        "timestampFormat",
        "yyyy-MM-dd'T'HH:mm:ssXXX"
    )

    .json(appointment_temp_path)
)

json_files = [

    file.path

    for file in dbutils.fs.ls(appointment_temp_path)

    if file.name.startswith("part-")

    and file.name.endswith(".json")
]

assert len(json_files) == 1

assert dbutils.fs.mv(
    json_files[0],
    appointment_final_path
)

dbutils.fs.rm(appointment_temp_path, True)

display(dbutils.fs.ls(appointment_output_path))

print("INCREMENTAL APPOINTMENT FILE: PERSISTED")

# COMMAND ----------

# MAGIC %md
# MAGIC Validate persisted appointment records

# COMMAND ----------

df_incremental_appointments_readback = (

    spark.read

    .schema(appointment_source_schema)

    .option("multiLine", "false")

    .option("mode", "FAILFAST")

    .option(
        "timestampFormat",
        "yyyy-MM-dd'T'HH:mm:ssXXX"
    )

    .json(appointment_final_path)
)

actual_count = df_incremental_appointments_readback.count()

assert actual_count == expected_count

missing_records = (

    df_incremental_appointments

    .exceptAll(df_incremental_appointments_readback)

    .count()
)

unexpected_records = (

    df_incremental_appointments_readback

    .exceptAll(df_incremental_appointments)

    .count()
)

assert missing_records == 0

assert unexpected_records == 0

print("=" * 60)

print("HEALTHCAREFLOW UK - INCREMENTAL APPOINTMENTS")

print("=" * 60)

print(f"Batch ID: {BATCH_ID}")
print(f"New appointments: {new_count}")
print(f"Updated appointments: {update_count}")
print(f"Expected records: {expected_count}")
print(f"Persisted records: {actual_count}")
print(f"Missing records: {missing_records}")
print(f"Unexpected records: {unexpected_records}")

print("=" * 60)

print("INCREMENTAL APPOINTMENT STORAGE VALIDATION: PASSED")

print("INCREMENTAL APPOINTMENT GENERATION: COMPLETED")