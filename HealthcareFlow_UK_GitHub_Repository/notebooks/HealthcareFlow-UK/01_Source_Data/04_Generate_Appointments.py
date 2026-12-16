# Databricks notebook source
# MAGIC %md
# MAGIC Load Configuration

# COMMAND ----------

# MAGIC %run ../00_Configuration/00_Project_Configuration

# COMMAND ----------

# MAGIC %md
# MAGIC Import and Settings

# COMMAND ----------

import random

from datetime import date, datetime, timedelta
from pyspark.sql import functions as F
from pyspark.sql.types import *

rng = random.Random(RANDOM_SEED + 3)

REFERENCE_DATE = date(2026, 11, 30)
START_DATE = date(2025, 12, 1)

UPSTREAM_PATH = (
    f"/Volumes/{CATALOG_NAME}/{RAW_SCHEMA}/upstream_files"
)

APPOINTMENT_OUTPUT_PATH = (
    f"{UPSTREAM_PATH}/appointments/initial"
)

APPOINTMENT_COUNT = DATASETS["appointments"]["records"]

print(f"Planned appointments: {APPOINTMENT_COUNT:,}")

# COMMAND ----------

# MAGIC %md
# MAGIC Load refernce dataset

# COMMAND ----------

df_patient_reference = (
    spark.read
    .option("header", "true")
    .option("ignoreLeadingWhiteSpace", "false")
    .option("ignoreTrailingWhiteSpace", "false")
    .csv(f"{UPSTREAM_PATH}/patients/initial")
    .select(
        "PatientID",
        "PatientStatus",
        F.to_date("RegistrationDate").alias("RegistrationDate")
    )
    .dropDuplicates(["PatientID"])
    .filter(F.col("PatientStatus") == "Active")
)

df_practitioner_reference = (
    spark.read
    .parquet(f"{UPSTREAM_PATH}/practitioners/initial")
    .filter(F.col("PractitionerStatus") == "Active")
    .select(
        "PractitionerID",
        "HospitalID",
        "Specialty",
        "HireDate"
    )
)

patient_reference = (
    df_patient_reference
    .orderBy("PatientID")
    .collect()
)

practitioner_reference = (
    df_practitioner_reference
    .orderBy("PractitionerID")
    .collect()
)

assert len(patient_reference) > 0
assert len(practitioner_reference) > 0

print(f"Eligible patients: {len(patient_reference):,}")
print(f"Eligible practitioners: {len(practitioner_reference):,}")

print("REFERENCE DATA: LOADED")

# COMMAND ----------

# MAGIC %md
# MAGIC Define reference json schema

# COMMAND ----------

appointment_details_schema = StructType([
    StructField("AppointmentType", StringType(), True),
    StructField("Specialty", StringType(), True),
    StructField("ConsultationMode", StringType(), True),
    StructField("DurationMinutes", IntegerType(), True),
    StructField("Status", StringType(), True)
])

booking_details_schema = StructType([
    StructField("BookingChannel", StringType(), True),
    StructField("BookingTimestamp", TimestampType(), True),
    StructField("Priority", StringType(), True)
])

appointment_schema = StructType([
    StructField("AppointmentID", StringType(), False),
    StructField("PatientID", StringType(), True),
    StructField("HospitalID", StringType(), True),
    StructField("PractitionerID", StringType(), True),
    StructField("AppointmentTimestamp", TimestampType(), True),
    StructField("AppointmentDetails", appointment_details_schema, True),
    StructField("BookingDetails", booking_details_schema, True),
    StructField("LastUpdated", TimestampType(), True)
])

print("APPOINTMENT SCHEMA: DEFINED")

# COMMAND ----------

# MAGIC %md
# MAGIC Genearate Appointment records

# COMMAND ----------

appointments = []

for i in range(1, APPOINTMENT_COUNT + 1):

    patient = rng.choice(patient_reference)
    practitioner = rng.choice(practitioner_reference)

    earliest_date = max(
        START_DATE,
        patient["RegistrationDate"],
        practitioner["HireDate"]
    )

    appointment_date = earliest_date + timedelta(
        days=rng.randint(
            0,
            (REFERENCE_DATE - earliest_date).days
        )
    )

    appointment_timestamp = datetime.combine(
        appointment_date,
        datetime.min.time()
    ) + timedelta(
        hours=rng.randint(8, 17),
        minutes=rng.choice([0, 15, 30, 45])
    )

    booking_timestamp = max(
        appointment_timestamp - timedelta(
            days=rng.randint(1, 90)
        ),
        datetime.combine(
            patient["RegistrationDate"],
            datetime.min.time()
        )
    )

    status = rng.choices(
        ["Completed", "Cancelled", "No Show"],
        weights=[80, 12, 8]
    )[0]

    appointment_details = (
        rng.choice([
            "Initial Consultation",
            "Follow Up",
            "Routine Review",
            "Diagnostic Assessment"
        ]),
        practitioner["Specialty"],
        rng.choices(
            ["Face to Face", "Telephone", "Video"],
            weights=[70, 20, 10]
        )[0],
        rng.choice([15, 20, 30, 45, 60]),
        status
    )

    booking_details = (
        rng.choice([
            "Online", "Telephone",
            "GP Referral", "Reception"
        ]),
        booking_timestamp,
        rng.choices(
            ["Routine", "Urgent"],
            weights=[85, 15]
        )[0]
    )

    appointments.append((
        f"APT{i:08d}",
        patient["PatientID"],
        practitioner["HospitalID"],
        practitioner["PractitionerID"],
        appointment_timestamp,
        appointment_details,
        booking_details,
        appointment_timestamp
    ))

df_appointments = spark.createDataFrame(
    appointments,
    schema=appointment_schema
)

display(df_appointments.limit(10))

print(f"Generated appointments: {df_appointments.count():,}")

# COMMAND ----------

# MAGIC %md
# MAGIC Validate baseline records

# COMMAND ----------

assert df_appointments.count() == APPOINTMENT_COUNT

assert (
    df_appointments
    .select("AppointmentID")
    .distinct()
    .count()
) == APPOINTMENT_COUNT

invalid_dates = df_appointments.filter(
    F.col("BookingDetails.BookingTimestamp") >
    F.col("AppointmentTimestamp")
).count()

invalid_practitioners = (
    df_appointments
    .join(
        df_practitioner_reference.select(
            "PractitionerID",
            "HospitalID"
        ),
        on=["PractitionerID", "HospitalID"],
        how="left_anti"
    )
    .count()
)

invalid_patients = (
    df_appointments
    .join(
        df_patient_reference.select("PatientID"),
        on="PatientID",
        how="left_anti"
    )
    .count()
)

assert invalid_dates == 0
assert invalid_practitioners == 0
assert invalid_patients == 0

print(f"Invalid dates: {invalid_dates}")
print(f"Invalid practitioner references: {invalid_practitioners}")
print(f"Invalid patient references: {invalid_patients}")

print("\nAPPOINTMENT BASELINE VALIDATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Introducing data quality defects

# COMMAND ----------

def id_range(start, end):
    return F.col("AppointmentID").between(
        f"APT{start:08d}",
        f"APT{end:08d}"
    )

df_appointments_dirty = (
    df_appointments

    .withColumn(
        "PatientID",
        F.when(
            id_range(1, 50),
            F.lit(None).cast("string")
        ).otherwise(F.col("PatientID"))
    )

    .withColumn(
        "HospitalID",
        F.when(
            id_range(51, 100),
            F.lit("HOSP9999")
        ).otherwise(F.col("HospitalID"))
    )

    .withColumn(
        "PractitionerID",
        F.when(
            id_range(101, 150),
            F.lit(None).cast("string")
        ).otherwise(F.col("PractitionerID"))
    )

    .withColumn(
        "AppointmentDetails",
        F.col("AppointmentDetails").withField(
            "DurationMinutes",
            F.when(
                id_range(151, 200),
                F.lit(-15)
            ).otherwise(
                F.col("AppointmentDetails.DurationMinutes")
            )
        )
    )

    .withColumn(
        "AppointmentDetails",
        F.col("AppointmentDetails").withField(
            "Status",
            F.when(
                id_range(201, 250),
                F.lit("INVALID_STATUS")
            ).when(
                id_range(251, 350),
                F.concat(
                    F.lit(" "),
                    F.lower(F.col("AppointmentDetails.Status")),
                    F.lit(" ")
                )
            ).otherwise(
                F.col("AppointmentDetails.Status")
            )
        )
    )
)

df_appointment_duplicates = (
    df_appointments_dirty
    .filter(id_range(351, 500))
)

df_appointments_source = (
    df_appointments_dirty
    .unionByName(df_appointment_duplicates)
)

print("APPOINTMENT DATA QUALITY DEFECTS: INJECTED")

# COMMAND ----------

# MAGIC %md
# MAGIC Validate final source data

# COMMAND ----------

total_records = df_appointments_source.count()

unique_records = (
    df_appointments_source
    .select("AppointmentID")
    .distinct()
    .count()
)

duplicate_records = total_records - unique_records

assert total_records == 30150
assert unique_records == 30000
assert duplicate_records == 150

print(f"Total source records: {total_records:,}")
print(f"Unique appointments:  {unique_records:,}")
print(f"Duplicate records:    {duplicate_records:,}")

print("\nAPPOINTMENT SOURCE VALIDATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Publish nested json

# COMMAND ----------

(
    df_appointments_source
    .coalesce(1)
    .write
    .mode("overwrite")
    .option("ignoreNullFields", "false")
    .option("timestampFormat", "yyyy-MM-dd'T'HH:mm:ssXXX")
    .json(APPOINTMENT_OUTPUT_PATH)
)

display(dbutils.fs.ls(APPOINTMENT_OUTPUT_PATH))

print("APPOINTMENT SOURCE DATA: PUBLISHED")

# COMMAND ----------

# MAGIC %md
# MAGIC Read back and validate

# COMMAND ----------

df_appointments_readback = (
    spark.read
    .schema(appointment_schema)
    .option("multiLine", "false")
    .option("mode", "FAILFAST")
    .option("timestampFormat", "yyyy-MM-dd'T'HH:mm:ssXXX")
    .json(APPOINTMENT_OUTPUT_PATH)
)

source_count = df_appointments_source.count()
stored_count = df_appointments_readback.count()

source_only_count = (
    df_appointments_source
    .exceptAll(df_appointments_readback)
    .count()
)

readback_only_count = (
    df_appointments_readback
    .exceptAll(df_appointments_source)
    .count()
)

print(f"Original records:      {source_count:,}")
print(f"Stored records:        {stored_count:,}")
print(f"Source-only records:   {source_only_count}")
print(f"Readback-only records: {readback_only_count}")

assert source_count == stored_count == 30150
assert source_only_count == 0
assert readback_only_count == 0

print("\nAPPOINTMENT STORAGE VALIDATION: PASSED")