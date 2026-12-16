# Databricks notebook source
# MAGIC %md
# MAGIC Load Configuration

# COMMAND ----------

# MAGIC %run ../00_Configuration/00_Project_Configuration

# COMMAND ----------

# MAGIC %md
# MAGIC Import libraries and initialise libraries

# COMMAND ----------

import random

from datetime import date, datetime, timedelta
from pyspark.sql import functions as F
from pyspark.sql.types import *

rng = random.Random(RANDOM_SEED)

REFERENCE_DATE = date(2026, 11, 30)

UPSTREAM_PATH = (
    f"/Volumes/{CATALOG_NAME}/{RAW_SCHEMA}/upstream_files"
)

PATIENT_OUTPUT_PATH = (
    f"{UPSTREAM_PATH}/patients/initial"
)

PATIENT_COUNT = DATASETS["patients"]["records"]

print(f"Patient records: {PATIENT_COUNT:,}")
print(f"Output path: {PATIENT_OUTPUT_PATH}")

# COMMAND ----------

# MAGIC %md
# MAGIC Define explicit schema

# COMMAND ----------

patient_schema = StructType([
    StructField("PatientID", StringType(), False),
    StructField("FirstName", StringType(), True),
    StructField("LastName", StringType(), True),
    StructField("DateOfBirth", DateType(), True),
    StructField("Gender", StringType(), True),
    StructField("Postcode", StringType(), True),
    StructField("City", StringType(), True),
    StructField("Region", StringType(), True),
    StructField("RegistrationDate", DateType(), True),
    StructField("BloodGroup", StringType(), True),
    StructField("PatientStatus", StringType(), True),
    StructField("LastUpdated", TimestampType(), True)
])

print("PATIENT SCHEMA: DEFINED")

# COMMAND ----------

# MAGIC %md
# MAGIC Generate patient records

# COMMAND ----------

locations = [
    ("London", "Greater London", "SW"),
    ("Glasgow", "Central Scotland", "G"),
    ("Edinburgh", "East Scotland", "EH"),
    ("Manchester", "North West", "M"),
    ("Birmingham", "West Midlands", "B"),
    ("Leeds", "Yorkshire", "LS"),
    ("Liverpool", "North West", "L"),
    ("Bristol", "South West", "BS"),
    ("Cardiff", "South Wales", "CF"),
    ("Newcastle", "North East", "NE"),
    ("Belfast", "Northern Ireland", "BT"),
    ("Nottingham", "East Midlands", "NG")
]

blood_groups = [
    "A+", "A-", "B+", "B-",
    "AB+", "AB-", "O+", "O-"
]

patients = []

for i in range(1, PATIENT_COUNT + 1):

    city, region, postcode_area = rng.choice(locations)

    dob = REFERENCE_DATE - timedelta(
        days=rng.randint(0, 95 * 365)
    )

    earliest_registration = max(
        dob, date(2010, 1, 1)
    )

    registration_date = earliest_registration + timedelta(
        days=rng.randint(
            0,
            (REFERENCE_DATE - earliest_registration).days
        )
    )

    updated_date = registration_date + timedelta(
        days=rng.randint(
            0,
            (REFERENCE_DATE - registration_date).days
        )
    )

    patients.append((
        f"PAT{i:07d}",
        f"SyntheticFirst{i:07d}",
        f"SyntheticLast{i:07d}",
        dob,
        rng.choice(["Male", "Female", "Unknown"]),
        f"{postcode_area}{rng.randint(1, 9)} 0ZZ",
        city,
        region,
        registration_date,
        rng.choice(blood_groups),
        rng.choices(
            ["Active", "Inactive"],
            weights=[95, 5]
        )[0],
        datetime.combine(
            updated_date,
            datetime.min.time()
        )
    ))

df_patients = spark.createDataFrame(
    patients,
    schema=patient_schema
)

display(df_patients.limit(10))

print(f"Generated records: {df_patients.count():,}")

# COMMAND ----------

# MAGIC %md
# MAGIC Introducing Data quality issues

# COMMAND ----------

df_patients_dirty = (
    df_patients

    .withColumn(
        "FirstName",
        F.when(
            F.col("PatientID").between(
                "PAT0000001", "PAT0000020"
            ),
            F.lit(None).cast("string")
        ).otherwise(F.col("FirstName"))
    )

    .withColumn(
        "DateOfBirth",
        F.when(
            F.col("PatientID").between(
                "PAT0000021", "PAT0000040"
            ),
            F.lit("2030-01-01").cast("date")
        ).otherwise(F.col("DateOfBirth"))
    )

    .withColumn(
        "BloodGroup",
        F.when(
            F.col("PatientID").between(
                "PAT0000041", "PAT0000055"
            ),
            F.lit("INVALID")
        ).otherwise(F.col("BloodGroup"))
    )

    .withColumn(
        "Postcode",
        F.when(
            F.col("PatientID").between(
                "PAT0000056", "PAT0000080"
            ),
            F.lit(None).cast("string")
        ).otherwise(F.col("Postcode"))
    )

    .withColumn(
        "Gender",
        F.when(
            F.col("PatientID").between(
                "PAT0000081", "PAT0000110"
            ),
            F.concat(
                F.lit(" "),
                F.lower(F.col("Gender")),
                F.lit(" ")
            )
        ).otherwise(F.col("Gender"))
    )

    .withColumn(
        "PatientStatus",
        F.when(
            F.col("PatientID").between(
                "PAT0000111", "PAT0000120"
            ),
            F.lit("UNKNOWN_STATUS")
        ).otherwise(F.col("PatientStatus"))
    )
)

df_duplicates = df_patients_dirty.filter(
    F.col("PatientID").between(
        "PAT0000121", "PAT0000170"
    )
)

df_patients_source = df_patients_dirty.unionByName(
    df_duplicates
)

print("DATA QUALITY ISSUES: INJECTED")

# COMMAND ----------

total_records = df_patients_source.count()

unique_patients = (
    df_patients_source
    .select("PatientID")
    .distinct()
    .count()
)

duplicate_records = total_records - unique_patients

assert total_records == 5050
assert unique_patients == 5000
assert duplicate_records == 50

print(f"Total source records: {total_records:,}")
print(f"Unique patients:      {unique_patients:,}")
print(f"Duplicate records:    {duplicate_records:,}")

print("\nPATIENT SOURCE VALIDATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Publish to upstream storage

# COMMAND ----------

(
    df_patients_source
    .coalesce(1)
    .write
    .mode("overwrite")
    .option("header", "true")
    .option("dateFormat", "yyyy-MM-dd")
    .option("timestampFormat", "yyyy-MM-dd HH:mm:ss")
    .csv(PATIENT_OUTPUT_PATH)
)

display(dbutils.fs.ls(PATIENT_OUTPUT_PATH))

print("PATIENT SOURCE DATA: PUBLISHED")

# COMMAND ----------

# MAGIC %md
# MAGIC Read back and verify

# COMMAND ----------

df_patients_readback = (
    spark.read
    .option("header", "true")
    .option("dateFormat", "yyyy-MM-dd")
    .option("timestampFormat", "yyyy-MM-dd HH:mm:ss")
    .option("mode", "FAILFAST")
    .schema(patient_schema)
    .csv(PATIENT_OUTPUT_PATH)
)

assert df_patients_readback.count() == 5050

assert df_patients_readback.exceptAll(
    df_patients_source
).count() == 0

assert df_patients_source.exceptAll(
    df_patients_readback
).count() == 0

display(df_patients_readback.limit(10))

print("PATIENT STORAGE VALIDATION: PASSED")

# COMMAND ----------

source_count = df_patients_source.count()
readback_count = df_patients_readback.count()

source_only = df_patients_source.exceptAll(
    df_patients_readback
)

readback_only = df_patients_readback.exceptAll(
    df_patients_source
)

print(f"Original source records: {source_count:,}")
print(f"Stored source records:   {readback_count:,}")

print(f"Source-only records:     {source_only.count():,}")
print(f"Readback-only records:   {readback_only.count():,}")

# COMMAND ----------

print("ORIGINAL SOURCE DIFFERENCES")

display(
    source_only.orderBy("PatientID").limit(10)
)

print("STORED DATA DIFFERENCES")

display(
    readback_only.orderBy("PatientID").limit(10)
)

# COMMAND ----------

(
    df_patients_source
    .coalesce(1)
    .write
    .mode("overwrite")
    .option("header", "true")
    .option("dateFormat", "yyyy-MM-dd")
    .option("timestampFormat", "yyyy-MM-dd HH:mm:ss")
    .option("ignoreLeadingWhiteSpace", "false")
    .option("ignoreTrailingWhiteSpace", "false")
    .csv(PATIENT_OUTPUT_PATH)
)

display(dbutils.fs.ls(PATIENT_OUTPUT_PATH))

print("PATIENT SOURCE DATA: PUBLISHED")

# COMMAND ----------

df_patients_readback = (
    spark.read
    .option("header", "true")
    .option("dateFormat", "yyyy-MM-dd")
    .option("timestampFormat", "yyyy-MM-dd HH:mm:ss")
    .option("ignoreLeadingWhiteSpace", "false")
    .option("ignoreTrailingWhiteSpace", "false")
    .option("mode", "FAILFAST")
    .schema(patient_schema)
    .csv(PATIENT_OUTPUT_PATH)
)

source_count = df_patients_source.count()
stored_count = df_patients_readback.count()

source_only_count = (
    df_patients_source
    .exceptAll(df_patients_readback)
    .count()
)

readback_only_count = (
    df_patients_readback
    .exceptAll(df_patients_source)
    .count()
)

print(f"Original records:      {source_count:,}")
print(f"Stored records:        {stored_count:,}")
print(f"Source-only records:   {source_only_count}")
print(f"Readback-only records: {readback_only_count}")

assert source_count == stored_count == 5050, "Record count mismatch"

assert source_only_count == 0, "Source content mismatch"

assert readback_only_count == 0, "Stored content mismatch"

print("\nPATIENT STORAGE VALIDATION: PASSED")