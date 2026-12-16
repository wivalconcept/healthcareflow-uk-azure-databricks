# Databricks notebook source
# MAGIC %md
# MAGIC Load configuration

# COMMAND ----------

# MAGIC %run ../00_Configuration/00_Project_Configuration

# COMMAND ----------

# MAGIC %md
# MAGIC Imports and settings

# COMMAND ----------

import random

from datetime import date, timedelta
from pyspark.sql import functions as F
from pyspark.sql.types import *

rng = random.Random(RANDOM_SEED + 2)

REFERENCE_DATE = date(2026, 11, 30)

UPSTREAM_PATH = (
    f"/Volumes/{CATALOG_NAME}/{RAW_SCHEMA}/upstream_files"
)

PRACTITIONER_OUTPUT_PATH = (
    f"{UPSTREAM_PATH}/practitioners/initial"
)

PRACTITIONER_COUNT = DATASETS["practitioners"]["records"]

print(f"Planned practitioners: {PRACTITIONER_COUNT}")
print(f"Output path: {PRACTITIONER_OUTPUT_PATH}")

# COMMAND ----------

# MAGIC %md
# MAGIC Read Hospital reference data

# COMMAND ----------

df_hospital_reference = (
    spark.read
    .option("header", "true")
    .option("ignoreLeadingWhiteSpace", "false")
    .option("ignoreTrailingWhiteSpace", "false")
    .csv(f"{UPSTREAM_PATH}/hospitals/initial")
    .select(
        "HospitalID",
        "HospitalType",
        F.to_date("OpeningDate").alias("OpeningDate"),
        "EmergencyDepartment"
    )
)

hospital_reference = (
    df_hospital_reference
    .orderBy("HospitalID")
    .collect()
)

assert len(hospital_reference) == 30

display(df_hospital_reference.limit(5))

print("HOSPITAL REFERENCE DATA: LOADED")

# COMMAND ----------

# MAGIC %md
# MAGIC Define practioner schema

# COMMAND ----------

practitioner_schema = StructType([
    StructField("PractitionerID", StringType(), False),
    StructField("HospitalID", StringType(), False),
    StructField("FirstName", StringType(), True),
    StructField("LastName", StringType(), True),
    StructField("ProfessionalRole", StringType(), True),
    StructField("Specialty", StringType(), True),
    StructField("EmploymentType", StringType(), True),
    StructField("HireDate", DateType(), True),
    StructField("YearsOfExperience", IntegerType(), True),
    StructField("PractitionerStatus", StringType(), True),
    StructField("LastUpdated", DateType(), True)
])

print("PRACTITIONER SCHEMA: DEFINED")

# COMMAND ----------

# MAGIC %md
# MAGIC Generate practioner records

# COMMAND ----------

roles = [
    "Consultant",
    "Doctor",
    "Nurse",
    "Physiotherapist",
    "Radiographer",
    "Pharmacist"
]

role_weights = [15, 20, 40, 10, 8, 7]

specialties = {
    "Consultant": [
        "Cardiology", "Neurology",
        "Orthopaedics", "Oncology",
        "General Medicine"
    ],
    "Doctor": [
        "General Medicine", "Paediatrics",
        "Geriatrics", "General Surgery"
    ],
    "Nurse": [
        "General Nursing", "Paediatrics",
        "Critical Care", "Mental Health"
    ],
    "Physiotherapist": [
        "Rehabilitation", "Musculoskeletal"
    ],
    "Radiographer": [
        "Diagnostic Imaging", "Radiotherapy"
    ],
    "Pharmacist": [
        "Clinical Pharmacy", "Hospital Pharmacy"
    ]
}

practitioners = []

for i in range(1, PRACTITIONER_COUNT + 1):

    hospital = hospital_reference[
        (i - 1) % len(hospital_reference)
    ]

    role = rng.choices(
        roles,
        weights=role_weights
    )[0]

    specialty = rng.choice(specialties[role])

    experience = rng.randint(
        8 if role == "Consultant" else 1,
        35
    )

    earliest_hire = max(
        hospital["OpeningDate"],
        REFERENCE_DATE - timedelta(days=experience * 365)
    )

    hire_date = earliest_hire + timedelta(
        days=rng.randint(
            0,
            (REFERENCE_DATE - earliest_hire).days
        )
    )

    practitioners.append((
        f"PRAC{i:06d}",
        hospital["HospitalID"],
        f"SyntheticFirst{i:06d}",
        f"SyntheticLast{i:06d}",
        role,
        specialty,
        rng.choices(
            ["Full Time", "Part Time", "Contract"],
            weights=[75, 20, 5]
        )[0],
        hire_date,
        experience,
        rng.choices(
            ["Active", "Inactive"],
            weights=[95, 5]
        )[0],
        REFERENCE_DATE
    ))

df_practitioners = spark.createDataFrame(
    practitioners,
    schema=practitioner_schema
)

display(df_practitioners.limit(10))

print(f"Generated practitioners: {df_practitioners.count()}")

# COMMAND ----------

# MAGIC %md
# MAGIC Validate record and refrential integrity

# COMMAND ----------

total_records = df_practitioners.count()

unique_records = (
    df_practitioners
    .select("PractitionerID")
    .distinct()
    .count()
)

unmatched_hospitals = (
    df_practitioners
    .join(
        df_hospital_reference.select("HospitalID"),
        on="HospitalID",
        how="left_anti"
    )
    .count()
)

invalid_records = (
    df_practitioners.alias("p")
    .join(
        df_hospital_reference.alias("h"),
        on="HospitalID",
        how="inner"
    )
    .filter(
        F.col("p.HireDate").isNull() |
        F.col("p.YearsOfExperience").isNull() |
        (F.col("p.YearsOfExperience") < 1) |
        (F.col("p.HireDate") > F.col("p.LastUpdated")) |
        (F.col("p.HireDate") < F.col("h.OpeningDate"))
    )
    .count()
)

hospital_coverage = (
    df_practitioners
    .select("HospitalID")
    .distinct()
    .count()
)

print(f"Total practitioners: {total_records}")
print(f"Unique practitioners: {unique_records}")
print(f"Unmatched hospitals: {unmatched_hospitals}")
print(f"Invalid records: {invalid_records}")
print(f"Hospitals covered: {hospital_coverage}")

assert total_records == PRACTITIONER_COUNT
assert unique_records == PRACTITIONER_COUNT
assert unmatched_hospitals == 0
assert invalid_records == 0
assert hospital_coverage == 30

print("\nPRACTITIONER SOURCE VALIDATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Publish to upstream storage

# COMMAND ----------

(
    df_practitioners
    .coalesce(1)
    .write
    .mode("overwrite")
    .option("compression", "snappy")
    .parquet(PRACTITIONER_OUTPUT_PATH)
)

display(dbutils.fs.ls(PRACTITIONER_OUTPUT_PATH))

print("PRACTITIONER SOURCE DATA: PUBLISHED")

# COMMAND ----------

# MAGIC %md
# MAGIC Readback and Validate

# COMMAND ----------

df_practitioners_readback = (
    spark.read
    .parquet(PRACTITIONER_OUTPUT_PATH)
)

source_count = df_practitioners.count()
stored_count = df_practitioners_readback.count()

source_only_count = (
    df_practitioners
    .exceptAll(df_practitioners_readback)
    .count()
)

readback_only_count = (
    df_practitioners_readback
    .exceptAll(df_practitioners)
    .count()
)

print(f"Original records:      {source_count}")
print(f"Stored records:        {stored_count}")
print(f"Source-only records:   {source_only_count}")
print(f"Readback-only records: {readback_only_count}")

assert source_count == stored_count == PRACTITIONER_COUNT
assert source_only_count == 0
assert readback_only_count == 0

print("\nPRACTITIONER STORAGE VALIDATION: PASSED")