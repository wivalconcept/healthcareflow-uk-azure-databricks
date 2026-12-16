# Databricks notebook source
# MAGIC %md
# MAGIC Load configuration

# COMMAND ----------

# MAGIC %run ../00_Configuration/00_Project_Configuration

# COMMAND ----------

# MAGIC %md
# MAGIC Import Lbraries and initialise settings

# COMMAND ----------

import random

from datetime import date, timedelta
from pyspark.sql import functions as F
from pyspark.sql.types import *

rng = random.Random(RANDOM_SEED + 1)

REFERENCE_DATE = date(2026, 11, 30)

UPSTREAM_PATH = (
    f"/Volumes/{CATALOG_NAME}/{RAW_SCHEMA}/upstream_files"
)

HOSPITAL_OUTPUT_PATH = (
    f"{UPSTREAM_PATH}/hospitals/initial"
)

HOSPITAL_COUNT = DATASETS["hospitals"]["records"]

print(f"Hospital records: {HOSPITAL_COUNT}")
print(f"Output path: {HOSPITAL_OUTPUT_PATH}")

# COMMAND ----------

# MAGIC %md
# MAGIC Define hospital schema

# COMMAND ----------

hospital_schema = StructType([
    StructField("HospitalID", StringType(), False),
    StructField("HospitalName", StringType(), False),
    StructField("HospitalType", StringType(), True),
    StructField("City", StringType(), True),
    StructField("Region", StringType(), True),
    StructField("Country", StringType(), True),
    StructField("BedCapacity", IntegerType(), True),
    StructField("EmergencyDepartment", BooleanType(), True),
    StructField("OpeningDate", DateType(), True),
    StructField("HospitalStatus", StringType(), True),
    StructField("LastUpdated", DateType(), True)
])

print("HOSPITAL SCHEMA: DEFINED")

# COMMAND ----------

# MAGIC %md
# MAGIC Generate Hospital records

# COMMAND ----------

locations = [
    ("London", "Greater London", "England"),
    ("Glasgow", "Central Scotland", "Scotland"),
    ("Edinburgh", "East Scotland", "Scotland"),
    ("Manchester", "North West", "England"),
    ("Birmingham", "West Midlands", "England"),
    ("Leeds", "Yorkshire", "England"),
    ("Liverpool", "North West", "England"),
    ("Bristol", "South West", "England"),
    ("Cardiff", "South Wales", "Wales"),
    ("Newcastle", "North East", "England"),
    ("Belfast", "Northern Ireland", "Northern Ireland"),
    ("Nottingham", "East Midlands", "England")
]

hospital_types = [
    "General",
    "Teaching",
    "Specialist",
    "Community"
]

capacity = {
    "General": (200, 800),
    "Teaching": (500, 1500),
    "Specialist": (100, 400),
    "Community": (30, 150)
}

hospitals = []

for i in range(1, HOSPITAL_COUNT + 1):

    city, region, country = locations[
        (i - 1) % len(locations)
    ]

    hospital_type = rng.choice(hospital_types)

    min_beds, max_beds = capacity[hospital_type]

    hospitals.append((
        f"HOSP{i:04d}",
        f"Synthetic {city} Hospital {i:02d}",
        hospital_type,
        city,
        region,
        country,
        rng.randint(min_beds, max_beds),
        hospital_type in ["General", "Teaching"],
        date(1950, 1, 1) + timedelta(
            days=rng.randint(0, 25000)
        ),
        "Operational",
        REFERENCE_DATE
    ))

df_hospitals = spark.createDataFrame(
    hospitals,
    schema=hospital_schema
)

display(df_hospitals)

print(f"Generated hospitals: {df_hospitals.count()}")

# COMMAND ----------

# MAGIC %md
# MAGIC Validate Hospital records

# COMMAND ----------

total_hospitals = df_hospitals.count()

unique_hospitals = (
    df_hospitals
    .select("HospitalID")
    .distinct()
    .count()
)

invalid_hospitals = df_hospitals.filter(
    F.col("HospitalID").isNull() |
    F.col("HospitalName").isNull() |
    F.col("BedCapacity").isNull() |
    (F.col("BedCapacity") <= 0) |
    (F.col("OpeningDate") > F.col("LastUpdated"))
).count()

print(f"Total hospitals:   {total_hospitals}")
print(f"Unique hospitals:  {unique_hospitals}")
print(f"Invalid hospitals: {invalid_hospitals}")

assert total_hospitals == HOSPITAL_COUNT
assert unique_hospitals == HOSPITAL_COUNT
assert invalid_hospitals == 0

print("HOSPITAL SOURCE VALIDATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Profile Hospital capacity

# COMMAND ----------

display(
    df_hospitals
    .groupBy("HospitalType")
    .agg(
        F.count("*").alias("TotalHospitals"),
        F.sum("BedCapacity").alias("TotalBeds"),
        F.round(
            F.avg("BedCapacity"), 2
        ).alias("AverageCapacity")
    )
    .orderBy(F.desc("TotalBeds"))
)

# COMMAND ----------

# MAGIC %md
# MAGIC Publish upstream storage

# COMMAND ----------

(
    df_hospitals
    .coalesce(1)
    .write
    .mode("overwrite")
    .option("header", "true")
    .option("dateFormat", "yyyy-MM-dd")
    .option("ignoreLeadingWhiteSpace", "false")
    .option("ignoreTrailingWhiteSpace", "false")
    .csv(HOSPITAL_OUTPUT_PATH)
)

display(dbutils.fs.ls(HOSPITAL_OUTPUT_PATH))

print("HOSPITAL SOURCE DATA: PUBLISHED")

# COMMAND ----------

# MAGIC %md
# MAGIC Readback and Validate

# COMMAND ----------

df_hospitals_readback = (
    spark.read
    .option("header", "true")
    .option("dateFormat", "yyyy-MM-dd")
    .option("ignoreLeadingWhiteSpace", "false")
    .option("ignoreTrailingWhiteSpace", "false")
    .option("mode", "FAILFAST")
    .schema(hospital_schema)
    .csv(HOSPITAL_OUTPUT_PATH)
)

source_count = df_hospitals.count()
stored_count = df_hospitals_readback.count()

source_only_count = (
    df_hospitals
    .exceptAll(df_hospitals_readback)
    .count()
)

readback_only_count = (
    df_hospitals_readback
    .exceptAll(df_hospitals)
    .count()
)

print(f"Original records:      {source_count}")
print(f"Stored records:        {stored_count}")
print(f"Source-only records:   {source_only_count}")
print(f"Readback-only records: {readback_only_count}")

assert source_count == stored_count == HOSPITAL_COUNT
assert source_only_count == 0, "Source content mismatch"
assert readback_only_count == 0, "Stored content mismatch"

print("\nHOSPITAL STORAGE VALIDATION: PASSED")