# Databricks notebook source
# MAGIC %md
# MAGIC load project configuration

# COMMAND ----------

# MAGIC %run ../00_Configuration/00_Project_Configuration

# COMMAND ----------

# MAGIC %md
# MAGIC Imports and settings

# COMMAND ----------

import random

from datetime import date, datetime, timedelta
from pyspark.sql import functions as F
from pyspark.sql.types import *

rng = random.Random(RANDOM_SEED + 5)

REFERENCE_DATE = date(2026, 11, 30)
START_DATE = date(2025, 12, 1)

UPSTREAM_PATH = (
    f"/Volumes/{CATALOG_NAME}/{RAW_SCHEMA}/upstream_files"
)

WAITING_LIST_OUTPUT_PATH = (
    f"{UPSTREAM_PATH}/waiting_lists/initial"
)

REFERRAL_COUNT = DATASETS["waiting_lists"]["records"]

TARGET_WAITING_DAYS = 126

print(f"Planned referrals: {REFERRAL_COUNT:,}")
print(f"Target waiting days: {TARGET_WAITING_DAYS}")
print(f"Output path: {WAITING_LIST_OUTPUT_PATH}")

# COMMAND ----------

# MAGIC %md
# MAGIC Load reference dataset

# COMMAND ----------

df_patient_reference = (
    spark.read
    .option("header", "true")
    .csv(f"{UPSTREAM_PATH}/patients/initial")
    .select(
        "PatientID",
        "PatientStatus",
        F.to_date("RegistrationDate").alias("RegistrationDate")
    )
    .dropDuplicates(["PatientID"])
    .filter(F.col("PatientStatus") == "Active")
)

df_hospital_reference = (
    spark.read
    .option("header", "true")
    .csv(f"{UPSTREAM_PATH}/hospitals/initial")
    .select(
        "HospitalID",
        F.to_date("OpeningDate").alias("OpeningDate")
    )
)

df_practitioner_reference = (
    spark.read
    .parquet(f"{UPSTREAM_PATH}/practitioners/initial")
    .filter(
        (F.col("PractitionerStatus") == "Active") &
        F.col("ProfessionalRole").isin(
            "Doctor",
            "Consultant"
        )
    )
    .join(
        df_hospital_reference,
        on="HospitalID",
        how="inner"
    )
    .select(
        "HospitalID",
        "Specialty",
        "OpeningDate"
    )
    .distinct()
)

patient_reference = (
    df_patient_reference
    .orderBy("PatientID")
    .collect()
)

service_reference = (
    df_practitioner_reference
    .orderBy("HospitalID", "Specialty")
    .collect()
)

assert len(patient_reference) > 0
assert len(service_reference) > 0

print(f"Eligible patients: {len(patient_reference):,}")
print(f"Available hospital services: {len(service_reference):,}")

print("WAITING LIST REFERENCE DATA: LOADED")

# COMMAND ----------

# MAGIC %md
# MAGIC Define waiting list schema

# COMMAND ----------

waiting_list_schema = StructType([
    StructField("ReferralID", StringType(), False),
    StructField("PatientID", StringType(), True),
    StructField("HospitalID", StringType(), True),
    StructField("Specialty", StringType(), True),
    StructField("ReferralDate", DateType(), True),
    StructField("ReferralSource", StringType(), True),
    StructField("Priority", StringType(), True),
    StructField("TreatmentDate", DateType(), True),
    StructField("ClosureDate", DateType(), True),
    StructField("ReferralStatus", StringType(), True),
    StructField("WaitingDays", IntegerType(), True),
    StructField("TargetWaitingDays", IntegerType(), True),
    StructField("LastUpdated", TimestampType(), True)
])

print("WAITING LIST SCHEMA: DEFINED")

# COMMAND ----------

# MAGIC %md
# MAGIC Genearate referal records

# COMMAND ----------

referrals = []

for i in range(1, REFERRAL_COUNT + 1):

    patient = rng.choice(patient_reference)
    service = rng.choice(service_reference)

    earliest_date = max(
        START_DATE,
        patient["RegistrationDate"],
        service["OpeningDate"]
    )

    referral_date = earliest_date + timedelta(
        days=rng.randint(
            0,
            (REFERENCE_DATE - earliest_date).days
        )
    )

    priority = rng.choices(
        ["Routine", "Urgent"],
        weights=[80, 20]
    )[0]

    if priority == "Urgent":
        planned_wait = rng.randint(1, 60)
    else:
        planned_wait = rng.randint(7, 300)

    planned_treatment = referral_date + timedelta(
        days=planned_wait
    )

    treatment_date = None
    closure_date = None

    if rng.random() < 0.05:

        referral_status = "Cancelled"

        closure_date = min(
            referral_date + timedelta(
                days=rng.randint(1, 90)
            ),
            REFERENCE_DATE
        )

        last_updated = closure_date

    elif planned_treatment <= REFERENCE_DATE:

        referral_status = "Treated"
        treatment_date = planned_treatment
        closure_date = treatment_date
        last_updated = treatment_date

    else:

        referral_status = "Waiting"
        last_updated = REFERENCE_DATE

    waiting_end_date = (
        closure_date
        if closure_date is not None
        else REFERENCE_DATE
    )

    waiting_days = (
        waiting_end_date - referral_date
    ).days

    referrals.append((
        f"REF{i:08d}",
        patient["PatientID"],
        service["HospitalID"],
        service["Specialty"],
        referral_date,
        rng.choices(
            [
                "GP Referral",
                "Hospital Referral",
                "Community Referral",
                "Self Referral"
            ],
            weights=[70, 20, 8, 2]
        )[0],
        priority,
        treatment_date,
        closure_date,
        referral_status,
        waiting_days,
        TARGET_WAITING_DAYS,
        datetime.combine(
            last_updated,
            datetime.min.time()
        )
    ))

df_waiting_lists = spark.createDataFrame(
    referrals,
    schema=waiting_list_schema
)

display(df_waiting_lists.limit(10))

print(f"Generated referrals: {df_waiting_lists.count():,}")

# COMMAND ----------

# MAGIC %md
# MAGIC Validate baseline records

# COMMAND ----------

invalid_dates = df_waiting_lists.filter(
    (F.col("ReferralDate") > F.lit(REFERENCE_DATE)) |
    (F.col("TreatmentDate") < F.col("ReferralDate")) |
    (F.col("TreatmentDate") > F.lit(REFERENCE_DATE)) |
    (F.col("ClosureDate") < F.col("ReferralDate")) |
    (F.col("ClosureDate") > F.lit(REFERENCE_DATE))
).count()

invalid_waiting_days = df_waiting_lists.filter(
    (F.col("WaitingDays") < 0) |
    (
        F.col("WaitingDays") !=
        F.datediff(
            F.coalesce(
                F.col("ClosureDate"),
                F.lit(REFERENCE_DATE)
            ),
            F.col("ReferralDate")
        )
    )
).count()

invalid_patients = (
    df_waiting_lists
    .join(
        df_patient_reference.select("PatientID"),
        on="PatientID",
        how="left_anti"
    )
    .count()
)

invalid_services = (
    df_waiting_lists
    .join(
        df_practitioner_reference.select(
            "HospitalID",
            "Specialty"
        ).distinct(),
        on=["HospitalID", "Specialty"],
        how="left_anti"
    )
    .count()
)

invalid_status = df_waiting_lists.filter(
    (
        (F.col("ReferralStatus") == "Treated") &
        (
            F.col("TreatmentDate").isNull() |
            F.col("ClosureDate").isNull() |
            (F.col("TreatmentDate") != F.col("ClosureDate"))
        )
    ) |
    (
        (F.col("ReferralStatus") == "Waiting") &
        (
            F.col("TreatmentDate").isNotNull() |
            F.col("ClosureDate").isNotNull()
        )
    ) |
    (
        (F.col("ReferralStatus") == "Cancelled") &
        (
            F.col("TreatmentDate").isNotNull() |
            F.col("ClosureDate").isNull()
        )
    )
).count()

assert df_waiting_lists.count() == REFERRAL_COUNT

assert (
    df_waiting_lists.select("ReferralID")
    .distinct().count()
) == REFERRAL_COUNT

assert invalid_dates == 0
assert invalid_waiting_days == 0
assert invalid_patients == 0
assert invalid_services == 0
assert invalid_status == 0

print(f"Invalid dates: {invalid_dates}")
print(f"Invalid waiting days: {invalid_waiting_days}")
print(f"Invalid patient references: {invalid_patients}")
print(f"Invalid hospital services: {invalid_services}")
print(f"Invalid referral statuses: {invalid_status}")

print("\nWAITING LIST BASELINE VALIDATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Introducing data quality defects

# COMMAND ----------

def id_range(start, end):

    return F.col("ReferralID").between(
        f"REF{start:08d}",
        f"REF{end:08d}"
    )

df_waiting_lists_dirty = (
    df_waiting_lists

    .withColumn(
        "PatientID",
        F.when(
            id_range(1, 20),
            F.lit(None).cast("string")
        ).otherwise(F.col("PatientID"))
    )

    .withColumn(
        "HospitalID",
        F.when(
            id_range(21, 40),
            F.lit("HOSP9999")
        ).otherwise(F.col("HospitalID"))
    )

    .withColumn(
        "WaitingDays",
        F.when(
            id_range(41, 60),
            F.lit(-10)
        ).otherwise(F.col("WaitingDays"))
    )

    .withColumn(
        "ReferralStatus",
        F.when(
            id_range(61, 80),
            F.lit("INVALID_STATUS")
        ).when(
            id_range(101, 150),
            F.concat(
                F.lit(" "),
                F.lower(F.col("ReferralStatus")),
                F.lit(" ")
            )
        ).otherwise(F.col("ReferralStatus"))
    )

    .withColumn(
        "Priority",
        F.when(
            id_range(81, 100),
            F.lit("UNKNOWN_PRIORITY")
        ).otherwise(F.col("Priority"))
    )
)

df_waiting_list_duplicates = (
    df_waiting_lists_dirty
    .filter(id_range(151, 250))
)

df_waiting_lists_source = (
    df_waiting_lists_dirty
    .unionByName(df_waiting_list_duplicates)
)

print("WAITING LIST DATA QUALITY DEFECTS: INJECTED")

# COMMAND ----------

# MAGIC %md
# MAGIC Validate final source dataset

# COMMAND ----------

total_records = df_waiting_lists_source.count()

unique_records = (
    df_waiting_lists_source
    .select("ReferralID")
    .distinct()
    .count()
)

duplicate_records = total_records - unique_records

assert total_records == 10100
assert unique_records == 10000
assert duplicate_records == 100

print(f"Total source records: {total_records:,}")
print(f"Unique referrals:     {unique_records:,}")
print(f"Duplicate records:    {duplicate_records:,}")

print("\nWAITING LIST SOURCE VALIDATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Publish dataset

# COMMAND ----------

(
    df_waiting_lists_source
    .coalesce(1)
    .write
    .mode("overwrite")
    .option("header", "true")
    .option("dateFormat", "yyyy-MM-dd")
    .option("timestampFormat", "yyyy-MM-dd HH:mm:ss")
    .option("ignoreLeadingWhiteSpace", "false")
    .option("ignoreTrailingWhiteSpace", "false")
    .csv(WAITING_LIST_OUTPUT_PATH)
)

display(dbutils.fs.ls(WAITING_LIST_OUTPUT_PATH))

print("WAITING LIST SOURCE DATA: PUBLISHED")

# COMMAND ----------

# MAGIC %md
# MAGIC Readback and validate

# COMMAND ----------

df_waiting_lists_readback = (
    spark.read
    .schema(waiting_list_schema)
    .option("header", "true")
    .option("dateFormat", "yyyy-MM-dd")
    .option("timestampFormat", "yyyy-MM-dd HH:mm:ss")
    .option("ignoreLeadingWhiteSpace", "false")
    .option("ignoreTrailingWhiteSpace", "false")
    .option("mode", "FAILFAST")
    .csv(WAITING_LIST_OUTPUT_PATH)
)

source_count = df_waiting_lists_source.count()
stored_count = df_waiting_lists_readback.count()

source_only_count = (
    df_waiting_lists_source
    .exceptAll(df_waiting_lists_readback)
    .count()
)

readback_only_count = (
    df_waiting_lists_readback
    .exceptAll(df_waiting_lists_source)
    .count()
)

print(f"Original records:      {source_count:,}")
print(f"Stored records:        {stored_count:,}")
print(f"Source-only records:   {source_only_count}")
print(f"Readback-only records: {readback_only_count}")

assert source_count == stored_count == 10100
assert source_only_count == 0
assert readback_only_count == 0

print("\nWAITING LIST STORAGE VALIDATION: PASSED")