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

rng = random.Random(RANDOM_SEED + 4)

REFERENCE_DATE = date(2026, 11, 30)
START_DATE = date(2025, 12, 1)

UPSTREAM_PATH = (
    f"/Volumes/{CATALOG_NAME}/{RAW_SCHEMA}/upstream_files"
)

ADMISSION_OUTPUT_PATH = (
    f"{UPSTREAM_PATH}/admissions/initial"
)

ADMISSION_COUNT = DATASETS["admissions"]["records"]

print(f"Planned admissions: {ADMISSION_COUNT:,}")
print(f"Output path: {ADMISSION_OUTPUT_PATH}")

# COMMAND ----------

# MAGIC %md
# MAGIC Load reference datasets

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
        F.col("EmergencyDepartment")
        .cast("boolean")
        .alias("EmergencyDepartment")
    )
)

df_practitioner_reference = (
    spark.read
    .parquet(f"{UPSTREAM_PATH}/practitioners/initial")
    .filter(
        (F.col("PractitionerStatus") == "Active") &
        F.col("ProfessionalRole").isin("Doctor", "Consultant")
    )
    .join(
        df_hospital_reference,
        on="HospitalID",
        how="inner"
    )
    .select(
        "PractitionerID",
        "HospitalID",
        "Specialty",
        "HireDate",
        "EmergencyDepartment"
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

print("ADMISSION REFERENCE DATA: LOADED")

# COMMAND ----------

# MAGIC %md
# MAGIC Define Admission schema

# COMMAND ----------

admission_schema = StructType([
    StructField("AdmissionID", StringType(), False),
    StructField("PatientID", StringType(), True),
    StructField("HospitalID", StringType(), True),
    StructField("PractitionerID", StringType(), True),
    StructField("AdmissionDate", DateType(), True),
    StructField("DischargeDate", DateType(), True),
    StructField("AdmissionType", StringType(), True),
    StructField("Specialty", StringType(), True),
    StructField("DiagnosisCategory", StringType(), True),
    StructField("WardType", StringType(), True),
    StructField("AdmissionStatus", StringType(), True),
    StructField("DischargeOutcome", StringType(), True),
    StructField("LengthOfStayDays", IntegerType(), True),
    StructField("LastUpdated", TimestampType(), True)
])

print("ADMISSION SCHEMA: DEFINED")

# COMMAND ----------

# MAGIC %md
# MAGIC Generate Admission Records

# COMMAND ----------

diagnosis_categories = [
    "Cardiovascular",
    "Respiratory",
    "Musculoskeletal",
    "Neurological",
    "Digestive",
    "Infectious Disease",
    "Endocrine",
    "Injury",
    "Other"
]

admissions = []

for i in range(1, ADMISSION_COUNT + 1):

    patient = rng.choice(patient_reference)
    practitioner = rng.choice(practitioner_reference)

    earliest_date = max(
        START_DATE,
        patient["RegistrationDate"],
        practitioner["HireDate"]
    )

    admission_date = earliest_date + timedelta(
        days=rng.randint(
            0,
            (REFERENCE_DATE - earliest_date).days
        )
    )

    if practitioner["EmergencyDepartment"]:

        admission_type = rng.choices(
            ["Emergency", "Elective"],
            weights=[60, 40]
        )[0]

    else:

        admission_type = "Elective"

    planned_stay = rng.choices(
        [1, 2, 3, 5, 7, 10, 14, 21, 30],
        weights=[15, 20, 20, 15, 10, 8, 6, 4, 2]
    )[0]

    planned_discharge = admission_date + timedelta(
        days=planned_stay
    )

    if planned_discharge > REFERENCE_DATE:

        discharge_date = None
        admission_status = "Admitted"
        discharge_outcome = None

        length_of_stay = (
            REFERENCE_DATE - admission_date
        ).days

        last_updated = REFERENCE_DATE

    else:

        discharge_date = planned_discharge
        admission_status = "Discharged"

        discharge_outcome = rng.choices(
            [
                "Recovered",
                "Improved",
                "Transferred",
                "Self Discharged",
                "Deceased"
            ],
            weights=[35, 55, 7, 2, 1]
        )[0]

        length_of_stay = planned_stay
        last_updated = discharge_date

    admissions.append((
        f"ADM{i:08d}",
        patient["PatientID"],
        practitioner["HospitalID"],
        practitioner["PractitionerID"],
        admission_date,
        discharge_date,
        admission_type,
        practitioner["Specialty"],
        rng.choice(diagnosis_categories),
        rng.choices(
            [
                "General Ward",
                "Surgical Ward",
                "Medical Ward",
                "Intensive Care"
            ],
            weights=[45, 25, 25, 5]
        )[0],
        admission_status,
        discharge_outcome,
        length_of_stay,
        datetime.combine(
            last_updated,
            datetime.min.time()
        )
    ))

df_admissions = spark.createDataFrame(
    admissions,
    schema=admission_schema
)

display(df_admissions.limit(10))

print(f"Generated admissions: {df_admissions.count():,}")

# COMMAND ----------

# MAGIC %md
# MAGIC Validate baselibe records

# COMMAND ----------

invalid_dates = df_admissions.filter(
    (F.col("DischargeDate") < F.col("AdmissionDate")) |
    (F.col("AdmissionDate") > F.lit(REFERENCE_DATE)) |
    (F.col("DischargeDate") > F.lit(REFERENCE_DATE))
).count()

invalid_length_of_stay = df_admissions.filter(
    F.col("LengthOfStayDays") !=
    F.datediff(
        F.coalesce(
            F.col("DischargeDate"),
            F.lit(REFERENCE_DATE)
        ),
        F.col("AdmissionDate")
    )
).count()

invalid_practitioners = (
    df_admissions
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
    df_admissions
    .join(
        df_patient_reference.select("PatientID"),
        on="PatientID",
        how="left_anti"
    )
    .count()
)

invalid_emergency = (
    df_admissions
    .join(
        df_hospital_reference,
        on="HospitalID"
    )
    .filter(
        (F.col("AdmissionType") == "Emergency") &
        (~F.col("EmergencyDepartment"))
    )
    .count()
)

assert df_admissions.count() == ADMISSION_COUNT

assert (
    df_admissions.select("AdmissionID")
    .distinct().count()
) == ADMISSION_COUNT

assert invalid_dates == 0
assert invalid_length_of_stay == 0
assert invalid_practitioners == 0
assert invalid_patients == 0
assert invalid_emergency == 0

print(f"Invalid dates: {invalid_dates}")
print(f"Invalid length of stay: {invalid_length_of_stay}")
print(f"Invalid practitioner references: {invalid_practitioners}")
print(f"Invalid patient references: {invalid_patients}")
print(f"Invalid emergency admissions: {invalid_emergency}")

print("\nADMISSION BASELINE VALIDATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Introduce data quality defects

# COMMAND ----------

def id_range(start, end):

    return F.col("AdmissionID").between(
        f"ADM{start:08d}",
        f"ADM{end:08d}"
    )

df_admissions_dirty = (
    df_admissions

    .withColumn(
        "PatientID",
        F.when(
            id_range(1, 30),
            F.lit(None).cast("string")
        ).otherwise(F.col("PatientID"))
    )

    .withColumn(
        "HospitalID",
        F.when(
            id_range(31, 60),
            F.lit("HOSP9999")
        ).otherwise(F.col("HospitalID"))
    )

    .withColumn(
        "DischargeDate",
        F.when(
            id_range(61, 90),
            F.date_sub(F.col("AdmissionDate"), 2)
        ).otherwise(F.col("DischargeDate"))
    )

    .withColumn(
        "LengthOfStayDays",
        F.when(
            id_range(91, 120),
            F.lit(-5)
        ).otherwise(F.col("LengthOfStayDays"))
    )

    .withColumn(
        "AdmissionStatus",
        F.when(
            id_range(121, 150),
            F.lit("INVALID_STATUS")
        ).otherwise(F.col("AdmissionStatus"))
    )

    .withColumn(
        "AdmissionType",
        F.when(
            id_range(151, 200),
            F.concat(
                F.lit(" "),
                F.lower(F.col("AdmissionType")),
                F.lit(" ")
            )
        ).otherwise(F.col("AdmissionType"))
    )
)

df_admission_duplicates = (
    df_admissions_dirty
    .filter(id_range(201, 300))
)

df_admissions_source = (
    df_admissions_dirty
    .unionByName(df_admission_duplicates)
)

print("ADMISSION DATA QUALITY DEFECTS: INJECTED")

# COMMAND ----------

# MAGIC %md
# MAGIC Validate final source dataset

# COMMAND ----------

total_records = df_admissions_source.count()

unique_records = (
    df_admissions_source
    .select("AdmissionID")
    .distinct()
    .count()
)

duplicate_records = total_records - unique_records

assert total_records == 15100
assert unique_records == 15000
assert duplicate_records == 100

print(f"Total source records: {total_records:,}")
print(f"Unique admissions:    {unique_records:,}")
print(f"Duplicate records:    {duplicate_records:,}")

print("\nADMISSION SOURCE VALIDATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Publish paraquet dataset

# COMMAND ----------

(
    df_admissions_source
    .coalesce(1)
    .write
    .mode("overwrite")
    .option("compression", "snappy")
    .parquet(ADMISSION_OUTPUT_PATH)
)

display(dbutils.fs.ls(ADMISSION_OUTPUT_PATH))

print("ADMISSION SOURCE DATA: PUBLISHED")

# COMMAND ----------

# MAGIC %md
# MAGIC Readback and validate

# COMMAND ----------

df_admissions_readback = (
    spark.read
    .parquet(ADMISSION_OUTPUT_PATH)
)

source_count = df_admissions_source.count()
stored_count = df_admissions_readback.count()

source_only_count = (
    df_admissions_source
    .exceptAll(df_admissions_readback)
    .count()
)

readback_only_count = (
    df_admissions_readback
    .exceptAll(df_admissions_source)
    .count()
)

print(f"Original records:      {source_count:,}")
print(f"Stored records:        {stored_count:,}")
print(f"Source-only records:   {source_only_count}")
print(f"Readback-only records: {readback_only_count}")

assert source_count == stored_count == 15100
assert source_only_count == 0
assert readback_only_count == 0

print("\nADMISSION STORAGE VALIDATION: PASSED")