# Databricks notebook source
# MAGIC %md
# MAGIC Load Project Configuration

# COMMAND ----------

# MAGIC %run ../00_Configuration/00_Project_Configuration

# COMMAND ----------

# MAGIC %md
# MAGIC Import Libraries and define settings

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import *
from datetime import datetime

BRONZE_DATABASE = f"{CATALOG_NAME}.{BRONZE_SCHEMA}"

BRONZE_CHECKPOINT_PATH = f"{CHECKPOINT_PATH}/bronze"

SCHEMA_STORAGE_PATH = f"{CHECKPOINT_PATH}/schemas"

EXPECTED_BRONZE_COUNTS = {
    "patients": 5050,
    "hospitals": 30,
    "practitioners": 500,
    "appointments": 30150,
    "admissions": 15100,
    "waiting_lists": 10100
}

print(f"Bronze database: {BRONZE_DATABASE}")
print(f"Source path: {SOURCE_PATH}")
print(f"Checkpoint path: {BRONZE_CHECKPOINT_PATH}")
print(f"Schema path: {SCHEMA_STORAGE_PATH}")

print(
    f"Expected initial records: "
    f"{sum(EXPECTED_BRONZE_COUNTS.values()):,}"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Define patients and hospitals schema

# COMMAND ----------

patient_schema = StructType([
    StructField("PatientID", StringType()),
    StructField("FirstName", StringType()),
    StructField("LastName", StringType()),
    StructField("DateOfBirth", DateType()),
    StructField("Gender", StringType()),
    StructField("Postcode", StringType()),
    StructField("City", StringType()),
    StructField("Region", StringType()),
    StructField("RegistrationDate", DateType()),
    StructField("BloodGroup", StringType()),
    StructField("PatientStatus", StringType()),
    StructField("LastUpdated", TimestampType())
])

hospital_schema = StructType([
    StructField("HospitalID", StringType()),
    StructField("HospitalName", StringType()),
    StructField("HospitalType", StringType()),
    StructField("City", StringType()),
    StructField("Region", StringType()),
    StructField("Country", StringType()),
    StructField("BedCapacity", IntegerType()),
    StructField("EmergencyDepartment", BooleanType()),
    StructField("OpeningDate", DateType()),
    StructField("HospitalStatus", StringType()),
    StructField("LastUpdated", DateType())
])

print("PATIENT AND HOSPITAL SCHEMAS: DEFINED")

# COMMAND ----------

# MAGIC %md
# MAGIC Define practitioner schema

# COMMAND ----------

practitioner_schema = StructType([
    StructField("PractitionerID", StringType()),
    StructField("HospitalID", StringType()),
    StructField("FirstName", StringType()),
    StructField("LastName", StringType()),
    StructField("ProfessionalRole", StringType()),
    StructField("Specialty", StringType()),
    StructField("EmploymentType", StringType()),
    StructField("HireDate", DateType()),
    StructField("YearsOfExperience", IntegerType()),
    StructField("PractitionerStatus", StringType()),
    StructField("LastUpdated", DateType())
])

print("PRACTITIONER SCHEMA: DEFINED")

# COMMAND ----------

# MAGIC %md
# MAGIC Define nested aponitment schema

# COMMAND ----------

appointment_details_schema = StructType([
    StructField("AppointmentType", StringType()),
    StructField("Specialty", StringType()),
    StructField("ConsultationMode", StringType()),
    StructField("DurationMinutes", IntegerType()),
    StructField("Status", StringType())
])

booking_details_schema = StructType([
    StructField("BookingChannel", StringType()),
    StructField("BookingTimestamp", TimestampType()),
    StructField("Priority", StringType())
])

appointment_schema = StructType([
    StructField("AppointmentID", StringType()),
    StructField("PatientID", StringType()),
    StructField("HospitalID", StringType()),
    StructField("PractitionerID", StringType()),
    StructField("AppointmentTimestamp", TimestampType()),
    StructField("AppointmentDetails", appointment_details_schema),
    StructField("BookingDetails", booking_details_schema),
    StructField("LastUpdated", TimestampType())
])

print("NESTED APPOINTMENT SCHEMA: DEFINED")

# COMMAND ----------

# MAGIC %md
# MAGIC Define Admission schema

# COMMAND ----------

admission_schema = StructType([
    StructField("AdmissionID", StringType()),
    StructField("PatientID", StringType()),
    StructField("HospitalID", StringType()),
    StructField("PractitionerID", StringType()),
    StructField("AdmissionDate", DateType()),
    StructField("DischargeDate", DateType()),
    StructField("AdmissionType", StringType()),
    StructField("Specialty", StringType()),
    StructField("DiagnosisCategory", StringType()),
    StructField("WardType", StringType()),
    StructField("AdmissionStatus", StringType()),
    StructField("DischargeOutcome", StringType()),
    StructField("LengthOfStayDays", IntegerType()),
    StructField("LastUpdated", TimestampType())
])

print("ADMISSION SCHEMA: DEFINED")

# COMMAND ----------

# MAGIC %md
# MAGIC Define waiting list schema

# COMMAND ----------

waiting_list_schema = StructType([
    StructField("ReferralID", StringType()),
    StructField("PatientID", StringType()),
    StructField("HospitalID", StringType()),
    StructField("Specialty", StringType()),
    StructField("ReferralDate", DateType()),
    StructField("ReferralSource", StringType()),
    StructField("Priority", StringType()),
    StructField("TreatmentDate", DateType()),
    StructField("ClosureDate", DateType()),
    StructField("ReferralStatus", StringType()),
    StructField("WaitingDays", IntegerType()),
    StructField("TargetWaitingDays", IntegerType()),
    StructField("LastUpdated", TimestampType())
])

print("WAITING LIST SCHEMA: DEFINED")

# COMMAND ----------

# MAGIC %md
# MAGIC Create metadata-driven ingestion configuration

# COMMAND ----------

DATASET_SCHEMAS = {
    "patients": patient_schema,
    "hospitals": hospital_schema,
    "practitioners": practitioner_schema,
    "appointments": appointment_schema,
    "admissions": admission_schema,
    "waiting_lists": waiting_list_schema
}

BRONZE_CONFIG = {}

for dataset_name, settings in DATASETS.items():

    BRONZE_CONFIG[dataset_name] = {
        "format": settings["format"],
        "primary_key": settings["primary_key"],
        "schema": DATASET_SCHEMAS[dataset_name],

        "source_path":
            f"{SOURCE_PATH}/{dataset_name}",

        "target_table":
            f"{BRONZE_DATABASE}.{dataset_name}",

        "checkpoint_path":
            f"{BRONZE_CHECKPOINT_PATH}/{dataset_name}",

        "schema_path":
            f"{SCHEMA_STORAGE_PATH}/{dataset_name}",

        "expected_count":
            EXPECTED_BRONZE_COUNTS[dataset_name]
    }

print("BRONZE INGESTION CONFIGURATION: CREATED")

# COMMAND ----------

# MAGIC %md
# MAGIC Initialise checkpoint and schema directories

# COMMAND ----------

for dataset_name, config in BRONZE_CONFIG.items():

    dbutils.fs.mkdirs(config["checkpoint_path"])

    dbutils.fs.mkdirs(config["schema_path"])

    print(f"{dataset_name}: directories ready")

print("\nBRONZE DIRECTORIES: INITIALISED")

# COMMAND ----------

# MAGIC %md
# MAGIC Validate Bronze configuration

# COMMAND ----------

configuration_summary = []

for dataset_name, config in BRONZE_CONFIG.items():

    initial_files = [
        file
        for file in dbutils.fs.ls(
            f"{config['source_path']}/initial"
        )
        if file.name.endswith(f".{config['format']}")
    ]

    assert len(initial_files) == 1, (
        f"Unexpected initial file count: {dataset_name}"
    )

    assert config["primary_key"] in config["schema"].fieldNames()

    configuration_summary.append((
        dataset_name,
        config["format"],
        config["primary_key"],
        len(config["schema"].fields),
        len(initial_files),
        config["expected_count"],
        config["target_table"]
    ))

df_bronze_configuration = spark.createDataFrame(
    configuration_summary,
    [
        "Dataset",
        "FileFormat",
        "PrimaryKey",
        "SchemaColumns",
        "InitialFiles",
        "ExpectedRecords",
        "TargetTable"
    ]
)

display(df_bronze_configuration)

assert len(BRONZE_CONFIG) == 6

assert sum(EXPECTED_BRONZE_COUNTS.values()) == 60930

print("\nBRONZE CONFIGURATION VALIDATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Define reusable source reader

# COMMAND ----------

UPSTREAM_PATH = (
    f"/Volumes/{CATALOG_NAME}/{RAW_SCHEMA}/upstream_files"
)

def read_source_dataset(dataset_name, path):

    config = BRONZE_CONFIG[dataset_name]

    reader = (
        spark.read
        .format(config["format"])
        .schema(config["schema"])
        .option("mode", "FAILFAST")
        .option(
            "pathGlobFilter",
            f"*.{config['format']}"
        )
    )

    if config["format"] == "csv":

        reader = (
            reader
            .option("header", "true")
            .option("dateFormat", "yyyy-MM-dd")
            .option("timestampFormat", "yyyy-MM-dd HH:mm:ss")
            .option("ignoreLeadingWhiteSpace", "false")
            .option("ignoreTrailingWhiteSpace", "false")
        )

    elif config["format"] == "json":

        reader = (
            reader
            .option("multiLine", "false")
            .option(
                "timestampFormat",
                "yyyy-MM-dd'T'HH:mm:ssXXX"
            )
        )

    return reader.load(path)

print("REUSABLE SOURCE READER: DEFINED")

# COMMAND ----------

# MAGIC %md
# MAGIC Reconcile Upstream and Landing

# COMMAND ----------

reconciliation_results = []

for dataset_name, config in BRONZE_CONFIG.items():

    upstream_path = (
        f"{UPSTREAM_PATH}/{dataset_name}/initial"
    )

    landing_path = (
        f"{config['source_path']}/initial"
    )

    df_upstream = read_source_dataset(
        dataset_name,
        upstream_path
    )

    df_landing = read_source_dataset(
        dataset_name,
        landing_path
    )

    expected_count = config["expected_count"]

    upstream_count = df_upstream.count()

    landing_count = df_landing.count()

    missing_records = (
        df_upstream
        .exceptAll(df_landing)
        .count()
    )

    unexpected_records = (
        df_landing
        .exceptAll(df_upstream)
        .count()
    )

    status = (
        "PASSED"
        if (
            expected_count == upstream_count == landing_count
            and missing_records == 0
            and unexpected_records == 0
        )
        else "FAILED"
    )

    reconciliation_results.append((
        dataset_name,
        expected_count,
        upstream_count,
        landing_count,
        missing_records,
        unexpected_records,
        status
    ))

    print(
        f"{dataset_name}: "
        f"Upstream={upstream_count:,} | "
        f"Landing={landing_count:,} | "
        f"{status}"
    )

df_landing_reconciliation = spark.createDataFrame(
    reconciliation_results,
    [
        "Dataset",
        "ExpectedRecords",
        "UpstreamRecords",
        "LandingRecords",
        "MissingRecords",
        "UnexpectedRecords",
        "ValidationStatus"
    ]
)

display(df_landing_reconciliation)

# COMMAND ----------

# MAGIC %md
# MAGIC Implement ingestion quality gate

# COMMAND ----------

failed_datasets = (
    df_landing_reconciliation
    .filter(F.col("ValidationStatus") != "PASSED")
    .count()
)

df_reconciliation_summary = (
    df_landing_reconciliation
    .agg(
        F.sum("ExpectedRecords").alias("TotalExpected"),
        F.sum("UpstreamRecords").alias("TotalUpstream"),
        F.sum("LandingRecords").alias("TotalLanding"),
        F.sum("MissingRecords").alias("TotalMissing"),
        F.sum("UnexpectedRecords").alias("TotalUnexpected")
    )
)

display(df_reconciliation_summary)

summary = df_reconciliation_summary.first()

assert failed_datasets == 0, "Dataset reconciliation failed"

assert (
    summary["TotalExpected"] ==
    summary["TotalUpstream"] ==
    summary["TotalLanding"]
), "Record count mismatch"

assert summary["TotalMissing"] == 0

assert summary["TotalUnexpected"] == 0

print(f"Datasets validated: {len(reconciliation_results)}")
print(f"Upstream records: {summary['TotalUpstream']:,}")
print(f"Landing records: {summary['TotalLanding']:,}")
print(f"Failed datasets: {failed_datasets}")

print("\nLANDING DATA RECONCILIATION: PASSED")
print("QUALITY GATE: APPROVED FOR BRONZE INGESTION")