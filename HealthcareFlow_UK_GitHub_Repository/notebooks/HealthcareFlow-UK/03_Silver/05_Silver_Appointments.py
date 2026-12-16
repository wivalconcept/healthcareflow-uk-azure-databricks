# Databricks notebook source
# MAGIC %md
# MAGIC Load Uytility
# MAGIC

# COMMAND ----------

# MAGIC %run ./01_Silver_Utility_Functions

# COMMAND ----------

dataset_name = "appointments"

assert PROCESSING_MODE == "incremental", (
    "Unsafe processing mode"
)

expected = get_expected_silver_counts(dataset_name)

for metric, value in expected.items():
    print(f"{metric}: {value}")

print("APPOINTMENT INCREMENTAL CONFIGURATION: READY")

# COMMAND ----------

# MAGIC %md
# MAGIC Read Bronze appointments

# COMMAND ----------

dataset_name = "appointments"

df_appointments_bronze = read_bronze(dataset_name)

expected = get_expected_silver_counts(dataset_name)

expected_bronze_count = expected["BronzeRecords"]

appointment_bronze_count = df_appointments_bronze.count()

assert appointment_bronze_count == expected_bronze_count

assert appointment_bronze_count > 0

print(f"Expected Bronze records: {expected_bronze_count:,}")

print(f"Actual Bronze records: {appointment_bronze_count:,}")

display(df_appointments_bronze.limit(10))

print("APPOINTMENT BRONZE VALIDATION: PASSED")

# COMMAND ----------

dataset_name = "admissions"

assert PROCESSING_MODE == "incremental"

expected = get_expected_silver_counts(dataset_name)

df_admissions_bronze = read_bronze(dataset_name)

admission_bronze_count = df_admissions_bronze.count()

assert (
    admission_bronze_count == expected["BronzeRecords"]
), "Admission Bronze count mismatch"

print(f"Bronze records: {admission_bronze_count:,}")

print("DataFrame available:",
      "df_admissions_bronze" in globals())

print("ADMISSION BRONZE VALIDATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Flatten nested JSON records

# COMMAND ----------

dataset_name = "appointments"

expected = get_expected_silver_counts(dataset_name)

df_appointments_bronze = read_bronze("appointments")

appointment_bronze_count = df_appointments_bronze.count()

# Validate the source schema
required_columns = {
    "AppointmentID",
    "AppointmentDetails",
    "BookingDetails"
}

missing_columns = (
    required_columns - set(df_appointments_bronze.columns)
)

assert not missing_columns, (
    f"Missing appointment columns: {missing_columns}"
)

assert (
    appointment_bronze_count == expected["BronzeRecords"]
), "Appointment Bronze count mismatch"

print(f"Source table: {SILVER_CONFIG[dataset_name]['bronze_table']}")

print(f"Bronze records: {appointment_bronze_count:,}")

df_appointments_bronze.printSchema()

print("APPOINTMENT SOURCE SCHEMA: PASSED")
print("APPOINTMENT BRONZE VALIDATION: PASSED")

# COMMAND ----------

df_appointments_flattened = (
    df_appointments_bronze
    .withColumn(
        "AppointmentType",
        F.col("AppointmentDetails.AppointmentType")
    )
    .withColumn(
        "Specialty",
        F.col("AppointmentDetails.Specialty")
    )
    .withColumn(
        "ConsultationMode",
        F.col("AppointmentDetails.ConsultationMode")
    )
    .withColumn(
        "DurationMinutes",
        F.col("AppointmentDetails.DurationMinutes")
    )
    .withColumn(
        "AppointmentStatus",
        F.col("AppointmentDetails.Status")
    )
    .withColumn(
        "BookingChannel",
        F.col("BookingDetails.BookingChannel")
    )
    .withColumn(
        "BookingTimestamp",
        F.col("BookingDetails.BookingTimestamp")
    )
    .withColumn(
        "Priority",
        F.col("BookingDetails.Priority")
    )
    .drop(
        "AppointmentDetails",
        "BookingDetails"
    )
)

appointment_flattened_count = (
    df_appointments_flattened.count()
)

assert (
    appointment_flattened_count
    == appointment_bronze_count
), "Record loss during JSON flattening"

display(df_appointments_flattened.limit(10))

print(f"Flattened records: {appointment_flattened_count:,}")

print("APPOINTMENT JSON FLATTENING: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Standardise appointment records

# COMMAND ----------

df_appointments_standardised = standardise_text(
    df_appointments_flattened,
    [
        "AppointmentType",
        "Specialty",
        "ConsultationMode",
        "AppointmentStatus",
        "BookingChannel",
        "Priority"
    ]
)

df_appointments_standardised = standardise_uppercase(
    df_appointments_standardised,
    [
        "AppointmentID",
        "PatientID",
        "HospitalID",
        "PractitionerID"
    ]
)

df_appointments_standardised = standardise_empty_strings(
    df_appointments_standardised,
    [
        "AppointmentID",
        "PatientID",
        "HospitalID",
        "PractitionerID",
        "AppointmentType",
        "Specialty",
        "ConsultationMode",
        "AppointmentStatus",
        "BookingChannel",
        "Priority"
    ]
)

assert (
    df_appointments_standardised.count()
    == appointment_bronze_count
), "Record loss during standardisation"

display(
    df_appointments_standardised
    .groupBy("AppointmentStatus")
    .count()
)

print("APPOINTMENT STANDARDISATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Deduplicate appointment records

# COMMAND ----------

dataset_name = "appointments"

primary_key = SILVER_CONFIG[dataset_name]["primary_key"]

expected = get_expected_silver_counts(dataset_name)

expected_unique_count = expected["UniqueRecords"]

expected_duplicate_count = expected["DuplicateRecords"]

df_appointments_unique, df_appointments_duplicates = (
    deduplicate_records(
        df_appointments_standardised,
        primary_key
    )
)

unique_count = df_appointments_unique.count()

duplicate_count = df_appointments_duplicates.count()

appointment_unique_count = unique_count

appointment_duplicate_count = duplicate_count

assert unique_count == expected_unique_count

assert duplicate_count == expected_duplicate_count

assert (
    unique_count + duplicate_count
    == appointment_bronze_count
), "Appointment reconciliation failed"

print(f"Expected unique records: {expected_unique_count:,}")

print(f"Actual unique records: {unique_count:,}")

print(f"Expected duplicate records: {expected_duplicate_count:,}")

print(f"Actual duplicate records: {duplicate_count:,}")

print("APPOINTMENT DEDUPLICATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Load Silver reference tables

# COMMAND ----------

df_valid_patients = (
    spark.table(SILVER_CONFIG["patients"]["silver_table"])
    .select(
        "PatientID",
        "PatientKey",
        F.col("RegistrationDate").alias("PatientRegistrationDate")
    )
)

df_valid_hospitals = (
    spark.table(SILVER_CONFIG["hospitals"]["silver_table"])
    .select(
        "HospitalID",
        "HospitalKey",
        F.col("OpeningDate").alias("HospitalOpeningDate")
    )
)

df_valid_practitioners = (
    spark.table(SILVER_CONFIG["practitioners"]["silver_table"])
    .select(
        "PractitionerID",
        "PractitionerKey",
        F.col("HospitalID").alias("PractitionerHospitalID"),
        F.col("Specialty").alias("PractitionerSpecialty"),
        F.col("HireDate").alias("PractitionerHireDate")
    )
)

print(f"Valid patients: {df_valid_patients.count():,}")
print(f"Valid hospitals: {df_valid_hospitals.count():,}")
print(f"Valid practitioners: {df_valid_practitioners.count():,}")

print("APPOINTMENT REFERENCE DATASETS: LOADED")

# COMMAND ----------

# MAGIC %md
# MAGIC Execute referential integrity matching

# COMMAND ----------

df_appointments_matched = (
    df_appointments_unique
    .join(
        F.broadcast(df_valid_patients),
        on="PatientID",
        how="left"
    )
    .join(
        F.broadcast(df_valid_hospitals),
        on="HospitalID",
        how="left"
    )
    .join(
        F.broadcast(df_valid_practitioners),
        on="PractitionerID",
        how="left"
    )
)

appointment_matched_count = df_appointments_matched.count()

assert (
    appointment_matched_count == appointment_unique_count
), "Record loss or multiplication during reference matching"

print(f"Records after matching: {appointment_matched_count:,}")

print("APPOINTMENT REFERENCE MATCHING: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Analyse reference matching results

# COMMAND ----------

df_appointment_reference_summary = (
    df_appointments_matched
    .agg(
        F.count("*").alias("TotalRecords"),

        F.count(
            F.when(F.col("PatientKey").isNull(), 1)
        ).alias("InvalidPatientReferences"),

        F.count(
            F.when(F.col("HospitalKey").isNull(), 1)
        ).alias("InvalidHospitalReferences"),

        F.count(
            F.when(F.col("PractitionerKey").isNull(), 1)
        ).alias("InvalidPractitionerReferences"),

        F.count(
            F.when(
                F.col("HospitalID") !=
                F.col("PractitionerHospitalID"), 1
            )
        ).alias("HospitalPractitionerMismatch"),

        F.count(
            F.when(
                F.col("Specialty") !=
                F.col("PractitionerSpecialty"), 1
            )
        ).alias("SpecialtyMismatch")
    )
)

display(df_appointment_reference_summary)

print("APPOINTMENT REFERENCE ANALYSIS: COMPLETED")

# COMMAND ----------

# MAGIC %md
# MAGIC Define appointment quality rules

# COMMAND ----------

appointment_rules = [
    (
        "Missing Appointment ID",
        F.col("AppointmentID").isNull()
    ),
    (
        "Invalid patient reference",
        F.col("PatientKey").isNull()
    ),
    (
        "Invalid hospital reference",
        F.col("HospitalKey").isNull()
    ),
    (
        "Invalid practitioner reference",
        F.col("PractitionerKey").isNull()
    ),
    (
        "Hospital practitioner mismatch",
        F.col("HospitalID") !=
        F.col("PractitionerHospitalID")
    ),
    (
        "Specialty mismatch",
        F.col("Specialty") !=
        F.col("PractitionerSpecialty")
    ),
    (
        "Invalid appointment timestamp",
        F.col("AppointmentTimestamp").isNull() |
        (F.to_date("AppointmentTimestamp") > F.lit(REFERENCE_DATE))
    ),
    (
        "Appointment before patient registration",
        F.to_date("AppointmentTimestamp") <
        F.col("PatientRegistrationDate")
    ),
    (
        "Appointment before practitioner hire date",
        F.to_date("AppointmentTimestamp") <
        F.col("PractitionerHireDate")
    ),
    (
        "Appointment before hospital opening",
        F.to_date("AppointmentTimestamp") <
        F.col("HospitalOpeningDate")
    ),
    (
        "Invalid booking timestamp",
        F.col("BookingTimestamp").isNull() |
        (F.col("BookingTimestamp") > F.col("AppointmentTimestamp")) |
        (F.to_date("BookingTimestamp") < F.col("PatientRegistrationDate"))
    ),
    (
        "Invalid appointment duration",
        F.col("DurationMinutes").isNull() |
        (F.col("DurationMinutes") <= 0) |
        (F.col("DurationMinutes") > 480)
    ),
    (
        "Invalid appointment status",
        F.col("AppointmentStatus").isNull() |
        ~F.col("AppointmentStatus").isin(VALID_APPOINTMENT_STATUSES)
    ),
    (
        "Invalid appointment type",
        F.col("AppointmentType").isNull() |
        ~F.col("AppointmentType").isin(
            "Initial Consultation",
            "Follow Up",
            "Routine Review",
            "Diagnostic Assessment"
        )
    ),
    (
        "Invalid consultation mode",
        F.col("ConsultationMode").isNull() |
        ~F.lower(F.col("ConsultationMode")).isin(
            "face to face",
            "telephone",
            "video"
        )
    ),
    (
        "Invalid booking channel",
        F.col("BookingChannel").isNull() |
        ~F.lower(F.col("BookingChannel")).isin(
            "online",
            "telephone",
            "gp referral",
            "reception"
        )
    ),
    (
        "Invalid priority",
        F.col("Priority").isNull() |
        ~F.col("Priority").isin(VALID_PRIORITIES)
    ),
    (
        "Invalid last updated timestamp",
        F.col("LastUpdated").isNull() |
        (F.col("LastUpdated") < F.col("AppointmentTimestamp")) |
        (F.to_date("LastUpdated") > F.lit(REFERENCE_DATE))
    ),
    (
        "Rescued data detected",
        F.col("_rescued_data").isNotNull()
    )
]

print(f"Quality rules configured: {len(appointment_rules)}")

print("APPOINTMENT QUALITY RULES: READY")

# COMMAND ----------

# MAGIC %md
# MAGIC Execute appointment quality validation

# COMMAND ----------

df_appointments_clean, df_appointments_rejected = (
    apply_quality_rules(
        df_appointments_matched,
        appointment_rules
    )
)

appointment_clean_count = df_appointments_clean.count()

appointment_rejected_count = df_appointments_rejected.count()

print(f"Clean appointments: {appointment_clean_count:,}")

print(f"Rejected appointments: {appointment_rejected_count:,}")

assert (
    appointment_clean_count +
    appointment_rejected_count
    == appointment_unique_count
), "Appointment quality reconciliation failed"

display(
    df_appointments_rejected
    .groupBy("_rejection_reason")
    .count()
    .orderBy(F.desc("count"))
)

print("APPOINTMENT QUALITY VALIDATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Enrich appointment records

# COMMAND ----------

df_appointments_enriched = (
    df_appointments_clean
    .withColumn(
        "AppointmentKey",
        F.sha2(
            F.concat(
                F.lit("HealthcareFlowUK:"),
                F.col("AppointmentID")
            ),
            256
        )
    )
    .withColumn(
        "AppointmentDate",
        F.to_date("AppointmentTimestamp")
    )
    .withColumn(
        "BookingDate",
        F.to_date("BookingTimestamp")
    )
    .withColumn(
        "BookingLeadDays",
        F.datediff("AppointmentDate", "BookingDate")
    )
    .withColumn(
        "AppointmentYear",
        F.year("AppointmentDate")
    )
    .withColumn(
        "AppointmentMonth",
        F.month("AppointmentDate")
    )
    .withColumn(
        "AppointmentHour",
        F.hour("AppointmentTimestamp")
    )
    .withColumn(
        "IsCompleted",
        F.col("AppointmentStatus") == "Completed"
    )
    .withColumn(
        "IsCancelled",
        F.col("AppointmentStatus") == "Cancelled"
    )
    .withColumn(
        "IsNoShow",
        F.col("AppointmentStatus") == "No Show"
    )
    .withColumn(
        "ConsultationMode",
        F.when(
            F.lower("ConsultationMode") == "face to face",
            "Face to Face"
        ).otherwise(F.col("ConsultationMode"))
    )
    .withColumn(
        "BookingChannel",
        F.when(
            F.lower("BookingChannel") == "gp referral",
            "GP Referral"
        ).otherwise(F.col("BookingChannel"))
    )
    .drop(
        "PatientRegistrationDate",
        "HospitalOpeningDate",
        "PractitionerHireDate",
        "PractitionerHospitalID",
        "PractitionerSpecialty"
    )
)

display(df_appointments_enriched.limit(10))

print("APPOINTMENT BUSINESS ENRICHMENT: COMPLETED")

# COMMAND ----------

# MAGIC %md
# MAGIC Validate appointment key integrity

# COMMAND ----------

appointment_key_metrics = (
    df_appointments_enriched
    .agg(
        F.count("*").alias("TotalRecords"),

        F.countDistinct("AppointmentKey")
        .alias("UniqueAppointmentKeys"),

        F.count(
            F.when(
                F.col("AppointmentKey").isNull() |
                F.col("PatientKey").isNull() |
                F.col("HospitalKey").isNull() |
                F.col("PractitionerKey").isNull(),
                1
            )
        ).alias("InvalidKeys"),

        F.count(
            F.when(
                F.col("BookingLeadDays") < 0,
                1
            )
        ).alias("InvalidBookingLeadDays")
    )
    .first()
)

for metric, value in appointment_key_metrics.asDict().items():
    print(f"{metric}: {value:,}")

assert (
    appointment_key_metrics["TotalRecords"]
    == appointment_key_metrics["UniqueAppointmentKeys"]
)

assert appointment_key_metrics["InvalidKeys"] == 0

assert appointment_key_metrics["InvalidBookingLeadDays"] == 0

print("APPOINTMENT KEY INTEGRITY: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Verify Delta MERGE readiness

# COMMAND ----------

assert PROCESSING_MODE == "incremental", (
    "Unsafe processing mode"
)

assert (
    SILVER_CONFIG["appointments"]["silver_table"]
    == "healthcareflow.silver.appointments"
)

assert df_appointments_enriched.count() == appointment_clean_count

assert "AppointmentID" in df_appointments_enriched.columns

assert "AdmissionID" not in df_appointments_enriched.columns

print("APPOINTMENT DELTA MERGE: READY")

# COMMAND ----------

# MAGIC %md
# MAGIC Persist Silver appointments

# COMMAND ----------

print("Clean records:", df_appointments_clean.count())

print("Rejected records:", df_appointments_rejected.count())

print("Duplicate records:", df_appointments_duplicates.count())

# COMMAND ----------

# MAGIC %md
# MAGIC Prepare the final Silver DataFrame

# COMMAND ----------

dataset_name = "appointments"

df_appointments_final = add_silver_metadata(
    df_appointments_enriched
)

target_columns = set(
    spark.table(
        SILVER_CONFIG[dataset_name]["silver_table"]
    ).columns
)

source_columns = set(df_appointments_final.columns)

missing_columns = target_columns - source_columns

additional_columns = source_columns - target_columns

print("Missing columns:", sorted(missing_columns))

print("Additional columns:", sorted(additional_columns))

assert not missing_columns, "Missing target columns"

assert not additional_columns, "Unexpected source columns"

print("Final clean records:", df_appointments_final.count())

print("APPOINTMENT SILVER SCHEMA VALIDATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Persist Silver appointments

# COMMAND ----------

write_silver_outputs(
    "appointments",
    df_appointments_final,
    df_appointments_rejected,
    df_appointments_duplicates
)

print("APPOINTMENT SILVER WRITE: COMPLETED")

# COMMAND ----------

df_appointment_reconciliation = reconcile_silver(
    "appointments"
)

df_appointments_readback = spark.table(
    SILVER_CONFIG["appointments"]["silver_table"]
)

persisted_count = df_appointments_readback.count()

unique_key_count = (
    df_appointments_readback
    .select("AppointmentKey")
    .distinct()
    .count()
)

null_key_count = (
    df_appointments_readback
    .filter(F.col("AppointmentKey").isNull())
    .count()
)

assert persisted_count == appointment_clean_count

assert unique_key_count == persisted_count

assert null_key_count == 0

print(f"Persisted appointments: {persisted_count:,}")
print(f"Unique appointment keys: {unique_key_count:,}")
print(f"Null appointment keys: {null_key_count}")

# Validate referential integrity

reference_tables = {
    "PatientKey": "patients",
    "HospitalKey": "hospitals",
    "PractitionerKey": "practitioners"
}

for key_column, dataset_name in reference_tables.items():

    reference_df = spark.table(
        SILVER_CONFIG[dataset_name]["silver_table"]
    ).select(key_column)

    invalid_references = (
        df_appointments_readback
        .join(
            reference_df,
            on=key_column,
            how="left_anti"
        )
        .count()
    )

    assert invalid_references == 0, (
        f"Invalid references detected: {key_column}"
    )

    print(f"{key_column}: REFERENTIAL INTEGRITY PASSED")

print("APPOINTMENT KEY INTEGRITY: PASSED")
print("APPOINTMENT SILVER PERSISTENCE: PASSED")
print("APPOINTMENT SILVER TRANSFORMATION: COMPLETED")

# COMMAND ----------

display(
    DeltaTable.forName(
        spark,
        f"{SILVER_DATABASE}.appointments"
    )
    .history(5)
    .select(
        "version",
        "timestamp",
        "operation",
        "operationMetrics"
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC Verify the latest MERGE metrics

# COMMAND ----------

display(
    DeltaTable.forName(
        spark,
        f"{SILVER_DATABASE}.appointments"
    )
    .history(1)
    .select(
        "version",
        "operation",
        F.col("operationMetrics")["numSourceRows"]
            .alias("SourceRecords"),
        F.col("operationMetrics")["numTargetRowsInserted"]
            .alias("InsertedRecords"),
        F.col("operationMetrics")["numTargetRowsUpdated"]
            .alias("UpdatedRecords"),
        F.col("operationMetrics")["numTargetRowsDeleted"]
            .alias("DeletedRecords")
    )
)