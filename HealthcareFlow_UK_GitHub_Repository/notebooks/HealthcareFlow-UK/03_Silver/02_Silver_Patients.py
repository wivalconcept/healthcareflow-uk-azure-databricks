# Databricks notebook source
# MAGIC %md
# MAGIC Load silver utility function

# COMMAND ----------

# MAGIC %run ./01_Silver_Utility_Functions

# COMMAND ----------

assert PROCESSING_MODE == "incremental", (
    "Unsafe processing mode: MERGE required"
)

assert callable(merge_silver_records)

print(f"Processing mode: {PROCESSING_MODE}")
print("PATIENT DELTA MERGE: AUTHORISED")

# COMMAND ----------

# MAGIC %md
# MAGIC Read actual bronze record

# COMMAND ----------

dataset_name = "patients"

# Load current Bronze records
df_patients_bronze = read_bronze(dataset_name)

# Obtain dynamic record counts
expected = get_expected_silver_counts(dataset_name)

expected_bronze_count = expected["BronzeRecords"]

patient_bronze_count = df_patients_bronze.count()

# Validate record counts
assert patient_bronze_count == expected_bronze_count, (
    f"Expected {expected_bronze_count:,} records, "
    f"received {patient_bronze_count:,}"
)

assert patient_bronze_count > 0, (
    "No patient records found in Bronze"
)

print(f"Expected Bronze records: {expected_bronze_count:,}")
print(f"Actual Bronze records: {patient_bronze_count:,}")

display(df_patients_bronze.limit(10))

print("PATIENT BRONZE VALIDATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Standardise patient records

# COMMAND ----------

df_patients_standardised = standardise_text(
    df_patients_bronze,
    [
        "Gender",
        "PatientStatus"
    ]
)

df_patients_standardised = standardise_uppercase(
    df_patients_standardised,
    [
        "PatientID",
        "BloodGroup",
        "Postcode"
    ]
)

df_patients_standardised = standardise_empty_strings(
    df_patients_standardised,
    [
        "PatientID",
        "FirstName",
        "LastName",
        "Gender",
        "BloodGroup",
        "Postcode",
        "PatientStatus"
    ]
)

print("PATIENT STANDARDISATION: COMPLETED")

display(
    df_patients_standardised
    .groupBy("Gender")
    .count()
)

# COMMAND ----------

# MAGIC %md
# MAGIC Deduplicate patient records

# COMMAND ----------

dataset_name = "patients"

primary_key = SILVER_CONFIG[dataset_name]["primary_key"]

# Retrieve dynamic expected counts from Bronze

expected = get_expected_silver_counts(dataset_name)

expected_unique_count = expected["UniqueRecords"]

expected_duplicate_count = expected["DuplicateRecords"]

# Deduplicate patient records

df_patients_unique, df_patients_duplicates = (
    deduplicate_records(
        df_patients_standardised,
        primary_key
    )
)

# Calculate actual record counts

unique_count = df_patients_unique.count()

duplicate_count = df_patients_duplicates.count()

# Validate results

assert unique_count == expected_unique_count, (
    f"Expected {expected_unique_count} unique records, "
    f"received {unique_count}"
)

assert duplicate_count == expected_duplicate_count, (
    f"Expected {expected_duplicate_count} duplicate records, "
    f"received {duplicate_count}"
)

assert (
    unique_count + duplicate_count
    == patient_bronze_count
), "Patient reconciliation failed"

print(f"Processing mode: {PROCESSING_MODE}")

print(f"Expected unique records: {expected_unique_count:,}")
print(f"Actual unique records: {unique_count:,}")

print(f"Expected duplicate records: {expected_duplicate_count:,}")
print(f"Actual duplicate records: {duplicate_count:,}")

print(f"Total Bronze records: {patient_bronze_count:,}")

print("PATIENT DEDUPLICATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Define patient business rule

# COMMAND ----------

reference_date = F.lit(REFERENCE_DATE).cast("date")

patient_rules = [

    (
        "Missing patient ID",
        F.col("PatientID").isNull()
    ),

    (
        "Missing first name",
        F.col("FirstName").isNull()
    ),

    (
        "Missing last name",
        F.col("LastName").isNull()
    ),

    (
        "Invalid date of birth",
        F.col("DateOfBirth").isNull() |
        (F.col("DateOfBirth") > reference_date)
    ),

    (
        "Invalid gender",
        F.col("Gender").isNull() |
        ~F.col("Gender").isin(VALID_GENDERS)
    ),

    (
        "Invalid blood group",
        F.col("BloodGroup").isNull() |
        ~F.col("BloodGroup").isin(VALID_BLOOD_GROUPS)
    ),

    (
        "Invalid patient status",
        F.col("PatientStatus").isNull() |
        ~F.col("PatientStatus").isin(
            VALID_PATIENT_STATUSES
        )
    ),

    (
        "Invalid registration date",
        F.col("RegistrationDate").isNull() |
        (
            F.col("RegistrationDate") <
            F.col("DateOfBirth")
        ) |
        (
            F.col("RegistrationDate") >
            reference_date
        )
    ),

    (
        "Invalid last updated timestamp",
        F.col("LastUpdated").isNull() |
        (
            F.to_date("LastUpdated") <
            F.col("RegistrationDate")
        ) |
        (
            F.to_date("LastUpdated") >
            reference_date
        )
    ),

    (
        "Unexpected rescued data",
        F.col("_rescued_data").isNotNull()
    )
]

print(f"Patient business rules: {len(patient_rules)}")

print("PATIENT BUSINESS RULES: DEFINED")

# COMMAND ----------

# MAGIC %md
# MAGIC Execute patient quality validation

# COMMAND ----------

df_patients_clean, df_patients_rejected = (
    apply_quality_rules(
        df_patients_unique,
        patient_rules
    )
)

clean_count = df_patients_clean.count()

rejected_count = df_patients_rejected.count()

print(f"Clean patient records: {clean_count:,}")

print(f"Rejected patient records: {rejected_count:,}")

display(
    df_patients_rejected
    .groupBy("_rejection_reason")
    .count()
    .orderBy(F.desc("count"))
)

assert (
    clean_count + rejected_count
    == unique_count
)

print("PATIENT QUALITY VALIDATION: COMPLETED")

# COMMAND ----------

# MAGIC %md
# MAGIC Add patient reviewed flags and derived columns

# COMMAND ----------

df_patients_enriched = (
    df_patients_clean

    .withColumn(
        "Age",
        F.floor(
            F.months_between(
                reference_date,
                F.col("DateOfBirth")
            ) / 12
        ).cast("int")
    )

    .withColumn(
        "AgeGroup",
        F.when(F.col("Age") < 18, "0-17")
        .when(F.col("Age") < 35, "18-34")
        .when(F.col("Age") < 50, "35-49")
        .when(F.col("Age") < 65, "50-64")
        .when(F.col("Age") < 80, "65-79")
        .otherwise("80+")
    )

    .withColumn(
        "DataQualityFlag",
        F.when(
            F.col("Postcode").isNull(),
            "Requires Review"
        ).otherwise("Reporting Ready")
    )

    .withColumn(
        "DataQualityIssue",
        F.when(
            F.col("Postcode").isNull(),
            "Missing postcode"
        ).otherwise(F.lit(None).cast("string"))
    )
)

display(
    df_patients_enriched
    .groupBy("DataQualityFlag")
    .count()
)

display(
    df_patients_enriched
    .groupBy("AgeGroup")
    .count()
    .orderBy("AgeGroup")
)

print("PATIENT ENRICHMENT: COMPLETED")

# COMMAND ----------

# MAGIC %md
# MAGIC Create a pseudonymous patient key

# COMMAND ----------

df_patients_pseudonymised = (
    df_patients_enriched

    .withColumn(
        "PatientKey",
        F.sha2(
            F.concat(
                F.lit("HealthcareFlowUK:"),
                F.col("PatientID")
            ),
            256
        )
    )
)

display(
    df_patients_pseudonymised.select(
        "PatientKey",
        "AgeGroup",
        "Gender",
        "Region",
        "PatientStatus",
        "DataQualityFlag"
    ).limit(10)
)

print("PATIENT KEY GENERATION: COMPLETED")

# COMMAND ----------

# MAGIC %md
# MAGIC Validate patient key integrity

# COMMAND ----------

patient_key_metrics = (
    df_patients_pseudonymised.agg(

        F.count("*").alias("TotalRecords"),

        F.countDistinct("PatientKey")
        .alias("UniquePatientKeys"),

        F.count(
            F.when(
                F.col("PatientKey").isNull(),
                1
            )
        ).alias("NullPatientKeys")

    ).first()
)

print(
    f"Total records: "
    f"{patient_key_metrics['TotalRecords']:,}"
)

print(
    f"Unique patient keys: "
    f"{patient_key_metrics['UniquePatientKeys']:,}"
)

print(
    f"Null patient keys: "
    f"{patient_key_metrics['NullPatientKeys']}"
)

assert (
    patient_key_metrics["TotalRecords"] ==
    patient_key_metrics["UniquePatientKeys"]
)

assert patient_key_metrics["NullPatientKeys"] == 0

print("PATIENT KEY INTEGRITY: PASSED")

# COMMAND ----------

assert PROCESSING_MODE == "incremental", (
    "Unsafe processing mode"
)

print(f"Processing mode: {PROCESSING_MODE}")
print("PATIENT DELTA MERGE: READY")

# COMMAND ----------

# MAGIC %md
# MAGIC Persist Silver patient tables

# COMMAND ----------

df_patients_silver = (
    df_patients_pseudonymised.drop(
        "FirstName",
        "LastName",
        "DateOfBirth",
        "Postcode"
    )
)

write_silver_outputs(
    "patients",
    df_patients_silver,
    df_patients_rejected,
    df_patients_duplicates
)

# COMMAND ----------

# MAGIC %md
# MAGIC Reconcile persisted Silver records

# COMMAND ----------

df_patient_reconciliation = reconcile_silver(
    "patients"
)

df_patients_readback = spark.table(
    SILVER_CONFIG["patients"]["silver_table"]
)

excluded_columns = [
    "FirstName",
    "LastName",
    "DateOfBirth",
    "Postcode"
]

assert all(
    column_name not in df_patients_readback.columns
    for column_name in excluded_columns
)

assert df_patients_readback.count() == clean_count

assert (
    df_patients_readback
    .select("PatientID")
    .distinct()
    .count()
    == clean_count
)

print("PATIENT DATA MINIMISATION: PASSED")
print("PATIENT SILVER PERSISTENCE: PASSED")
print("\nPATIENT SILVER TRANSFORMATION: COMPLETED")

# COMMAND ----------

display(
    DeltaTable.forName(
        spark,
        SILVER_CONFIG["patients"]["silver_table"]
    )
    .history(3)
    .select(
        "version",
        "timestamp",
        "operation",
        "operationMetrics"
    )
)

# COMMAND ----------

config = SILVER_CONFIG["patients"]

for table_type in [
    "silver_table",
    "rejected_table",
    "duplicate_table"
]:

    table_name = config[table_type]

    actual_count = spark.table(table_name).count()

    print(f"{table_name}: {actual_count:,}")

print(f"Expected clean count: {clean_count:,}")
print(f"Processing mode: {PROCESSING_MODE}")

# COMMAND ----------

# MAGIC %md
# MAGIC Check the actual MERGE metrics

# COMMAND ----------

patient_merge_metrics = get_silver_merge_metrics(
    "patients"
)

for metric, value in patient_merge_metrics.items():
    print(f"{metric}: {value}")

# COMMAND ----------

df_patients_readback = spark.table(
    SILVER_CONFIG["patients"]["silver_table"]
)

excluded_columns = [
    "FirstName",
    "LastName",
    "DateOfBirth",
    "Postcode"
]

unexpected_columns = [
    c for c in excluded_columns
    if c in df_patients_readback.columns
]

print("Unexpected columns:", unexpected_columns)

print(
    "Persisted records:",
    df_patients_readback.count()
)

print(
    "Unique patient IDs:",
    df_patients_readback
    .select("PatientID")
    .distinct()
    .count()
)

print("Expected clean records:", clean_count)

# COMMAND ----------

df_patient_reconciliation = reconcile_silver(
    "patients"
)

display(df_patient_reconciliation)