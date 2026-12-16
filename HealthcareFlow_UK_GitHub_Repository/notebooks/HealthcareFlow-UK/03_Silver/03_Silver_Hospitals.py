# Databricks notebook source
# MAGIC %md
# MAGIC Load reusable functions

# COMMAND ----------

# MAGIC %run ./01_Silver_Utility_Functions

# COMMAND ----------

dataset_name = "hospitals"

assert PROCESSING_MODE == "incremental", (
    "Unsafe processing mode"
)

expected = get_expected_silver_counts(dataset_name)

for metric, value in expected.items():
    print(f"{metric}: {value}")

print("HOSPITAL INCREMENTAL CONFIGURATION: READY")

# COMMAND ----------

# MAGIC %md
# MAGIC Read bronze hospital records

# COMMAND ----------

dataset_name = "hospitals"

df_hospitals_bronze = read_bronze(dataset_name)

expected = get_expected_silver_counts(dataset_name)

expected_bronze_count = expected["BronzeRecords"]

hospital_bronze_count = df_hospitals_bronze.count()

assert hospital_bronze_count == expected_bronze_count

assert hospital_bronze_count > 0

print(f"Expected Bronze records: {expected_bronze_count:,}")

print(f"Actual Bronze records: {hospital_bronze_count:,}")

display(df_hospitals_bronze.limit(10))

print("HOSPITAL BRONZE VALIDATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Standardise hospital records

# COMMAND ----------

df_hospitals_standardised = standardise_text(
    df_hospitals_bronze,
    [
        "HospitalType",
        "HospitalStatus"
    ]
)

df_hospitals_standardised = standardise_uppercase(
    df_hospitals_standardised,
    ["HospitalID"]
)

df_hospitals_standardised = standardise_empty_strings(
    df_hospitals_standardised,
    [
        "HospitalID",
        "HospitalName",
        "HospitalType",
        "City",
        "Region",
        "Country",
        "HospitalStatus"
    ]
)

print("HOSPITAL STANDARDISATION: COMPLETED")

# COMMAND ----------

# MAGIC %md
# MAGIC Deduplicate hospital records

# COMMAND ----------

dataset_name = "hospitals"

primary_key = SILVER_CONFIG[dataset_name]["primary_key"]

expected = get_expected_silver_counts(dataset_name)

expected_unique_count = expected["UniqueRecords"]

expected_duplicate_count = expected["DuplicateRecords"]

df_hospitals_unique, df_hospitals_duplicates = (
    deduplicate_records(
        df_hospitals_standardised,
        primary_key
    )
)

unique_count = df_hospitals_unique.count()

duplicate_count = df_hospitals_duplicates.count()

assert unique_count == expected_unique_count

assert duplicate_count == expected_duplicate_count

assert (
    unique_count + duplicate_count
    == hospital_bronze_count
), "Hospital reconciliation failed"

print(f"Expected unique records: {expected_unique_count:,}")
print(f"Actual unique records: {unique_count:,}")

print(f"Expected duplicate records: {expected_duplicate_count:,}")
print(f"Actual duplicate records: {duplicate_count:,}")

print("HOSPITAL DEDUPLICATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Define hospital business rules

# COMMAND ----------

reference_date = F.lit(REFERENCE_DATE).cast("date")

VALID_HOSPITAL_TYPES = [
    "General",
    "Teaching",
    "Specialist",
    "Community"
]

VALID_COUNTRIES = [
    "England",
    "Scotland",
    "Wales",
    "Northern Ireland"
]

hospital_rules = [

    (
        "Missing hospital ID",
        F.col("HospitalID").isNull()
    ),

    (
        "Missing hospital name",
        F.col("HospitalName").isNull()
    ),

    (
        "Invalid hospital type",
        F.col("HospitalType").isNull() |
        ~F.col("HospitalType").isin(
            VALID_HOSPITAL_TYPES
        )
    ),

    (
        "Invalid bed capacity",
        F.col("BedCapacity").isNull() |
        (F.col("BedCapacity") <= 0)
    ),

    (
        "Invalid country",
        F.col("Country").isNull() |
        ~F.col("Country").isin(VALID_COUNTRIES)
    ),

    (
        "Missing location",
        F.col("City").isNull() |
        F.col("Region").isNull()
    ),

    (
        "Invalid opening date",
        F.col("OpeningDate").isNull() |
        (F.col("OpeningDate") > reference_date)
    ),

    (
        "Invalid hospital status",
        F.col("HospitalStatus").isNull() |
        (F.col("HospitalStatus") != "Operational")
    ),

    (
        "Missing emergency department indicator",
        F.col("EmergencyDepartment").isNull()
    ),

    (
        "Invalid last updated date",
        F.col("LastUpdated").isNull() |
        (
            F.col("LastUpdated") <
            F.col("OpeningDate")
        ) |
        (
            F.col("LastUpdated") >
            reference_date
        )
    ),

    (
        "Unexpected rescued data",
        F.col("_rescued_data").isNotNull()
    )
]

print(f"Hospital business rules: {len(hospital_rules)}")

print("HOSPITAL BUSINESS RULES: DEFINED")

# COMMAND ----------

# MAGIC %md
# MAGIC Execute hospital quality validation

# COMMAND ----------

df_hospitals_clean, df_hospitals_rejected = (
    apply_quality_rules(
        df_hospitals_unique,
        hospital_rules
    )
)

hospital_clean_count = df_hospitals_clean.count()

hospital_rejected_count = df_hospitals_rejected.count()

expected = get_expected_silver_counts("hospitals")

# All hospital records are expected to be valid

expected_clean_count = expected["UniqueRecords"]

expected_rejected_count = 0

print(f"Expected clean hospitals: {expected_clean_count}")
print(f"Actual clean hospitals: {hospital_clean_count}")

print(f"Expected rejected hospitals: {expected_rejected_count}")
print(f"Actual rejected hospitals: {hospital_rejected_count}")

display(df_hospitals_rejected)

# Validate clean records

assert hospital_clean_count == expected_clean_count, (
    "Hospital clean record count mismatch"
)

# Validate rejected records

assert hospital_rejected_count == expected_rejected_count, (
    "Unexpected hospital quality failures"
)

# Reconcile quality validation

assert (
    hospital_clean_count + hospital_rejected_count
    == expected["UniqueRecords"]
), "Hospital quality reconciliation failed"

print("HOSPITAL QUALITY VALIDATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Enrich hospital records

# COMMAND ----------

df_hospitals_enriched = (
    df_hospitals_clean

    .withColumn(
        "HospitalKey",
        F.sha2(
            F.concat(
                F.lit("HealthcareFlowUK:"),
                F.col("HospitalID")
            ),
            256
        )
    )

    .withColumn(
        "CapacityCategory",
        F.when(
            F.col("BedCapacity") < 200,
            "Small"
        )
        .when(
            F.col("BedCapacity") < 500,
            "Medium"
        )
        .when(
            F.col("BedCapacity") < 1000,
            "Large"
        )
        .otherwise("Very Large")
    )

    .withColumn(
        "EmergencyService",
        F.when(
            F.col("EmergencyDepartment") == True,
            "Available"
        ).otherwise("Not Available")
    )

    .withColumn(
        "YearsOperational",
        F.floor(
            F.months_between(
                reference_date,
                F.col("OpeningDate")
            ) / 12
        ).cast("int")
    )
)

display(
    df_hospitals_enriched.select(
        "HospitalID",
        "HospitalName",
        "HospitalType",
        "BedCapacity",
        "CapacityCategory",
        "EmergencyService",
        "YearsOperational"
    )
)

print("HOSPITAL ENRICHMENT: COMPLETED")

# COMMAND ----------

# MAGIC %md
# MAGIC Validate Hospital key integrity

# COMMAND ----------

hospital_key_metrics = (
    df_hospitals_enriched.agg(
        F.count("*").alias("TotalRecords"),

        F.countDistinct("HospitalKey")
        .alias("UniqueHospitalKeys"),

        F.count(
            F.when(
                F.col("HospitalKey").isNull(),
                1
            )
        ).alias("NullHospitalKeys")
    ).first()
)

assert (
    hospital_key_metrics["TotalRecords"] ==
    hospital_key_metrics["UniqueHospitalKeys"]
)

assert hospital_key_metrics["NullHospitalKeys"] == 0

print(
    f"Unique hospital keys: "
    f"{hospital_key_metrics['UniqueHospitalKeys']}"
)

print("HOSPITAL KEY INTEGRITY: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Persist Silver hospital tables

# COMMAND ----------

write_silver_outputs(
    "hospitals",
    df_hospitals_enriched,
    df_hospitals_rejected,
    df_hospitals_duplicates
)

# COMMAND ----------

df_hospital_reconciliation = reconcile_silver(
    "hospitals"
)

df_hospitals_readback = spark.table(
    SILVER_CONFIG["hospitals"]["silver_table"]
)

# Validate persisted records and key integrity

hospital_readback_metrics = (
    df_hospitals_readback
    .agg(
        F.count("*").alias("TotalRecords"),
        F.countDistinct("HospitalKey").alias("UniqueKeys"),
        F.count(
            F.when(F.col("HospitalKey").isNull(), 1)
        ).alias("NullKeys")
    )
    .first()
)

assert (
    hospital_readback_metrics["TotalRecords"]
    == hospital_clean_count
), "Hospital persisted record count mismatch"

assert (
    hospital_readback_metrics["UniqueKeys"]
    == hospital_clean_count
), "Hospital key uniqueness validation failed"

assert (
    hospital_readback_metrics["NullKeys"] == 0
), "Null hospital keys detected"

# Display hospital distribution

display(
    df_hospitals_readback
    .groupBy("Country")
    .agg(
        F.count("*").alias("TotalHospitals"),
        F.sum("BedCapacity").alias("TotalBedCapacity")
    )
    .orderBy("Country")
)

print("HOSPITAL KEY INTEGRITY: PASSED")
print("HOSPITAL SILVER PERSISTENCE: PASSED")
print("\nHOSPITAL SILVER TRANSFORMATION: COMPLETED")