# Databricks notebook source
# MAGIC %md
# MAGIC Load utility function

# COMMAND ----------

# MAGIC %run ./01_Silver_Utility_Functions

# COMMAND ----------

dataset_name = "practitioners"

assert PROCESSING_MODE == "incremental", (
    "Unsafe processing mode"
)

expected = get_expected_silver_counts(dataset_name)

for metric, value in expected.items():
    print(f"{metric}: {value}")

print("PRACTITIONER INCREMENTAL CONFIGURATION: READY")

# COMMAND ----------

# MAGIC %md
# MAGIC Read bronze practioners records

# COMMAND ----------

dataset_name = "practitioners"

df_practitioners_bronze = read_bronze(dataset_name)

expected = get_expected_silver_counts(dataset_name)

expected_bronze_count = expected["BronzeRecords"]

practitioner_bronze_count = df_practitioners_bronze.count()

assert practitioner_bronze_count == expected_bronze_count

assert practitioner_bronze_count > 0

print(f"Expected Bronze records: {expected_bronze_count:,}")

print(f"Actual Bronze records: {practitioner_bronze_count:,}")

display(df_practitioners_bronze.limit(10))

print("PRACTITIONER BRONZE VALIDATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Standardise practitioner records

# COMMAND ----------

df_practitioners_standardised = standardise_text(
    df_practitioners_bronze,
    [
        "ProfessionalRole",
        "Specialty",
        "EmploymentType",
        "PractitionerStatus"
    ]
)

df_practitioners_standardised = standardise_uppercase(
    df_practitioners_standardised,
    [
        "PractitionerID",
        "HospitalID"
    ]
)

df_practitioners_standardised = standardise_empty_strings(
    df_practitioners_standardised,
    [
        "PractitionerID",
        "HospitalID",
        "FirstName",
        "LastName",
        "ProfessionalRole",
        "Specialty",
        "EmploymentType",
        "PractitionerStatus"
    ]
)

print("PRACTITIONER STANDARDISATION: COMPLETED")

# COMMAND ----------

# MAGIC %md
# MAGIC Deduplicate practioners record

# COMMAND ----------

dataset_name = "practitioners"

primary_key = SILVER_CONFIG[dataset_name]["primary_key"]

expected = get_expected_silver_counts(dataset_name)

expected_unique_count = expected["UniqueRecords"]

expected_duplicate_count = expected["DuplicateRecords"]

df_practitioners_unique, df_practitioners_duplicates = (
    deduplicate_records(
        df_practitioners_standardised,
        primary_key
    )
)

unique_count = df_practitioners_unique.count()

duplicate_count = df_practitioners_duplicates.count()

practitioner_unique_count = unique_count

practitioner_duplicate_count = duplicate_count

assert unique_count == expected_unique_count

assert duplicate_count == expected_duplicate_count

assert (
    unique_count + duplicate_count
    == practitioner_bronze_count
), "Practitioner reconciliation failed"

print(f"Expected unique records: {expected_unique_count:,}")

print(f"Actual unique records: {unique_count:,}")

print(f"Expected duplicate records: {expected_duplicate_count:,}")

print(f"Actual duplicate records: {duplicate_count:,}")

print("PRACTITIONER DEDUPLICATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Implement hospital refrential integrity

# COMMAND ----------

df_valid_hospitals = (
    spark.table(SILVER_CONFIG["hospitals"]["silver_table"])
    .select(
        "HospitalID",
        "HospitalKey",
        F.col("OpeningDate").alias("HospitalOpeningDate")
    )
)

df_practitioners_matched = (
    df_practitioners_unique
    .join(
        df_valid_hospitals,
        on="HospitalID",
        how="left"
    )
)

display(
    df_practitioners_matched
    .withColumn(
        "HospitalMatchStatus",
        F.when(
            F.col("HospitalKey").isNotNull(),
            "Matched"
        ).otherwise("Unmatched")
    )
    .groupBy("HospitalMatchStatus")
    .count()
)

assert df_practitioners_matched.count() == practitioner_unique_count

print("HOSPITAL REFERENCE MATCHING: COMPLETED")

# COMMAND ----------

# MAGIC %md
# MAGIC Define practitioner business rules

# COMMAND ----------

reference_date = F.lit(REFERENCE_DATE).cast("date")

VALID_PROFESSIONAL_ROLES = [
    "Consultant",
    "Doctor",
    "Nurse",
    "Physiotherapist",
    "Radiographer",
    "Pharmacist"
]

VALID_EMPLOYMENT_TYPES = [
    "Full Time",
    "Part Time",
    "Contract"
]

VALID_PRACTITIONER_STATUSES = [
    "Active",
    "Inactive"
]

practitioner_rules = [

    (
        "Missing practitioner ID",
        F.col("PractitionerID").isNull()
    ),

    (
        "Missing practitioner name",
        F.col("FirstName").isNull() |
        F.col("LastName").isNull()
    ),

    (
        "Invalid hospital reference",
        F.col("HospitalKey").isNull()
    ),

    (
        "Invalid professional role",
        F.col("ProfessionalRole").isNull() |
        ~F.col("ProfessionalRole").isin(
            VALID_PROFESSIONAL_ROLES
        )
    ),

    (
        "Missing specialty",
        F.col("Specialty").isNull()
    ),

    (
        "Invalid employment type",
        F.col("EmploymentType").isNull() |
        ~F.col("EmploymentType").isin(
            VALID_EMPLOYMENT_TYPES
        )
    ),

    (
        "Invalid years of experience",
        F.col("YearsOfExperience").isNull() |
        (F.col("YearsOfExperience") < 0) |
        (F.col("YearsOfExperience") > 60)
    ),

    (
        "Invalid hire date",
        F.col("HireDate").isNull() |
        (F.col("HireDate") > reference_date) |
        (
            F.col("HireDate") <
            F.col("HospitalOpeningDate")
        )
    ),

    (
        "Invalid practitioner status",
        F.col("PractitionerStatus").isNull() |
        ~F.col("PractitionerStatus").isin(
            VALID_PRACTITIONER_STATUSES
        )
    ),

    (
        "Invalid last updated date",
        F.col("LastUpdated").isNull() |
        (F.col("LastUpdated") < F.col("HireDate")) |
        (F.col("LastUpdated") > reference_date)
    ),

    (
        "Unexpected rescued data",
        F.col("_rescued_data").isNotNull()
    )
]

print(f"Business rules: {len(practitioner_rules)}")

print("PRACTITIONER BUSINESS RULES: DEFINED")

# COMMAND ----------

# MAGIC %md
# MAGIC Execute quality validation

# COMMAND ----------

df_practitioners_clean, df_practitioners_rejected = (
    apply_quality_rules(
        df_practitioners_matched,
        practitioner_rules
    )
)

practitioner_clean_count = df_practitioners_clean.count()

practitioner_rejected_count = (
    df_practitioners_rejected.count()
)

# Retrieve dynamic expectations

expected = get_expected_silver_counts("practitioners")

expected_clean_count = expected["UniqueRecords"]

expected_rejected_count = 0

print(f"Expected clean practitioners: {expected_clean_count}")
print(f"Actual clean practitioners: {practitioner_clean_count}")

print(f"Expected rejected practitioners: {expected_rejected_count}")
print(f"Actual rejected practitioners: {practitioner_rejected_count}")

display(
    df_practitioners_rejected
    .groupBy("_rejection_reason")
    .count()
)

# Validate quality reconciliation

assert (
    practitioner_clean_count
    + practitioner_rejected_count
    == practitioner_unique_count
), "Practitioner quality reconciliation failed"

assert (
    practitioner_clean_count == expected_clean_count
), "Practitioner clean record count mismatch"

assert (
    practitioner_rejected_count == expected_rejected_count
), "Unexpected practitioner quality failures"

print("PRACTITIONER QUALITY VALIDATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Enrich practitioner records

# COMMAND ----------

df_practitioners_enriched = (
    df_practitioners_clean

    .withColumn(
        "PractitionerKey",
        F.sha2(
            F.concat(
                F.lit("HealthcareFlowUK:"),
                F.col("PractitionerID")
            ),
            256
        )
    )

    .withColumn(
        "ExperienceCategory",
        F.when(
            F.col("YearsOfExperience") < 5,
            "Early Career"
        )
        .when(
            F.col("YearsOfExperience") < 10,
            "Experienced"
        )
        .when(
            F.col("YearsOfExperience") < 20,
            "Senior"
        )
        .otherwise("Highly Experienced")
    )

    .withColumn(
        "YearsOfService",
        F.floor(
            F.months_between(
                reference_date,
                F.col("HireDate")
            ) / 12
        ).cast("int")
    )

    .withColumn(
        "IsActive",
        F.col("PractitionerStatus") == "Active"
    )
)

display(
    df_practitioners_enriched
    .groupBy("ExperienceCategory")
    .count()
)

display(
    df_practitioners_enriched
    .groupBy("ProfessionalRole")
    .count()
    .orderBy(F.desc("count"))
)

print("PRACTITIONER ENRICHMENT: COMPLETED")

# COMMAND ----------

# MAGIC %md
# MAGIC Validate key integrity and minimise personal data

# COMMAND ----------

df_practitioners_silver = (
    df_practitioners_enriched
    .drop(
        "FirstName",
        "LastName",
        "HospitalOpeningDate"
    )
)

practitioner_key_metrics = (
    df_practitioners_silver.agg(

        F.count("*").alias("TotalRecords"),

        F.countDistinct("PractitionerKey")
        .alias("UniquePractitionerKeys"),

        F.count(
            F.when(
                F.col("PractitionerKey").isNull(),
                1
            )
        ).alias("NullPractitionerKeys"),

        F.count(
            F.when(
                F.col("HospitalKey").isNull(),
                1
            )
        ).alias("NullHospitalKeys")

    ).first()
)

assert (
    practitioner_key_metrics["TotalRecords"] ==
    practitioner_key_metrics["UniquePractitionerKeys"]
)

assert practitioner_key_metrics["NullPractitionerKeys"] == 0

assert practitioner_key_metrics["NullHospitalKeys"] == 0

print("PRACTITIONER KEY INTEGRITY: PASSED")

print("HOSPITAL REFERENTIAL INTEGRITY: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Persist Silver practioner table

# COMMAND ----------

write_silver_outputs(
    "practitioners",
    df_practitioners_silver,
    df_practitioners_rejected,
    df_practitioners_duplicates
)

# COMMAND ----------

# MAGIC %md
# MAGIC Reconcile persisted records

# COMMAND ----------

df_practitioner_reconciliation = reconcile_silver(
    "practitioners"
)

df_practitioners_readback = spark.table(
    SILVER_CONFIG["practitioners"]["silver_table"]
)

expected = get_expected_silver_counts("practitioners")

assert (
    df_practitioners_readback.count()
    == expected["UniqueRecords"]
), "Practitioner persisted record count mismatch"

assert "FirstName" not in df_practitioners_readback.columns

assert "LastName" not in df_practitioners_readback.columns

invalid_hospital_references = (
    df_practitioners_readback
    .join(
        df_valid_hospitals.select(
            "HospitalID",
            "HospitalKey"
        ),
        on=["HospitalID", "HospitalKey"],
        how="left_anti"
    )
    .count()
)

assert invalid_hospital_references == 0

display(
    df_practitioners_readback
    .groupBy("PractitionerStatus")
    .count()
)

print(
    f"Invalid hospital references: "
    f"{invalid_hospital_references}"
)

print("PRACTITIONER SILVER PERSISTENCE: PASSED")

print("\nPRACTITIONER SILVER TRANSFORMATION: COMPLETED")