# Databricks notebook source
# MAGIC %md
# MAGIC Load Utilities

# COMMAND ----------

# MAGIC %run ./01_Silver_Utility_Functions

# COMMAND ----------

# MAGIC %md
# MAGIC Read Bronze admision records

# COMMAND ----------

dataset_name = "admissions"

assert PROCESSING_MODE == "incremental", (
    "Unsafe processing mode"
)

expected = get_expected_silver_counts(dataset_name)

df_admissions_bronze = read_bronze(dataset_name)

admission_bronze_count = df_admissions_bronze.count()

assert (
    admission_bronze_count == expected["BronzeRecords"]
), "Admission Bronze record count mismatch"

print(f"Expected records: {expected['BronzeRecords']:,}")
print(f"Actual records: {admission_bronze_count:,}")

display(df_admissions_bronze.limit(10))

print("ADMISSION BRONZE VALIDATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Load Bronze admission records

# COMMAND ----------

dataset_name = "admissions"

df_admissions_bronze = read_bronze(dataset_name)

expected = get_expected_silver_counts(dataset_name)

expected_bronze_count = expected["BronzeRecords"]

admission_bronze_count = df_admissions_bronze.count()

assert admission_bronze_count == expected_bronze_count

assert admission_bronze_count > 0

print(f"Expected Bronze records: {expected_bronze_count:,}")

print(f"Actual Bronze records: {admission_bronze_count:,}")

display(df_admissions_bronze.limit(10))

print("ADMISSION BRONZE VALIDATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Standardise admission records

# COMMAND ----------

df_admissions_standardised = standardise_text(
    df_admissions_bronze,
    [
        "AdmissionType",
        "Specialty",
        "DiagnosisCategory",
        "WardType",
        "AdmissionStatus",
        "DischargeOutcome"
    ]
)

df_admissions_standardised = standardise_uppercase(
    df_admissions_standardised,
    [
        "AdmissionID",
        "PatientID",
        "HospitalID",
        "PractitionerID"
    ]
)

df_admissions_standardised = standardise_empty_strings(
    df_admissions_standardised,
    [
        "AdmissionID",
        "PatientID",
        "HospitalID",
        "PractitionerID",
        "AdmissionType",
        "Specialty",
        "DiagnosisCategory",
        "WardType",
        "AdmissionStatus",
        "DischargeOutcome"
    ]
)

assert (
    df_admissions_standardised.count()
    == admission_bronze_count
), "Admission standardisation record count mismatch"

display(
    df_admissions_standardised
    .groupBy("AdmissionStatus")
    .count()
)

print("ADMISSION STANDARDISATION: COMPLETED")

# COMMAND ----------

# MAGIC %md
# MAGIC Deduplicate admissions

# COMMAND ----------

dataset_name = "admissions"

primary_key = SILVER_CONFIG[dataset_name]["primary_key"]

expected = get_expected_silver_counts(dataset_name)

expected_unique_count = expected["UniqueRecords"]

expected_duplicate_count = expected["DuplicateRecords"]

df_admissions_unique, df_admissions_duplicates = (
    deduplicate_records(
        df_admissions_standardised,
        primary_key
    )
)

unique_count = df_admissions_unique.count()

duplicate_count = df_admissions_duplicates.count()

admission_unique_count = unique_count

admission_duplicate_count = duplicate_count

assert unique_count == expected_unique_count

assert duplicate_count == expected_duplicate_count

assert (
    unique_count + duplicate_count
    == admission_bronze_count
), "Admission reconciliation failed"

print(f"Expected unique records: {expected_unique_count:,}")
print(f"Actual unique records: {unique_count:,}")

print(f"Expected duplicate records: {expected_duplicate_count:,}")
print(f"Actual duplicate records: {duplicate_count:,}")

print("ADMISSION DEDUPLICATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Load validated Silver reference table

# COMMAND ----------

df_patient_reference = (
    spark.table(SILVER_CONFIG["patients"]["silver_table"])
    .select(
        "PatientID",
        "PatientKey",
        F.col("RegistrationDate")
        .alias("PatientRegistrationDate")
    )
)

df_hospital_reference = (
    spark.table(
        SILVER_CONFIG["hospitals"]["silver_table"]
    )
    .select(
        "HospitalID",
        "HospitalKey",
        F.col("OpeningDate").alias("HospitalOpeningDate"),
        "EmergencyDepartment"
    )
)

df_practitioner_reference = (
    spark.table(
        SILVER_CONFIG["practitioners"]["silver_table"]
    )
    .select(
        "PractitionerID",
        "PractitionerKey",
        F.col("HospitalID").alias("PractitionerHospitalID"),
        F.col("Specialty").alias("PractitionerSpecialty"),
        F.col("HireDate").alias("PractitionerHireDate"),
        "ProfessionalRole"
    )
)

print("SILVER REFERENCE TABLES: LOADED")

# COMMAND ----------

# MAGIC %md
# MAGIC Match Admission reference record

# COMMAND ----------

df_admissions_matched = (

    df_admissions_unique

    .join(
        F.broadcast(df_patient_reference),
        on="PatientID",
        how="left"
    )

    .join(
        F.broadcast(df_hospital_reference),
        on="HospitalID",
        how="left"
    )

    .join(
        F.broadcast(df_practitioner_reference),
        on="PractitionerID",
        how="left"
    )
)

assert (
    df_admissions_matched.count()
    == admission_unique_count
), "Admission reference matching record count mismatch"

display(
    df_admissions_matched.agg(

        F.count("*").alias("TotalAdmissions"),

        F.count(
            F.when(F.col("PatientKey").isNull(), 1)
        ).alias("InvalidPatientReferences"),

        F.count(
            F.when(F.col("HospitalKey").isNull(), 1)
        ).alias("InvalidHospitalReferences"),

        F.count(
            F.when(F.col("PractitionerKey").isNull(), 1)
        ).alias("InvalidPractitionerReferences")

    )
)

print("ADMISSION REFERENCE MATCHING: COMPLETED")

# COMMAND ----------

# MAGIC %md
# MAGIC Define admission business rules

# COMMAND ----------

reference_date = F.lit(REFERENCE_DATE).cast("date")

admission_rules = [

    (
        "Missing admission ID",
        F.col("AdmissionID").isNull()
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
        "Practitioner hospital mismatch",
        F.col("HospitalID") !=
        F.col("PractitionerHospitalID")
    ),

    (
        "Practitioner specialty mismatch",
        F.col("Specialty").isNull() |
        (
            F.col("Specialty") !=
            F.col("PractitionerSpecialty")
        )
    ),

    (
        "Invalid practitioner role",
        F.col("ProfessionalRole").isNull() |
        ~F.col("ProfessionalRole").isin(
            "Doctor",
            "Consultant"
        )
    ),

    (
        "Invalid admission date",
        F.col("AdmissionDate").isNull() |
        (F.col("AdmissionDate") > reference_date)
    ),

    (
        "Admission before patient registration",
        F.col("AdmissionDate") <
        F.col("PatientRegistrationDate")
    ),

    (
        "Admission before practitioner hire",
        F.col("AdmissionDate") <
        F.col("PractitionerHireDate")
    ),

    (
        "Admission before hospital opening",
        F.col("AdmissionDate") <
        F.col("HospitalOpeningDate")
    ),

    (
        "Invalid admission type",
        F.col("AdmissionType").isNull() |
        ~F.col("AdmissionType").isin(
            "Emergency",
            "Elective"
        )
    ),

    (
        "Emergency admission without emergency department",
        (F.col("AdmissionType") == "Emergency") &
        (
            F.col("EmergencyDepartment").isNull() |
            (F.col("EmergencyDepartment") == False)
        )
    ),

    (
        "Invalid admission status",
        F.col("AdmissionStatus").isNull() |
        ~F.col("AdmissionStatus").isin(
            VALID_ADMISSION_STATUSES
        )
    ),

    (
        "Invalid discharge date",
        F.col("DischargeDate").isNotNull() &
        (
            (
                F.col("DischargeDate") <
                F.col("AdmissionDate")
            ) |
            (
                F.col("DischargeDate") >
                reference_date
            )
        )
    ),

    (
        "Missing discharge date",
        (F.col("AdmissionStatus") == "Discharged") &
        F.col("DischargeDate").isNull()
    ),

    (
        "Unexpected discharge date",
        (F.col("AdmissionStatus") == "Admitted") &
        F.col("DischargeDate").isNotNull()
    ),

    (
        "Invalid discharge outcome",
        (F.col("AdmissionStatus") == "Discharged") &
        (
            F.col("DischargeOutcome").isNull() |
            ~F.col("DischargeOutcome").isin(
                "Recovered",
                "Improved",
                "Transferred",
                "Self Discharged",
                "Deceased"
            )
        )
    ),

    (
        "Unexpected discharge outcome",
        (F.col("AdmissionStatus") == "Admitted") &
        F.col("DischargeOutcome").isNotNull()
    ),

    (
        "Invalid length of stay",
        F.col("LengthOfStayDays").isNull() |
        (F.col("LengthOfStayDays") < 0)
    ),

    (
        "Length of stay mismatch",
        F.col("LengthOfStayDays") !=
        F.datediff(
            F.when(
                F.col("AdmissionStatus") == "Discharged",
                F.col("DischargeDate")
            ).otherwise(reference_date),
            F.col("AdmissionDate")
        )
    ),

    (
        "Invalid diagnosis category",
        F.col("DiagnosisCategory").isNull() |
        ~F.col("DiagnosisCategory").isin(
            "Cardiovascular",
            "Respiratory",
            "Musculoskeletal",
            "Neurological",
            "Digestive",
            "Infectious Disease",
            "Endocrine",
            "Injury",
            "Other"
        )
    ),

    (
        "Invalid ward type",
        F.col("WardType").isNull() |
        ~F.col("WardType").isin(
            "General Ward",
            "Surgical Ward",
            "Medical Ward",
            "Intensive Care"
        )
    ),

    (
        "Invalid last updated timestamp",
        F.col("LastUpdated").isNull() |
        (
            F.to_date("LastUpdated") <
            F.coalesce(
                F.col("DischargeDate"),
                F.col("AdmissionDate")
            )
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

print(f"Business rules: {len(admission_rules)}")

print("ADMISSION BUSINESS RULES: DEFINED")

# COMMAND ----------

# MAGIC %md
# MAGIC Execute  Admissiion quality validation

# COMMAND ----------

df_admissions_clean, df_admissions_rejected = (
    apply_quality_rules(
        df_admissions_matched,
        admission_rules
    )
)

admission_clean_count = df_admissions_clean.count()

admission_rejected_count = (
    df_admissions_rejected.count()
)

print(f"Clean admissions: {admission_clean_count:,}")

print(f"Rejected admissions: {admission_rejected_count:,}")

display(
    df_admissions_rejected
    .groupBy("_rejection_reason")
    .count()
    .orderBy(F.desc("count"))
)

# Validate quality reconciliation

assert (
    admission_clean_count +
    admission_rejected_count
    == admission_unique_count
), "Admission quality reconciliation failed"

assert (
    admission_clean_count +
    admission_rejected_count +
    admission_duplicate_count
    == admission_bronze_count
), "Admission Bronze reconciliation failed"

assert (
    df_admissions_clean
    .filter(F.col("_quality_status") != "PASSED")
    .count() == 0
), "Invalid records found in clean admissions"

assert (
    df_admissions_rejected
    .filter(
        F.col("_rejection_reason").isNull() |
        (F.trim(F.col("_rejection_reason")) == "")
    )
    .count() == 0
), "Rejected admissions without rejection reasons"

print("ADMISSION QUALITY VALIDATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Enrich clean admission records

# COMMAND ----------

df_admissions_enriched = (

    df_admissions_clean

    .withColumn(
        "AdmissionKey",
        F.sha2(
            F.concat(
                F.lit("HealthcareFlowUK:"),
                F.col("AdmissionID")
            ),
            256
        )
    )

    .withColumn(
        "AdmissionYear",
        F.year("AdmissionDate")
    )

    .withColumn(
        "AdmissionMonth",
        F.month("AdmissionDate")
    )

    .withColumn(
        "IsEmergency",
        F.col("AdmissionType") == "Emergency"
    )

    .withColumn(
        "IsElective",
        F.col("AdmissionType") == "Elective"
    )

    .withColumn(
        "IsDischarged",
        F.col("AdmissionStatus") == "Discharged"
    )

    .withColumn(
        "IsCurrentlyAdmitted",
        F.col("AdmissionStatus") == "Admitted"
    )

    .withColumn(
        "LengthOfStayCategory",

        F.when(
            F.col("LengthOfStayDays") == 0,
            "Same Day"
        )

        .when(
            F.col("LengthOfStayDays") <= 3,
            "1-3 Days"
        )

        .when(
            F.col("LengthOfStayDays") <= 7,
            "4-7 Days"
        )

        .when(
            F.col("LengthOfStayDays") <= 14,
            "8-14 Days"
        )

        .otherwise("15+ Days")
    )

    .withColumn(
        "IsExtendedStay",
        F.col("LengthOfStayDays") > 14
    )
)

assert (
    df_admissions_enriched.count()
    == df_admissions_clean.count()
), "Admission enrichment record count mismatch"

display(
    df_admissions_enriched.select(
        "AdmissionID",
        "AdmissionKey",
        "AdmissionDate",
        "DischargeDate",
        "AdmissionType",
        "AdmissionStatus",
        "LengthOfStayDays",
        "LengthOfStayCategory",
        "IsEmergency",
        "IsExtendedStay"
    ).limit(10)
)

print("ADMISSION ENRICHMENT: COMPLETED")

# COMMAND ----------

# MAGIC %md
# MAGIC Validate admission keys and business integrity

# COMMAND ----------

reference_date = F.lit(REFERENCE_DATE).cast("date")

admission_key_metrics = (
    df_admissions_enriched.agg(

        F.count("*").alias("TotalRecords"),

        F.countDistinct("AdmissionKey")
        .alias("UniqueAdmissionKeys"),

        F.count(
            F.when(
                F.col("AdmissionKey").isNull() |
                F.col("PatientKey").isNull() |
                F.col("HospitalKey").isNull() |
                F.col("PractitionerKey").isNull(),
                1
            )
        ).alias("InvalidKeys"),

        F.count(
            F.when(
                F.col("LengthOfStayDays").isNull() |
                (F.col("LengthOfStayDays") < 0),
                1
            )
        ).alias("InvalidLengthOfStay"),

        F.count(
            F.when(
                F.col("DischargeDate").isNotNull() &
                (
                    F.col("DischargeDate") <
                    F.col("AdmissionDate")
                ),
                1
            )
        ).alias("InvalidDischargeDates"),

        F.count(
            F.when(
                F.col("LengthOfStayDays") !=
                F.datediff(
                    F.when(
                        F.col("AdmissionStatus") == "Discharged",
                        F.col("DischargeDate")
                    ).otherwise(reference_date),
                    F.col("AdmissionDate")
                ),
                1
            )
        ).alias("LengthOfStayMismatch")

    ).first()
)

assert (
    admission_key_metrics["TotalRecords"] ==
    admission_key_metrics["UniqueAdmissionKeys"]
), "Duplicate admission keys detected"

assert admission_key_metrics["InvalidKeys"] == 0

assert admission_key_metrics["InvalidLengthOfStay"] == 0

assert admission_key_metrics["InvalidDischargeDates"] == 0

assert admission_key_metrics["LengthOfStayMismatch"] == 0

print("ADMISSION KEY INTEGRITY: PASSED")

print("ADMISSION FOREIGN KEY COMPLETENESS: PASSED")

print("DISCHARGE DATE VALIDATION: PASSED")

print("LENGTH OF STAY VALIDATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Persist Silver admission

# COMMAND ----------

dataset_name = "admissions"

# Remove temporary reference lookup columns

df_admissions_silver = (
    df_admissions_enriched.drop(
        "PatientRegistrationDate",
        "HospitalOpeningDate",
        "PractitionerHospitalID",
        "PractitionerSpecialty",
        "PractitionerHireDate",
        "EmergencyDepartment",
        "ProfessionalRole",
        "CalculatedLengthOfStayDays"
    )
)

# Add Silver processing metadata

df_admissions_final = add_silver_metadata(
    df_admissions_silver
)
df_admissions_final = (
    df_admissions_final
    .withColumn(
        "CalculatedLengthOfStayDays",
        F.when(
            F.col("AdmissionStatus") == "Discharged",
            F.datediff(
                F.col("DischargeDate"),
                F.col("AdmissionDate")
            )
        ).when(
            F.col("AdmissionStatus") == "Admitted",
            F.datediff(
                F.lit(REFERENCE_DATE).cast("date"),
                F.col("AdmissionDate")
            )
        )
    )
)

print("CALCULATED LENGTH OF STAY: COMPLETED")
# Validate source and target schemas

target_columns = set(
    spark.table(
        SILVER_CONFIG[dataset_name]["silver_table"]
    ).columns
)

source_columns = set(df_admissions_final.columns)

missing_columns = target_columns - source_columns

additional_columns = source_columns - target_columns

print("Missing columns:", sorted(missing_columns))

print("Additional columns:", sorted(additional_columns))

assert not missing_columns, "Missing target columns"

assert not additional_columns, "Unexpected source columns"

print("ADMISSION SILVER SCHEMA VALIDATION: PASSED")

# Persist Silver outputs

write_silver_outputs(
    dataset_name,
    df_admissions_final,
    df_admissions_rejected,
    df_admissions_duplicates
)

print("ADMISSION SILVER WRITE: COMPLETED")

# COMMAND ----------

# MAGIC %md
# MAGIC Reconcile persisted records

# COMMAND ----------

df_admission_reconciliation = reconcile_silver(
    "admissions"
)

df_admissions_readback = spark.table(
    SILVER_CONFIG["admissions"]["silver_table"]
)

# Calculate dynamic record counts

admission_clean_count = df_admissions_final.count()

persisted_count = df_admissions_readback.count()

unique_key_count = (
    df_admissions_readback
    .select("AdmissionID")
    .distinct()
    .count()
)

null_key_count = (
    df_admissions_readback
    .filter(
        F.col("AdmissionID").isNull() |
        F.col("AdmissionKey").isNull()
    )
    .count()
)

# Validate persisted records

assert persisted_count == admission_clean_count, (
    "Admission persistence count mismatch"
)

assert unique_key_count == admission_clean_count, (
    "Duplicate admission IDs detected"
)

assert null_key_count == 0, (
    "Null admission keys detected"
)

assert (
    df_admissions_readback
    .select("AdmissionKey")
    .distinct()
    .count()
    == persisted_count
), "Duplicate admission surrogate keys detected"

print(f"Persisted admissions: {persisted_count:,}")

print(f"Unique admission IDs: {unique_key_count:,}")

print(f"Null admission keys: {null_key_count}")

# Validate referential integrity

for reference_df, key_column in [

    (df_patient_reference, "PatientKey"),

    (df_hospital_reference, "HospitalKey"),

    (df_practitioner_reference, "PractitionerKey")

]:

    invalid_references = (
        df_admissions_readback
        .join(
            reference_df.select(key_column),
            on=key_column,
            how="left_anti"
        )
        .count()
    )

    assert invalid_references == 0, (
        f"Invalid {key_column} references detected"
    )

    print(f"{key_column}: REFERENTIAL INTEGRITY PASSED")

print("ADMISSION KEY INTEGRITY: PASSED")

print("ADMISSION SILVER PERSISTENCE: PASSED")

print("\nADMISSION SILVER TRANSFORMATION: COMPLETED")

# COMMAND ----------

# MAGIC %md
# MAGIC Generate admission analytical metrics

# COMMAND ----------

display(
    df_admissions_readback.agg(

        F.count("*").alias("TotalAdmissions"),

        F.sum(
            F.col("IsEmergency").cast("int")
        ).alias("EmergencyAdmissions"),

        F.sum(
            F.col("IsElective").cast("int")
        ).alias("ElectiveAdmissions"),

        F.sum(
            F.col("IsDischarged").cast("int")
        ).alias("DischargedAdmissions"),

        F.sum(
            F.col("IsCurrentlyAdmitted").cast("int")
        ).alias("CurrentAdmissions"),

        F.sum(
            F.col("IsExtendedStay").cast("int")
        ).alias("ExtendedStayAdmissions"),

        F.round(
            F.avg(
                F.col("IsEmergency").cast("double")
            ) * 100,
            2
        ).alias("EmergencyAdmissionRatePct"),

        F.round(
            F.avg(
                F.when(
                    F.col("IsDischarged"),
                    F.col("LengthOfStayDays")
                )
            ),
            2
        ).alias("AverageCompletedStayDays"),

        F.round(
            F.avg(
                F.col("IsExtendedStay").cast("double")
            ) * 100,
            2
        ).alias("ExtendedStayRatePct")

    )
)

print("ADMISSION ANALYTICAL METRICS: GENERATED")