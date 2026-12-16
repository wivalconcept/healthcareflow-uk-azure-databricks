# Databricks notebook source
# MAGIC %md
# MAGIC Load utility Function

# COMMAND ----------

# MAGIC %run ./01_Silver_Utility_Functions

# COMMAND ----------

# MAGIC %md
# MAGIC Configure incremental processing

# COMMAND ----------

dataset_name = "waiting_lists"

assert PROCESSING_MODE == "incremental", (
    "Unsafe processing mode"
)

expected = get_expected_silver_counts(dataset_name)

for metric, value in expected.items():
    print(f"{metric}: {value}")

print("WAITING LIST INCREMENTAL CONFIGURATION: READY")

# COMMAND ----------

# MAGIC %md
# MAGIC Read Bronze waiting lists

# COMMAND ----------

dataset_name = "waiting_lists"

assert PROCESSING_MODE == "incremental", (
    "Unsafe processing mode"
)

expected = get_expected_silver_counts(dataset_name)

df_waiting_bronze = read_bronze(dataset_name)

waiting_bronze_count = df_waiting_bronze.count()

assert (
    waiting_bronze_count == expected["BronzeRecords"]
), "Waiting list Bronze count mismatch"

print(f"Bronze records: {waiting_bronze_count:,}")

display(df_waiting_bronze.limit(10))

print("WAITING LIST BRONZE VALIDATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Standardise waiting list records

# COMMAND ----------

df_waiting_standardised = standardise_text(
    df_waiting_bronze,
    [
        "Specialty",
        "ReferralSource",
        "Priority",
        "ReferralStatus"
    ]
)

df_waiting_standardised = standardise_uppercase(
    df_waiting_standardised,
    [
        "ReferralID",
        "PatientID",
        "HospitalID"
    ]
)

df_waiting_standardised = standardise_empty_strings(
    df_waiting_standardised,
    [
        "ReferralID",
        "PatientID",
        "HospitalID",
        "Specialty",
        "ReferralSource",
        "Priority",
        "ReferralStatus"
    ]
)

display(
    df_waiting_standardised
    .groupBy("ReferralStatus")
    .count()
)

print("WAITING LIST STANDARDISATION: COMPLETED")

# COMMAND ----------

# MAGIC %md
# MAGIC Deduplicate waiting list records

# COMMAND ----------

df_waiting_unique, df_waiting_duplicates = (
    deduplicate_records(
        df_waiting_standardised,
        SILVER_CONFIG[dataset_name]["primary_key"]
    )
)

waiting_unique_count = df_waiting_unique.count()

waiting_duplicate_count = df_waiting_duplicates.count()

assert (
    waiting_unique_count == expected["UniqueRecords"]
), "Waiting list unique count mismatch"

assert (
    waiting_duplicate_count == expected["DuplicateRecords"]
), "Waiting list duplicate count mismatch"

assert (
    waiting_unique_count + waiting_duplicate_count
    == waiting_bronze_count
), "Waiting list deduplication reconciliation failed"

print(f"Unique referrals: {waiting_unique_count:,}")

print(f"Superseded records: {waiting_duplicate_count:,}")

print("WAITING LIST DEDUPLICATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Load Silver reference tables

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
    spark.table(SILVER_CONFIG["hospitals"]["silver_table"])
    .select(
        "HospitalID",
        "HospitalKey",
        F.col("OpeningDate")
        .alias("HospitalOpeningDate")
    )
)

df_service_reference = (
    spark.table(
        SILVER_CONFIG["practitioners"]["silver_table"]
    )

    .filter(
        F.col("ProfessionalRole").isin(
            "Doctor", "Consultant"
        ) &
        (F.col("PractitionerStatus") == "Active")
    )

    .select(
        "HospitalID",
        "Specialty"
    )

    .distinct()

    .withColumn(
        "ValidService",
        F.lit(True)
    )
)

display(df_service_reference.limit(10))

print("WAITING LIST REFERENCE TABLES: LOADED")

# COMMAND ----------

# MAGIC %md
# MAGIC Execute referential integrity matching

# COMMAND ----------

df_waiting_matched = (

    df_waiting_unique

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
        F.broadcast(df_service_reference),
        on=["HospitalID", "Specialty"],
        how="left"
    )
)

assert (
    df_waiting_matched.count()
    == waiting_unique_count
)

display(
    df_waiting_matched.agg(

        F.count("*").alias("TotalReferrals"),

        F.count(
            F.when(F.col("PatientKey").isNull(), 1)
        ).alias("InvalidPatientReferences"),

        F.count(
            F.when(F.col("HospitalKey").isNull(), 1)
        ).alias("InvalidHospitalReferences"),

        F.count(
            F.when(F.col("ValidService").isNull(), 1)
        ).alias("InvalidServiceReferences")
    )
)

print("WAITING LIST REFERENCE MATCHING: COMPLETED")

# COMMAND ----------

# MAGIC %md
# MAGIC Calculate expected waiting days

# COMMAND ----------

reference_date = F.lit(REFERENCE_DATE).cast("date")

df_waiting_calculated = (

    df_waiting_matched

    .withColumn(
        "CalculatedWaitingDays",

        F.when(
            F.col("ReferralStatus") == "Waiting",
            F.datediff(
                reference_date,
                F.col("ReferralDate")
            )
        )

        .when(
            F.col("ReferralStatus") == "Treated",
            F.datediff(
                F.col("TreatmentDate"),
                F.col("ReferralDate")
            )
        )

        .when(
            F.col("ReferralStatus") == "Cancelled",
            F.datediff(
                F.col("ClosureDate"),
                F.col("ReferralDate")
            )
        )
    )
)

display(
    df_waiting_calculated.select(
        "ReferralID",
        "ReferralDate",
        "TreatmentDate",
        "ClosureDate",
        "ReferralStatus",
        "WaitingDays",
        "CalculatedWaitingDays"
    ).limit(10)
)

print("WAITING DAYS CALCULATION: COMPLETED")

# COMMAND ----------

# MAGIC %md
# MAGIC Define waiting list business rules

# COMMAND ----------

waiting_rules = [

    (
        "Missing referral ID",
        F.col("ReferralID").isNull()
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
        "Invalid hospital specialty reference",
        F.col("ValidService").isNull()
    ),

    (
        "Invalid referral date",
        F.col("ReferralDate").isNull() |
        (F.col("ReferralDate") > reference_date)
    ),

    (
        "Referral before patient registration",
        F.col("ReferralDate") <
        F.col("PatientRegistrationDate")
    ),

    (
        "Referral before hospital opening",
        F.col("ReferralDate") <
        F.col("HospitalOpeningDate")
    ),

    (
        "Invalid referral source",
        F.col("ReferralSource").isNull() |
        ~F.col("ReferralSource").isin(
            "Gp Referral",
            "Hospital Referral",
            "Community Referral",
            "Self Referral"
        )
    ),

    (
        "Invalid priority",
        F.col("Priority").isNull() |
        ~F.col("Priority").isin(VALID_PRIORITIES)
    ),

    (
        "Invalid referral status",
        F.col("ReferralStatus").isNull() |
        ~F.col("ReferralStatus").isin(
            VALID_REFERRAL_STATUSES
        )
    ),

    (
        "Treatment before referral",
        F.col("TreatmentDate") <
        F.col("ReferralDate")
    ),

    (
        "Future treatment date",
        F.col("TreatmentDate") > reference_date
    ),

    (
        "Closure before referral",
        F.col("ClosureDate") <
        F.col("ReferralDate")
    ),

    (
        "Future closure date",
        F.col("ClosureDate") > reference_date
    ),

    (
        "Missing treatment or closure date",
        (F.col("ReferralStatus") == "Treated") &
        (
            F.col("TreatmentDate").isNull() |
            F.col("ClosureDate").isNull()
        )
    ),

    (
        "Treatment closure date mismatch",
        (F.col("ReferralStatus") == "Treated") &
        (
            F.col("TreatmentDate") !=
            F.col("ClosureDate")
        )
    ),

    (
        "Unexpected dates for open referral",
        (F.col("ReferralStatus") == "Waiting") &
        (
            F.col("TreatmentDate").isNotNull() |
            F.col("ClosureDate").isNotNull()
        )
    ),

    (
        "Invalid cancelled referral dates",
        (F.col("ReferralStatus") == "Cancelled") &
        (
            F.col("TreatmentDate").isNotNull() |
            F.col("ClosureDate").isNull()
        )
    ),

    (
        "Invalid waiting days",
        F.col("WaitingDays").isNull() |
        (F.col("WaitingDays") < 0)
    ),

    (
        "Waiting days mismatch",
        F.col("CalculatedWaitingDays").isNotNull() &
        (
            F.col("WaitingDays") !=
            F.col("CalculatedWaitingDays")
        )
    ),

    (
        "Invalid target waiting days",
        F.col("TargetWaitingDays").isNull() |
        (
            F.col("TargetWaitingDays") !=
            TARGET_WAITING_DAYS
        )
    ),

    (
        "Invalid last updated timestamp",
        F.col("LastUpdated").isNull() |
        (
            F.to_date("LastUpdated") <
            F.coalesce(
                F.col("ClosureDate"),
                F.col("ReferralDate")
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

print(f"Waiting list business rules: {len(waiting_rules)}")

print("WAITING LIST BUSINESS RULES: DEFINED")

# COMMAND ----------

# MAGIC %md
# MAGIC Execute quality validation

# COMMAND ----------

df_waiting_clean, df_waiting_rejected = (
    apply_quality_rules(
        df_waiting_calculated,
        waiting_rules
    )
)

waiting_clean_count = df_waiting_clean.count()

waiting_rejected_count = df_waiting_rejected.count()

print(f"Clean referrals: {waiting_clean_count:,}")

print(f"Rejected referrals: {waiting_rejected_count:,}")

display(
    df_waiting_rejected
    .groupBy("_rejection_reason")
    .count()
    .orderBy(F.desc("count"))
)

assert (
    waiting_clean_count +
    waiting_rejected_count
    == waiting_unique_count
)

assert waiting_rejected_count >= 100

print("WAITING LIST QUALITY VALIDATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Enrich waiting list records

# COMMAND ----------

df_waiting_enriched = (

    df_waiting_clean

    .withColumn(
        "ReferralKey",
        F.sha2(
            F.concat(
                F.lit("HealthcareFlowUK:"),
                F.col("ReferralID")
            ),
            256
        )
    )

    .withColumn(
        "ReferralYear",
        F.year("ReferralDate")
    )

    .withColumn(
        "ReferralMonth",
        F.month("ReferralDate")
    )

    .withColumn(
        "WaitingWeeks",
        F.round(
            F.col("WaitingDays") / 7,
            2
        )
    )

    .withColumn(
        "IsWaiting",
        F.col("ReferralStatus") == "Waiting"
    )

    .withColumn(
        "IsTreated",
        F.col("ReferralStatus") == "Treated"
    )

    .withColumn(
        "IsCancelled",
        F.col("ReferralStatus") == "Cancelled"
    )

    .withColumn(
        "IsUrgent",
        F.col("Priority") == "Urgent"
    )

    .withColumn(
        "IsTargetBreached",
        F.when(
            F.col("ReferralStatus") != "Cancelled",

            F.col("WaitingDays") >
            F.col("TargetWaitingDays")

        ).otherwise(F.lit(None).cast("boolean"))
    )

    .withColumn(
        "TargetStatus",

        F.when(
            F.col("ReferralStatus") == "Cancelled",
            "Not Applicable"
        )

        .when(
            F.col("IsTargetBreached"),
            "Target Breached"
        )

        .otherwise("Within Target")
    )

    .withColumn(
        "DaysBeyondTarget",

        F.when(
            F.col("ReferralStatus") != "Cancelled",

            F.greatest(
                F.col("WaitingDays") -
                F.col("TargetWaitingDays"),
                F.lit(0)
            )
        ).otherwise(F.lit(None).cast("int"))
    )

    .withColumn(
        "WaitingTimeCategory",

        F.when(
            F.col("WaitingDays") <= 28,
            "0-4 Weeks"
        )

        .when(
            F.col("WaitingDays") <= 84,
            "Over 4-12 Weeks"
        )

        .when(
            F.col("WaitingDays") <= 126,
            "Over 12-18 Weeks"
        )

        .when(
            F.col("WaitingDays") <= 182,
            "Over 18-26 Weeks"
        )

        .otherwise("Over 26 Weeks")
    )

    .withColumn(
        "ReferralSource",

        F.when(
            F.col("ReferralSource") == "Gp Referral",
            "GP Referral"
        ).otherwise(F.col("ReferralSource"))
    )
)

display(
    df_waiting_enriched
    .groupBy("TargetStatus")
    .count()
)

display(
    df_waiting_enriched
    .groupBy("WaitingTimeCategory")
    .count()
)

print("WAITING LIST ENRICHMENT: COMPLETED")

# COMMAND ----------

# MAGIC %md
# MAGIC Validate referral key integrity

# COMMAND ----------

waiting_key_metrics = (
    df_waiting_enriched.agg(

        F.count("*").alias("TotalRecords"),

        F.countDistinct("ReferralKey")
        .alias("UniqueReferralKeys"),

        F.count(
            F.when(
                F.col("ReferralKey").isNull() |
                F.col("PatientKey").isNull() |
                F.col("HospitalKey").isNull(),
                1
            )
        ).alias("InvalidKeys"),

        F.count(
            F.when(
                ~F.col("WaitingDays").eqNullSafe(
                    F.col("CalculatedWaitingDays")
                ),
                1
            )
        ).alias("InvalidWaitingDays")

    ).first()
)

assert (
    waiting_key_metrics["TotalRecords"] ==
    waiting_key_metrics["UniqueReferralKeys"]
)

assert waiting_key_metrics["InvalidKeys"] == 0

assert waiting_key_metrics["InvalidWaitingDays"] == 0

print("REFERRAL KEY INTEGRITY: PASSED")

print("WAITING LIST REFERENTIAL INTEGRITY: PASSED")

print("WAITING DAYS VALIDATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Persist Silver waiting lists

# COMMAND ----------

df_waiting_silver = (
    df_waiting_enriched.drop(
        "PatientRegistrationDate",
        "HospitalOpeningDate",
        "ValidService"
    )
)

write_silver_outputs(
    "waiting_lists",
    df_waiting_silver,
    df_waiting_rejected,
    df_waiting_duplicates
)

# COMMAND ----------

# MAGIC %md
# MAGIC Reconcile persisted records

# COMMAND ----------

df_waiting_reconciliation = reconcile_silver(
    "waiting_lists"
)

df_waiting_readback = spark.table(
    SILVER_CONFIG["waiting_lists"]["silver_table"]
)

assert (
    df_waiting_readback.count()
    == waiting_clean_count
)

assert (
    df_waiting_readback
    .select("ReferralID")
    .distinct()
    .count()
    == waiting_clean_count
)

for reference_df, key_column in [

    (df_patient_reference, "PatientKey"),

    (df_hospital_reference, "HospitalKey")

]:

    invalid_references = (
        df_waiting_readback
        .join(
            reference_df.select(key_column),
            on=key_column,
            how="left_anti"
        )
        .count()
    )

    assert invalid_references == 0

    print(f"{key_column}: REFERENTIAL INTEGRITY PASSED")


invalid_service_references = (
    df_waiting_readback
    .join(
        df_service_reference.select(
            "HospitalID",
            "Specialty"
        ),
        on=["HospitalID", "Specialty"],
        how="left_anti"
    )
    .count()
)

assert invalid_service_references == 0

print("HOSPITAL SPECIALTY INTEGRITY: PASSED")

print("WAITING LIST SILVER PERSISTENCE: PASSED")

print("\nWAITING LIST SILVER TRANSFORMATION: COMPLETED")

# COMMAND ----------

display(
    df_waiting_readback.agg(

        F.count("*").alias("TotalReferrals"),

        F.sum(
            F.col("IsWaiting").cast("int")
        ).alias("ActiveWaitingList"),

        F.sum(
            F.col("IsTreated").cast("int")
        ).alias("TreatedReferrals"),

        F.sum(
            F.col("IsCancelled").cast("int")
        ).alias("CancelledReferrals"),

        F.sum(
            F.when(
                F.col("IsWaiting") &
                F.col("IsTargetBreached"),
                1
            ).otherwise(0)
        ).alias("OverdueOpenReferrals"),

        F.sum(
            F.when(
                F.col("IsWaiting") &
                F.col("IsUrgent"),
                1
            ).otherwise(0)
        ).alias("UrgentOpenReferrals"),

        F.round(
            F.avg(
                F.when(
                    F.col("IsWaiting"),
                    F.col("WaitingDays")
                )
            ),
            2
        ).alias("AverageOpenWaitingDays"),

        F.round(
            F.avg(
                F.when(
                    F.col("IsTreated"),
                    F.col("WaitingDays")
                )
            ),
            2
        ).alias("AverageDaysToTreatment"),

        F.round(
            F.avg(
                F.when(
                    F.col("IsTreated"),
                    (~F.col("IsTargetBreached"))
                    .cast("double")
                )
            ) * 100,
            2
        ).alias("TreatmentWithinTargetPct")

    )
)

print("WAITING LIST ANALYTICAL METRICS: GENERATED")