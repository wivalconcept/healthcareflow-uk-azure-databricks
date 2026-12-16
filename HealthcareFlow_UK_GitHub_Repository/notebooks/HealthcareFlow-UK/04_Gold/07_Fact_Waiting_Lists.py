# Databricks notebook source
# MAGIC %md
# MAGIC Load Configuration

# COMMAND ----------

# MAGIC %run ./00_Gold_Configuration

# COMMAND ----------

# MAGIC %md
# MAGIC Read Silver waiting List

# COMMAND ----------

df_waiting_silver = read_silver("waiting_lists")

expected_waiting_count = EXPECTED_GOLD_COUNTS["waiting_lists"]

actual_waiting_count = df_waiting_silver.count()

assert actual_waiting_count == expected_waiting_count

print(f"Expected referrals: {expected_waiting_count:,}")

print(f"Actual referrals: {actual_waiting_count:,}")

print("WAITING LIST SOURCE VALIDATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Build Waiting List fact table

# COMMAND ----------

df_fact_waiting_lists = (

    df_waiting_silver.select(

        "ReferralKey",
        "PatientKey",
        "HospitalKey",
        "Specialty",
        "ReferralDate",
        "TreatmentDate",
        "ClosureDate",
        "ReferralSource",
        "Priority",
        "ReferralStatus",
        "WaitingDays",
        "WaitingWeeks",
        "TargetWaitingDays",
        "IsWaiting",
        "IsTreated",
        "IsCancelled",
        "IsUrgent",
        "IsTargetBreached",
        "TargetStatus",
        "DaysBeyondTarget",
        "WaitingTimeCategory"
    )

    .withColumn(
        "ReferralDateKey",
        generate_date_key("ReferralDate")
    )

    .withColumn(
        "TreatmentDateKey",
        generate_date_key("TreatmentDate")
    )

    .withColumn(
        "ClosureDateKey",
        generate_date_key("ClosureDate")
    )

    .withColumn(
        "ReferralCount",
        F.lit(1)
    )

    .withColumn(
        "WaitingCount",
        F.col("IsWaiting").cast("int")
    )

    .withColumn(
        "TreatedCount",
        F.col("IsTreated").cast("int")
    )

    .withColumn(
        "CancelledCount",
        F.col("IsCancelled").cast("int")
    )

    .withColumn(
        "UrgentReferralCount",
        F.col("IsUrgent").cast("int")
    )

    .withColumn(
        "TargetEligibleCount",
        F.when(~F.col("IsCancelled"), 1).otherwise(0)
    )

    .withColumn(
        "TargetBreachedCount",
        F.when(F.col("IsTargetBreached"), 1).otherwise(0)
    )

    .withColumn(
        "WithinTargetCount",
        F.when(
            F.col("TargetStatus") == "Within Target", 1
        ).otherwise(0)
    )

    .withColumn(
        "TreatedWaitingDays",
        F.when(
            F.col("IsTreated"),
            F.col("WaitingDays")
        ).otherwise(0)
    )

    .withColumn(
        "OpenWaitingDays",
        F.when(
            F.col("IsWaiting"),
            F.col("WaitingDays")
        ).otherwise(0)
    )

    .withColumn(
        "OpenTargetBreachedCount",
        F.when(
            F.col("IsWaiting") &
            F.col("IsTargetBreached"), 1
        ).otherwise(0)
    )

    .withColumn(
        "TreatedTargetBreachedCount",
        F.when(
            F.col("IsTreated") &
            F.col("IsTargetBreached"), 1
        ).otherwise(0)
    )
)

display(df_fact_waiting_lists.limit(10))

print("WAITING LIST FACT TABLE: GENERATED")

# COMMAND ----------

# MAGIC %md
# MAGIC Validate fact grain and business rules

# COMMAND ----------

waiting_metrics = validate_gold_key(
    df_fact_waiting_lists,
    "ReferralKey"
)

assert (
    waiting_metrics["TotalRecords"]
    == expected_waiting_count
)

invalid_waiting_records = (

    df_fact_waiting_lists.filter(

        F.col("WaitingDays").isNull() |

        (F.col("WaitingDays") < 0) |

        F.col("ReferralDate").isNull() |

        F.col("ReferralStatus").isNull() |

        ~F.col("ReferralStatus").isin(
            "Waiting", "Treated", "Cancelled"
        ) |

        ~F.col("TargetWaitingDays").eqNullSafe(
            TARGET_WAITING_DAYS
        ) |

        ~(
            F.col("WaitingCount") +
            F.col("TreatedCount") +
            F.col("CancelledCount")
        ).eqNullSafe(1) |

        ~(
            F.col("TargetBreachedCount") +
            F.col("WithinTargetCount")
        ).eqNullSafe(F.col("TargetEligibleCount")) |

        (
            F.col("IsWaiting") &

            (
                F.col("TreatmentDate").isNotNull() |
                F.col("ClosureDate").isNotNull()
            )
        ) |

        (
            F.col("IsTreated") &

            (
                F.col("TreatmentDate").isNull() |
                F.col("ClosureDate").isNull() |
                ~F.col("TreatmentDate").eqNullSafe(
                    F.col("ClosureDate")
                )
            )
        ) |

        (
            F.col("IsCancelled") &

            (
                F.col("TreatmentDate").isNotNull() |
                F.col("ClosureDate").isNull() |
                F.col("IsTargetBreached").isNotNull()
            )
        ) |

        (
            ~F.col("IsCancelled") &

            ~F.col("IsTargetBreached").eqNullSafe(
                F.col("WaitingDays") >
                F.col("TargetWaitingDays")
            )
        )

    ).count()
)

assert invalid_waiting_records == 0

print("WAITING LIST FACT GRAIN: PASSED")

print("REFERRAL LIFECYCLE VALIDATION: PASSED")

print("WAITING TARGET VALIDATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Validate dimension relationships

# COMMAND ----------

WAITING_RELATIONSHIPS = [

    ("PatientKey", "dim_patient", "PatientKey", False),

    ("HospitalKey", "dim_hospital", "HospitalKey", False),

    ("ReferralDateKey", "dim_date", "DateKey", False),

    ("TreatmentDateKey", "dim_date", "DateKey", True),

    ("ClosureDateKey", "dim_date", "DateKey", True)
]

relationship_results = []

for fact_key, dimension_name, dimension_key, nullable in WAITING_RELATIONSHIPS:

    df_dimension = read_gold(dimension_name)

    df_fact_check = df_fact_waiting_lists

    if nullable:

        df_fact_check = df_fact_check.filter(
            F.col(fact_key).isNotNull()
        )

    orphan_count = (

        df_fact_check.alias("f")

        .join(

            df_dimension.alias("d"),

            F.col(f"f.{fact_key}") ==
            F.col(f"d.{dimension_key}"),

            "left_anti"

        ).count()
    )

    relationship_results.append((

        fact_key,

        dimension_name,

        orphan_count,

        "PASSED" if orphan_count == 0 else "FAILED"
    ))

df_waiting_relationships = spark.createDataFrame(

    relationship_results,

    [
        "FactKey",
        "DimensionTable",
        "OrphanRecords",
        "ValidationStatus"
    ]
)

display(df_waiting_relationships)

assert (
    df_waiting_relationships
    .filter(F.col("ValidationStatus") != "PASSED")
    .count() == 0
)

print("WAITING LIST REFERENTIAL INTEGRITY: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Persist Gold Waiting List fact table

# COMMAND ----------

write_gold_table(
    df_fact_waiting_lists,
    "fact_waiting_lists"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Validate persistence and reconcile measures

# COMMAND ----------

df_fact_waiting_readback = read_gold("fact_waiting_lists")

assert (
    df_fact_waiting_readback.count()
    == expected_waiting_count
)

validate_gold_key(
    df_fact_waiting_readback,
    "ReferralKey"
)

silver_metrics = df_waiting_silver.agg(

    F.count("*").alias("TotalReferrals"),

    F.sum("WaitingDays").alias("TotalWaitingDays"),

    F.sum(
        F.col("IsWaiting").cast("int")
    ).alias("Waiting"),

    F.sum(
        F.col("IsTreated").cast("int")
    ).alias("Treated"),

    F.sum(
        F.col("IsCancelled").cast("int")
    ).alias("Cancelled"),

    F.sum(
        F.when(F.col("IsTargetBreached"), 1).otherwise(0)
    ).alias("TargetBreached")

).first()

gold_metrics = df_fact_waiting_readback.agg(

    F.sum("ReferralCount").alias("TotalReferrals"),

    F.sum("WaitingDays").alias("TotalWaitingDays"),

    F.sum("WaitingCount").alias("Waiting"),

    F.sum("TreatedCount").alias("Treated"),

    F.sum("CancelledCount").alias("Cancelled"),

    F.sum("TargetBreachedCount").alias("TargetBreached")

).first()

assert silver_metrics.asDict() == gold_metrics.asDict()

assert not any(

    column_name in df_fact_waiting_readback.columns

    for column_name in [
        "ReferralID",
        "PatientID",
        "HospitalID"
    ]
)

print("WAITING LIST MEASURE RECONCILIATION: PASSED")

print("WAITING LIST DATA MINIMISATION: PASSED")

print("WAITING LIST FACT PERSISTENCE: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Generate waiting-list business KPIs

# COMMAND ----------

df_waiting_kpis = (

    df_fact_waiting_readback.agg(

        F.sum("ReferralCount").alias("TotalReferrals"),

        F.sum("WaitingCount").alias("OpenReferrals"),

        F.sum("TreatedCount").alias("TreatedReferrals"),

        F.sum("CancelledCount").alias("CancelledReferrals"),

        F.sum("UrgentReferralCount").alias("UrgentReferrals"),

        F.sum("TargetEligibleCount").alias("EligibleReferrals"),

        F.sum("TargetBreachedCount").alias("TargetBreaches"),

        F.sum("WithinTargetCount").alias("WithinTarget"),

        F.sum("OpenTargetBreachedCount").alias(
            "OpenTargetBreaches"
        ),

        F.sum("TreatedTargetBreachedCount").alias(
            "TreatedTargetBreaches"
        ),

        F.sum("TreatedWaitingDays").alias(
            "TotalTreatedWaitingDays"
        ),

        F.sum("OpenWaitingDays").alias(
            "TotalOpenWaitingDays"
        )
    )

    .withColumn(
        "TreatmentRatePct",

        F.round(
            F.try_divide(
                F.col("TreatedReferrals"),
                F.col("TotalReferrals")
            ) * 100, 2
        )
    )

    .withColumn(
        "TargetComplianceRatePct",

        F.round(
            F.try_divide(
                F.col("WithinTarget"),
                F.col("EligibleReferrals")
            ) * 100, 2
        )
    )

    .withColumn(
        "OpenTargetBreachRatePct",

        F.round(
            F.try_divide(
                F.col("OpenTargetBreaches"),
                F.col("OpenReferrals")
            ) * 100, 2
        )
    )

    .withColumn(
        "AverageTreatedWaitingDays",

        F.round(
            F.try_divide(
                F.col("TotalTreatedWaitingDays"),
                F.col("TreatedReferrals")
            ), 2
        )
    )

    .withColumn(
        "AverageOpenWaitingDays",

        F.round(
            F.try_divide(
                F.col("TotalOpenWaitingDays"),
                F.col("OpenReferrals")
            ), 2
        )
    )
)

display(df_waiting_kpis)

print("=" * 50)

print(f"Waiting list fact records: {expected_waiting_count:,}")

print("GOLD WAITING LIST FACT: COMPLETED")