# Databricks notebook source
# MAGIC %md
# MAGIC Load Configuration

# COMMAND ----------

# MAGIC %run ./00_Gold_Configuration

# COMMAND ----------

# MAGIC %md
# MAGIC Read Silver admissions

# COMMAND ----------

df_admissions_silver = read_silver("admissions")

expected_admission_count = EXPECTED_GOLD_COUNTS["admissions"]

actual_admission_count = df_admissions_silver.count()

assert actual_admission_count == expected_admission_count

print(f"Expected admissions: {expected_admission_count:,}")

print(f"Actual admissions: {actual_admission_count:,}")

print("ADMISSION SOURCE VALIDATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Build Admission fact table

# COMMAND ----------

df_fact_admissions = (

    df_admissions_silver.select(

        "AdmissionKey",
        "PatientKey",
        "HospitalKey",
        "PractitionerKey",
        "AdmissionDate",
        "DischargeDate",
        "AdmissionType",
        "Specialty",
        "DiagnosisCategory",
        "WardType",
        "AdmissionStatus",
        "DischargeOutcome",
        "LengthOfStayDays",
        "LengthOfStayCategory",
        "IsEmergency",
        "IsElective",
        "IsDischarged",
        "IsCurrentlyAdmitted",
        "IsExtendedStay"
    )

    .withColumn(
        "AdmissionDateKey",
        generate_date_key("AdmissionDate")
    )

    .withColumn(
        "DischargeDateKey",
        generate_date_key("DischargeDate")
    )

    .withColumn(
        "AdmissionCount",
        F.lit(1)
    )

    .withColumn(
        "EmergencyAdmissionCount",
        F.col("IsEmergency").cast("int")
    )

    .withColumn(
        "ElectiveAdmissionCount",
        F.col("IsElective").cast("int")
    )

    .withColumn(
        "DischargedCount",
        F.col("IsDischarged").cast("int")
    )

    .withColumn(
        "CurrentlyAdmittedCount",
        F.col("IsCurrentlyAdmitted").cast("int")
    )

    .withColumn(
        "ExtendedStayCount",
        F.col("IsExtendedStay").cast("int")
    )

    .withColumn(
        "CompletedStayDays",
        F.when(
            F.col("IsDischarged"),
            F.col("LengthOfStayDays")
        ).otherwise(0)
    )

    .withColumn(
        "CurrentStayDays",
        F.when(
            F.col("IsCurrentlyAdmitted"),
            F.col("LengthOfStayDays")
        ).otherwise(0)
    )

    .withColumn(
        "DeceasedCount",
        F.when(
            F.col("IsDischarged") &
            (F.col("DischargeOutcome") == "Deceased"),
            1
        ).otherwise(0)
    )
)

display(df_fact_admissions.limit(10))

print("ADMISSION FACT TABLE: GENERATED")

# COMMAND ----------

# MAGIC %md
# MAGIC Validate fact grain and business rules

# COMMAND ----------

admission_metrics = validate_gold_key(
    df_fact_admissions,
    "AdmissionKey"
)

assert (
    admission_metrics["TotalRecords"]
    == expected_admission_count
)

invalid_admissions = (

    df_fact_admissions.filter(

        F.col("LengthOfStayDays").isNull() |

        (F.col("LengthOfStayDays") < 0) |

        F.col("AdmissionDate").isNull() |

        F.col("AdmissionStatus").isNull() |

        ~F.col("AdmissionStatus").isin(
            "Admitted", "Discharged"
        ) |

        F.col("AdmissionType").isNull() |

        ~F.col("AdmissionType").isin(
            "Emergency", "Elective"
        ) |

        ~(
            F.col("EmergencyAdmissionCount") +
            F.col("ElectiveAdmissionCount")
        ).eqNullSafe(1) |

        ~(
            F.col("DischargedCount") +
            F.col("CurrentlyAdmittedCount")
        ).eqNullSafe(1) |

        (
            F.col("IsDischarged") &
            F.col("DischargeDate").isNull()
        ) |

        (
            F.col("IsCurrentlyAdmitted") &
            F.col("DischargeDate").isNotNull()
        ) |

        (
            F.col("DischargeDate") <
            F.col("AdmissionDate")
        ) |

        ~(
            F.col("CompletedStayDays") +
            F.col("CurrentStayDays")
        ).eqNullSafe(F.col("LengthOfStayDays"))

    ).count()
)

assert invalid_admissions == 0

print("ADMISSION FACT GRAIN: PASSED")

print("ADMISSION BUSINESS RULES: PASSED")

print("LENGTH OF STAY VALIDATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Validate dimension relationships

# COMMAND ----------

ADMISSION_RELATIONSHIPS = [

    ("PatientKey", "dim_patient", "PatientKey", False),

    ("HospitalKey", "dim_hospital", "HospitalKey", False),

    ("PractitionerKey", "dim_practitioner", "PractitionerKey", False),

    ("AdmissionDateKey", "dim_date", "DateKey", False),

    ("DischargeDateKey", "dim_date", "DateKey", True)
]

relationship_results = []

for fact_key, dimension_name, dimension_key, nullable in ADMISSION_RELATIONSHIPS:

    df_dimension = read_gold(dimension_name)

    df_fact_check = df_fact_admissions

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

df_admission_relationships = spark.createDataFrame(

    relationship_results,

    [
        "FactKey",
        "DimensionTable",
        "OrphanRecords",
        "ValidationStatus"
    ]
)

display(df_admission_relationships)

assert (
    df_admission_relationships
    .filter(F.col("ValidationStatus") != "PASSED")
    .count() == 0
)

print("ADMISSION REFERENTIAL INTEGRITY: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Persist Gold Admission fact table

# COMMAND ----------

write_gold_table(
    df_fact_admissions,
    "fact_admissions"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Validate persistence and reconcile measures

# COMMAND ----------

df_fact_admissions_readback = read_gold("fact_admissions")

assert (
    df_fact_admissions_readback.count()
    == expected_admission_count
)

validate_gold_key(
    df_fact_admissions_readback,
    "AdmissionKey"
)

silver_metrics = df_admissions_silver.agg(

    F.count("*").alias("TotalAdmissions"),

    F.sum("LengthOfStayDays").alias("TotalStayDays"),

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
    ).alias("ExtendedStays")

).first()

gold_metrics = df_fact_admissions_readback.agg(

    F.sum("AdmissionCount").alias("TotalAdmissions"),

    F.sum("LengthOfStayDays").alias("TotalStayDays"),

    F.sum("EmergencyAdmissionCount").alias("EmergencyAdmissions"),

    F.sum("ElectiveAdmissionCount").alias("ElectiveAdmissions"),

    F.sum("DischargedCount").alias("DischargedAdmissions"),

    F.sum("CurrentlyAdmittedCount").alias("CurrentAdmissions"),

    F.sum("ExtendedStayCount").alias("ExtendedStays")

).first()

assert silver_metrics.asDict() == gold_metrics.asDict()

assert not any(

    column_name in df_fact_admissions_readback.columns

    for column_name in [

        "AdmissionID",
        "PatientID",
        "HospitalID",
        "PractitionerID"
    ]
)

print("ADMISSION MEASURE RECONCILIATION: PASSED")

print("ADMISSION DATA MINIMISATION: PASSED")

print("ADMISSION FACT PERSISTENCE: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Generate admission business KPIs

# COMMAND ----------

df_admission_kpis = (

    df_fact_admissions_readback.agg(

        F.sum("AdmissionCount").alias("TotalAdmissions"),

        F.sum("EmergencyAdmissionCount").alias(
            "EmergencyAdmissions"
        ),

        F.sum("ElectiveAdmissionCount").alias(
            "ElectiveAdmissions"
        ),

        F.sum("DischargedCount").alias(
            "DischargedAdmissions"
        ),

        F.sum("CurrentlyAdmittedCount").alias(
            "CurrentAdmissions"
        ),

        F.sum("ExtendedStayCount").alias(
            "ExtendedStays"
        ),

        F.sum("CompletedStayDays").alias(
            "TotalCompletedStayDays"
        ),

        F.sum("CurrentStayDays").alias(
            "TotalCurrentStayDays"
        ),

        F.sum("DeceasedCount").alias(
            "DeceasedOutcomes"
        )
    )

    .withColumn(
        "EmergencyAdmissionRatePct",

        F.round(
            F.try_divide(
                F.col("EmergencyAdmissions"),
                F.col("TotalAdmissions")
            ) * 100, 2
        )
    )

    .withColumn(
        "DischargeRatePct",

        F.round(
            F.try_divide(
                F.col("DischargedAdmissions"),
                F.col("TotalAdmissions")
            ) * 100, 2
        )
    )

    .withColumn(
        "AverageCompletedStayDays",

        F.round(
            F.try_divide(
                F.col("TotalCompletedStayDays"),
                F.col("DischargedAdmissions")
            ), 2
        )
    )

    .withColumn(
        "AverageCurrentStayDays",

        F.round(
            F.try_divide(
                F.col("TotalCurrentStayDays"),
                F.col("CurrentAdmissions")
            ), 2
        )
    )

    .withColumn(
        "ExtendedStayRatePct",

        F.round(
            F.try_divide(
                F.col("ExtendedStays"),
                F.col("TotalAdmissions")
            ) * 100, 2
        )
    )
)

display(df_admission_kpis)

print("=" * 50)

print(f"Admission fact records: {expected_admission_count:,}")

print("GOLD ADMISSION FACT: COMPLETED")

# COMMAND ----------

# MAGIC %md
# MAGIC