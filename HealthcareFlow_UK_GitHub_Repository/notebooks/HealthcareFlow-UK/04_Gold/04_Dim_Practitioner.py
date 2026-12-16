# Databricks notebook source
# MAGIC %md
# MAGIC Load Configuration

# COMMAND ----------

# MAGIC %run ./00_Gold_Configuration

# COMMAND ----------

# MAGIC %md
# MAGIC Read Silver practitioners

# COMMAND ----------

df_practitioners_silver = read_silver("practitioners")

expected_practitioner_count = EXPECTED_GOLD_COUNTS["practitioners"]

actual_practitioner_count = df_practitioners_silver.count()

assert actual_practitioner_count == expected_practitioner_count

print(f"Expected practitioners: {expected_practitioner_count}")
print(f"Actual practitioners: {actual_practitioner_count}")

print("PRACTITIONER SOURCE VALIDATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Build Practitioner dimension

# COMMAND ----------

df_dim_practitioner = (

    df_practitioners_silver.select(

        "PractitionerKey",
        "ProfessionalRole",
        "Specialty",
        "EmploymentType",
        "HireDate",
        "YearsOfExperience",
        "ExperienceCategory",
        "YearsOfService",
        "PractitionerStatus",
        "IsActive"
    )

    .withColumn(
        "HireYear",
        F.year("HireDate")
    )

    .withColumn(
        "ExperienceCategorySort",

        F.when(F.col("ExperienceCategory") == "Early Career", 1)
        .when(F.col("ExperienceCategory") == "Experienced", 2)
        .when(F.col("ExperienceCategory") == "Senior", 3)
        .when(F.col("ExperienceCategory") == "Highly Experienced", 4)
        .otherwise(99)
    )

    .withColumn(
        "IsMedicalPractitioner",
        F.col("ProfessionalRole").isin(
            "Doctor", "Consultant"
        )
    )
)

display(df_dim_practitioner.limit(10))

print("PRACTITIONER DIMENSION: GENERATED")

# COMMAND ----------

# MAGIC %md
# MAGIC Validate Practitioner dimension

# COMMAND ----------

practitioner_metrics = validate_gold_key(
    df_dim_practitioner,
    "PractitionerKey"
)

assert (
    practitioner_metrics["TotalRecords"]
    == expected_practitioner_count
)

invalid_practitioners = (

    df_dim_practitioner.filter(

        F.col("ProfessionalRole").isNull() |

        ~F.col("ProfessionalRole").isin(
            "Consultant",
            "Doctor",
            "Nurse",
            "Physiotherapist",
            "Radiographer",
            "Pharmacist"
        ) |

        F.col("Specialty").isNull() |

        F.col("YearsOfExperience").isNull() |

        ~F.col("YearsOfExperience").between(0, 60) |

        F.col("YearsOfService").isNull() |

        (F.col("YearsOfService") < 0) |

        (F.col("ExperienceCategorySort") == 99) |

        F.col("PractitionerStatus").isNull() |

        ~F.col("PractitionerStatus").isin(
            "Active", "Inactive"
        )
    ).count()
)

assert invalid_practitioners == 0

print("PRACTITIONER KEY INTEGRITY: PASSED")

print("PRACTITIONER ATTRIBUTE VALIDATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Validate data minimisation

# COMMAND ----------

EXCLUDED_PRACTITIONER_COLUMNS = [

    "PractitionerID",
    "FirstName",
    "LastName",
    "HospitalID"
]

assert not any(
    column_name in df_dim_practitioner.columns
    for column_name in EXCLUDED_PRACTITIONER_COLUMNS
)

print("PRACTITIONER DATA MINIMISATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Persist Gold Practitioner dimension

# COMMAND ----------

write_gold_table(
    df_dim_practitioner,
    "dim_practitioner"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Verify persistence and generate workforce metrics

# COMMAND ----------

df_dim_practitioner_readback = read_gold("dim_practitioner")

assert (
    df_dim_practitioner_readback.count()
    == expected_practitioner_count
)

validate_gold_key(
    df_dim_practitioner_readback,
    "PractitionerKey"
)

display(
    df_dim_practitioner_readback.agg(

        F.count("*").alias("TotalPractitioners"),

        F.sum(
            F.col("IsActive").cast("int")
        ).alias("ActivePractitioners"),

        F.sum(
            (~F.col("IsActive")).cast("int")
        ).alias("InactivePractitioners"),

        F.round(
            F.avg("YearsOfExperience"), 2
        ).alias("AverageExperienceYears"),

        F.round(
            F.avg("YearsOfService"), 2
        ).alias("AverageServiceYears"),

        F.sum(
            F.col("IsMedicalPractitioner").cast("int")
        ).alias("DoctorsAndConsultants")
    )
)

display(
    df_dim_practitioner_readback
    .groupBy("ProfessionalRole")
    .count()
    .orderBy(F.desc("count"))
)

display(
    df_dim_practitioner_readback
    .groupBy("ExperienceCategory", "ExperienceCategorySort")
    .count()
    .orderBy("ExperienceCategorySort")
)

print("=" * 50)

print(f"Practitioner dimension records: {expected_practitioner_count}")

print("PRACTITIONER DIMENSION PERSISTENCE: PASSED")

print("GOLD PRACTITIONER DIMENSION: COMPLETED")

# COMMAND ----------

# MAGIC %md
# MAGIC