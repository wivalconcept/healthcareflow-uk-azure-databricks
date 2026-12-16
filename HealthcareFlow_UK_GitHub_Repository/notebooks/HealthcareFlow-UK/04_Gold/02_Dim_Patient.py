# Databricks notebook source
# MAGIC %md
# MAGIC Load Gold configuration

# COMMAND ----------

# MAGIC %run ./00_Gold_Configuration

# COMMAND ----------

# MAGIC %md
# MAGIC Read Siver Patients

# COMMAND ----------

df_patients_silver = read_silver("patients")

expected_patient_count = EXPECTED_GOLD_COUNTS["patients"]

actual_patient_count = df_patients_silver.count()

assert actual_patient_count == expected_patient_count

print(f"Expected patients: {expected_patient_count:,}")
print(f"Actual patients: {actual_patient_count:,}")

print("PATIENT SOURCE VALIDATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Build patient Dimension

# COMMAND ----------

df_dim_patient = (

    df_patients_silver.select(

        "PatientKey",
        "Gender",
        "Age",
        "AgeGroup",
        "City",
        "Region",
        "PatientStatus",
        "RegistrationDate",
        "DataQualityFlag"
    )

    .withColumn(
        "RegistrationYear",
        F.year("RegistrationDate")
    )

    .withColumn(
        "IsActive",
        F.col("PatientStatus") == "Active"
    )

    .withColumn(
        "AgeGroupSort",

        F.when(F.col("AgeGroup") == "0-17", 1)
        .when(F.col("AgeGroup") == "18-34", 2)
        .when(F.col("AgeGroup") == "35-49", 3)
        .when(F.col("AgeGroup") == "50-64", 4)
        .when(F.col("AgeGroup") == "65-79", 5)
        .when(F.col("AgeGroup") == "80+", 6)
        .otherwise(99)
    )
)

display(df_dim_patient.limit(10))

print("PATIENT DIMENSION: GENERATED")

# COMMAND ----------

# MAGIC %md
# MAGIC Validate data minimisation

# COMMAND ----------

EXCLUDED_PATIENT_COLUMNS = [

    "PatientID",
    "FirstName",
    "LastName",
    "DateOfBirth",
    "Postcode",
    "BloodGroup"
]

unexpected_columns = [

    column_name

    for column_name in EXCLUDED_PATIENT_COLUMNS

    if column_name in df_dim_patient.columns
]

assert len(unexpected_columns) == 0

print("PATIENT DATA MINIMISATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Validate Patient dimension quality

# COMMAND ----------

patient_metrics = validate_gold_key(
    df_dim_patient,
    "PatientKey"
)

assert (
    patient_metrics["TotalRecords"]
    == expected_patient_count
)

invalid_patients = (

    df_dim_patient.filter(

        F.col("Age").isNull() |

        ~F.col("Age").between(0, 120) |

        F.col("Gender").isNull() |

        ~F.col("Gender").isin(
            "Male", "Female", "Unknown"
        ) |

        (F.col("AgeGroupSort") == 99) |

        F.col("PatientStatus").isNull() |

        ~F.col("PatientStatus").isin(
            "Active", "Inactive"
        )
    ).count()
)

assert invalid_patients == 0

print("PATIENT KEY INTEGRITY: PASSED")
print("PATIENT ATTRIBUTE VALIDATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Persist Gold Patient dimension

# COMMAND ----------

write_gold_table(
    df_dim_patient,
    "dim_patient"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Verify persistence and generate patient metrics

# COMMAND ----------

df_dim_patient_readback = read_gold("dim_patient")

assert (
    df_dim_patient_readback.count()
    == expected_patient_count
)

validate_gold_key(
    df_dim_patient_readback,
    "PatientKey"
)

display(
    df_dim_patient_readback.agg(

        F.count("*").alias("TotalPatients"),

        F.sum(
            F.col("IsActive").cast("int")
        ).alias("ActivePatients"),

        F.sum(
            (~F.col("IsActive")).cast("int")
        ).alias("InactivePatients"),

        F.round(
            F.avg("Age"), 2
        ).alias("AverageAge")
    )
)

display(
    df_dim_patient_readback
    .groupBy("AgeGroup", "AgeGroupSort")
    .count()
    .orderBy("AgeGroupSort")
)

display(
    df_dim_patient_readback
    .groupBy("Region")
    .count()
    .orderBy(F.desc("count"))
)

print("=" * 50)

print(f"Patient dimension records: {expected_patient_count:,}")

print("PATIENT DIMENSION PERSISTENCE: PASSED")

print("GOLD PATIENT DIMENSION: COMPLETED")