# Databricks notebook source
# MAGIC %md
# MAGIC Load Gold configuration

# COMMAND ----------

# MAGIC %run ./00_Gold_Configuration

# COMMAND ----------

# MAGIC %md
# MAGIC Read Silver Hospitals

# COMMAND ----------

df_hospitals_silver = read_silver("hospitals")

expected_hospital_count = EXPECTED_GOLD_COUNTS["hospitals"]

actual_hospital_count = df_hospitals_silver.count()

assert actual_hospital_count == expected_hospital_count

print(f"Expected hospitals: {expected_hospital_count}")
print(f"Actual hospitals: {actual_hospital_count}")

print("HOSPITAL SOURCE VALIDATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Build Hospital, Dimensions

# COMMAND ----------

df_dim_hospital = (

    df_hospitals_silver.select(

        "HospitalKey",
        "HospitalName",
        "HospitalType",
        "City",
        "Region",
        "Country",
        "BedCapacity",
        "CapacityCategory",
        "EmergencyDepartment",
        "EmergencyService",
        "OpeningDate",
        "YearsOperational",
        "HospitalStatus"
    )

    .withColumn(
        "OpeningYear",
        F.year("OpeningDate")
    )

    .withColumn(
        "IsOperational",
        F.col("HospitalStatus") == "Operational"
    )

    .withColumn(
        "CapacityCategorySort",

        F.when(F.col("CapacityCategory") == "Small", 1)
        .when(F.col("CapacityCategory") == "Medium", 2)
        .when(F.col("CapacityCategory") == "Large", 3)
        .when(F.col("CapacityCategory") == "Very Large", 4)
        .otherwise(99)
    )
)

display(df_dim_hospital)

print("HOSPITAL DIMENSION: GENERATED")

# COMMAND ----------

# MAGIC %md
# MAGIC Validate Hospital Dimensions

# COMMAND ----------

hospital_metrics = validate_gold_key(
    df_dim_hospital,
    "HospitalKey"
)

assert (
    hospital_metrics["TotalRecords"]
    == expected_hospital_count
)

invalid_hospitals = (

    df_dim_hospital.filter(

        F.col("HospitalName").isNull() |

        F.col("BedCapacity").isNull() |

        (F.col("BedCapacity") <= 0) |

        (F.col("CapacityCategorySort") == 99) |

        F.col("Country").isNull() |

        ~F.col("Country").isin(
            "England",
            "Scotland",
            "Wales",
            "Northern Ireland"
        ) |

        F.col("EmergencyDepartment").isNull() |

        F.col("YearsOperational").isNull() |

        (F.col("YearsOperational") < 0)
    ).count()
)

assert invalid_hospitals == 0

print("HOSPITAL KEY INTEGRITY: PASSED")

print("HOSPITAL ATTRIBUTE VALIDATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Persist Gold Hospital Dimensions

# COMMAND ----------

write_gold_table(
    df_dim_hospital,
    "dim_hospital"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Verify persistence

# COMMAND ----------

df_dim_hospital_readback = read_gold("dim_hospital")

assert (
    df_dim_hospital_readback.count()
    == expected_hospital_count
)

validate_gold_key(
    df_dim_hospital_readback,
    "HospitalKey"
)

assert "HospitalID" not in df_dim_hospital_readback.columns

silver_bed_capacity = (
    df_hospitals_silver
    .agg(F.sum("BedCapacity"))
    .first()[0]
)

gold_bed_capacity = (
    df_dim_hospital_readback
    .agg(F.sum("BedCapacity"))
    .first()[0]
)

assert silver_bed_capacity == gold_bed_capacity

print("HOSPITAL CAPACITY RECONCILIATION: PASSED")

print("HOSPITAL DIMENSION PERSISTENCE: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Generate hospital analytical metrics

# COMMAND ----------

display(
    df_dim_hospital_readback.agg(

        F.count("*").alias("TotalHospitals"),

        F.sum("BedCapacity").alias("TotalBedCapacity"),

        F.round(
            F.avg("BedCapacity"), 2
        ).alias("AverageBedCapacity"),

        F.sum(
            F.col("EmergencyDepartment").cast("int")
        ).alias("HospitalsWithEmergencyDepartments"),

        F.sum(
            F.col("IsOperational").cast("int")
        ).alias("OperationalHospitals")
    )
)

display(
    df_dim_hospital_readback
    .groupBy("Country")
    .agg(

        F.count("*").alias("TotalHospitals"),

        F.sum("BedCapacity").alias("TotalBeds"),

        F.sum(
            F.col("EmergencyDepartment").cast("int")
        ).alias("EmergencyDepartments")
    )
    .orderBy(F.desc("TotalBeds"))
)

display(
    df_dim_hospital_readback
    .groupBy("CapacityCategory", "CapacityCategorySort")
    .agg(

        F.count("*").alias("TotalHospitals"),

        F.sum("BedCapacity").alias("TotalBeds")
    )
    .orderBy("CapacityCategorySort")
)

print("=" * 50)

print(f"Hospital dimension records: {expected_hospital_count}")

print(f"Total bed capacity: {gold_bed_capacity:,}")

print("GOLD HOSPITAL DIMENSION: COMPLETED")