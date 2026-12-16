# Databricks notebook source
# MAGIC %md
# MAGIC Load incremental configuration

# COMMAND ----------

# MAGIC %run ./00_Incremental_Configuration

# COMMAND ----------

# MAGIC %md
# MAGIC Load existing admission records

# COMMAND ----------

dataset_name = "admissions"

admission_config = INCREMENTAL_CONFIG[dataset_name]

primary_key = admission_config["primary_key"]

new_count = admission_config["new_records"]

update_count = admission_config["updated_records"]

expected_count = admission_config["incremental_records"]

df_admissions_bronze = spark.table(
    admission_config["bronze_table"]
)

df_admissions_silver = spark.table(
    admission_config["silver_table"]
)

admission_source_columns = [
    c for c in df_admissions_bronze.columns
    if not c.startswith("_")
]

admission_source_schema = (
    df_admissions_bronze
    .select(*admission_source_columns)
    .schema
)

df_existing_admissions = (
    df_admissions_bronze
    .select(*admission_source_columns)
    .dropDuplicates([primary_key])
)

assert (
    df_existing_admissions.count()
    == DATASETS[dataset_name]["records"]
)

print(f"Planned new admissions: {new_count}")
print(f"Planned admission updates: {update_count}")
print(f"Expected incremental records: {expected_count}")

print("ADMISSION SOURCE CONFIGURATION: READY")

# COMMAND ----------

# MAGIC %md
# MAGIC Dynamically determine the next admission ID

# COMMAND ----------

max_admission_id = (
    df_existing_admissions

    .select(
        F.regexp_extract(
            F.col(primary_key),
            r"(\d+)$",
            1
        ).cast("long").alias("NumericID")
    )

    .agg(F.max("NumericID"))

    .first()[0]
)

assert max_admission_id is not None

batch_update_timestamp = F.to_timestamp(
    F.concat(
        F.lit(REFERENCE_DATE.isoformat()),
        F.lit(" 23:59:59")
    )
)

print(f"Maximum existing ID: {max_admission_id}")
print(f"Next available ID: {max_admission_id + 1}")

# COMMAND ----------

# MAGIC %md
# MAGIC Generate new admissions

# COMMAND ----------

df_admission_templates = (
    df_existing_admissions

    .join(
        df_admissions_silver.select(primary_key),
        primary_key,
        "inner"
    )

    .filter(
        F.col("AdmissionType").isin(
            "Emergency", "Elective"
        )
    )

    .orderBy(primary_key)

    .limit(new_count)
)

admission_window = Window.orderBy(primary_key)

df_new_admissions = (
    df_admission_templates

    .withColumn(
        "_sequence",
        F.row_number().over(admission_window)
    )

    .withColumn(
        primary_key,
        F.concat(
            F.lit("ADM"),
            F.lpad(
                (
                    F.col("_sequence") + max_admission_id
                ).cast("string"),
                8,
                "0"
            )
        )
    )

    .withColumn(
        "LastUpdated",
        batch_update_timestamp
    )

    .drop("_sequence")

    .select(*admission_source_columns)
)

assert df_new_admissions.count() == new_count

display(df_new_admissions.limit(5))

print(f"{new_count} NEW ADMISSIONS: GENERATED")

# COMMAND ----------

# MAGIC %md
# MAGIC Generate existing admission updates

# COMMAND ----------

df_admission_update_candidates = (
    df_existing_admissions

    .join(
        df_admissions_silver.select(primary_key),
        primary_key,
        "inner"
    )

    .filter(
        (F.col("AdmissionStatus") == "Admitted") &

        F.col("DischargeDate").isNull() &

        (F.col("LastUpdated") < batch_update_timestamp)
    )

    .orderBy(primary_key)

    .limit(update_count)
)

assert df_admission_update_candidates.count() == update_count, (
    "Insufficient eligible admissions for the planned updates"
)

df_updated_admissions = (
    df_admission_update_candidates

    .withColumn(
        "AdmissionStatus",
        F.lit("Discharged")
    )

    .withColumn(
        "DischargeDate",
        F.lit(REFERENCE_DATE).cast("date")
    )

    .withColumn(
        "DischargeOutcome",
        F.lit("Improved")
    )

    .withColumn(
        "LengthOfStayDays",
        F.datediff(
            F.col("DischargeDate"),
            F.col("AdmissionDate")
        )
    )

    .withColumn(
        "LastUpdated",
        batch_update_timestamp
    )

    .select(*admission_source_columns)
)

assert df_updated_admissions.count() == update_count

display(df_updated_admissions.limit(5))

print(f"{update_count} ADMISSION UPDATES: GENERATED")

# COMMAND ----------

# MAGIC %md
# MAGIC Validate inserts and updates

# COMMAND ----------

existing_keys = df_existing_admissions.select(
    primary_key
)

new_key_conflicts = (
    df_new_admissions
    .join(existing_keys, primary_key, "inner")
    .count()
)

missing_update_keys = (
    df_updated_admissions
    .join(existing_keys, primary_key, "left_anti")
    .count()
)

assert new_key_conflicts == 0
assert missing_update_keys == 0

df_admission_update_comparison = (
    df_admission_update_candidates.alias("old")

    .join(
        df_updated_admissions.alias("new"),
        primary_key,
        "inner"
    )

    .select(
        primary_key,

        F.col("old.AdmissionStatus").alias("OldStatus"),

        F.col("new.AdmissionStatus").alias("NewStatus"),

        F.col("new.AdmissionDate").alias("AdmissionDate"),

        F.col("new.DischargeDate").alias("DischargeDate"),

        F.col("new.DischargeOutcome").alias("DischargeOutcome"),

        F.col("new.LengthOfStayDays").alias("LengthOfStayDays"),

        F.col("old.LastUpdated").alias("OldLastUpdated"),

        F.col("new.LastUpdated").alias("NewLastUpdated")
    )
)

assert (
    df_admission_update_comparison.count()
    == update_count
)

invalid_updates = (
    df_admission_update_comparison

    .filter(
        ~F.col("OldStatus").eqNullSafe("Admitted") |

        ~F.col("NewStatus").eqNullSafe("Discharged") |

        F.col("DischargeDate").isNull() |

        F.col("DischargeOutcome").isNull() |

        (F.col("DischargeDate") < F.col("AdmissionDate")) |

        (F.col("LengthOfStayDays") < 0) |

        (F.col("NewLastUpdated") <= F.col("OldLastUpdated"))
    )

    .count()
)

assert invalid_updates == 0

display(df_admission_update_comparison.limit(10))

print("NEW ADMISSION KEYS: PASSED")
print("EXISTING ADMISSION KEYS: PASSED")
print("DISCHARGE UPDATE VALIDATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Dynamic batch and referential integrity validation

# COMMAND ----------

df_incremental_admissions = (
    df_new_admissions
    .unionByName(df_updated_admissions)
)

metrics = df_incremental_admissions.agg(

    F.count("*").alias("TotalRecords"),

    F.countDistinct(primary_key).alias("UniqueKeys"),

    F.count(
        F.when(F.col(primary_key).isNull(), 1)
    ).alias("NullKeys")

).first()

assert metrics["TotalRecords"] == expected_count
assert metrics["UniqueKeys"] == expected_count
assert metrics["NullKeys"] == 0

assert (
    df_incremental_admissions.schema.simpleString()
    == admission_source_schema.simpleString()
), "Admission schema mismatch"


relationships = {
    "PatientID": "patients",
    "HospitalID": "hospitals",
    "PractitionerID": "practitioners"
}

for foreign_key, parent_dataset in relationships.items():

    df_parent = spark.table(
        INCREMENTAL_CONFIG[parent_dataset]["silver_table"]
    ).select(foreign_key)

    orphan_records = (
        df_incremental_admissions
        .join(df_parent, foreign_key, "left_anti")
        .count()
    )

    assert orphan_records == 0, (
        f"Invalid {foreign_key} references"
    )

    print(f"{foreign_key} validation: PASSED")


print(f"Expected records: {expected_count}")
print(f"Actual records: {metrics['TotalRecords']}")
print(f"Unique keys: {metrics['UniqueKeys']}")
print(f"Null keys: {metrics['NullKeys']}")

print("ADMISSION SCHEMA: PASSED")
print("INCREMENTAL ADMISSION BATCH: VALIDATED")

# COMMAND ----------

# MAGIC %md
# MAGIC Validate admission lifecycle rules

# COMMAND ----------

# MAGIC %md
# MAGIC Validate admission lifecycle rules

# COMMAND ----------

reference_date_column = F.lit(
    REFERENCE_DATE
).cast("date")

df_admission_lifecycle = (
    df_incremental_admissions

    .withColumn(
        "ExpectedLengthOfStay",

        F.when(
            F.col("AdmissionStatus") == "Discharged",
            F.datediff("DischargeDate", "AdmissionDate")
        )

        .when(
            F.col("AdmissionStatus") == "Admitted",
            F.datediff(
                reference_date_column,
                F.col("AdmissionDate")
            )
        )
    )
)

invalid_lifecycle_records = (
    df_admission_lifecycle

    .filter(

        F.col("AdmissionDate").isNull() |

        (F.col("AdmissionDate") > reference_date_column) |

        F.col("AdmissionStatus").isNull() |

        ~F.col("AdmissionStatus").isin(
            "Admitted", "Discharged"
        ) |

        F.col("LengthOfStayDays").isNull() |

        (F.col("LengthOfStayDays") < 0) |

        ~F.col("LengthOfStayDays").eqNullSafe(
            F.col("ExpectedLengthOfStay")
        ) |

        (
            (F.col("AdmissionStatus") == "Discharged") &

            (
                F.col("DischargeDate").isNull() |

                F.col("DischargeOutcome").isNull() |

                (F.col("DischargeDate") < F.col("AdmissionDate")) |

                (F.col("DischargeDate") > reference_date_column)
            )
        ) |

        (
            (F.col("AdmissionStatus") == "Admitted") &

            (
                F.col("DischargeDate").isNotNull() |

                F.col("DischargeOutcome").isNotNull()
            )
        )
    )

    .count()
)

assert invalid_lifecycle_records == 0

print(f"Invalid lifecycle records: {invalid_lifecycle_records}")

print("ADMISSION LIFECYCLE VALIDATION: PASSED")
print("LENGTH OF STAY VALIDATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Persist incremental Parquet file

# COMMAND ----------

admission_output_path = admission_config["upstream_path"]

admission_filename = f"{dataset_name}_{BATCH_ID}.parquet"

admission_final_path = (
    f"{admission_output_path}/{admission_filename}"
)

admission_temp_path = (
    f"{UPSTREAM_PATH}/_staging/{dataset_name}_{BATCH_ID}"
)

existing_files = [
    file.name
    for file in dbutils.fs.ls(admission_output_path)
]

assert admission_filename not in existing_files, (
    "Incremental admission file already exists"
)

(
    df_incremental_admissions

    .coalesce(1)

    .write

    .mode("errorifexists")

    .option("compression", "snappy")

    .parquet(admission_temp_path)
)

parquet_files = [
    file.path
    for file in dbutils.fs.ls(admission_temp_path)
    if file.name.startswith("part-")
    and file.name.endswith(".parquet")
]

assert len(parquet_files) == 1

assert dbutils.fs.mv(
    parquet_files[0],
    admission_final_path
)

dbutils.fs.rm(admission_temp_path, True)

display(dbutils.fs.ls(admission_output_path))

print("INCREMENTAL ADMISSION FILE: PERSISTED")

# COMMAND ----------

# MAGIC %md
# MAGIC Validate persisted admission records

# COMMAND ----------

df_incremental_admissions_readback = (
    spark.read
    .schema(admission_source_schema)
    .parquet(admission_final_path)
)

actual_count = df_incremental_admissions_readback.count()

assert actual_count == expected_count

missing_records = (
    df_incremental_admissions
    .exceptAll(df_incremental_admissions_readback)
    .count()
)

unexpected_records = (
    df_incremental_admissions_readback
    .exceptAll(df_incremental_admissions)
    .count()
)

assert missing_records == 0
assert unexpected_records == 0

print("=" * 60)
print("HEALTHCAREFLOW UK - INCREMENTAL ADMISSIONS")
print("=" * 60)

print(f"Batch ID: {BATCH_ID}")
print(f"New admissions: {new_count}")
print(f"Updated admissions: {update_count}")
print(f"Expected records: {expected_count}")
print(f"Persisted records: {actual_count}")
print(f"Missing records: {missing_records}")
print(f"Unexpected records: {unexpected_records}")

print("=" * 60)

print("INCREMENTAL ADMISSION STORAGE VALIDATION: PASSED")
print("INCREMENTAL ADMISSION GENERATION: COMPLETED")