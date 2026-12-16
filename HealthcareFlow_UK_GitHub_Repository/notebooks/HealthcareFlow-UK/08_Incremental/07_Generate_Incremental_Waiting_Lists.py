# Databricks notebook source
# MAGIC %md
# MAGIC Load incremental configuration

# COMMAND ----------

# MAGIC %run ./00_Incremental_Configuration

# COMMAND ----------

# MAGIC %md
# MAGIC Load existing referral records

# COMMAND ----------

dataset_name = "waiting_lists"

waiting_config = INCREMENTAL_CONFIG[dataset_name]

primary_key = waiting_config["primary_key"]

new_count = waiting_config["new_records"]

update_count = waiting_config["updated_records"]

expected_count = waiting_config["incremental_records"]

df_waiting_bronze = spark.table(
    waiting_config["bronze_table"]
)

df_waiting_silver = spark.table(
    waiting_config["silver_table"]
)

waiting_source_columns = [
    c for c in df_waiting_bronze.columns
    if not c.startswith("_")
]

waiting_source_schema = (
    df_waiting_bronze
    .select(*waiting_source_columns)
    .schema
)

df_existing_referrals = (
    df_waiting_bronze
    .select(*waiting_source_columns)
    .dropDuplicates([primary_key])
)

assert (
    df_existing_referrals.count()
    == DATASETS[dataset_name]["records"]
)

print(f"Planned new referrals: {new_count}")
print(f"Planned referral updates: {update_count}")
print(f"Expected incremental records: {expected_count}")

print("WAITING LIST SOURCE CONFIGURATION: READY")

# COMMAND ----------

# MAGIC %md
# MAGIC Dynamically determine the next referral ID

# COMMAND ----------

max_referral_id = (
    df_existing_referrals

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

assert max_referral_id is not None

reference_date_column = F.lit(
    REFERENCE_DATE
).cast("date")

batch_update_timestamp = F.to_timestamp(
    F.concat(
        F.lit(REFERENCE_DATE.isoformat()),
        F.lit(" 23:59:59")
    )
)

print(f"Maximum existing ID: {max_referral_id}")
print(f"Next available ID: {max_referral_id + 1}")

# COMMAND ----------

# MAGIC %md
# MAGIC Generate new referrals

# COMMAND ----------

df_referral_templates = (
    df_existing_referrals

    .join(
        df_waiting_silver.select(primary_key),
        primary_key,
        "inner"
    )

    .filter(
        F.col("ReferralStatus").isin(
            "Waiting", "Treated", "Cancelled"
        )
    )

    .orderBy(primary_key)

    .limit(new_count)
)

referral_window = Window.orderBy(primary_key)

df_new_referrals = (
    df_referral_templates

    .withColumn(
        "_sequence",
        F.row_number().over(referral_window)
    )

    .withColumn(
        primary_key,
        F.concat(
            F.lit("REF"),
            F.lpad(
                (
                    F.col("_sequence") + max_referral_id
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

    .select(*waiting_source_columns)
)

assert df_new_referrals.count() == new_count

display(df_new_referrals.limit(5))

print(f"{new_count} NEW REFERRALS: GENERATED")

# COMMAND ----------

# MAGIC %md
# MAGIC Generate existing referral updates

# COMMAND ----------

df_referral_update_candidates = (
    df_existing_referrals

    .join(
        df_waiting_silver.select(primary_key),
        primary_key,
        "inner"
    )

    .filter(
        (F.col("ReferralStatus") == "Waiting") &

        F.col("TreatmentDate").isNull() &

        F.col("ClosureDate").isNull() &

        (F.col("LastUpdated") < batch_update_timestamp)
    )

    .orderBy(primary_key)

    .limit(update_count)
)

assert df_referral_update_candidates.count() == update_count, (
    "Insufficient eligible waiting referrals"
)

df_updated_referrals = (
    df_referral_update_candidates

    .withColumn(
        "ReferralStatus",
        F.lit("Treated")
    )

    .withColumn(
        "TreatmentDate",
        reference_date_column
    )

    .withColumn(
        "ClosureDate",
        F.col("TreatmentDate")
    )

    .withColumn(
        "WaitingDays",
        F.datediff(
            F.col("TreatmentDate"),
            F.col("ReferralDate")
        )
    )

    .withColumn(
        "LastUpdated",
        batch_update_timestamp
    )

    .select(*waiting_source_columns)
)

assert df_updated_referrals.count() == update_count

display(df_updated_referrals.limit(5))

print(f"{update_count} REFERRAL UPDATES: GENERATED")

# COMMAND ----------

# MAGIC %md
# MAGIC Validate inserts and updates

# COMMAND ----------

existing_keys = df_existing_referrals.select(
    primary_key
)

new_key_conflicts = (
    df_new_referrals
    .join(existing_keys, primary_key, "inner")
    .count()
)

missing_update_keys = (
    df_updated_referrals
    .join(existing_keys, primary_key, "left_anti")
    .count()
)

assert new_key_conflicts == 0
assert missing_update_keys == 0

df_referral_update_comparison = (
    df_referral_update_candidates.alias("old")

    .join(
        df_updated_referrals.alias("new"),
        primary_key,
        "inner"
    )

    .select(
        primary_key,

        F.col("old.ReferralStatus").alias("OldStatus"),

        F.col("new.ReferralStatus").alias("NewStatus"),

        F.col("new.TreatmentDate").alias("TreatmentDate"),

        F.col("new.ClosureDate").alias("ClosureDate"),

        F.col("old.WaitingDays").alias("OldWaitingDays"),

        F.col("new.WaitingDays").alias("NewWaitingDays"),

        F.col("old.LastUpdated").alias("OldLastUpdated"),

        F.col("new.LastUpdated").alias("NewLastUpdated")
    )
)

assert (
    df_referral_update_comparison.count()
    == update_count
)

invalid_updates = (
    df_referral_update_comparison

    .filter(
        ~F.col("OldStatus").eqNullSafe("Waiting") |

        ~F.col("NewStatus").eqNullSafe("Treated") |

        F.col("TreatmentDate").isNull() |

        ~F.col("ClosureDate").eqNullSafe(
            F.col("TreatmentDate")
        ) |

        ~F.col("OldWaitingDays").eqNullSafe(
            F.col("NewWaitingDays")
        ) |

        (F.col("NewLastUpdated") <= F.col("OldLastUpdated"))
    )

    .count()
)

assert invalid_updates == 0

display(df_referral_update_comparison.limit(10))

print("NEW REFERRAL KEYS: PASSED")
print("EXISTING REFERRAL KEYS: PASSED")
print("REFERRAL STATUS UPDATES: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Dynamic batch and referential integrity validation

# COMMAND ----------

df_incremental_waiting_lists = (
    df_new_referrals
    .unionByName(df_updated_referrals)
)

metrics = df_incremental_waiting_lists.agg(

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
    df_incremental_waiting_lists.schema.simpleString()
    == waiting_source_schema.simpleString()
), "Waiting list schema mismatch"


relationships = {
    "PatientID": "patients",
    "HospitalID": "hospitals"
}

for foreign_key, parent_dataset in relationships.items():

    df_parent = spark.table(
        INCREMENTAL_CONFIG[parent_dataset]["silver_table"]
    ).select(foreign_key)

    orphan_records = (
        df_incremental_waiting_lists

        .join(
            df_parent,
            foreign_key,
            "left_anti"
        )

        .count()
    )

    assert orphan_records == 0, (
        f"Invalid {foreign_key} references"
    )

    print(f"{foreign_key} validation: PASSED")


# Validate hospital and specialty combinations

df_valid_services = (
    spark.table(
        INCREMENTAL_CONFIG["practitioners"]["silver_table"]
    )

    .filter(
        (F.col("PractitionerStatus") == "Active") &

        F.col("ProfessionalRole").isin(
            "Doctor", "Consultant"
        )
    )

    .select("HospitalID", "Specialty")

    .distinct()
)

invalid_services = (
    df_incremental_waiting_lists

    .join(
        df_valid_services,
        ["HospitalID", "Specialty"],
        "left_anti"
    )

    .count()
)

assert invalid_services == 0

print(f"Expected records: {expected_count}")
print(f"Actual records: {metrics['TotalRecords']}")
print(f"Unique keys: {metrics['UniqueKeys']}")
print(f"Null keys: {metrics['NullKeys']}")

print("HOSPITAL SPECIALTY VALIDATION: PASSED")
print("WAITING LIST SCHEMA: PASSED")
print("INCREMENTAL WAITING LIST BATCH: VALIDATED")

# COMMAND ----------

# MAGIC %md
# MAGIC Validate referral lifecycle and waiting times

# COMMAND ----------

df_referral_lifecycle = (
    df_incremental_waiting_lists

    .withColumn(
        "ExpectedWaitingDays",

        F.when(
            F.col("ReferralStatus") == "Waiting",
            F.datediff(
                reference_date_column,
                F.col("ReferralDate")
            )
        )

        .when(
            F.col("ReferralStatus") == "Treated",
            F.datediff(
                "TreatmentDate",
                "ReferralDate"
            )
        )

        .when(
            F.col("ReferralStatus") == "Cancelled",
            F.datediff(
                "ClosureDate",
                "ReferralDate"
            )
        )
    )
)

invalid_lifecycle_records = (
    df_referral_lifecycle

    .filter(

        F.col("ReferralDate").isNull() |

        (F.col("ReferralDate") > reference_date_column) |

        F.col("ReferralStatus").isNull() |

        ~F.col("ReferralStatus").isin(
            "Waiting", "Treated", "Cancelled"
        ) |

        F.col("WaitingDays").isNull() |

        (F.col("WaitingDays") < 0) |

        ~F.col("WaitingDays").eqNullSafe(
            F.col("ExpectedWaitingDays")
        ) |

        ~F.col("TargetWaitingDays").eqNullSafe(
            TARGET_WAITING_DAYS
        ) |

        (
            F.col("TreatmentDate").isNotNull() &

            (
                (F.col("TreatmentDate") < F.col("ReferralDate")) |

                (F.col("TreatmentDate") > reference_date_column)
            )
        ) |

        (
            F.col("ClosureDate").isNotNull() &

            (
                (F.col("ClosureDate") < F.col("ReferralDate")) |

                (F.col("ClosureDate") > reference_date_column)
            )
        ) |

        (
            (F.col("ReferralStatus") == "Waiting") &

            (
                F.col("TreatmentDate").isNotNull() |

                F.col("ClosureDate").isNotNull()
            )
        ) |

        (
            (F.col("ReferralStatus") == "Treated") &

            (
                F.col("TreatmentDate").isNull() |

                ~F.col("ClosureDate").eqNullSafe(
                    F.col("TreatmentDate")
                )
            )
        ) |

        (
            (F.col("ReferralStatus") == "Cancelled") &

            (
                F.col("TreatmentDate").isNotNull() |

                F.col("ClosureDate").isNull()
            )
        )
    )

    .count()
)

assert invalid_lifecycle_records == 0

print(f"Invalid lifecycle records: {invalid_lifecycle_records}")

print("REFERRAL LIFECYCLE VALIDATION: PASSED")
print("WAITING DAYS VALIDATION: PASSED")
print("TARGET WAITING DAYS VALIDATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Persist incremental CSV file

# COMMAND ----------

waiting_output_path = waiting_config["upstream_path"]

waiting_filename = f"{dataset_name}_{BATCH_ID}.csv"

waiting_final_path = (
    f"{waiting_output_path}/{waiting_filename}"
)

waiting_temp_path = (
    f"{UPSTREAM_PATH}/_staging/{dataset_name}_{BATCH_ID}"
)

existing_files = [
    file.name
    for file in dbutils.fs.ls(waiting_output_path)
]

assert waiting_filename not in existing_files, (
    "Incremental waiting list file already exists"
)

(
    df_incremental_waiting_lists

    .coalesce(1)

    .write

    .mode("errorifexists")

    .option("header", "true")

    .option("dateFormat", "yyyy-MM-dd")

    .option("timestampFormat", "yyyy-MM-dd HH:mm:ss")

    .option("ignoreLeadingWhiteSpace", "false")

    .option("ignoreTrailingWhiteSpace", "false")

    .csv(waiting_temp_path)
)

csv_files = [
    file.path
    for file in dbutils.fs.ls(waiting_temp_path)
    if file.name.startswith("part-")
    and file.name.endswith(".csv")
]

assert len(csv_files) == 1

assert dbutils.fs.mv(
    csv_files[0],
    waiting_final_path
)

dbutils.fs.rm(waiting_temp_path, True)

display(dbutils.fs.ls(waiting_output_path))

print("INCREMENTAL WAITING LIST FILE: PERSISTED")

# COMMAND ----------

# MAGIC %md
# MAGIC Validate persisted records

# COMMAND ----------

df_incremental_waiting_readback = (
    spark.read

    .schema(waiting_source_schema)

    .option("header", "true")

    .option("mode", "FAILFAST")

    .option("dateFormat", "yyyy-MM-dd")

    .option("timestampFormat", "yyyy-MM-dd HH:mm:ss")

    .option("ignoreLeadingWhiteSpace", "false")

    .option("ignoreTrailingWhiteSpace", "false")

    .csv(waiting_final_path)
)

actual_count = df_incremental_waiting_readback.count()

assert actual_count == expected_count

missing_records = (
    df_incremental_waiting_lists
    .exceptAll(df_incremental_waiting_readback)
    .count()
)

unexpected_records = (
    df_incremental_waiting_readback
    .exceptAll(df_incremental_waiting_lists)
    .count()
)

assert missing_records == 0
assert unexpected_records == 0

print("=" * 60)
print("HEALTHCAREFLOW UK - INCREMENTAL WAITING LISTS")
print("=" * 60)

print(f"Batch ID: {BATCH_ID}")
print(f"New referrals: {new_count}")
print(f"Updated referrals: {update_count}")
print(f"Expected records: {expected_count}")
print(f"Persisted records: {actual_count}")
print(f"Missing records: {missing_records}")
print(f"Unexpected records: {unexpected_records}")

print("=" * 60)

print("INCREMENTAL WAITING LIST STORAGE VALIDATION: PASSED")
print("INCREMENTAL WAITING LIST GENERATION: COMPLETED")