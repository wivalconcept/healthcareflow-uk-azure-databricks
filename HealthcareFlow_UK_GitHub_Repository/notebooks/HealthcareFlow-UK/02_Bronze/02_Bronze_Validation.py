# Databricks notebook source
# MAGIC %md
# MAGIC Load Configuration

# COMMAND ----------

# MAGIC %run ./00_Bronze_Configuration

# COMMAND ----------

# MAGIC %md
# MAGIC Define expected duplicate count

# COMMAND ----------

EXPECTED_DUPLICATES = {
    "patients": 50,
    "hospitals": 0,
    "practitioners": 0,
    "appointments": 150,
    "admissions": 100,
    "waiting_lists": 100
}

print("EXPECTED DUPLICATE RECORDS:",
      sum(EXPECTED_DUPLICATES.values()))

# COMMAND ----------

# MAGIC %md
# MAGIC Validate Bronze data quality

# COMMAND ----------

bronze_validation_results = []

for dataset_name, config in BRONZE_CONFIG.items():

    df = spark.table(config["target_table"])

    primary_key = config["primary_key"]

    metrics = df.agg(
        F.count("*").alias("TotalRecords"),

        F.countDistinct(primary_key)
        .alias("UniqueRecords"),

        F.count(
            F.when(F.col(primary_key).isNull(), 1)
        ).alias("NullPrimaryKeys"),

        F.count("_rescued_data")
        .alias("RescuedRecords"),

        F.countDistinct("_source_path")
        .alias("SourceFiles")
    ).first()

    total = metrics["TotalRecords"]
    unique = metrics["UniqueRecords"]
    null_keys = metrics["NullPrimaryKeys"]

    duplicates = total - unique - null_keys

    status = "PASSED" if (
        total == config["expected_count"]
        and duplicates == EXPECTED_DUPLICATES[dataset_name]
        and null_keys == 0
        and metrics["RescuedRecords"] == 0
        and metrics["SourceFiles"] == 1
    ) else "FAILED"

    bronze_validation_results.append((
        dataset_name,
        total,
        unique,
        duplicates,
        null_keys,
        metrics["RescuedRecords"],
        metrics["SourceFiles"],
        status
    ))

df_bronze_validation = spark.createDataFrame(
    bronze_validation_results,
    [
        "Dataset",
        "TotalRecords",
        "UniqueRecords",
        "DuplicateRecords",
        "NullPrimaryKeys",
        "RescuedRecords",
        "SourceFiles",
        "Status"
    ]
)

display(df_bronze_validation)

# COMMAND ----------

# MAGIC %md
# MAGIC Full Landing-to-Bronze reconciliation

# COMMAND ----------

content_reconciliation = []

for dataset_name, config in BRONZE_CONFIG.items():

    df_landing = read_source_dataset(
        dataset_name,
        f"{config['source_path']}/initial"
    )

    source_columns = config["schema"].fieldNames()

    df_bronze = (
        spark.table(config["target_table"])
        .select(*source_columns)
    )

    missing_records = (
        df_landing
        .exceptAll(df_bronze)
        .count()
    )

    unexpected_records = (
        df_bronze
        .exceptAll(df_landing)
        .count()
    )

    status = "PASSED" if (
        missing_records == 0
        and unexpected_records == 0
    ) else "FAILED"

    content_reconciliation.append((
        dataset_name,
        missing_records,
        unexpected_records,
        status
    ))

    print(f"{dataset_name}: {status}")

df_bronze_reconciliation = spark.createDataFrame(
    content_reconciliation,
    [
        "Dataset",
        "MissingRecords",
        "UnexpectedRecords",
        "Status"
    ]
)

display(df_bronze_reconciliation)

# COMMAND ----------

# MAGIC %md
# MAGIC Bronze quality gate

# COMMAND ----------

failed_quality_checks = (
    df_bronze_validation
    .filter(F.col("Status") != "PASSED")
    .count()
)

failed_reconciliation_checks = (
    df_bronze_reconciliation
    .filter(F.col("Status") != "PASSED")
    .count()
)

assert failed_quality_checks == 0, (
    "Bronze data quality validation failed"
)

assert failed_reconciliation_checks == 0, (
    "Landing-to-Bronze reconciliation failed"
)

display(
    df_bronze_validation.agg(
        F.sum("TotalRecords").alias("TotalRecords"),
        F.sum("UniqueRecords").alias("UniqueRecords"),
        F.sum("DuplicateRecords").alias("DuplicateRecords"),
        F.sum("NullPrimaryKeys").alias("NullPrimaryKeys"),
        F.sum("RescuedRecords").alias("RescuedRecords")
    )
)

print("BRONZE DATA QUALITY: PASSED")
print("LANDING-TO-BRONZE RECONCILIATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Capture the baseline

# COMMAND ----------

baseline_counts = {}

for dataset_name, config in BRONZE_CONFIG.items():

    baseline_counts[dataset_name] = (
        spark.table(config["target_table"]).count()
    )

    print(
        f"{dataset_name}: "
        f"{baseline_counts[dataset_name]:,}"
    )

print(
    f"\nBaseline total: "
    f"{sum(baseline_counts.values()):,}"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Rerun the Auto Loader pipeline

# COMMAND ----------

# MAGIC %run ./01_Bronze_Auto_Loader

# COMMAND ----------

# MAGIC %md
# MAGIC Compare before and after ingestion

# COMMAND ----------

idempotency_results = []

for dataset_name, config in BRONZE_CONFIG.items():

    before_count = baseline_counts[dataset_name]

    after_count = (
        spark.table(config["target_table"]).count()
    )

    new_records = after_count - before_count

    status = (
        "PASSED"
        if new_records == 0
        else "FAILED"
    )

    idempotency_results.append((
        dataset_name,
        before_count,
        after_count,
        new_records,
        status
    ))

df_idempotency = spark.createDataFrame(
    idempotency_results,
    [
        "Dataset",
        "BeforeCount",
        "AfterCount",
        "NewRecords",
        "Status"
    ]
)

display(df_idempotency)

# COMMAND ----------

# MAGIC %md
# MAGIC Final Bronze quality gate

# COMMAND ----------

failed_idempotency_checks = (
    df_idempotency
    .filter(F.col("Status") != "PASSED")
    .count()
)

assert failed_idempotency_checks == 0, (
    "Idempotency validation failed"
)

print("AUTO LOADER IDEMPOTENCY: PASSED")
print("CHECKPOINT RECOVERY: VERIFIED")
print("DUPLICATE FILE INGESTION: PREVENTED")

print("\nBRONZE LAYER: COMPLETED")
print("APPROVED FOR SILVER PROCESSING")