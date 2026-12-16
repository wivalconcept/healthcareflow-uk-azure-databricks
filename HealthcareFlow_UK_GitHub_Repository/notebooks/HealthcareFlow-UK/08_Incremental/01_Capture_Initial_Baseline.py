# Databricks notebook source
# MAGIC %md
# MAGIC Load incremental configuration

# COMMAND ----------

# MAGIC %run ./00_Incremental_Configuration

# COMMAND ----------

# MAGIC %md
# MAGIC Capture Bronze and Silver baseline

# COMMAND ----------

baseline_results = []

for dataset_name, config in INCREMENTAL_CONFIG.items():

    df_bronze = spark.table(config["bronze_table"])

    df_silver = spark.table(config["silver_table"])

    bronze_count = df_bronze.count()

    unique_keys = df_bronze.select(
        config["primary_key"]
    ).distinct().count()

    clean_count = df_silver.count()

    rejected_count = spark.table(
        config["rejected_table"]
    ).count()

    duplicate_count = spark.table(
        config["duplicate_table"]
    ).count()

    accounted_count = (
        clean_count +
        rejected_count +
        duplicate_count
    )

    assert bronze_count == config["initial_bronze_count"]

    assert duplicate_count == INITIAL_DUPLICATE_COUNTS[dataset_name]

    assert bronze_count == accounted_count

    baseline_results.append((

        dataset_name,
        bronze_count,
        unique_keys,
        clean_count,
        rejected_count,
        duplicate_count,
        accounted_count,
        config["new_records"],
        config["updated_records"],
        config["expected_bronze_count"]
    ))

df_initial_baseline = spark.createDataFrame(

    baseline_results,

    [
        "Dataset",
        "BronzeRecords",
        "UniqueBusinessKeys",
        "SilverCleanRecords",
        "SilverRejectedRecords",
        "SilverDuplicateRecords",
        "AccountedRecords",
        "PlannedNewRecords",
        "PlannedUpdatedRecords",
        "ExpectedBronzeAfterIncremental"
    ]
)

display(df_initial_baseline)

print("BRONZE AND SILVER BASELINE: CAPTURED")

# COMMAND ----------

# MAGIC %md
# MAGIC Validate baseline totals

# COMMAND ----------

df_initial_baseline_summary = df_initial_baseline.agg(

    F.sum("BronzeRecords").alias("TotalBronzeRecords"),

    F.sum("UniqueBusinessKeys").alias("TotalUniqueBusinessKeys"),

    F.sum("SilverCleanRecords").alias("TotalCleanRecords"),

    F.sum("SilverRejectedRecords").alias("TotalRejectedRecords"),

    F.sum("SilverDuplicateRecords").alias("TotalDuplicateRecords"),

    F.sum("AccountedRecords").alias("TotalAccountedRecords")

)

display(df_initial_baseline_summary)

baseline_summary = df_initial_baseline_summary.first()

assert baseline_summary["TotalBronzeRecords"] == 60930

assert baseline_summary["TotalUniqueBusinessKeys"] == 60530

assert baseline_summary["TotalDuplicateRecords"] == 400

assert baseline_summary["TotalAccountedRecords"] == 60930

assert (

    baseline_summary["TotalCleanRecords"] +

    baseline_summary["TotalRejectedRecords"]

    == 60530
)

print("INITIAL BASELINE RECONCILIATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Capture Gold table baseline

# COMMAND ----------

gold_baseline_results = []

gold_tables = spark.catalog.listTables(GOLD_DATABASE)

for table in gold_tables:

    if table.tableType == "VIEW" or table.isTemporary:

        continue

    full_table_name = f"{GOLD_DATABASE}.{table.name}"

    record_count = spark.table(
        full_table_name
    ).count()

    gold_baseline_results.append((

        table.name,

        record_count
    ))

df_initial_gold_baseline = spark.createDataFrame(

    gold_baseline_results,

    [
        "GoldTable",
        "InitialRecordCount"
    ]
)

display(df_initial_gold_baseline)

assert df_initial_gold_baseline.count() == 11

print("ALL 11 GOLD TABLE BASELINES: CAPTURED")

# COMMAND ----------

# MAGIC %md
# MAGIC Capture initial business KPIs

# COMMAND ----------

df_initial_business_kpis = spark.table(
    f"{AUDIT_DATABASE}.gold_summary"
)

assert df_initial_business_kpis.count() == 1

display(df_initial_business_kpis)

print("INITIAL BUSINESS KPIs: CAPTURED")

# COMMAND ----------

# MAGIC %md
# MAGIC Capture Delta table versions

# COMMAND ----------

version_results = []

for dataset_name, config in INCREMENTAL_CONFIG.items():

    for layer, table_name in [

        ("Bronze", config["bronze_table"]),

        ("Silver", config["silver_table"]),

        ("SilverRejected", config["rejected_table"]),

        ("SilverDuplicates", config["duplicate_table"])
    ]:

        history = spark.sql(

            f"DESCRIBE HISTORY {table_name} LIMIT 1"

        ).first()

        version_results.append((

            dataset_name,

            layer,

            table_name,

            int(history["version"]),

            history["timestamp"],

            history["operation"]
        ))

df_initial_delta_versions = spark.createDataFrame(

    version_results,

    [
        "Dataset",
        "Layer",
        "TableName",
        "DeltaVersion",
        "LastCommitTimestamp",
        "LastOperation"
    ]
)

display(df_initial_delta_versions)

assert df_initial_delta_versions.count() == 24

print("INITIAL DELTA TABLE VERSIONS: CAPTURED")

# COMMAND ----------

# MAGIC %md
# MAGIC Persist baseline audit tables

# COMMAND ----------

BASELINE_OUTPUTS = {

    "incremental_initial_baseline":
        df_initial_baseline,

    "incremental_initial_summary":
        df_initial_baseline_summary,

    "incremental_initial_gold_baseline":
        df_initial_gold_baseline,

    "incremental_initial_business_kpis":
        df_initial_business_kpis,

    "incremental_initial_delta_versions":
        df_initial_delta_versions
}

# Check all destinations before writing

for table_name in BASELINE_OUTPUTS:

    full_table_name = f"{AUDIT_DATABASE}.{table_name}"

    assert not spark.catalog.tableExists(full_table_name), (

        f"Baseline already exists: {full_table_name}. "

        "Do not overwrite the original baseline."
    )


for table_name, df_baseline in BASELINE_OUTPUTS.items():

    full_table_name = f"{AUDIT_DATABASE}.{table_name}"

    (

        df_baseline

        .withColumn(
            "BaselineCapturedAt",
            F.current_timestamp()
        )

        .withColumn(
            "BaselineBatchID",
            F.lit("BATCH_001")
        )

        .withColumn(
            "NextBatchID",
            F.lit(BATCH_ID)
        )

        .write

        .format("delta")

        .mode("errorifexists")

        .saveAsTable(full_table_name)
    )

    print(f"Baseline persisted: {full_table_name}")

print("INITIAL BASELINE AUDIT TABLES: PERSISTED")

# COMMAND ----------

# MAGIC %md
# MAGIC Validate baseline persistence

# COMMAND ----------

baseline_validation_results = []

for table_name, df_expected in BASELINE_OUTPUTS.items():

    full_table_name = f"{AUDIT_DATABASE}.{table_name}"

    df_persisted = spark.table(full_table_name)

    expected_count = df_expected.count()

    actual_count = df_persisted.count()

    missing_records = df_expected.exceptAll(

        df_persisted.select(*df_expected.columns)

    ).count()

    unexpected_records = (

        df_persisted.select(*df_expected.columns)

        .exceptAll(df_expected)

        .count()
    )

    status = (

        "PASSED"

        if expected_count == actual_count

        and missing_records == 0

        and unexpected_records == 0

        else "FAILED"
    )

    baseline_validation_results.append((

        table_name,

        expected_count,

        actual_count,

        missing_records,

        unexpected_records,

        status
    ))

df_baseline_validation = spark.createDataFrame(

    baseline_validation_results,

    [
        "AuditTable",
        "ExpectedRecords",
        "ActualRecords",
        "MissingRecords",
        "UnexpectedRecords",
        "ValidationStatus"
    ]
)

display(df_baseline_validation)

assert df_baseline_validation.count() == 5

assert (

    df_baseline_validation

    .filter(F.col("ValidationStatus") != "PASSED")

    .count() == 0
)

print("=" * 60)

print("INITIAL BASELINE RECONCILIATION: PASSED")

print("BASELINE PERSISTENCE: PASSED")

print("DELTA TABLE VERSIONS: PRESERVED")

print("INITIAL BASELINE: COMPLETED")

print("APPROVED FOR INCREMENTAL DATA GENERATION")

print("=" * 60)