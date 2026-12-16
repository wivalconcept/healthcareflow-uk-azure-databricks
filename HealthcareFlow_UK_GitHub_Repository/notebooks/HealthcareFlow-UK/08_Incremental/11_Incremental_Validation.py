# Databricks notebook source
# MAGIC %md
# MAGIC Load incremental configuration

# COMMAND ----------

# MAGIC %run ./00_Incremental_Configuration

# COMMAND ----------

# MAGIC %md
# MAGIC Load the initial baseline

# COMMAND ----------

df_initial_baseline = spark.table(
    f"{AUDIT_DATABASE}.incremental_initial_baseline"
)

df_initial_summary = spark.table(
    f"{AUDIT_DATABASE}.incremental_initial_summary"
)

df_initial_business_kpis = spark.table(
    f"{AUDIT_DATABASE}.incremental_initial_business_kpis"
)

display(df_initial_baseline)

display(df_initial_summary)

print("INITIAL BASELINE: LOADED")

# COMMAND ----------

# MAGIC %md
# MAGIC Validate incremental record reconciliation

# COMMAND ----------

incremental_results = []

for baseline in df_initial_baseline.collect():

    dataset_name = baseline["Dataset"]

    config = INCREMENTAL_CONFIG[dataset_name]

    bronze_count = spark.table(
        config["bronze_table"]
    ).count()

    clean_count = spark.table(
        config["silver_table"]
    ).count()

    rejected_count = spark.table(
        config["rejected_table"]
    ).count()

    duplicate_count = spark.table(
        config["duplicate_table"]
    ).count()

    bronze_growth = (
        bronze_count - baseline["BronzeRecords"]
    )

    clean_growth = (
        clean_count - baseline["SilverCleanRecords"]
    )

    expected_growth = (
        config["new_records"] +
        config["updated_records"]
    )

    difference = bronze_count - (
        clean_count + rejected_count + duplicate_count
    )

    validation_passed = (
        bronze_growth == expected_growth
        and clean_growth == config["new_records"]
        and rejected_count == baseline["SilverRejectedRecords"]
        and duplicate_count == (
            baseline["SilverDuplicateRecords"]
            + config["updated_records"]
        )
        and difference == 0
    )

    incremental_results.append((
        dataset_name,
        baseline["BronzeRecords"],
        bronze_count,
        bronze_growth,
        baseline["SilverCleanRecords"],
        clean_count,
        clean_growth,
        rejected_count,
        duplicate_count,
        difference,
        "PASSED" if validation_passed else "FAILED"
    ))

df_incremental_reconciliation = spark.createDataFrame(
    incremental_results,
    [
        "Dataset",
        "InitialBronzeRecords",
        "CurrentBronzeRecords",
        "BronzeGrowth",
        "InitialCleanRecords",
        "CurrentCleanRecords",
        "CleanGrowth",
        "RejectedRecords",
        "DuplicateRecords",
        "Difference",
        "ValidationStatus"
    ]
)

display(df_incremental_reconciliation)

assert (
    df_incremental_reconciliation
    .filter(F.col("ValidationStatus") != "PASSED")
    .count() == 0
), "Incremental reconciliation failed"

print("INCREMENTAL RECORD RECONCILIATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Validate incremental Delta MERGE operations

# COMMAND ----------

df_initial_versions = spark.table(
    f"{AUDIT_DATABASE}.incremental_initial_delta_versions"
)

merge_results = []

for dataset_name, config in INCREMENTAL_CONFIG.items():

    target_table = config["silver_table"]

    baseline_version = (
        df_initial_versions
        .filter(F.col("TableName") == target_table)
        .select("DeltaVersion")
        .first()
    )

    assert baseline_version is not None, (
        f"Baseline version missing: {dataset_name}"
    )

    merge_history = (
        DeltaTable.forName(spark, target_table)
        .history()
        .filter(
            (F.col("version") > baseline_version["DeltaVersion"])
            & (F.col("operation") == "MERGE")
        )
        .collect()
    )

    inserted = sum(
        int(row["operationMetrics"].get("numTargetRowsInserted", 0))
        for row in merge_history
    )

    updated = sum(
        int(row["operationMetrics"].get("numTargetRowsUpdated", 0))
        for row in merge_history
    )

    deleted = sum(
        int(row["operationMetrics"].get("numTargetRowsDeleted", 0))
        for row in merge_history
    )

    passed = (
        len(merge_history) > 0
        and inserted == config["new_records"]
        and updated == config["updated_records"]
        and deleted == 0
    )

    merge_results.append((
        dataset_name,
        baseline_version["DeltaVersion"],
        len(merge_history),
        config["new_records"],
        inserted,
        config["updated_records"],
        updated,
        deleted,
        "PASSED" if passed else "FAILED"
    ))

df_incremental_merge_validation = spark.createDataFrame(
    merge_results,
    [
        "Dataset",
        "BaselineVersion",
        "MergeOperations",
        "ExpectedInserts",
        "ActualInserts",
        "ExpectedUpdates",
        "ActualUpdates",
        "ActualDeletes",
        "ValidationStatus"
    ]
)

display(df_incremental_merge_validation)

assert (
    df_incremental_merge_validation
    .filter(F.col("ValidationStatus") != "PASSED")
    .count() == 0
), "Incremental Delta MERGE validation failed"

print("INCREMENTAL DELTA MERGE VALIDATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Delta Time Travel and business key validation

# COMMAND ----------

from functools import reduce

time_travel_results = []

for dataset_name, config in INCREMENTAL_CONFIG.items():

    target_table = config["silver_table"]
    primary_key = config["primary_key"]

    baseline_version = (
        df_initial_versions
        .filter(F.col("TableName") == target_table)
        .select("DeltaVersion")
        .first()["DeltaVersion"]
    )

    df_before = (
        spark.read.format("delta")
        .option("versionAsOf", baseline_version)
        .table(target_table)
    )

    df_after = spark.table(target_table)

    before_keys = df_before.select(primary_key).distinct()
    after_keys = df_after.select(primary_key).distinct()

    new_keys = after_keys.join(
        before_keys, primary_key, "left_anti"
    ).count()

    missing_keys = before_keys.join(
        after_keys, primary_key, "left_anti"
    ).count()

    # Identify comparable business columns
    comparison_columns = [
        column for column in df_before.columns
        if column in df_after.columns
        and not column.startswith("_")
        and column != primary_key
    ]

    # Detect changes using null-safe comparisons
    change_conditions = [
        ~F.col(f"old.`{column}`").eqNullSafe(
            F.col(f"new.`{column}`")
        )
        for column in comparison_columns
    ]

    changed_records = (
        df_before.alias("old")
        .join(df_after.alias("new"), primary_key, "inner")
        .filter(reduce(lambda a, b: a | b, change_conditions))
        .count()
    )

    passed = (
        new_keys == config["new_records"]
        and missing_keys == 0
        and changed_records == config["updated_records"]
    )

    time_travel_results.append((
        dataset_name,
        baseline_version,
        new_keys,
        missing_keys,
        changed_records,
        "PASSED" if passed else "FAILED"
    ))

df_time_travel_validation = spark.createDataFrame(
    time_travel_results,
    [
        "Dataset",
        "BaselineVersion",
        "NewBusinessKeys",
        "MissingBusinessKeys",
        "ChangedRecords",
        "ValidationStatus"
    ]
)

display(df_time_travel_validation)

assert (
    df_time_travel_validation
    .filter(F.col("ValidationStatus") != "PASSED")
    .count() == 0
), "Delta Time Travel validation failed"

print("DELTA TIME TRAVEL VALIDATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Validate incremental business KPI changes

# COMMAND ----------

df_current_business_kpis = spark.table(
    f"{AUDIT_DATABASE}.gold_summary"
)

initial_kpis = df_initial_business_kpis.first().asDict()
current_kpis = df_current_business_kpis.first().asDict()

expected_kpi_growth = {
    "TotalPatients": 200,
    "TotalHospitals": 0,
    "TotalPractitioners": 20,
    "TotalAppointments": 2000,
    "TotalAdmissions": 1000,
    "TotalReferrals": 500,
    "TotalBedCapacity": 250
}

kpi_results = []

for kpi, expected_growth in expected_kpi_growth.items():

    initial_value = int(initial_kpis[kpi])
    current_value = int(current_kpis[kpi])

    actual_growth = current_value - initial_value

    passed = actual_growth == expected_growth

    kpi_results.append((
        kpi,
        initial_value,
        current_value,
        expected_growth,
        actual_growth,
        "PASSED" if passed else "FAILED"
    ))

df_incremental_kpi_validation = spark.createDataFrame(
    kpi_results,
    [
        "BusinessKPI",
        "InitialValue",
        "CurrentValue",
        "ExpectedGrowth",
        "ActualGrowth",
        "ValidationStatus"
    ]
)

display(df_incremental_kpi_validation)

assert (
    df_incremental_kpi_validation
    .filter(F.col("ValidationStatus") != "PASSED")
    .count() == 0
), "Incremental business KPI validation failed"

print("INCREMENTAL BUSINESS KPI VALIDATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Persist incremental validation audit tables

# COMMAND ----------

incremental_audit_tables = {
    "incremental_reconciliation":
        df_incremental_reconciliation,

    "incremental_merge_validation":
        df_incremental_merge_validation,

    "incremental_time_travel_validation":
        df_time_travel_validation,

    "incremental_kpi_validation":
        df_incremental_kpi_validation
}

for table_name, dataframe in incremental_audit_tables.items():

    target_table = f"{AUDIT_DATABASE}.{table_name}"

    df_audit = (
        dataframe
        .withColumn("BatchID", F.lit(BATCH_ID))
        .withColumn("ProcessingMode", F.lit(PROCESSING_MODE))
        .withColumn("ReferenceDate", F.lit(REFERENCE_DATE))
        .withColumn("AuditTimestamp", F.current_timestamp())
    )

    (
        df_audit.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(target_table)
    )

    print(f"Audit table saved: {target_table}")

print("INCREMENTAL AUDIT PERSISTENCE: COMPLETED")

# COMMAND ----------

# MAGIC %md
# MAGIC Final incremental processing quality gate

# COMMAND ----------

quality_gate_results = []

for table_name in incremental_audit_tables:

    target_table = f"{AUDIT_DATABASE}.{table_name}"

    df_audit = spark.table(target_table)

    total_checks = df_audit.count()

    passed_checks = df_audit.filter(
        F.col("ValidationStatus") == "PASSED"
    ).count()

    failed_checks = total_checks - passed_checks

    quality_gate_results.append((
        table_name,
        total_checks,
        passed_checks,
        failed_checks,
        "PASSED" if total_checks > 0
        and failed_checks == 0 else "FAILED"
    ))

df_incremental_quality_gate = spark.createDataFrame(
    quality_gate_results,
    [
        "ValidationCategory",
        "TotalChecks",
        "PassedChecks",
        "FailedChecks",
        "ValidationStatus"
    ]
)

df_incremental_quality_gate = (
    df_incremental_quality_gate
    .withColumn("BatchID", F.lit(BATCH_ID))
    .withColumn("AuditTimestamp", F.current_timestamp())
)

display(df_incremental_quality_gate)

(
    df_incremental_quality_gate.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(
        f"{AUDIT_DATABASE}.incremental_quality_gate"
    )
)

assert (
    df_incremental_quality_gate
    .filter(F.col("ValidationStatus") != "PASSED")
    .count() == 0
), "Incremental quality gate failed"

print("=" * 60)
print("HEALTHCAREFLOW UK - INCREMENTAL PROCESSING")
print("BATCH ID:", BATCH_ID)
print("FINAL INCREMENTAL QUALITY GATE: PASSED")
print("=" * 60)