# Databricks notebook source
# MAGIC %md
# MAGIC Load Silver configuration

# COMMAND ----------

# MAGIC %run ./01_Silver_Utility_Functions

# COMMAND ----------

# MAGIC %md
# MAGIC Create dynamic validation expectations
# MAGIC

# COMMAND ----------

dynamic_silver_expectations = {
    dataset_name: get_expected_silver_counts(dataset_name)
    for dataset_name in SILVER_CONFIG
}

expected_total_bronze = sum(
    metrics["BronzeRecords"]
    for metrics in dynamic_silver_expectations.values()
)

expected_total_unique = sum(
    metrics["UniqueRecords"]
    for metrics in dynamic_silver_expectations.values()
)

expected_total_duplicates = sum(
    metrics["DuplicateRecords"]
    for metrics in dynamic_silver_expectations.values()
)

assert (
    expected_total_unique + expected_total_duplicates
    == expected_total_bronze
), "Dynamic count reconciliation failed"

print(f"Expected Bronze records: {expected_total_bronze:,}")

print(f"Expected unique records: {expected_total_unique:,}")

print(f"Expected duplicate records: {expected_total_duplicates:,}")

print("DYNAMIC SILVER VALIDATION EXPECTATIONS: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Validate processing mode

# COMMAND ----------

assert PROCESSING_MODE == "incremental", (
    "Expected incremental processing mode"
)

print(f"Processing mode: {PROCESSING_MODE}")

print("INCREMENTAL SILVER VALIDATION: READY")

# COMMAND ----------

# MAGIC %md
# MAGIC Verify all Silver Delta tables

# COMMAND ----------

silver_table_results = []

for dataset_name, config in SILVER_CONFIG.items():

    for output_type in [
        "silver_table",
        "rejected_table",
        "duplicate_table"
    ]:

        table_name = config[output_type]

        assert spark.catalog.tableExists(table_name), (
            f"Missing table: {table_name}"
        )

        table_details = spark.sql(
            f"DESCRIBE DETAIL {table_name}"
        ).first()

        table_format = table_details["format"]

        assert table_format == "delta"

        silver_table_results.append((
            dataset_name,
            output_type,
            table_name,
            table_format,
            "PASSED"
        ))

df_silver_tables = spark.createDataFrame(
    silver_table_results,
    [
        "Dataset",
        "OutputType",
        "TableName",
        "TableFormat",
        "Status"
    ]
)

display(df_silver_tables)

assert len(silver_table_results) == 18

print("ALL 18 SILVER DELTA TABLES: VERIFIED")

# COMMAND ----------

# MAGIC %md
# MAGIC Perform consolidated record reconciliation

# COMMAND ----------

silver_reconciliation_results = []

for dataset_name, config in SILVER_CONFIG.items():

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

    accounted_count = (
        clean_count +
        rejected_count +
        duplicate_count
    )

    difference = bronze_count - accounted_count

    silver_reconciliation_results.append((

        dataset_name,
        bronze_count,
        clean_count,
        rejected_count,
        duplicate_count,
        accounted_count,
        difference,

        round(
            clean_count / bronze_count * 100, 2
        ) if bronze_count else 0.0,

        "PASSED" if difference == 0 else "FAILED"

    ))

df_silver_reconciliation = spark.createDataFrame(
    silver_reconciliation_results,
    [
        "Dataset",
        "BronzeRecords",
        "CleanRecords",
        "RejectedRecords",
        "DuplicateRecords",
        "AccountedRecords",
        "Difference",
        "CleanRatePct",
        "ValidationStatus"
    ]
)

display(df_silver_reconciliation)

assert (
    df_silver_reconciliation
    .filter(F.col("ValidationStatus") == "FAILED")
    .count() == 0
)

print("ALL DATASET RECONCILIATIONS: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Calculate overall Silver metrics

# COMMAND ----------

df_silver_summary = (
    df_silver_reconciliation.agg(

        F.sum("BronzeRecords")
        .alias("TotalBronzeRecords"),

        F.sum("CleanRecords")
        .alias("TotalCleanRecords"),

        F.sum("RejectedRecords")
        .alias("TotalRejectedRecords"),

        F.sum("DuplicateRecords")
        .alias("TotalDuplicateRecords"),

        F.sum("AccountedRecords")
        .alias("TotalAccountedRecords"),

        F.sum("Difference")
        .alias("TotalDifference")
    )

    .withColumn(
        "OverallCleanRatePct",

        F.round(
            F.col("TotalCleanRecords") /
            F.col("TotalBronzeRecords") * 100,
            2
        )
    )

    .withColumn(
        "ReconciliationRatePct",

        F.round(
            F.col("TotalAccountedRecords") /
            F.col("TotalBronzeRecords") * 100,
            2
        )
    )
)

display(df_silver_summary)

silver_summary = df_silver_summary.first()

assert silver_summary["TotalBronzeRecords"] == expected_total_bronze, (
    "Bronze record count mismatch"
)

assert silver_summary["TotalDuplicateRecords"] == expected_total_duplicates, (
    "Duplicate record count mismatch"
)

assert (
    silver_summary["TotalCleanRecords"]
    + silver_summary["TotalRejectedRecords"]
    == expected_total_unique
), "Unique record reconciliation failed"

assert silver_summary["TotalAccountedRecords"] == (
    silver_summary["TotalBronzeRecords"]
), "Unaccounted records detected"

assert silver_summary["TotalDifference"] == 0

assert silver_summary["ReconciliationRatePct"] == 100.0

print("OVERALL SILVER RECONCILIATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Validate primary and surrogate keys

# COMMAND ----------

SURROGATE_KEYS = {
    "patients": "PatientKey",
    "hospitals": "HospitalKey",
    "practitioners": "PractitionerKey",
    "appointments": "AppointmentKey",
    "admissions": "AdmissionKey",
    "waiting_lists": "ReferralKey"
}

key_validation_results = []

for dataset_name, config in SILVER_CONFIG.items():

    df = spark.table(config["silver_table"])

    primary_key = config["primary_key"]

    surrogate_key = SURROGATE_KEYS[dataset_name]

    metrics = df.agg(

        F.count("*").alias("TotalRecords"),

        F.countDistinct(primary_key)
        .alias("UniquePrimaryKeys"),

        F.countDistinct(surrogate_key)
        .alias("UniqueSurrogateKeys"),

        F.count(
            F.when(
                F.col(primary_key).isNull() |
                F.col(surrogate_key).isNull(),
                1
            )
        ).alias("NullKeys")

    ).first()

    passed = (

        metrics["TotalRecords"] ==
        metrics["UniquePrimaryKeys"] ==
        metrics["UniqueSurrogateKeys"]

        and metrics["NullKeys"] == 0
    )

    key_validation_results.append((

        dataset_name,
        metrics["TotalRecords"],
        metrics["UniquePrimaryKeys"],
        metrics["UniqueSurrogateKeys"],
        metrics["NullKeys"],
        "PASSED" if passed else "FAILED"
    ))

df_key_validation = spark.createDataFrame(
    key_validation_results,
    [
        "Dataset",
        "TotalRecords",
        "UniquePrimaryKeys",
        "UniqueSurrogateKeys",
        "NullKeys",
        "ValidationStatus"
    ]
)

display(df_key_validation)

assert (
    df_key_validation
    .filter(F.col("ValidationStatus") == "FAILED")
    .count() == 0
)

print("ALL SILVER KEY VALIDATIONS: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Validate all foreign key relationships

# COMMAND ----------

FOREIGN_KEY_RELATIONSHIPS = [

    ("practitioners", "hospitals", "HospitalKey"),

    ("appointments", "patients", "PatientKey"),
    ("appointments", "hospitals", "HospitalKey"),
    ("appointments", "practitioners", "PractitionerKey"),

    ("admissions", "patients", "PatientKey"),
    ("admissions", "hospitals", "HospitalKey"),
    ("admissions", "practitioners", "PractitionerKey"),

    ("waiting_lists", "patients", "PatientKey"),
    ("waiting_lists", "hospitals", "HospitalKey")
]

foreign_key_results = []

for child, parent, key in FOREIGN_KEY_RELATIONSHIPS:

    df_child = spark.table(
        SILVER_CONFIG[child]["silver_table"]
    )

    df_parent = spark.table(
        SILVER_CONFIG[parent]["silver_table"]
    ).select(key)

    invalid_count = (

        df_child.join(
            F.broadcast(df_parent),
            on=key,
            how="left_anti"
        )

        .count()
    )

    foreign_key_results.append((

        child,
        parent,
        key,
        invalid_count,

        "PASSED" if invalid_count == 0 else "FAILED"
    ))

df_foreign_key_validation = spark.createDataFrame(
    foreign_key_results,
    [
        "ChildDataset",
        "ParentDataset",
        "ForeignKey",
        "InvalidReferences",
        "ValidationStatus"
    ]
)

display(df_foreign_key_validation)

assert (
    df_foreign_key_validation
    .filter(F.col("ValidationStatus") == "FAILED")
    .count() == 0
)

print("ALL 9 FOREIGN KEY RELATIONSHIPS: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Validate quarantine and duplicate records

# COMMAND ----------

quarantine_results = []

for dataset_name, config in SILVER_CONFIG.items():

    df_clean = spark.table(config["silver_table"])

    df_rejected = spark.table(config["rejected_table"])

    df_duplicates = spark.table(config["duplicate_table"])

    primary_key = config["primary_key"]

    invalid_clean_status = (
        df_clean.filter(
            F.col("_quality_status").isNull() |
            (F.col("_quality_status") != "PASSED")
        ).count()
    )

    missing_rejection_reasons = (
        df_rejected.filter(
            F.col("_rejection_reason").isNull() |
            (F.trim(F.col("_rejection_reason")) == "")
        ).count()
    )

    missing_duplicate_reasons = (
        df_duplicates.filter(
            F.col("_rejection_reason").isNull() |
            (F.trim(F.col("_rejection_reason")) == "")
        ).count()
    )

    clean_rejected_overlap = (
        df_clean.select(primary_key)
        .join(
            df_rejected.select(primary_key),
            on=primary_key,
            how="inner"
        )
        .count()
    )

    passed = (

        invalid_clean_status == 0

        and missing_rejection_reasons == 0

        and missing_duplicate_reasons == 0

        and clean_rejected_overlap == 0
    )

    quarantine_results.append((

        dataset_name,
        invalid_clean_status,
        missing_rejection_reasons,
        missing_duplicate_reasons,
        clean_rejected_overlap,
        "PASSED" if passed else "FAILED"
    ))

df_quarantine_validation = spark.createDataFrame(
    quarantine_results,
    [
        "Dataset",
        "InvalidCleanStatus",
        "MissingRejectionReasons",
        "MissingDuplicateReasons",
        "CleanRejectedOverlap",
        "ValidationStatus"
    ]
)

display(df_quarantine_validation)

assert (
    df_quarantine_validation
    .filter(F.col("ValidationStatus") == "FAILED")
    .count() == 0
)

print("QUARANTINE AND DUPLICATE VALIDATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Generate consolidated rejection analysis

# COMMAND ----------

df_rejection_analysis = None

for dataset_name, config in SILVER_CONFIG.items():

    df_reasons = (

        spark.table(config["rejected_table"])

        .select(
            F.explode(
                F.split(
                    F.col("_rejection_reason"),
                    r" \| "
                )
            ).alias("RejectionReason")
        )

        .groupBy("RejectionReason")
        .count()

        .withColumnRenamed(
            "count",
            "AffectedRecords"
        )

        .withColumn(
            "Dataset",
            F.lit(dataset_name)
        )

        .select(
            "Dataset",
            "RejectionReason",
            "AffectedRecords"
        )
    )

    if df_rejection_analysis is None:

        df_rejection_analysis = df_reasons

    else:

        df_rejection_analysis = (
            df_rejection_analysis.unionByName(df_reasons)
        )

display(
    df_rejection_analysis.orderBy(
        F.desc("AffectedRecords")
    )
)

print("CONSOLIDATED REJECTION ANALYSIS: GENERATED")

# COMMAND ----------

# MAGIC %md
# MAGIC Validate data minimisation

# COMMAND ----------

DATA_MINIMISATION_RULES = {

    "patients": [
        "FirstName",
        "LastName",
        "DateOfBirth",
        "Postcode"
    ],

    "practitioners": [
        "FirstName",
        "LastName"
    ],

    "appointments": [
        "AppointmentDetails",
        "BookingDetails"
    ]
}

for dataset_name, excluded_columns in (
    DATA_MINIMISATION_RULES.items()
):

    df = spark.table(
        SILVER_CONFIG[dataset_name]["silver_table"]
    )

    unexpected_columns = [

        column_name

        for column_name in excluded_columns

        if column_name in df.columns
    ]

    assert len(unexpected_columns) == 0, (
        f"Unexpected columns: {unexpected_columns}"
    )

    print(f"{dataset_name.upper()}: PASSED")

print("\nSILVER SCHEMA MINIMISATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Persist data quality audit tables

# COMMAND ----------

audit_outputs = {

    "silver_reconciliation":
        df_silver_reconciliation,

    "silver_summary":
        df_silver_summary,

    "silver_key_validation":
        df_key_validation,

    "silver_foreign_key_validation":
        df_foreign_key_validation,

    "silver_quarantine_validation":
        df_quarantine_validation,

    "silver_rejection_analysis":
        df_rejection_analysis
}

for table_name, df in audit_outputs.items():

    full_table_name = f"{AUDIT_DATABASE}.{table_name}"

    df_audit = (

        df

        .withColumn(
            "AuditTimestamp",
            F.current_timestamp()
        )

        .withColumn(
            "ReferenceDate",
            F.lit(REFERENCE_DATE).cast("date")
        )

        .withColumn(
            "ProcessingMode",
            F.lit(PROCESSING_MODE)
        )
    )

    (
        df_audit.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(full_table_name)
    )

    print(f"Persisted: {full_table_name}")

print("\nSILVER AUDIT TABLES: PERSISTED")

# COMMAND ----------

# MAGIC %md
# MAGIC Verify audit persistence

# COMMAND ----------

for table_name, source_df in audit_outputs.items():

    full_table_name = f"{AUDIT_DATABASE}.{table_name}"

    assert spark.catalog.tableExists(full_table_name)

    persisted_df = spark.table(full_table_name)

    assert persisted_df.count() == source_df.count()

    print(f"{table_name}: VERIFIED")

display(
    spark.table(
        f"{AUDIT_DATABASE}.silver_summary"
    )
)

print("\nSILVER AUDIT PERSISTENCE: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Final Silver quality gate

# COMMAND ----------

validation_dataframes = [

    df_silver_reconciliation,

    df_key_validation,

    df_foreign_key_validation,

    df_quarantine_validation
]

for df_validation in validation_dataframes:

    assert (
        df_validation
        .filter(
            F.col("ValidationStatus") != "PASSED"
        )
        .count() == 0
    )

assert silver_summary["TotalDifference"] == 0

assert silver_summary["TotalDuplicateRecords"] == expected_total_duplicates, (
    "Duplicate or superseded record count mismatch"
)
print("=" * 55)

print("HEALTHCAREFLOW UK - SILVER QUALITY GATE")

print("=" * 55)

print(
    f"Bronze records: "
    f"{silver_summary['TotalBronzeRecords']:,}"
)

print(
    f"Clean records: "
    f"{silver_summary['TotalCleanRecords']:,}"
)

print(
    f"Rejected records: "
    f"{silver_summary['TotalRejectedRecords']:,}"
)

print(
    f"Duplicate records: "
    f"{silver_summary['TotalDuplicateRecords']:,}"
)

print(
    f"Clean rate: "
    f"{silver_summary['OverallCleanRatePct']}%"
)

print(
    f"Reconciliation rate: "
    f"{silver_summary['ReconciliationRatePct']}%"
)

print("=" * 55)

print("SILVER QUALITY GATE: PASSED")

print("SILVER LAYER: COMPLETED")

print("APPROVED FOR GOLD PROCESSING")