# Databricks notebook source
# MAGIC %md
# MAGIC Load Silver configuration

# COMMAND ----------

# MAGIC %run ./00_Silver_Configuration $processing_mode="incremental"

# COMMAND ----------

# MAGIC %md
# MAGIC Define Bronze reader

# COMMAND ----------

def read_bronze(dataset_name):

    config = SILVER_CONFIG[dataset_name]

    return spark.table(config["bronze_table"])

print("BRONZE READER: DEFINED")

# COMMAND ----------

# MAGIC %md
# MAGIC Define Standardisation function

# COMMAND ----------

def standardise_text(df, columns):

    for column_name in columns:

        df = df.withColumn(
            column_name,
            F.initcap(F.trim(F.col(column_name)))
        )

    return df


def standardise_uppercase(df, columns):

    for column_name in columns:

        df = df.withColumn(
            column_name,
            F.upper(F.trim(F.col(column_name)))
        )

    return df


def standardise_empty_strings(df, columns):

    for column_name in columns:

        df = df.withColumn(
            column_name,
            F.when(
                F.trim(F.col(column_name)) == "",
                F.lit(None)
            ).otherwise(F.col(column_name))
        )

    return df

print("STANDARDISATION FUNCTIONS: DEFINED")

# COMMAND ----------

# MAGIC %md
# MAGIC Define reusable deduplication function

# COMMAND ----------

def deduplicate_records(df, primary_key):

    source_columns = [
        c for c in df.columns
        if not c.startswith("_")
    ]

    df = df.withColumn(
        "_record_hash",
        F.sha2(
            F.to_json(
                F.struct(*source_columns),
                {"ignoreNullFields": "false"}
            ),
            256
        )
    )

    dedup_window = (
        Window
        .partitionBy(primary_key)
        .orderBy(
            F.col("LastUpdated").desc_nulls_last(),
            F.col("_ingestion_timestamp").desc_nulls_last(),
            F.col("_source_path").desc_nulls_last(),
            F.col("_record_hash").desc()
        )
    )

    df_ranked = df.withColumn(
        "_row_number",
        F.row_number().over(dedup_window)
    )

    df_unique = (
        df_ranked
        .filter(F.col("_row_number") == 1)
        .drop("_row_number", "_record_hash")
    )

    df_duplicates = (
        df_ranked
        .filter(F.col("_row_number") > 1)
        .drop("_row_number", "_record_hash")
        .withColumn(
            "_rejection_reason",
            F.lit("Duplicate or superseded primary key")
        )
    )

    return df_unique, df_duplicates

print("DEDUPLICATION FUNCTION: DEFINED")

# COMMAND ----------

# MAGIC %md
# MAGIC Define business rule validation engine

# COMMAND ----------

def apply_quality_rules(df, rules):

    rejection_expressions = []

    for rule_name, invalid_condition in rules:

        rejection_expressions.append(
            F.when(
                invalid_condition,
                F.lit(rule_name)
            )
        )

    df_validated = df.withColumn(
        "_rejection_reason",
        F.concat_ws(
            " | ",
            *rejection_expressions
        )
    )

    df_validated = df_validated.withColumn(
        "_quality_status",
        F.when(
            F.length(F.col("_rejection_reason")) == 0,
            F.lit("PASSED")
        ).otherwise(F.lit("REJECTED"))
    )

    df_clean = df_validated.filter(
        F.col("_quality_status") == "PASSED"
    )

    df_rejected = df_validated.filter(
        F.col("_quality_status") == "REJECTED"
    )

    return df_clean, df_rejected

print("QUALITY RULE ENGINE: DEFINED")

# COMMAND ----------

# MAGIC %md
# MAGIC Define Silver metadata function

# COMMAND ----------

def add_silver_metadata(df):

    return (
        df
        .withColumn(
            "_silver_processed_at",
            F.current_timestamp()
        )
        .withColumn(
            "_silver_processed_date",
            F.current_date()
        )
        .withColumn(
            "_processing_mode",
            F.lit(PROCESSING_MODE)
        )
    )

print("SILVER METADATA FUNCTION: DEFINED")

# COMMAND ----------

# MAGIC %md
# MAGIC Create a reusable Delta MERGE function

# COMMAND ----------

def merge_silver_records(dataset_name, df_clean):

    config = SILVER_CONFIG[dataset_name]

    target_table = config["silver_table"]
    primary_key = config["primary_key"]

    # Validate source key integrity

    key_metrics = df_clean.agg(
        F.count("*").alias("TotalRecords"),
        F.countDistinct(primary_key).alias("UniqueKeys")
    ).first()

    assert (
        key_metrics["TotalRecords"]
        == key_metrics["UniqueKeys"]
    ), f"Duplicate or null source keys: {dataset_name}"

    assert spark.catalog.tableExists(target_table), (
        f"Silver target does not exist: {target_table}"
    )

    delta_target = DeltaTable.forName(
        spark,
        target_table
    )

    target_columns = delta_target.toDF().columns

    assert set(target_columns) == set(df_clean.columns), (
        f"Silver schema mismatch: {dataset_name}"
    )

    df_source = df_clean.select(*target_columns)

    # Exclude processing metadata from change detection

    excluded_columns = {
        primary_key,
        "_silver_processed_at",
        "_silver_processed_date",
        "_processing_mode"
    }

    comparison_columns = [
        c for c in target_columns
        if c not in excluded_columns
    ]

    change_condition = " OR ".join(
        f"NOT (target.`{c}` <=> source.`{c}`)"
        for c in comparison_columns
    )

    merge_condition = (
        f"target.`{primary_key}` = source.`{primary_key}`"
    )

    (
        delta_target.alias("target")

        .merge(
            df_source.alias("source"),
            merge_condition
        )

        .whenMatchedUpdateAll(
            condition=change_condition
        )

        .whenNotMatchedInsertAll()

        .execute()
    )

    print(f"DELTA MERGE COMPLETED: {target_table}")

# COMMAND ----------

# MAGIC %md
# MAGIC Define Delta persistence function

# COMMAND ----------

def write_silver_outputs(
    dataset_name,
    df_clean,
    df_rejected,
    df_duplicates
):

    config = SILVER_CONFIG[dataset_name]

    assert PROCESSING_MODE in [
        "initial",
        "incremental"
    ], "Invalid processing mode"

    df_clean_output = add_silver_metadata(df_clean)

    df_rejected_output = add_silver_metadata(
        df_rejected
    )

    df_duplicate_output = add_silver_metadata(
        df_duplicates
    )

    # Clean Silver persistence

    if PROCESSING_MODE == "initial":

        (
            df_clean_output.write
            .format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .saveAsTable(config["silver_table"])
        )

        print(
            f"INITIAL LOAD: {config['silver_table']}"
        )

    else:

        expected_merge = get_expected_merge_counts(
            dataset_name,
            df_clean_output
        )

        previous_version = (
            DeltaTable.forName(
                spark,
                config["silver_table"]
            )
            .history(1)
            .first()["version"]
        )

        merge_silver_records(
            dataset_name,
            df_clean_output
        )

        actual_merge = get_silver_merge_metrics(
            dataset_name,
            previous_version
        )

        assert (
            actual_merge["InsertedRecords"]
            == expected_merge["PlannedInserts"]
        ), f"MERGE insert mismatch: {dataset_name}"

        assert (
            actual_merge["UpdatedRecords"]
            == expected_merge["PlannedUpdates"]
        ), f"MERGE update mismatch: {dataset_name}"

        assert actual_merge["DeletedRecords"] == 0, (
            f"Unexpected deletions: {dataset_name}"
        )

        print(
            f"Expected inserts: "
            f"{expected_merge['PlannedInserts']}"
        )

        print(
            f"Expected updates: "
            f"{expected_merge['PlannedUpdates']}"
        )

        print(
            f"Unchanged records: "
            f"{expected_merge['UnchangedRecords']}"
        )

        print(f"DYNAMIC MERGE VALIDATION: PASSED - {dataset_name}")

    # Persist current quarantine snapshots

    quarantine_outputs = {

        config["rejected_table"]:
            df_rejected_output,

        config["duplicate_table"]:
            df_duplicate_output
    }

    for target_table, df_output in quarantine_outputs.items():

        (
            df_output.write
            .format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .saveAsTable(target_table)
        )

        print(f"QUARANTINE PERSISTED: {target_table}")

    print(f"SILVER PERSISTENCE COMPLETED: {dataset_name}")

# COMMAND ----------

# MAGIC %md
# MAGIC Create a reusable MERGE monitoring function

# COMMAND ----------

def get_silver_merge_metrics(
    dataset_name,
    previous_version=None
):

    target_table = SILVER_CONFIG[
        dataset_name
    ]["silver_table"]

    history = (
        DeltaTable.forName(spark, target_table)
        .history(1)
        .first()
    )

    # Handle execution without a new Delta commit

    if (
        previous_version is not None
        and history["version"] == previous_version
    ):

        return {
            "Dataset": dataset_name,
            "DeltaVersion": history["version"],
            "Operation": "NO_CHANGE",
            "InsertedRecords": 0,
            "UpdatedRecords": 0,
            "DeletedRecords": 0,
            "SourceRecords": None
        }

    if previous_version is not None:

        assert history["version"] == previous_version + 1, (
            f"Unexpected Delta version: {target_table}"
        )

    assert history["operation"] == "MERGE", (
        f"Latest operation is not MERGE: {target_table}"
    )

    metrics = history["operationMetrics"]

    return {
        "Dataset": dataset_name,

        "DeltaVersion": history["version"],

        "Operation": history["operation"],

        "InsertedRecords": int(
            metrics["numTargetRowsInserted"]
        ),

        "UpdatedRecords": int(
            metrics["numTargetRowsUpdated"]
        ),

        "DeletedRecords": int(
            metrics["numTargetRowsDeleted"]
        ),

        "SourceRecords": int(
            metrics["numSourceRows"]
        )
    }


print("SILVER MERGE MONITORING FUNCTION: READY")

# COMMAND ----------

# MAGIC %md
# MAGIC Define reusable expected counts function

# COMMAND ----------

def get_expected_silver_counts(dataset_name):

    config = SILVER_CONFIG[dataset_name]

    primary_key = config["primary_key"]

    df_bronze = spark.table(
        config["bronze_table"]
    )

    bronze_metrics = df_bronze.agg(
        F.count("*").alias("BronzeRecords"),

        F.countDistinct(primary_key).alias(
            "UniqueRecords"
        ),

        F.count(
            F.when(
                F.col(primary_key).isNull(), 1
            )
        ).alias("NullKeys")

    ).first()

    assert bronze_metrics["NullKeys"] == 0, (
        f"Null Bronze primary keys: {dataset_name}"
    )

    bronze_records = bronze_metrics["BronzeRecords"]

    unique_records = bronze_metrics["UniqueRecords"]

    duplicate_records = (
        bronze_records - unique_records
    )

    return {
        "BronzeRecords": bronze_records,

        "UniqueRecords": unique_records,

        "DuplicateRecords": duplicate_records
    }


print("DYNAMIC SILVER COUNT FUNCTION: READY")

# COMMAND ----------

# MAGIC %md
# MAGIC Calculate expected MERGE operations

# COMMAND ----------

def get_expected_merge_counts(dataset_name, df_clean):

    config = SILVER_CONFIG[dataset_name]

    primary_key = config["primary_key"]
    target_table = config["silver_table"]

    df_target = spark.table(target_table)

    # Identify new business keys

    expected_inserts = (
        df_clean.select(primary_key)
        .join(
            df_target.select(primary_key),
            primary_key,
            "left_anti"
        )
        .count()
    )

    # Use the same comparison rules as the MERGE

    excluded_columns = {
        primary_key,
        "_silver_processed_at",
        "_silver_processed_date",
        "_processing_mode"
    }

    comparison_columns = [
        c for c in df_target.columns
        if c not in excluded_columns
    ]

    change_condition = " OR ".join(
        f"NOT (target.`{c}` <=> source.`{c}`)"
        for c in comparison_columns
    )

    # Identify changed existing records

    expected_updates = (
        df_target.alias("target")
        .join(
            df_clean.alias("source"),
            primary_key,
            "inner"
        )
        .filter(F.expr(change_condition))
        .count()
    )

    expected_unchanged = (
        df_clean.count()
        - expected_inserts
        - expected_updates
    )

    return {
        "PlannedInserts": expected_inserts,
        "PlannedUpdates": expected_updates,
        "UnchangedRecords": expected_unchanged
    }


print("DYNAMIC MERGE EXPECTATION FUNCTION: READY")

# COMMAND ----------

merge_expectation_results = []

for dataset_name, config in SILVER_CONFIG.items():

    df_current = spark.table(
        config["silver_table"]
    )

    metrics = get_expected_merge_counts(
        dataset_name,
        df_current
    )

    merge_expectation_results.append((
        dataset_name,
        metrics["PlannedInserts"],
        metrics["PlannedUpdates"],
        metrics["UnchangedRecords"]
    ))

df_merge_expectations = spark.createDataFrame(
    merge_expectation_results,
    [
        "Dataset",
        "ExpectedInserts",
        "ExpectedUpdates",
        "UnchangedRecords"
    ]
)

display(df_merge_expectations)

assert df_merge_expectations.filter(
    (F.col("ExpectedInserts") != 0)
    | (F.col("ExpectedUpdates") != 0)
).count() == 0

print("DYNAMIC MERGE EXPECTATIONS: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Define Silver reconciliation function

# COMMAND ----------

def reconcile_silver(dataset_name):

    config = SILVER_CONFIG[dataset_name]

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

    accounted_records = (
        clean_count +
        rejected_count +
        duplicate_count
    )

    difference = bronze_count - accounted_records

    result = [(
        dataset_name,
        bronze_count,
        clean_count,
        rejected_count,
        duplicate_count,
        accounted_records,
        difference,
        "PASSED" if difference == 0 else "FAILED"
    )]

    df_result = spark.createDataFrame(
        result,
        [
            "Dataset",
            "BronzeRecords",
            "CleanRecords",
            "RejectedRecords",
            "DuplicateRecords",
            "AccountedRecords",
            "Difference",
            "Status"
        ]
    )

    display(df_result)

    assert difference == 0, (
        f"Silver reconciliation failed: {dataset_name}"
    )

    print(
        f"{dataset_name.upper()} "
        "SILVER RECONCILIATION: PASSED"
    )

    return df_result

print("SILVER RECONCILIATION FUNCTION: DEFINED")

# COMMAND ----------

# MAGIC %md
# MAGIC Test the reusable functions

# COMMAND ----------

test_data = [
    ("TEST001", " male "),
    ("TEST002", " FEMALE "),
    ("TEST003", "unknown"),
    ("TEST004", ""),
    ("TEST005", "INVALID")
]

df_test = spark.createDataFrame(
    test_data,
    ["PatientID", "Gender"]
)

df_test = standardise_text(
    df_test,
    ["Gender"]
)

df_test = standardise_empty_strings(
    df_test,
    ["Gender"]
)

test_rules = [
    (
        "Missing gender",
        F.col("Gender").isNull()
    ),
    (
        "Invalid gender",
        F.col("Gender").isNotNull() &
        ~F.col("Gender").isin(VALID_GENDERS)
    )
]

df_test_clean, df_test_rejected = (
    apply_quality_rules(df_test, test_rules)
)

display(df_test_clean)

display(df_test_rejected)

assert df_test_clean.count() == 3

assert df_test_rejected.count() == 2

print("STANDARDISATION TEST: PASSED")
print("QUALITY RULE ENGINE TEST: PASSED")

print("\nSILVER UTILITY FUNCTIONS: READY")

# COMMAND ----------

# MAGIC %md
# MAGIC Verify Incremental Utility Readiness

# COMMAND ----------

assert PROCESSING_MODE == "incremental", (
    "Processing mode must be incremental"
)

assert callable(merge_silver_records)

assert callable(write_silver_outputs)

assert callable(get_silver_merge_metrics)

assert callable(reconcile_silver)

print(f"Processing mode: {PROCESSING_MODE}")

print("DELTA MERGE FUNCTION: READY")
print("SILVER PERSISTENCE FUNCTION: READY")
print("DELTA MERGE MONITORING: READY")
print("SILVER RECONCILIATION FUNCTION: READY")

print("INCREMENTAL SILVER UTILITIES: READY")