# Databricks notebook source
# MAGIC %md
# MAGIC Load Configuaration

# COMMAND ----------

# MAGIC %run ./00_Incremental_Configuration

# COMMAND ----------

# MAGIC %md
# MAGIC Pre-ingestion file validation

# COMMAND ----------

file_validation_results = []

for dataset_name, config in INCREMENTAL_CONFIG.items():

    expected_filename = (
        f"{dataset_name}_{BATCH_ID}.{config['format']}"
    )

    upstream_files = [
        f.name
        for f in dbutils.fs.ls(config["upstream_path"])
        if not f.isDir()
    ]

    landing_files = [
        f.name
        for f in dbutils.fs.ls(config["landing_path"])
        if not f.isDir()
    ]

    source_ready = upstream_files == [expected_filename]

    landing_empty = len(landing_files) == 0

    status = (
        "PASSED"
        if source_ready and landing_empty
        else "FAILED"
    )

    file_validation_results.append((
        dataset_name,
        expected_filename,
        len(upstream_files),
        len(landing_files),
        status
    ))

df_pre_ingestion_validation = spark.createDataFrame(
    file_validation_results,
    [
        "Dataset",
        "ExpectedFilename",
        "UpstreamFiles",
        "LandingFiles",
        "ValidationStatus"
    ]
)

display(df_pre_ingestion_validation)

assert (
    df_pre_ingestion_validation
    .filter(F.col("ValidationStatus") != "PASSED")
    .count() == 0
), "Unexpected source or landing files detected"

print("INCREMENTAL SOURCE FILES: VERIFIED")
print("INCREMENTAL LANDING DIRECTORIES: EMPTY")
print("APPROVED FOR ADF INGESTION")

# COMMAND ----------

# MAGIC %md
# MAGIC Validate incremental landing files

# COMMAND ----------

landing_validation_results = []

for dataset_name, config in INCREMENTAL_CONFIG.items():

    expected_filename = (
        f"{dataset_name}_{BATCH_ID}.{config['format']}"
    )

    upstream_files = {
        f.name: f.size
        for f in dbutils.fs.ls(config["upstream_path"])
        if not f.isDir()
    }

    landing_files = {
        f.name: f.size
        for f in dbutils.fs.ls(config["landing_path"])
        if not f.isDir()
    }

    source_exists = expected_filename in upstream_files

    landing_exists = expected_filename in landing_files

    source_size = upstream_files.get(expected_filename, 0)

    landing_size = landing_files.get(expected_filename, 0)

    size_matches = source_size == landing_size

    status = (
        "PASSED"
        if source_exists
        and landing_exists
        and size_matches
        and source_size > 0
        and set(landing_files) == {expected_filename}
        else "FAILED"
    )

    landing_validation_results.append((
        dataset_name,
        expected_filename,
        source_size,
        landing_size,
        status
    ))

df_landing_file_validation = spark.createDataFrame(
    landing_validation_results,
    [
        "Dataset",
        "Filename",
        "UpstreamBytes",
        "LandingBytes",
        "ValidationStatus"
    ]
)

display(df_landing_file_validation)

assert len(landing_validation_results) == len(
    INCREMENTAL_CONFIG
)

assert (
    df_landing_file_validation
    .filter(F.col("ValidationStatus") != "PASSED")
    .count() == 0
), "Incremental landing file validation failed"

print("INCREMENTAL LANDING FILE VALIDATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Load source schemas dynamically

# COMMAND ----------

for dataset_name, config in INCREMENTAL_CONFIG.items():

    df_bronze = spark.table(config["bronze_table"])

    source_columns = [
        c for c in df_bronze.columns
        if not c.startswith("_")
    ]

    config["schema"] = (
        df_bronze.select(*source_columns).schema
    )

    print(
        f"{dataset_name}: "
        f"{len(source_columns)} source columns"
    )

print("INCREMENTAL SOURCE SCHEMAS: LOADED")

# COMMAND ----------

# MAGIC %md
# MAGIC Create a reusable file reader

# COMMAND ----------

def read_incremental_file(dataset_name, directory_path):

    config = INCREMENTAL_CONFIG[dataset_name]

    file_format = config["format"]

    filename = f"{dataset_name}_{BATCH_ID}.{file_format}"

    file_path = f"{directory_path}/{filename}"

    reader = (
        spark.read
        .format(file_format)
        .schema(config["schema"])
        .option("mode", "FAILFAST")
    )

    if file_format == "csv":

        reader = (
            reader
            .option("header", "true")
            .option("dateFormat", "yyyy-MM-dd")
            .option(
                "timestampFormat",
                "yyyy-MM-dd HH:mm:ss"
            )
            .option("ignoreLeadingWhiteSpace", "false")
            .option("ignoreTrailingWhiteSpace", "false")
        )

    elif file_format == "json":

        reader = (
            reader
            .option("multiLine", "false")
            .option(
                "timestampFormat",
                "yyyy-MM-dd'T'HH:mm:ssXXX"
            )
        )

    return reader.load(file_path)


print("INCREMENTAL FILE READER: READY")

# COMMAND ----------

# MAGIC %md
# MAGIC Record-level landing reconciliation

# COMMAND ----------

reconciliation_results = []

for dataset_name, config in INCREMENTAL_CONFIG.items():

    df_upstream = read_incremental_file(
        dataset_name,
        config["upstream_path"]
    )

    df_landing = read_incremental_file(
        dataset_name,
        config["landing_path"]
    )

    expected_count = config["incremental_records"]

    upstream_count = df_upstream.count()

    landing_count = df_landing.count()

    missing_records = (
        df_upstream.exceptAll(df_landing).count()
    )

    unexpected_records = (
        df_landing.exceptAll(df_upstream).count()
    )

    status = (
        "PASSED"
        if upstream_count == expected_count
        and landing_count == expected_count
        and missing_records == 0
        and unexpected_records == 0
        else "FAILED"
    )

    reconciliation_results.append((
        dataset_name,
        expected_count,
        upstream_count,
        landing_count,
        missing_records,
        unexpected_records,
        status
    ))

df_incremental_landing_reconciliation = (
    spark.createDataFrame(
        reconciliation_results,
        [
            "Dataset",
            "ExpectedRecords",
            "UpstreamRecords",
            "LandingRecords",
            "MissingRecords",
            "UnexpectedRecords",
            "ValidationStatus"
        ]
    )
)

display(df_incremental_landing_reconciliation)

assert (
    df_incremental_landing_reconciliation
    .filter(F.col("ValidationStatus") != "PASSED")
    .count() == 0
)

print("INCREMENTAL LANDING RECONCILIATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Create incremental Auto Loader function

# COMMAND ----------

def create_incremental_autoloader(dataset_name):

    config = INCREMENTAL_CONFIG[dataset_name]

    file_format = config["format"]

    source_path = f"{SOURCE_PATH}/{dataset_name}"

    reader = (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", file_format)
        .option(
            "cloudFiles.schemaLocation",
            config["schema_path"]
        )
        .option("cloudFiles.schemaEvolutionMode", "rescue")
        .option("cloudFiles.includeExistingFiles", "true")
        .option("cloudFiles.useNotifications", "false")
        .option("cloudFiles.useManagedFileEvents", "false")
        .option("recursiveFileLookup", "true")
        .option("pathGlobFilter", f"*.{file_format}")
        .option("rescuedDataColumn", "_rescued_data")
        .schema(config["schema"])
    )

    if file_format == "csv":

        reader = (
            reader
            .option("header", "true")
            .option("dateFormat", "yyyy-MM-dd")
            .option(
                "timestampFormat",
                "yyyy-MM-dd HH:mm:ss"
            )
            .option("ignoreLeadingWhiteSpace", "false")
            .option("ignoreTrailingWhiteSpace", "false")
        )

    elif file_format == "json":

        reader = (
            reader
            .option("multiLine", "false")
            .option(
                "timestampFormat",
                "yyyy-MM-dd'T'HH:mm:ssXXX"
            )
        )

    return reader.load(source_path)


print("INCREMENTAL AUTO LOADER FUNCTION: READY")

# COMMAND ----------

# MAGIC %md
# MAGIC Add Bronze metadata

# COMMAND ----------

def add_incremental_bronze_metadata(df):

    return (
        df

        .withColumn(
            "_source_file",
            F.col("_metadata.file_name")
        )

        .withColumn(
            "_source_path",
            F.col("_metadata.file_path")
        )

        .withColumn(
            "_source_file_size",
            F.col("_metadata.file_size")
        )

        .withColumn(
            "_source_modified_at",
            F.col("_metadata.file_modification_time")
        )

        .withColumn(
            "_ingestion_timestamp",
            F.current_timestamp()
        )

        .withColumn(
            "_ingestion_date",
            F.current_date()
        )
    )


print("BRONZE METADATA FUNCTION: READY")

# COMMAND ----------

# MAGIC %md
# MAGIC Create incremental ingestion function

# COMMAND ----------

def ingest_incremental_bronze(dataset_name):

    config = INCREMENTAL_CONFIG[dataset_name]

    df_stream = create_incremental_autoloader(
        dataset_name
    )

    df_stream = add_incremental_bronze_metadata(
        df_stream
    )

    query = (
        df_stream.writeStream
        .format("delta")
        .outputMode("append")
        .option(
            "checkpointLocation",
            config["checkpoint_path"]
        )
        .trigger(availableNow=True)
        .toTable(config["bronze_table"])
    )

    query.awaitTermination()

    actual_count = spark.table(
        config["bronze_table"]
    ).count()

    print(f"{dataset_name}: {actual_count} Bronze records")

    return actual_count


print("INCREMENTAL BRONZE INGESTION FUNCTION: READY")

# COMMAND ----------

# MAGIC %md
# MAGIC Execute incremental Bronze ingestion

# COMMAND ----------

incremental_bronze_results = []

for dataset_name, config in INCREMENTAL_CONFIG.items():

    actual_count = ingest_incremental_bronze(
        dataset_name
    )

    expected_count = config["expected_bronze_count"]

    status = (
        "PASSED"
        if actual_count == expected_count
        else "FAILED"
    )

    incremental_bronze_results.append((
        dataset_name,
        config["initial_bronze_count"],
        config["incremental_records"],
        expected_count,
        actual_count,
        status
    ))

    assert status == "PASSED", (
        f"Bronze count mismatch for {dataset_name}"
    )

df_incremental_bronze_results = spark.createDataFrame(
    incremental_bronze_results,
    [
        "Dataset",
        "InitialRecords",
        "IncrementalRecords",
        "ExpectedBronzeRecords",
        "ActualBronzeRecords",
        "ValidationStatus"
    ]
)

display(df_incremental_bronze_results)

print("INCREMENTAL BRONZE INGESTION: COMPLETED")

# COMMAND ----------

# MAGIC %md
# MAGIC Validate incremental Bronze records

# COMMAND ----------

bronze_validation_results = []

for dataset_name, config in INCREMENTAL_CONFIG.items():

    expected_filename = (
        f"{dataset_name}_{BATCH_ID}.{config['format']}"
    )

    df_bronze = spark.table(config["bronze_table"])

    df_batch = df_bronze.filter(
        F.col("_source_file") == expected_filename
    )

    metrics = df_batch.agg(

        F.count("*").alias("BatchRecords"),

        F.countDistinct(
            config["primary_key"]
        ).alias("UniqueBatchKeys"),

        F.count(
            F.when(
                F.col(config["primary_key"]).isNull(),
                1
            )
        ).alias("NullKeys"),

        F.count(
            F.when(
                F.col("_rescued_data").isNotNull(),
                1
            )
        ).alias("RescuedRecords")

    ).first()

    expected_count = config["incremental_records"]

    source_columns = config["schema"].fieldNames()

    df_landing = read_incremental_file(
        dataset_name,
        config["landing_path"]
    )

    df_batch_source = df_batch.select(*source_columns)

    missing_records = (
        df_landing.exceptAll(df_batch_source).count()
    )

    unexpected_records = (
        df_batch_source.exceptAll(df_landing).count()
    )

    status = (
        "PASSED"
        if metrics["BatchRecords"] == expected_count
        and metrics["UniqueBatchKeys"] == expected_count
        and metrics["NullKeys"] == 0
        and metrics["RescuedRecords"] == 0
        and missing_records == 0
        and unexpected_records == 0
        else "FAILED"
    )

    bronze_validation_results.append((
        dataset_name,
        expected_count,
        metrics["BatchRecords"],
        metrics["UniqueBatchKeys"],
        metrics["NullKeys"],
        metrics["RescuedRecords"],
        missing_records,
        unexpected_records,
        status
    ))

df_incremental_bronze_validation = spark.createDataFrame(
    bronze_validation_results,
    [
        "Dataset",
        "ExpectedBatchRecords",
        "ActualBatchRecords",
        "UniqueBatchKeys",
        "NullKeys",
        "RescuedRecords",
        "MissingRecords",
        "UnexpectedRecords",
        "ValidationStatus"
    ]
)

display(df_incremental_bronze_validation)

assert (
    df_incremental_bronze_validation
    .filter(F.col("ValidationStatus") != "PASSED")
    .count() == 0
)

print("INCREMENTAL BRONZE VALIDATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Test checkpoint replay protection

# COMMAND ----------

replay_validation_results = []

for dataset_name, config in INCREMENTAL_CONFIG.items():

    before_count = spark.table(
        config["bronze_table"]
    ).count()

    expected_count = config["expected_bronze_count"]

    assert before_count == expected_count, (
        f"Unexpected baseline count for {dataset_name}"
    )

    # Replay ingestion using the existing checkpoint

    after_count = ingest_incremental_bronze(
        dataset_name
    )

    additional_records = after_count - before_count

    status = (
        "PASSED"
        if additional_records == 0
        and after_count == expected_count
        else "FAILED"
    )

    replay_validation_results.append((
        dataset_name,
        before_count,
        after_count,
        additional_records,
        status
    ))

df_bronze_replay_validation = spark.createDataFrame(
    replay_validation_results,
    [
        "Dataset",
        "BeforeReplay",
        "AfterReplay",
        "AdditionalRecords",
        "ValidationStatus"
    ]
)

display(df_bronze_replay_validation)

assert (
    df_bronze_replay_validation
    .filter(F.col("ValidationStatus") != "PASSED")
    .count() == 0
), "Bronze replay protection failed"

print("BRONZE CHECKPOINT REPLAY PROTECTION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Validate business keys and superseded records

# COMMAND ----------

bronze_key_results = []

for dataset_name, config in INCREMENTAL_CONFIG.items():

    primary_key = config["primary_key"]

    df_bronze = spark.table(
        config["bronze_table"]
    )

    metrics = df_bronze.agg(

        F.count("*").alias("TotalRecords"),

        F.countDistinct(primary_key).alias("UniqueKeys"),

        F.count(
            F.when(F.col(primary_key).isNull(), 1)
        ).alias("NullKeys")

    ).first()

    expected_unique_keys = (
        DATASETS[dataset_name]["records"]
        + config["new_records"]
    )

    expected_superseded = (
        INITIAL_DUPLICATE_COUNTS[dataset_name]
        + config["updated_records"]
    )

    actual_superseded = (
        metrics["TotalRecords"]
        - metrics["UniqueKeys"]
    )

    status = (
        "PASSED"
        if metrics["UniqueKeys"] == expected_unique_keys
        and actual_superseded == expected_superseded
        and metrics["NullKeys"] == 0
        else "FAILED"
    )

    bronze_key_results.append((
        dataset_name,
        metrics["TotalRecords"],
        expected_unique_keys,
        metrics["UniqueKeys"],
        expected_superseded,
        actual_superseded,
        metrics["NullKeys"],
        status
    ))

df_bronze_key_validation = spark.createDataFrame(
    bronze_key_results,
    [
        "Dataset",
        "TotalRecords",
        "ExpectedUniqueKeys",
        "ActualUniqueKeys",
        "ExpectedDuplicateOrSuperseded",
        "ActualDuplicateOrSuperseded",
        "NullKeys",
        "ValidationStatus"
    ]
)

display(df_bronze_key_validation)

assert (
    df_bronze_key_validation
    .filter(F.col("ValidationStatus") != "PASSED")
    .count() == 0
)

print("BRONZE BUSINESS KEY VALIDATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Persist incremental Bronze audit results

# COMMAND ----------

bronze_audit_tables = {

    "incremental_landing_file_validation":
        df_landing_file_validation,

    "incremental_landing_reconciliation":
        df_incremental_landing_reconciliation,

    "incremental_bronze_results":
        df_incremental_bronze_results,

    "incremental_bronze_validation":
        df_incremental_bronze_validation,

    "incremental_bronze_replay_validation":
        df_bronze_replay_validation,

    "incremental_bronze_key_validation":
        df_bronze_key_validation
}

for table_name, df_audit in bronze_audit_tables.items():

    target_table = f"{AUDIT_DATABASE}.{table_name}"

    df_audit_output = (
        df_audit

        .withColumn(
            "BatchID",
            F.lit(BATCH_ID)
        )

        .withColumn(
            "AuditTimestamp",
            F.current_timestamp()
        )

        .withColumn(
            "ProcessingMode",
            F.lit(PROCESSING_MODE)
        )
    )

    (
        df_audit_output.write

        .format("delta")

        .mode("overwrite")

        .option("overwriteSchema", "true")

        .saveAsTable(target_table)
    )

    print(f"Audit table persisted: {target_table}")

print(
    f"Audit tables persisted: {len(bronze_audit_tables)}"
)

print("INCREMENTAL BRONZE AUDIT PERSISTENCE: COMPLETED")