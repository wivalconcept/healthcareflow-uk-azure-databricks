# Databricks notebook source
# MAGIC %md
# MAGIC Load Bronze Configuration

# COMMAND ----------

# MAGIC %run ./00_Bronze_Configuration

# COMMAND ----------

# MAGIC %md
# MAGIC Define Autoloader reader

# COMMAND ----------

def create_autoloader_stream(dataset_name):

    config = BRONZE_CONFIG[dataset_name]

    reader = (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", config["format"])
        .option("cloudFiles.schemaLocation", config["schema_path"])
        .option("cloudFiles.schemaEvolutionMode", "rescue")
        .option("cloudFiles.includeExistingFiles", "true")
        .option("cloudFiles.useNotifications", "false")
        .option("cloudFiles.useManagedFileEvents", "false")
        .option("recursiveFileLookup", "true")
        .option("pathGlobFilter", f"*.{config['format']}")
        .option("rescuedDataColumn", "_rescued_data")
        .schema(config["schema"])
    )

    if config["format"] == "csv":

        reader = (
            reader
            .option("header", "true")
            .option("dateFormat", "yyyy-MM-dd")
            .option("timestampFormat", "yyyy-MM-dd HH:mm:ss")
            .option("ignoreLeadingWhiteSpace", "false")
            .option("ignoreTrailingWhiteSpace", "false")
        )

    elif config["format"] == "json":

        reader = (
            reader
            .option("multiLine", "false")
            .option(
                "timestampFormat",
                "yyyy-MM-dd'T'HH:mm:ssXXX"
            )
        )

    return reader.load(config["source_path"])

print("AUTO LOADER READER: DEFINED")

# COMMAND ----------

# MAGIC %md
# MAGIC Add ingestion metadata

# COMMAND ----------

def add_bronze_metadata(df):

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

print("BRONZE METADATA FUNCTION: DEFINED")

# COMMAND ----------

# MAGIC %md
# MAGIC Define bronze ingestion engine

# COMMAND ----------

def ingest_to_bronze(dataset_name):

    config = BRONZE_CONFIG[dataset_name]

    print(f"\nProcessing: {dataset_name}")
    print(f"Source: {config['source_path']}")
    print(f"Target: {config['target_table']}")

    df_stream = create_autoloader_stream(dataset_name)

    df_bronze = add_bronze_metadata(df_stream)

    query = (
        df_bronze.writeStream
        .format("delta")
        .outputMode("append")
        .option(
            "checkpointLocation",
            config["checkpoint_path"]
        )
        .trigger(availableNow=True)
        .toTable(config["target_table"])
    )

    query.awaitTermination()

    actual_count = (
        spark.table(config["target_table"])
        .count()
    )

    print(f"Total Bronze records: {actual_count:,}")
    print(f"{dataset_name.upper()} INGESTION: COMPLETED")

    return actual_count

print("BRONZE INGESTION ENGINE: READY")

# COMMAND ----------

# MAGIC %md
# MAGIC Dynamic Bronze execution

# COMMAND ----------

bronze_execution_results = []

for dataset_name, config in BRONZE_CONFIG.items():

    target_table = config["target_table"]

    before_count = (
        spark.table(target_table).count()
        if spark.catalog.tableExists(target_table)
        else 0
    )

    ingest_to_bronze(dataset_name)

    after_count = spark.table(target_table).count()

    new_records = after_count - before_count

    assert new_records >= 0, (
        f"Unexpected record loss: {dataset_name}"
    )

    bronze_execution_results.append((
        dataset_name,
        before_count,
        after_count,
        new_records,
        "PASSED"
    ))

df_bronze_execution = spark.createDataFrame(
    bronze_execution_results,
    [
        "Dataset",
        "PreviousRecords",
        "CurrentRecords",
        "NewRecords",
        "ExecutionStatus"
    ]
)

display(df_bronze_execution)

print("DYNAMIC BRONZE INGESTION: PASSED")