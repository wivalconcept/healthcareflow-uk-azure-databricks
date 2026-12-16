# Databricks notebook source
# MAGIC %md
# MAGIC Load project configuration

# COMMAND ----------

# MAGIC %run ../00_Configuration/00_Project_Configuration

# COMMAND ----------

# MAGIC %md
# MAGIC Configure the new batch

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql import Window
from datetime import date, datetime

BATCH_ID = "BATCH_003"

BATCH_FOLDER = "batch_003"

REFERENCE_DATE = date(2026, 11, 30)

UPSTREAM_PATH = (
    f"/Volumes/{CATALOG_NAME}/{RAW_SCHEMA}/upstream_files"
)

BRONZE_DATABASE = f"{CATALOG_NAME}.{BRONZE_SCHEMA}"

SILVER_DATABASE = f"{CATALOG_NAME}.{SILVER_SCHEMA}"

BATCH_003_COUNTS = {
    "patients": 50,
    "hospitals": 1,
    "practitioners": 10,
    "appointments": 500,
    "admissions": 250,
    "waiting_lists": 100
}

assert sum(BATCH_003_COUNTS.values()) == 911

for dataset_name, record_count in BATCH_003_COUNTS.items():

    print(f"{dataset_name}: {record_count}")

print("=" * 50)

print("Batch ID:", BATCH_ID)

print("Total planned records:", sum(BATCH_003_COUNTS.values()))

print("BATCH_003 CONFIGURATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Prepare upstream directories

# COMMAND ----------

for dataset_name in BATCH_003_COUNTS:

    batch_path = (
        f"{UPSTREAM_PATH}/{dataset_name}/{BATCH_FOLDER}"
    )

    dbutils.fs.mkdirs(batch_path)

    assert len(dbutils.fs.ls(batch_path)) == 0, (
        f"Batch directory is not empty: {batch_path}"
    )

    print(f"Ready: {batch_path}")

print("BATCH_003 UPSTREAM DIRECTORIES: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Load Bronze schemas and valid source records

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window

def get_valid_source_records(dataset_name):

    primary_key = DATASETS[dataset_name]["primary_key"]

    df_bronze = spark.table(
        f"{BRONZE_DATABASE}.{dataset_name}"
    )

    df_valid_keys = (
        spark.table(
            f"{SILVER_DATABASE}.{dataset_name}"
        )
        .select(primary_key)
        .distinct()
    )

    source_columns = [
        column for column in df_bronze.columns
        if not column.startswith("_")
    ]

    latest_record_window = (
        Window.partitionBy(primary_key)
        .orderBy(
            F.col("LastUpdated").desc_nulls_last(),
            F.col("_ingestion_timestamp").desc_nulls_last(),
            F.col("_source_path").desc_nulls_last()
        )
    )

    df_source = (
        df_bronze
        .join(df_valid_keys, primary_key, "inner")
        .withColumn(
            "_row_number",
            F.row_number().over(latest_record_window)
        )
        .filter(F.col("_row_number") == 1)
        .select(*source_columns)
    )

    return df_source


valid_sources = {}

for dataset_name in BATCH_003_COUNTS:

    valid_sources[dataset_name] = (
        get_valid_source_records(dataset_name)
    )

    print(
        dataset_name,
        valid_sources[dataset_name].count()
    )

print("VALID SOURCE TEMPLATES: LOADED")

# COMMAND ----------

# MAGIC %md
# MAGIC Create reusable primary key generation function

# COMMAND ----------

ID_CONFIGURATION = {

    "patients": ("PAT", 7),

    "hospitals": ("HOSP", 4),

    "practitioners": ("PRAC", 6),

    "appointments": ("APT", 8),

    "admissions": ("ADM", 8),

    "waiting_lists": ("REF", 8)
}


def generate_new_records(dataset_name):

    primary_key = DATASETS[dataset_name]["primary_key"]

    prefix, width = ID_CONFIGURATION[dataset_name]

    record_count = BATCH_003_COUNTS[dataset_name]

    df_existing = spark.table(
        f"{BRONZE_DATABASE}.{dataset_name}"
    )

    max_id = (
        df_existing
        .select(
            F.regexp_extract(
                F.col(primary_key),
                r"(\d+)$",
                1
            )
            .cast("long")
            .alias("NumericID")
        )
        .agg(F.max("NumericID"))
        .first()[0]
    )

    assert max_id is not None

    df_templates = (
        valid_sources[dataset_name]
        .orderBy(primary_key)
        .limit(record_count)
    )

    row_window = Window.orderBy(primary_key)

    df_new = (
        df_templates
        .withColumn(
            "_sequence",
            F.row_number().over(row_window)
        )
        .withColumn(
            primary_key,
            F.concat(
                F.lit(prefix),
                F.lpad(
                    (
                        F.col("_sequence") + F.lit(max_id)
                    ).cast("string"),
                    width,
                    "0"
                )
            )
        )
        .drop("_sequence")
    )

    assert df_new.count() == record_count

    assert (
        df_new.select(primary_key).distinct().count()
        == record_count
    )

    assert (
        df_new.select(primary_key)
        .join(
            df_existing.select(primary_key).distinct(),
            primary_key,
            "inner"
        )
        .count() == 0
    ), "Primary key collision detected"

    return df_new


print("DYNAMIC RECORD GENERATION FUNCTION: READY")

# COMMAND ----------

# MAGIC %md
# MAGIC Generate all six datasets

# COMMAND ----------

batch_003_dataframes = {}

batch_generation_results = []

for dataset_name, expected_count in BATCH_003_COUNTS.items():

    df_new = generate_new_records(dataset_name)

    batch_003_dataframes[dataset_name] = df_new

    actual_count = df_new.count()

    batch_generation_results.append(
        (
            dataset_name,
            expected_count,
            actual_count,
            "PASSED"
        )
    )

df_batch_generation = spark.createDataFrame(
    batch_generation_results,
    [
        "Dataset",
        "ExpectedRecords",
        "GeneratedRecords",
        "ValidationStatus"
    ]
)

display(df_batch_generation)

total_generated = sum(
    row["GeneratedRecords"]
    for row in df_batch_generation.collect()
)

assert total_generated == 911

print("Total generated records:", total_generated)

print("BATCH_003 RECORD GENERATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Validate foreign key relationships

# COMMAND ----------

foreign_key_rules = [

    ("practitioners", "HospitalID", "hospitals"),

    ("appointments", "PatientID", "patients"),
    ("appointments", "HospitalID", "hospitals"),
    ("appointments", "PractitionerID", "practitioners"),

    ("admissions", "PatientID", "patients"),
    ("admissions", "HospitalID", "hospitals"),
    ("admissions", "PractitionerID", "practitioners"),

    ("waiting_lists", "PatientID", "patients"),
    ("waiting_lists", "HospitalID", "hospitals")
]

fk_validation_results = []

for dataset_name, foreign_key, reference_dataset in foreign_key_rules:

    df_source = batch_003_dataframes[dataset_name]

    df_reference = (
        spark.table(
            f"{SILVER_DATABASE}.{reference_dataset}"
        )
        .select(foreign_key)
        .unionByName(
            batch_003_dataframes[reference_dataset]
            .select(foreign_key)
        )
        .distinct()
    )

    invalid_count = (
        df_source
        .join(
            df_reference,
            foreign_key,
            "left_anti"
        )
        .count()
    )

    fk_validation_results.append(
        (
            dataset_name,
            foreign_key,
            reference_dataset,
            invalid_count,
            "PASSED" if invalid_count == 0 else "FAILED"
        )
    )

df_batch_fk_validation = spark.createDataFrame(
    fk_validation_results,
    [
        "Dataset",
        "ForeignKey",
        "ReferenceDataset",
        "InvalidRecords",
        "ValidationStatus"
    ]
)

display(df_batch_fk_validation)

assert df_batch_fk_validation.count() == 9

assert (
    df_batch_fk_validation
    .filter(F.col("ValidationStatus") != "PASSED")
    .count() == 0
)

print("BATCH_003 FOREIGN KEY VALIDATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Write source files to upstream storage

# COMMAND ----------

batch_write_results = []

for dataset_name, df_new in batch_003_dataframes.items():

    file_format = DATASETS[dataset_name]["format"]

    target_path = (
        f"{UPSTREAM_PATH}/{dataset_name}/{BATCH_FOLDER}"
    )

    assert len(dbutils.fs.ls(target_path)) == 0, (
        f"Target directory is not empty: {target_path}"
    )

    writer = (
        df_new.coalesce(1)
        .write
        .format(file_format)
        .mode("append")
    )

    if file_format == "csv":

        writer = (
            writer
            .option("header", "true")
            .option("dateFormat", "yyyy-MM-dd")
            .option("timestampFormat", "yyyy-MM-dd HH:mm:ss")
            .option("ignoreLeadingWhiteSpace", "false")
            .option("ignoreTrailingWhiteSpace", "false")
        )

    elif file_format == "json":

        writer = (
            writer
            .option("ignoreNullFields", "false")
            .option(
                "timestampFormat",
                "yyyy-MM-dd'T'HH:mm:ssXXX"
            )
        )

    elif file_format == "parquet":

        writer = writer.option("compression", "snappy")

    writer.save(target_path)

    source_files = [
        file.name
        for file in dbutils.fs.ls(target_path)
        if file.name.endswith(f".{file_format}")
    ]

    assert len(source_files) == 1, (
        f"Unexpected file count: {dataset_name}"
    )

    batch_write_results.append(
        (
            dataset_name,
            file_format,
            len(source_files),
            target_path,
            "PASSED"
        )
    )

df_batch_write_results = spark.createDataFrame(
    batch_write_results,
    [
        "Dataset",
        "FileFormat",
        "SourceFiles",
        "UpstreamPath",
        "WriteStatus"
    ]
)

display(df_batch_write_results)

print("BATCH_003 UPSTREAM WRITE: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Read back and validate persisted records

# COMMAND ----------

batch_storage_results = []

for dataset_name, df_original in batch_003_dataframes.items():

    file_format = DATASETS[dataset_name]["format"]

    source_path = (
        f"{UPSTREAM_PATH}/{dataset_name}/{BATCH_FOLDER}"
    )

    reader = (
        spark.read
        .format(file_format)
        .schema(df_original.schema)
        .option("mode", "FAILFAST")
        .option("pathGlobFilter", f"*.{file_format}")
    )

    if file_format == "csv":

        reader = (
            reader
            .option("header", "true")
            .option("dateFormat", "yyyy-MM-dd")
            .option("timestampFormat", "yyyy-MM-dd HH:mm:ss")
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

    df_readback = reader.load(source_path)

    expected_count = BATCH_003_COUNTS[dataset_name]

    actual_count = df_readback.count()

    missing_records = (
        df_original.exceptAll(df_readback).count()
    )

    unexpected_records = (
        df_readback.exceptAll(df_original).count()
    )

    status = (
        "PASSED"
        if actual_count == expected_count
        and missing_records == 0
        and unexpected_records == 0
        else "FAILED"
    )

    batch_storage_results.append(
        (
            dataset_name,
            expected_count,
            actual_count,
            missing_records,
            unexpected_records,
            status
        )
    )

df_batch_storage_validation = spark.createDataFrame(
    batch_storage_results,
    [
        "Dataset",
        "ExpectedRecords",
        "PersistedRecords",
        "MissingRecords",
        "UnexpectedRecords",
        "ValidationStatus"
    ]
)

display(df_batch_storage_validation)

assert df_batch_storage_validation.count() == 6

assert (
    df_batch_storage_validation
    .filter(F.col("ValidationStatus") != "PASSED")
    .count() == 0
)

print("=" * 55)
print("BATCH_003 STORAGE VALIDATION: PASSED")
print("TOTAL SOURCE RECORDS: 911")
print("APPROVED FOR ADF INGESTION")
print("=" * 55)