# Databricks notebook source
# MAGIC %md
# MAGIC Load project configuration

# COMMAND ----------

# MAGIC %run ../00_Configuration/00_Project_Configuration

# COMMAND ----------

# MAGIC %md
# MAGIC Testing configuration

# COMMAND ----------

from pyspark.sql import functions as F
from datetime import datetime, timezone
import uuid
import time

BRONZE_DATABASE = f"{CATALOG_NAME}.{BRONZE_SCHEMA}"
SILVER_DATABASE = f"{CATALOG_NAME}.{SILVER_SCHEMA}"
GOLD_DATABASE = f"{CATALOG_NAME}.{GOLD_SCHEMA}"
AUDIT_DATABASE = f"{CATALOG_NAME}.{AUDIT_SCHEMA}"

TEST_RUN_ID = str(uuid.uuid4())
TEST_TIMESTAMP = datetime.now(timezone.utc)

test_results = []

print("Project:", PROJECT_NAME)
print("Test Run ID:", TEST_RUN_ID)
print("Datasets:", len(DATASETS))

print("AUTOMATED TEST CONFIGURATION: LOADED")

# COMMAND ----------

# MAGIC %md
# MAGIC Create a reusable test runner

# COMMAND ----------

def run_test(test_name, test_category, test_function):

    start_time = time.time()

    try:

        test_function()

        status = "PASSED"
        error_message = None

    except Exception as error:

        status = "FAILED"
        error_message = str(error)[:4000]

    duration = round(
        time.time() - start_time, 3
    )

    test_results.append((
        TEST_RUN_ID,
        test_name,
        test_category,
        status,
        duration,
        error_message,
        TEST_TIMESTAMP
    ))

    print(
        f"{test_name}: {status} "
        f"({duration} seconds)"
    )

print("AUTOMATED TEST RUNNER: READY")

# COMMAND ----------

# MAGIC %md
# MAGIC Bronze regression testing

# COMMAND ----------

def test_bronze_table_inventory():

    for dataset_name in DATASETS:

        table_name = f"{BRONZE_DATABASE}.{dataset_name}"

        assert spark.catalog.tableExists(table_name), (
            f"Missing Bronze table: {table_name}"
        )


def test_bronze_record_availability():

    for dataset_name in DATASETS:

        df = spark.table(
            f"{BRONZE_DATABASE}.{dataset_name}"
        )

        assert df.count() > 0, (
            f"Empty Bronze dataset: {dataset_name}"
        )


def test_bronze_primary_keys():

    for dataset_name, config in DATASETS.items():

        df = spark.table(
            f"{BRONZE_DATABASE}.{dataset_name}"
        )

        primary_key = config["primary_key"]

        assert primary_key in df.columns, (
            f"Missing primary key: {dataset_name}"
        )

        assert df.filter(
            F.col(primary_key).isNull()
        ).count() == 0, (
            f"Null primary keys: {dataset_name}"
        )


def test_bronze_rescued_data():

    for dataset_name in DATASETS:

        df = spark.table(
            f"{BRONZE_DATABASE}.{dataset_name}"
        )

        assert "_rescued_data" in df.columns

        assert df.filter(
            F.col("_rescued_data").isNotNull()
        ).count() == 0, (
            f"Unexpected rescued data: {dataset_name}"
        )


def test_bronze_metadata():

    required_columns = {
        "_source_file",
        "_source_path",
        "_source_file_size",
        "_source_modified_at",
        "_ingestion_timestamp",
        "_ingestion_date"
    }

    for dataset_name in DATASETS:

        df = spark.table(
            f"{BRONZE_DATABASE}.{dataset_name}"
        )

        missing_columns = (
            required_columns - set(df.columns)
        )

        assert not missing_columns, (
            f"{dataset_name}: {missing_columns}"
        )


print("BRONZE REGRESSION TEST FUNCTIONS: DEFINED")

# COMMAND ----------

# MAGIC %md
# MAGIC Execute Bronze regression tests

# COMMAND ----------

bronze_tests = [

    (
        "Bronze Table Inventory",
        test_bronze_table_inventory
    ),

    (
        "Bronze Record Availability",
        test_bronze_record_availability
    ),

    (
        "Bronze Primary Key Validation",
        test_bronze_primary_keys
    ),

    (
        "Bronze Rescued Data Validation",
        test_bronze_rescued_data
    ),

    (
        "Bronze Metadata Validation",
        test_bronze_metadata
    )
]

for test_name, test_function in bronze_tests:

    run_test(
        test_name=test_name,
        test_category="Bronze",
        test_function=test_function
    )

print("BRONZE REGRESSION TESTS: EXECUTED")

# COMMAND ----------

# MAGIC %md
# MAGIC Silver regression testing

# COMMAND ----------

def test_silver_table_inventory():

    for dataset_name in DATASETS:

        for suffix in ["", "_rejected", "_duplicates"]:

            table_name = (
                f"{SILVER_DATABASE}.{dataset_name}{suffix}"
            )

            assert spark.catalog.tableExists(table_name), (
                f"Missing Silver table: {table_name}"
            )


def test_silver_primary_key_integrity():

    for dataset_name, config in DATASETS.items():

        df = spark.table(
            f"{SILVER_DATABASE}.{dataset_name}"
        )

        primary_key = config["primary_key"]

        assert df.filter(
            F.col(primary_key).isNull()
        ).count() == 0, (
            f"Null primary keys: {dataset_name}"
        )

        assert df.count() == (
            df.select(primary_key).distinct().count()
        ), f"Duplicate primary keys: {dataset_name}"


def test_silver_record_reconciliation():

    for dataset_name in DATASETS:

        bronze_count = spark.table(
            f"{BRONZE_DATABASE}.{dataset_name}"
        ).count()

        clean_count = spark.table(
            f"{SILVER_DATABASE}.{dataset_name}"
        ).count()

        rejected_count = spark.table(
            f"{SILVER_DATABASE}.{dataset_name}_rejected"
        ).count()

        duplicate_count = spark.table(
            f"{SILVER_DATABASE}.{dataset_name}_duplicates"
        ).count()

        assert bronze_count == (
            clean_count + rejected_count + duplicate_count
        ), f"Reconciliation failed: {dataset_name}"


def test_silver_quality_status():

    for dataset_name in DATASETS:

        df = spark.table(
            f"{SILVER_DATABASE}.{dataset_name}"
        )

        assert df.filter(
            F.col("_quality_status").isNull()
            | (F.col("_quality_status") != "PASSED")
        ).count() == 0, (
            f"Invalid quality status: {dataset_name}"
        )


def test_silver_rejection_reasons():

    for dataset_name in DATASETS:

        df = spark.table(
            f"{SILVER_DATABASE}.{dataset_name}_rejected"
        )

        assert df.filter(
            F.col("_rejection_reason").isNull()
            | (F.trim(F.col("_rejection_reason")) == "")
        ).count() == 0, (
            f"Missing rejection reason: {dataset_name}"
        )


def test_silver_patient_privacy():

    df = spark.table(
        f"{SILVER_DATABASE}.patients"
    )

    prohibited_columns = {
        "FirstName",
        "LastName",
        "DateOfBirth",
        "Postcode"
    }

    exposed_columns = (
        prohibited_columns.intersection(df.columns)
    )

    assert not exposed_columns, (
        f"Prohibited columns found: {exposed_columns}"
    )

    assert "PatientKey" in df.columns

    assert df.filter(
        F.col("PatientKey").isNull()
    ).count() == 0


print("SILVER REGRESSION TEST FUNCTIONS: DEFINED")

# COMMAND ----------

# MAGIC %md
# MAGIC Execute Silver regression tests

# COMMAND ----------

silver_tests = [

    (
        "Silver Table Inventory",
        test_silver_table_inventory
    ),

    (
        "Silver Primary Key Integrity",
        test_silver_primary_key_integrity
    ),

    (
        "Silver Record Reconciliation",
        test_silver_record_reconciliation
    ),

    (
        "Silver Quality Status",
        test_silver_quality_status
    ),

    (
        "Silver Rejection Reasons",
        test_silver_rejection_reasons
    ),

    (
        "Silver Patient Privacy",
        test_silver_patient_privacy
    )
]

for test_name, test_function in silver_tests:

    run_test(
        test_name=test_name,
        test_category="Silver",
        test_function=test_function
    )

print("SILVER REGRESSION TESTS: EXECUTED")

# COMMAND ----------

# MAGIC %md
# MAGIC Gold regression testing

# COMMAND ----------

gold_dimension_keys = {
    "dim_date": "DateKey",
    "dim_patient": "PatientKey",
    "dim_hospital": "HospitalKey",
    "dim_practitioner": "PractitionerKey"
}

gold_fact_keys = {
    "fact_appointments": "AppointmentKey",
    "fact_admissions": "AdmissionKey",
    "fact_waiting_lists": "ReferralKey"
}

gold_aggregations = [
    "agg_appointment_demand",
    "agg_inpatient_activity",
    "agg_waiting_performance",
    "agg_hospital_performance"
]


def test_gold_table_inventory():

    expected_tables = (
        list(gold_dimension_keys)
        + list(gold_fact_keys)
        + gold_aggregations
    )

    for table_name in expected_tables:

        assert spark.catalog.tableExists(
            f"{GOLD_DATABASE}.{table_name}"
        ), f"Missing Gold table: {table_name}"


def test_gold_key_integrity():

    gold_keys = {
        **gold_dimension_keys,
        **gold_fact_keys
    }

    for table_name, key in gold_keys.items():

        df = spark.table(
            f"{GOLD_DATABASE}.{table_name}"
        )

        assert df.filter(
            F.col(key).isNull()
        ).count() == 0, f"Null key: {table_name}"

        assert df.count() == (
            df.select(key).distinct().count()
        ), f"Duplicate key: {table_name}"


def test_gold_record_reconciliation():

    table_mapping = {
        "patients": "dim_patient",
        "hospitals": "dim_hospital",
        "practitioners": "dim_practitioner",
        "appointments": "fact_appointments",
        "admissions": "fact_admissions",
        "waiting_lists": "fact_waiting_lists"
    }

    for silver_table, gold_table in table_mapping.items():

        silver_count = spark.table(
            f"{SILVER_DATABASE}.{silver_table}"
        ).count()

        gold_count = spark.table(
            f"{GOLD_DATABASE}.{gold_table}"
        ).count()

        assert silver_count == gold_count, (
            f"Reconciliation failed: {gold_table}"
        )


def test_gold_foreign_key_integrity():

    relationships = [
        ("fact_appointments", "dim_patient", "PatientKey"),
        ("fact_appointments", "dim_hospital", "HospitalKey"),
        ("fact_appointments", "dim_practitioner", "PractitionerKey"),

        ("fact_admissions", "dim_patient", "PatientKey"),
        ("fact_admissions", "dim_hospital", "HospitalKey"),
        ("fact_admissions", "dim_practitioner", "PractitionerKey"),

        ("fact_waiting_lists", "dim_patient", "PatientKey"),
        ("fact_waiting_lists", "dim_hospital", "HospitalKey")
    ]

    for fact_table, dimension_table, key in relationships:

        df_fact = spark.table(
            f"{GOLD_DATABASE}.{fact_table}"
        )

        df_dimension = spark.table(
            f"{GOLD_DATABASE}.{dimension_table}"
        )

        orphan_count = (
            df_fact
            .join(
                df_dimension.select(key),
                on=key,
                how="left_anti"
            )
            .count()
        )

        assert orphan_count == 0, (
            f"Orphan records: {fact_table}, {key}"
        )


def test_gold_privacy():

    prohibited_columns = {
        "PatientID",
        "PractitionerID",
        "FirstName",
        "LastName",
        "DateOfBirth",
        "Postcode",
        "BloodGroup"
    }

    gold_tables = (
        list(gold_dimension_keys)
        + list(gold_fact_keys)
        + gold_aggregations
    )

    for table_name in gold_tables:

        df = spark.table(
            f"{GOLD_DATABASE}.{table_name}"
        )

        exposed_columns = (
            prohibited_columns.intersection(df.columns)
        )

        assert not exposed_columns, (
            f"{table_name}: {exposed_columns}"
        )


def test_gold_business_measures():

    measure_mapping = {
        "fact_appointments": "AppointmentCount",
        "fact_admissions": "AdmissionCount",
        "fact_waiting_lists": "ReferralCount"
    }

    for table_name, measure in measure_mapping.items():

        df = spark.table(
            f"{GOLD_DATABASE}.{table_name}"
        )

        assert df.filter(
            F.col(measure).isNull()
            | (F.col(measure) != 1)
        ).count() == 0, (
            f"Invalid count measure: {table_name}"
        )

        measure_total = df.agg(
            F.sum(measure)
        ).first()[0]

        assert measure_total == df.count(), (
            f"Measure reconciliation failed: {table_name}"
        )


print("GOLD REGRESSION TEST FUNCTIONS: DEFINED")

# COMMAND ----------

# MAGIC %md
# MAGIC Execute Gold regression tests

# COMMAND ----------

gold_tests = [

    (
        "Gold Table Inventory",
        test_gold_table_inventory
    ),

    (
        "Gold Key Integrity",
        test_gold_key_integrity
    ),

    (
        "Gold Record Reconciliation",
        test_gold_record_reconciliation
    ),

    (
        "Gold Foreign Key Integrity",
        test_gold_foreign_key_integrity
    ),

    (
        "Gold Privacy Validation",
        test_gold_privacy
    ),

    (
        "Gold Business Measures",
        test_gold_business_measures
    )
]

for test_name, test_function in gold_tests:

    run_test(
        test_name=test_name,
        test_category="Gold",
        test_function=test_function
    )

print("GOLD REGRESSION TESTS: EXECUTED")

# COMMAND ----------

# MAGIC %md
# MAGIC Consolidate and persist automated test results

# COMMAND ----------

from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DoubleType,
    TimestampType
)

test_schema = StructType([

    StructField("TestRunID", StringType(), False),
    StructField("TestName", StringType(), False),
    StructField("TestCategory", StringType(), False),
    StructField("TestStatus", StringType(), False),
    StructField("DurationSeconds", DoubleType(), False),
    StructField("ErrorMessage", StringType(), True),
    StructField("TestTimestamp", TimestampType(), False)

])

df_test_results = spark.createDataFrame(
    test_results,
    schema=test_schema
)

display(df_test_results)

print("CONSOLIDATED TEST RESULTS: CREATED")

# COMMAND ----------

# MAGIC %md
# MAGIC Generate test execution summary

# COMMAND ----------

df_test_summary = (

    df_test_results
    .groupBy("TestRunID", "TestCategory")

    .agg(

        F.count("*").alias("TotalTests"),

        F.count(
            F.when(
                F.col("TestStatus") == "PASSED", 1
            )
        ).alias("PassedTests"),

        F.count(
            F.when(
                F.col("TestStatus") == "FAILED", 1
            )
        ).alias("FailedTests"),

        F.round(
            F.sum("DurationSeconds"), 2
        ).alias("TotalDurationSeconds")

    )

    .withColumn(
        "PassRatePct",
        F.round(
            F.col("PassedTests")
            / F.col("TotalTests") * 100,
            2
        )
    )

    .withColumn(
        "TestTimestamp",
        F.lit(TEST_TIMESTAMP)
    )
)

display(df_test_summary)

print("AUTOMATED TEST SUMMARY: COMPLETED")

# COMMAND ----------

# MAGIC %md
# MAGIC Persist Test result

# COMMAND ----------

(
    df_test_results.write
    .format("delta")
    .mode("append")
    .saveAsTable(
        f"{AUDIT_DATABASE}.automated_test_results"
    )
)

(
    df_test_summary.write
    .format("delta")
    .mode("append")
    .saveAsTable(
        f"{AUDIT_DATABASE}.automated_test_summary"
    )
)

print("AUTOMATED TEST RESULTS: PERSISTED")

# COMMAND ----------

# MAGIC %md
# MAGIC Final automated testing quality gate

# COMMAND ----------

df_test_readback = (

    spark.table(
        f"{AUDIT_DATABASE}.automated_test_results"
    )

    .filter(
        F.col("TestRunID") == TEST_RUN_ID
    )
)

total_tests = df_test_readback.count()

passed_tests = df_test_readback.filter(
    F.col("TestStatus") == "PASSED"
).count()

failed_tests = df_test_readback.filter(
    F.col("TestStatus") == "FAILED"
).count()

print("Total tests:", total_tests)
print("Passed tests:", passed_tests)
print("Failed tests:", failed_tests)

assert total_tests == 17, (
    "Incomplete regression test execution"
)

assert (
    df_test_readback.select("TestName")
    .distinct().count() == 17
), "Duplicate or missing test names"

assert failed_tests == 0, (
    "Automated regression testing failed"
)

assert passed_tests == total_tests

print("AUTOMATED TEST QUALITY GATE: PASSED")
print("REGRESSION TESTING: COMPLETED")