# Databricks notebook source
# MAGIC %md
# MAGIC Load Configuration

# COMMAND ----------

# MAGIC %run ./00_Gold_Configuration

# COMMAND ----------

# MAGIC %md
# MAGIC Validate Gold delta tables

# COMMAND ----------

table_results = []

for table_name, full_table_name in GOLD_TABLES.items():

    assert spark.catalog.tableExists(full_table_name)

    df_table = read_gold(table_name)

    table_details = spark.sql(
        f"DESCRIBE DETAIL {full_table_name}"
    ).first()

    table_format = table_details["format"]

    record_count = df_table.count()

    status = (
        "PASSED"
        if table_format == "delta" and record_count > 0
        else "FAILED"
    )

    table_results.append((

        table_name,
        table_format,
        record_count,
        status
    ))

df_gold_inventory = spark.createDataFrame(

    table_results,

    [
        "TableName",
        "StorageFormat",
        "RecordCount",
        "ValidationStatus"
    ]
)

display(df_gold_inventory)

assert df_gold_inventory.count() == 11

assert (
    df_gold_inventory
    .filter(F.col("ValidationStatus") != "PASSED")
    .count() == 0
)

print("GOLD TABLE INVENTORY: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Validate Silver-to-Gold record reconciliation

# COMMAND ----------

SILVER_GOLD_MAPPING = {

    "patients": "dim_patient",

    "hospitals": "dim_hospital",

    "practitioners": "dim_practitioner",

    "appointments": "fact_appointments",

    "admissions": "fact_admissions",

    "waiting_lists": "fact_waiting_lists"
}

reconciliation_results = []

for dataset_name, gold_table in SILVER_GOLD_MAPPING.items():

    silver_count = read_silver(dataset_name).count()

    gold_count = read_gold(gold_table).count()

    difference = silver_count - gold_count

    reconciliation_results.append((

        dataset_name,
        gold_table,
        silver_count,
        gold_count,
        difference,
        "PASSED" if difference == 0 else "FAILED"
    ))

df_gold_reconciliation = spark.createDataFrame(

    reconciliation_results,

    [
        "Dataset",
        "GoldTable",
        "SilverRecords",
        "GoldRecords",
        "Difference",
        "ValidationStatus"
    ]
)

display(df_gold_reconciliation)

assert (
    df_gold_reconciliation
    .filter(F.col("ValidationStatus") != "PASSED")
    .count() == 0
)

print("SILVER TO GOLD RECONCILIATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Validate primary key integrity

# COMMAND ----------

GOLD_PRIMARY_KEYS = {

    "dim_date": "DateKey",

    "dim_patient": "PatientKey",

    "dim_hospital": "HospitalKey",

    "dim_practitioner": "PractitionerKey",

    "fact_appointments": "AppointmentKey",

    "fact_admissions": "AdmissionKey",

    "fact_waiting_lists": "ReferralKey",

    "agg_hospital_performance": "HospitalKey"
}

key_results = []

for table_name, key_column in GOLD_PRIMARY_KEYS.items():

    metrics = read_gold(table_name).agg(

        F.count("*").alias("TotalRecords"),

        F.countDistinct(key_column).alias("UniqueKeys"),

        F.count(
            F.when(F.col(key_column).isNull(), 1)
        ).alias("NullKeys")

    ).first()

    total = metrics["TotalRecords"]

    unique = metrics["UniqueKeys"]

    nulls = metrics["NullKeys"]

    duplicates = total - unique - nulls

    key_results.append((

        table_name,
        key_column,
        total,
        unique,
        nulls,
        duplicates,

        "PASSED"
        if nulls == 0 and duplicates == 0
        else "FAILED"
    ))

df_gold_key_validation = spark.createDataFrame(

    key_results,

    [
        "TableName",
        "PrimaryKey",
        "TotalRecords",
        "UniqueKeys",
        "NullKeys",
        "DuplicateKeys",
        "ValidationStatus"
    ]
)

display(df_gold_key_validation)

assert (
    df_gold_key_validation
    .filter(F.col("ValidationStatus") != "PASSED")
    .count() == 0
)

print("GOLD PRIMARY KEY INTEGRITY: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Validate all fact-to-dimension relationships

# COMMAND ----------

GOLD_RELATIONSHIPS = [

    # Appointments

    ("fact_appointments", "PatientKey",
     "dim_patient", "PatientKey", False),

    ("fact_appointments", "HospitalKey",
     "dim_hospital", "HospitalKey", False),

    ("fact_appointments", "PractitionerKey",
     "dim_practitioner", "PractitionerKey", False),

    ("fact_appointments", "AppointmentDateKey",
     "dim_date", "DateKey", False),

    ("fact_appointments", "BookingDateKey",
     "dim_date", "DateKey", False),

    # Admissions

    ("fact_admissions", "PatientKey",
     "dim_patient", "PatientKey", False),

    ("fact_admissions", "HospitalKey",
     "dim_hospital", "HospitalKey", False),

    ("fact_admissions", "PractitionerKey",
     "dim_practitioner", "PractitionerKey", False),

    ("fact_admissions", "AdmissionDateKey",
     "dim_date", "DateKey", False),

    ("fact_admissions", "DischargeDateKey",
     "dim_date", "DateKey", True),

    # Waiting lists

    ("fact_waiting_lists", "PatientKey",
     "dim_patient", "PatientKey", False),

    ("fact_waiting_lists", "HospitalKey",
     "dim_hospital", "HospitalKey", False),

    ("fact_waiting_lists", "ReferralDateKey",
     "dim_date", "DateKey", False),

    ("fact_waiting_lists", "TreatmentDateKey",
     "dim_date", "DateKey", True),

    ("fact_waiting_lists", "ClosureDateKey",
     "dim_date", "DateKey", True)
]

fk_results = []

for fact, fk, dimension, pk, nullable in GOLD_RELATIONSHIPS:

    df_fact = read_gold(fact)

    df_dimension = read_gold(dimension)

    if nullable:

        df_fact = df_fact.filter(
            F.col(fk).isNotNull()
        )

    orphan_count = (

        df_fact.alias("f")

        .join(

            df_dimension.alias("d"),

            F.col(f"f.{fk}") == F.col(f"d.{pk}"),

            "left_anti"
        )

        .count()
    )

    fk_results.append((

        fact,
        fk,
        dimension,
        pk,
        nullable,
        orphan_count,

        "PASSED" if orphan_count == 0 else "FAILED"
    ))

df_gold_fk_validation = spark.createDataFrame(

    fk_results,

    [
        "FactTable",
        "ForeignKey",
        "DimensionTable",
        "DimensionKey",
        "Nullable",
        "OrphanRecords",
        "ValidationStatus"
    ]
)

display(df_gold_fk_validation)

assert df_gold_fk_validation.count() == 15

assert (
    df_gold_fk_validation
    .filter(F.col("ValidationStatus") != "PASSED")
    .count() == 0
)

print("ALL 15 GOLD FOREIGN KEY RELATIONSHIPS: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Validate aggregation granularity

# COMMAND ----------

AGGREGATION_GRAINS = {

    "agg_appointment_demand": [

        "MonthStart",
        "HospitalKey",
        "Specialty"
    ],

    "agg_inpatient_activity": [

        "MonthStart",
        "HospitalKey",
        "Specialty"
    ],

    "agg_waiting_performance": [

        "HospitalKey",
        "Specialty",
        "Priority"
    ],

    "agg_hospital_performance": [

        "HospitalKey"
    ]
}

grain_results = []

for table_name, grain_columns in AGGREGATION_GRAINS.items():

    df_table = read_gold(table_name)

    duplicate_groups = (

        df_table.groupBy(*grain_columns)

        .count()

        .filter(F.col("count") > 1)

        .count()
    )

    null_condition = F.lit(False)

    for c in grain_columns:

        null_condition = (
            null_condition | F.col(c).isNull()
        )

    null_grain_records = df_table.filter(
        null_condition
    ).count()

    grain_results.append((

        table_name,
        ", ".join(grain_columns),
        duplicate_groups,
        null_grain_records,

        "PASSED"

        if duplicate_groups == 0
        and null_grain_records == 0

        else "FAILED"
    ))

df_gold_grain_validation = spark.createDataFrame(

    grain_results,

    [
        "TableName",
        "Grain",
        "DuplicateGroups",
        "NullGrainRecords",
        "ValidationStatus"
    ]
)

display(df_gold_grain_validation)

assert (
    df_gold_grain_validation
    .filter(F.col("ValidationStatus") != "PASSED")
    .count() == 0
)

print("GOLD AGGREGATION GRAIN: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Validate business measure reconciliation

# COMMAND ----------

MEASURE_CHECKS = [

    ("fact_appointments", "agg_appointment_demand",
     "AppointmentCount", "AppointmentCount"),

    ("fact_appointments", "agg_hospital_performance",
     "AppointmentCount", "TotalAppointments"),

    ("fact_appointments", "agg_hospital_performance",
     "CompletedCount", "CompletedAppointments"),

    ("fact_appointments", "agg_hospital_performance",
     "NoShowCount", "NoShowAppointments"),

    ("fact_admissions", "agg_inpatient_activity",
     "AdmissionCount", "AdmissionCount"),

    ("fact_admissions", "agg_hospital_performance",
     "AdmissionCount", "TotalAdmissions"),

    ("fact_admissions", "agg_hospital_performance",
     "EmergencyAdmissionCount", "EmergencyAdmissions"),

    ("fact_admissions", "agg_hospital_performance",
     "CompletedStayDays", "TotalCompletedStayDays"),

    ("fact_waiting_lists", "agg_waiting_performance",
     "ReferralCount", "ReferralCount"),

    ("fact_waiting_lists", "agg_hospital_performance",
     "ReferralCount", "TotalReferrals"),

    ("fact_waiting_lists", "agg_hospital_performance",
     "WaitingCount", "OpenReferrals"),

    ("fact_waiting_lists", "agg_hospital_performance",
     "TargetBreachedCount", "TargetBreaches"),

    ("dim_hospital", "agg_hospital_performance",
     "BedCapacity", "BedCapacity")
]

measure_results = []

for source, target, source_measure, target_measure in MEASURE_CHECKS:

    source_total = read_gold(source).agg(

        F.sum(source_measure)

    ).first()[0]

    target_total = read_gold(target).agg(

        F.sum(target_measure)

    ).first()[0]

    measure_results.append((

        source,
        target,
        source_measure,
        target_measure,
        int(source_total),
        int(target_total),
        int(source_total - target_total),

        "PASSED"
        if source_total == target_total
        else "FAILED"
    ))

df_gold_measure_validation = spark.createDataFrame(

    measure_results,

    [
        "SourceTable",
        "TargetTable",
        "SourceMeasure",
        "TargetMeasure",
        "SourceTotal",
        "TargetTotal",
        "Difference",
        "ValidationStatus"
    ]
)

display(df_gold_measure_validation)

assert (
    df_gold_measure_validation
    .filter(F.col("ValidationStatus") != "PASSED")
    .count() == 0
)

print("GOLD BUSINESS MEASURE RECONCILIATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Validate sensitive attribute exclusion

# COMMAND ----------

PROHIBITED_GOLD_COLUMNS = {

    "PatientID",
    "PractitionerID",
    "HospitalID",
    "AppointmentID",
    "AdmissionID",
    "ReferralID",
    "FirstName",
    "LastName",
    "DateOfBirth",
    "Postcode",
    "BloodGroup"
}

privacy_results = []

for table_name in GOLD_TABLES:

    df_table = read_gold(table_name)

    unexpected_columns = sorted(

        set(df_table.columns)
        .intersection(PROHIBITED_GOLD_COLUMNS)
    )

    privacy_results.append((

        table_name,

        len(unexpected_columns),

        ", ".join(unexpected_columns),

        "PASSED"
        if len(unexpected_columns) == 0
        else "FAILED"
    ))

df_gold_privacy_validation = spark.createDataFrame(

    privacy_results,

    [
        "TableName",
        "ProhibitedColumnCount",
        "ProhibitedColumns",
        "ValidationStatus"
    ]
)

display(df_gold_privacy_validation)

assert (
    df_gold_privacy_validation
    .filter(F.col("ValidationStatus") != "PASSED")
    .count() == 0
)

print("GOLD DATA MINIMISATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Generate executive project summary

# COMMAND ----------

df_gold_summary = read_gold(
    "agg_hospital_performance"
).agg(

    F.count("*").alias("TotalHospitals"),

    F.sum("TotalPractitioners").alias("TotalPractitioners"),

    F.sum("ActivePractitioners").alias("ActivePractitioners"),

    F.sum("BedCapacity").alias("TotalBedCapacity"),

    F.sum("TotalAppointments").alias("TotalAppointments"),

    F.sum("CompletedAppointments").alias("CompletedAppointments"),

    F.sum("NoShowAppointments").alias("NoShowAppointments"),

    F.sum("TotalAdmissions").alias("TotalAdmissions"),

    F.sum("EmergencyAdmissions").alias("EmergencyAdmissions"),

    F.sum("CurrentAdmissions").alias("CurrentAdmissions"),

    F.sum("TotalReferrals").alias("TotalReferrals"),

    F.sum("OpenReferrals").alias("OpenReferrals"),

    F.sum("TreatedReferrals").alias("TreatedReferrals"),

    F.sum("TargetBreaches").alias("TargetBreaches"),

    F.sum("WithinTarget").alias("WithinTarget"),

    F.sum("EligibleReferrals").alias("EligibleReferrals"),

    F.sum("TotalCompletedStayDays").alias("CompletedStayDays"),

    F.sum("DischargedAdmissions").alias("DischargedAdmissions")

).withColumn(

    "TotalPatients",

    F.lit(read_gold("dim_patient").count())

).withColumn(

    "AppointmentCompletionRatePct",

    F.round(
        F.try_divide(
            F.col("CompletedAppointments"),
            F.col("TotalAppointments")
        ) * 100, 2
    )

).withColumn(

    "AverageCompletedStayDays",

    F.round(
        F.try_divide(
            F.col("CompletedStayDays"),
            F.col("DischargedAdmissions")
        ), 2
    )

).withColumn(

    "TargetComplianceRatePct",

    F.round(
        F.try_divide(
            F.col("WithinTarget"),
            F.col("EligibleReferrals")
        ) * 100, 2
    )
)

display(df_gold_summary)

print("EXECUTIVE PROJECT SUMMARY: GENERATED")

# COMMAND ----------

# MAGIC %md
# MAGIC Persist Gold audit tables

# COMMAND ----------

GOLD_AUDIT_OUTPUTS = {

    "gold_inventory":
        df_gold_inventory,

    "gold_reconciliation":
        df_gold_reconciliation,

    "gold_key_validation":
        df_gold_key_validation,

    "gold_fk_validation":
        df_gold_fk_validation,

    "gold_grain_validation":
        df_gold_grain_validation,

    "gold_measure_validation":
        df_gold_measure_validation,

    "gold_privacy_validation":
        df_gold_privacy_validation,

    "gold_summary":
        df_gold_summary
}

for table_name, df_audit in GOLD_AUDIT_OUTPUTS.items():

    full_table_name = f"{AUDIT_DATABASE}.{table_name}"

    df_output = (

        df_audit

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

        df_output.write

        .format("delta")

        .mode("overwrite")

        .option("overwriteSchema", "true")

        .saveAsTable(full_table_name)
    )

    print(f"Audit persisted: {full_table_name}")

print("GOLD AUDIT TABLES: PERSISTED")

# COMMAND ----------

# MAGIC %md
# MAGIC Execute final Gold quality gate

# COMMAND ----------

quality_gate_results = []

for table_name, df_expected in GOLD_AUDIT_OUTPUTS.items():

    full_table_name = f"{AUDIT_DATABASE}.{table_name}"

    assert spark.catalog.tableExists(full_table_name)

    df_persisted = spark.table(full_table_name)

    expected_count = df_expected.count()

    actual_count = df_persisted.count()

    failed_checks = 0

    if "ValidationStatus" in df_persisted.columns:

        failed_checks = (

            df_persisted

            .filter(
                ~F.col("ValidationStatus").eqNullSafe("PASSED")
            )

            .count()
        )

    quality_gate_results.append((

        table_name,
        expected_count,
        actual_count,
        failed_checks,

        "PASSED"

        if expected_count == actual_count
        and failed_checks == 0

        else "FAILED"
    ))

df_gold_quality_gate = spark.createDataFrame(

    quality_gate_results,

    [
        "AuditTable",
        "ExpectedRecords",
        "ActualRecords",
        "FailedChecks",
        "ValidationStatus"
    ]
)

display(df_gold_quality_gate)

assert df_gold_quality_gate.count() == 8

assert (
    df_gold_quality_gate
    .filter(F.col("ValidationStatus") != "PASSED")
    .count() == 0
)

(

    df_gold_quality_gate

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

    .write

    .format("delta")

    .mode("overwrite")

    .option("overwriteSchema", "true")

    .saveAsTable(
        f"{AUDIT_DATABASE}.gold_quality_gate"
    )
)

print("=" * 60)

print("HEALTHCAREFLOW UK - GOLD QUALITY GATE")

print("=" * 60)

print("Gold Delta Tables: 11")

print("Dimensions: 4")

print("Fact Tables: 3")

print("Business Aggregations: 4")

print("Foreign Key Relationships: 15")

print("Gold Audit Tables: 9")

print("Failed Quality Gates: 0")

print("=" * 60)

print("GOLD QUALITY GATE: PASSED")

print("GOLD LAYER: COMPLETED")

print("APPROVED FOR BUSINESS REPORTING")

print("=" * 60)