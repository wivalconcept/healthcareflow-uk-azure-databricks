# Databricks notebook source
# MAGIC %md
# MAGIC Load Configuration

# COMMAND ----------

# MAGIC %run ./00_Gold_Configuration

# COMMAND ----------

# MAGIC %md
# MAGIC Load Gold fact and dimension tables

# COMMAND ----------

df_appointments = read_gold("fact_appointments")

df_admissions = read_gold("fact_admissions")

df_waiting = read_gold("fact_waiting_lists")

df_hospitals = read_gold("dim_hospital")

df_practitioners = read_silver("practitioners")

print("GOLD AGGREGATION SOURCES: LOADED")

# COMMAND ----------

# MAGIC %md
# MAGIC Define reusable aggregation functions

# COMMAND ----------

def percentage(numerator, denominator):

    return F.round(
        F.try_divide(
            F.col(numerator),
            F.col(denominator)
        ) * 100, 2
    )


def safe_average(numerator, denominator):

    return F.round(
        F.try_divide(
            F.col(numerator),
            F.col(denominator)
        ), 2
    )


def validate_aggregation_grain(df, grain_columns):

    duplicate_groups = (

        df.groupBy(*grain_columns)

        .count()

        .filter(F.col("count") > 1)

        .count()
    )

    assert duplicate_groups == 0

    for column_name in grain_columns:

        assert (
            df.filter(
                F.col(column_name).isNull()
            ).count() == 0
        )

    print("AGGREGATION GRAIN: PASSED")


def reconcile_aggregated_measures(
    df_source,
    df_aggregate,
    measure_columns
):

    source_totals = df_source.agg(

        *[
            F.sum(c).alias(c)
            for c in measure_columns
        ]

    ).first().asDict()

    aggregate_totals = df_aggregate.agg(

        *[
            F.sum(c).alias(c)
            for c in measure_columns
        ]

    ).first().asDict()

    assert source_totals == aggregate_totals

    print("AGGREGATED MEASURE RECONCILIATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Appointment demand aggregation

# COMMAND ----------

APPOINTMENT_MEASURES = [

    "AppointmentCount",
    "CompletedCount",
    "CancelledCount",
    "NoShowCount",
    "UrgentAppointmentCount",
    "CompletedDurationMinutes",
    "BookingLeadDays"
]

df_agg_appointment_demand = (

    df_appointments

    .withColumn(
        "MonthStart",
        F.trunc("AppointmentDate", "month")
    )

    .groupBy(
        "MonthStart",
        "HospitalKey",
        "Specialty"
    )

    .agg(

        *[
            F.sum(c).alias(c)
            for c in APPOINTMENT_MEASURES
        ]
    )

    .withColumn(
        "MonthDateKey",
        generate_date_key("MonthStart")
    )

    .withColumn(
        "CompletionRatePct",
        percentage("CompletedCount", "AppointmentCount")
    )

    .withColumn(
        "CancellationRatePct",
        percentage("CancelledCount", "AppointmentCount")
    )

    .withColumn(
        "NoShowRatePct",
        percentage("NoShowCount", "AppointmentCount")
    )

    .withColumn(
        "AverageCompletedDurationMinutes",
        safe_average(
            "CompletedDurationMinutes",
            "CompletedCount"
        )
    )

    .withColumn(
        "AverageBookingLeadDays",
        safe_average(
            "BookingLeadDays",
            "AppointmentCount"
        )
    )
)

display(df_agg_appointment_demand.limit(10))

print("APPOINTMENT DEMAND AGGREGATION: GENERATED")

# COMMAND ----------

# MAGIC %md
# MAGIC Validate and persist appointment demand

# COMMAND ----------

validate_aggregation_grain(

    df_agg_appointment_demand,

    ["MonthStart", "HospitalKey", "Specialty"]
)

reconcile_aggregated_measures(

    df_appointments,

    df_agg_appointment_demand,

    APPOINTMENT_MEASURES
)

write_gold_table(

    df_agg_appointment_demand,

    "agg_appointment_demand"
)

print("APPOINTMENT DEMAND AGGREGATION: COMPLETED")

# COMMAND ----------

# MAGIC %md
# MAGIC Inpatient activity aggregation

# COMMAND ----------

ADMISSION_MEASURES = [

    "AdmissionCount",
    "EmergencyAdmissionCount",
    "ElectiveAdmissionCount",
    "DischargedCount",
    "CurrentlyAdmittedCount",
    "ExtendedStayCount",
    "CompletedStayDays",
    "CurrentStayDays",
    "DeceasedCount"
]

df_agg_inpatient_activity = (

    df_admissions

    .withColumn(
        "MonthStart",
        F.trunc("AdmissionDate", "month")
    )

    .groupBy(
        "MonthStart",
        "HospitalKey",
        "Specialty"
    )

    .agg(

        *[
            F.sum(c).alias(c)
            for c in ADMISSION_MEASURES
        ]
    )

    .withColumn(
        "MonthDateKey",
        generate_date_key("MonthStart")
    )

    .withColumn(
        "EmergencyAdmissionRatePct",
        percentage(
            "EmergencyAdmissionCount",
            "AdmissionCount"
        )
    )

    .withColumn(
        "DischargeRatePct",
        percentage(
            "DischargedCount",
            "AdmissionCount"
        )
    )

    .withColumn(
        "AverageCompletedStayDays",
        safe_average(
            "CompletedStayDays",
            "DischargedCount"
        )
    )

    .withColumn(
        "AverageCurrentStayDays",
        safe_average(
            "CurrentStayDays",
            "CurrentlyAdmittedCount"
        )
    )

    .withColumn(
        "ExtendedStayRatePct",
        percentage(
            "ExtendedStayCount",
            "AdmissionCount"
        )
    )
)

display(df_agg_inpatient_activity.limit(10))

print("INPATIENT ACTIVITY AGGREGATION: GENERATED")

# COMMAND ----------

# MAGIC %md
# MAGIC Validate and persist inpatient activity

# COMMAND ----------

validate_aggregation_grain(

    df_agg_inpatient_activity,

    ["MonthStart", "HospitalKey", "Specialty"]
)

reconcile_aggregated_measures(

    df_admissions,

    df_agg_inpatient_activity,

    ADMISSION_MEASURES
)

write_gold_table(

    df_agg_inpatient_activity,

    "agg_inpatient_activity"
)

print("INPATIENT ACTIVITY AGGREGATION: COMPLETED")

# COMMAND ----------

# MAGIC %md
# MAGIC Waiting performance aggregation

# COMMAND ----------

WAITING_MEASURES = [

    "ReferralCount",
    "WaitingCount",
    "TreatedCount",
    "CancelledCount",
    "UrgentReferralCount",
    "TargetEligibleCount",
    "TargetBreachedCount",
    "WithinTargetCount",
    "TreatedWaitingDays",
    "OpenWaitingDays",
    "OpenTargetBreachedCount",
    "TreatedTargetBreachedCount"
]

df_agg_waiting_performance = (

    df_waiting

    .groupBy(
        "HospitalKey",
        "Specialty",
        "Priority"
    )

    .agg(

        *[
            F.sum(c).alias(c)
            for c in WAITING_MEASURES
        ]
    )

    .withColumn(
        "SnapshotDate",
        F.lit(REFERENCE_DATE).cast("date")
    )

    .withColumn(
        "TargetComplianceRatePct",
        percentage(
            "WithinTargetCount",
            "TargetEligibleCount"
        )
    )

    .withColumn(
        "OpenTargetBreachRatePct",
        percentage(
            "OpenTargetBreachedCount",
            "WaitingCount"
        )
    )

    .withColumn(
        "TreatedTargetBreachRatePct",
        percentage(
            "TreatedTargetBreachedCount",
            "TreatedCount"
        )
    )

    .withColumn(
        "AverageTreatedWaitingDays",
        safe_average(
            "TreatedWaitingDays",
            "TreatedCount"
        )
    )

    .withColumn(
        "AverageOpenWaitingDays",
        safe_average(
            "OpenWaitingDays",
            "WaitingCount"
        )
    )
)

display(df_agg_waiting_performance.limit(10))

print("WAITING PERFORMANCE AGGREGATION: GENERATED")

# COMMAND ----------

# MAGIC %md
# MAGIC Validate and persist waiting performance

# COMMAND ----------

validate_aggregation_grain(

    df_agg_waiting_performance,

    ["HospitalKey", "Specialty", "Priority"]
)

reconcile_aggregated_measures(

    df_waiting,

    df_agg_waiting_performance,

    WAITING_MEASURES
)

write_gold_table(

    df_agg_waiting_performance,

    "agg_waiting_performance"
)

print("WAITING PERFORMANCE AGGREGATION: COMPLETED")

# COMMAND ----------

# MAGIC %md
# MAGIC Prepare hospital-level measures

# COMMAND ----------

df_hospital_appointments = (

    read_gold("agg_appointment_demand")

    .groupBy("HospitalKey")

    .agg(

        F.sum("AppointmentCount").alias("TotalAppointments"),

        F.sum("CompletedCount").alias("CompletedAppointments"),

        F.sum("CancelledCount").alias("CancelledAppointments"),

        F.sum("NoShowCount").alias("NoShowAppointments"),

        F.sum("CompletedDurationMinutes").alias(
            "TotalCompletedDurationMinutes"
        )
    )
)


df_hospital_admissions = (

    read_gold("agg_inpatient_activity")

    .groupBy("HospitalKey")

    .agg(

        F.sum("AdmissionCount").alias("TotalAdmissions"),

        F.sum("EmergencyAdmissionCount").alias(
            "EmergencyAdmissions"
        ),

        F.sum("DischargedCount").alias("DischargedAdmissions"),

        F.sum("CurrentlyAdmittedCount").alias(
            "CurrentAdmissions"
        ),

        F.sum("CompletedStayDays").alias(
            "TotalCompletedStayDays"
        ),

        F.sum("ExtendedStayCount").alias("ExtendedStays")
    )
)


df_hospital_waiting = (

    read_gold("agg_waiting_performance")

    .groupBy("HospitalKey")

    .agg(

        F.sum("ReferralCount").alias("TotalReferrals"),

        F.sum("WaitingCount").alias("OpenReferrals"),

        F.sum("TreatedCount").alias("TreatedReferrals"),

        F.sum("TargetEligibleCount").alias("EligibleReferrals"),

        F.sum("TargetBreachedCount").alias("TargetBreaches"),

        F.sum("WithinTargetCount").alias("WithinTarget"),

        F.sum("OpenTargetBreachedCount").alias(
            "OpenTargetBreaches"
        ),

        F.sum("OpenWaitingDays").alias("TotalOpenWaitingDays"),

        F.sum("TreatedWaitingDays").alias(
            "TotalTreatedWaitingDays"
        )
    )
)


df_hospital_workforce = (

    df_practitioners

    .groupBy("HospitalKey")

    .agg(

        F.count("*").alias("TotalPractitioners"),

        F.sum(
            F.col("IsActive").cast("int")
        ).alias("ActivePractitioners")
    )
)

print("HOSPITAL LEVEL MEASURES: PREPARED")

# COMMAND ----------

# MAGIC %md
# MAGIC Build hospital performance aggregation

# COMMAND ----------

df_agg_hospital_performance = (

    df_hospitals.select(

        "HospitalKey",
        "HospitalName",
        "HospitalType",
        "City",
        "Region",
        "Country",
        "BedCapacity",
        "EmergencyDepartment"
    )

    .join(
        df_hospital_appointments,
        "HospitalKey",
        "left"
    )

    .join(
        df_hospital_admissions,
        "HospitalKey",
        "left"
    )

    .join(
        df_hospital_waiting,
        "HospitalKey",
        "left"
    )

    .join(
        df_hospital_workforce,
        "HospitalKey",
        "left"
    )
)

hospital_measure_columns = [

    c

    for df in [

        df_hospital_appointments,
        df_hospital_admissions,
        df_hospital_waiting,
        df_hospital_workforce
    ]

    for c in df.columns

    if c != "HospitalKey"
]

df_agg_hospital_performance = (

    df_agg_hospital_performance

    .fillna(0, subset=hospital_measure_columns)

    .withColumn(
        "SnapshotDate",
        F.lit(REFERENCE_DATE).cast("date")
    )

    .withColumn(
        "AppointmentCompletionRatePct",
        percentage(
            "CompletedAppointments",
            "TotalAppointments"
        )
    )

    .withColumn(
        "AppointmentNoShowRatePct",
        percentage(
            "NoShowAppointments",
            "TotalAppointments"
        )
    )

    .withColumn(
        "EmergencyAdmissionRatePct",
        percentage(
            "EmergencyAdmissions",
            "TotalAdmissions"
        )
    )

    .withColumn(
        "AverageCompletedStayDays",
        safe_average(
            "TotalCompletedStayDays",
            "DischargedAdmissions"
        )
    )

    .withColumn(
        "TargetComplianceRatePct",
        percentage(
            "WithinTarget",
            "EligibleReferrals"
        )
    )

    .withColumn(
        "OpenTargetBreachRatePct",
        percentage(
            "OpenTargetBreaches",
            "OpenReferrals"
        )
    )

    .withColumn(
        "AverageOpenWaitingDays",
        safe_average(
            "TotalOpenWaitingDays",
            "OpenReferrals"
        )
    )

    .withColumn(
        "AverageTreatedWaitingDays",
        safe_average(
            "TotalTreatedWaitingDays",
            "TreatedReferrals"
        )
    )
)

display(df_agg_hospital_performance)

print("HOSPITAL PERFORMANCE AGGREGATION: GENERATED")

# COMMAND ----------

# MAGIC %md
# MAGIC Validate hospital performance

# COMMAND ----------

validate_aggregation_grain(

    df_agg_hospital_performance,

    ["HospitalKey"]
)

assert (

    df_agg_hospital_performance.count()

    == EXPECTED_GOLD_COUNTS["hospitals"]
)

for df_source in [

    df_hospital_appointments,

    df_hospital_admissions,

    df_hospital_waiting,

    df_hospital_workforce
]:

    reconcile_aggregated_measures(

        df_source,

        df_agg_hospital_performance,

        [
            c for c in df_source.columns
            if c != "HospitalKey"
        ]
    )

assert (

    df_agg_hospital_performance
    .agg(F.sum("BedCapacity")).first()[0]

    ==

    df_hospitals
    .agg(F.sum("BedCapacity")).first()[0]
)

write_gold_table(

    df_agg_hospital_performance,

    "agg_hospital_performance"
)

print("HOSPITAL PERFORMANCE RECONCILIATION: PASSED")

print("HOSPITAL PERFORMANCE AGGREGATION: COMPLETED")

# COMMAND ----------

# MAGIC %md
# MAGIC Verify all four persisted aggregation tables

# COMMAND ----------

AGGREGATION_TABLES = {

    "agg_appointment_demand":
        df_agg_appointment_demand,

    "agg_inpatient_activity":
        df_agg_inpatient_activity,

    "agg_waiting_performance":
        df_agg_waiting_performance,

    "agg_hospital_performance":
        df_agg_hospital_performance
}

aggregation_results = []

for table_name, df_expected in AGGREGATION_TABLES.items():

    assert spark.catalog.tableExists(
        GOLD_TABLES[table_name]
    )

    df_persisted = read_gold(table_name)

    expected_records = df_expected.count()

    actual_records = df_persisted.count()

    missing_records = (

        df_expected.exceptAll(
            df_persisted.select(*df_expected.columns)
        ).count()
    )

    unexpected_records = (

        df_persisted.select(*df_expected.columns)
        .exceptAll(df_expected).count()
    )

    status = (

        "PASSED"

        if expected_records == actual_records

        and missing_records == 0

        and unexpected_records == 0

        else "FAILED"
    )

    aggregation_results.append((

        table_name,

        expected_records,

        actual_records,

        missing_records,

        unexpected_records,

        status
    ))

df_aggregation_validation = spark.createDataFrame(

    aggregation_results,

    [

        "AggregationTable",
        "ExpectedRecords",
        "ActualRecords",
        "MissingRecords",
        "UnexpectedRecords",
        "ValidationStatus"
    ]
)

display(df_aggregation_validation)

assert (

    df_aggregation_validation

    .filter(F.col("ValidationStatus") != "PASSED")

    .count() == 0
)

print("=" * 60)

print("AGGREGATION PERSISTENCE: PASSED")

print("BUSINESS MEASURE RECONCILIATION: PASSED")

print("ALL FOUR GOLD AGGREGATIONS: COMPLETED")

print("=" * 60)