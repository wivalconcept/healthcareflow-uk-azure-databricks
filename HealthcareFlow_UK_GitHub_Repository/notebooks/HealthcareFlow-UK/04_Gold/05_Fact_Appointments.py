# Databricks notebook source
# MAGIC %md
# MAGIC Load Gold configuration

# COMMAND ----------

# MAGIC %run ./00_Gold_Configuration

# COMMAND ----------

# MAGIC %md
# MAGIC Read Silver appointments

# COMMAND ----------

df_appointments_silver = read_silver("appointments")

expected_appointment_count = EXPECTED_GOLD_COUNTS["appointments"]

actual_appointment_count = df_appointments_silver.count()

assert actual_appointment_count == expected_appointment_count

print(f"Expected appointments: {expected_appointment_count:,}")

print(f"Actual appointments: {actual_appointment_count:,}")

print("APPOINTMENT SOURCE VALIDATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Build Appointment fact table

# COMMAND ----------

df_fact_appointments = (

    df_appointments_silver.select(

        "AppointmentKey",
        "PatientKey",
        "HospitalKey",
        "PractitionerKey",
        "AppointmentDate",
        "BookingDate",
        "AppointmentHour",
        "AppointmentType",
        "Specialty",
        "ConsultationMode",
        "DurationMinutes",
        "AppointmentStatus",
        "BookingChannel",
        "Priority",
        "BookingLeadDays",
        "IsCompleted",
        "IsCancelled",
        "IsNoShow"
    )

    .withColumn(
        "AppointmentDateKey",
        generate_date_key("AppointmentDate")
    )

    .withColumn(
        "BookingDateKey",
        generate_date_key("BookingDate")
    )

    .withColumn(
        "AppointmentCount",
        F.lit(1)
    )

    .withColumn(
        "CompletedCount",
        F.col("IsCompleted").cast("int")
    )

    .withColumn(
        "CancelledCount",
        F.col("IsCancelled").cast("int")
    )

    .withColumn(
        "NoShowCount",
        F.col("IsNoShow").cast("int")
    )

    .withColumn(
        "UrgentAppointmentCount",
        F.when(F.col("Priority") == "Urgent", 1)
        .otherwise(0)
    )

    .withColumn(
        "CompletedDurationMinutes",
        F.when(
            F.col("IsCompleted"),
            F.col("DurationMinutes")
        ).otherwise(0)
    )
)

display(df_fact_appointments.limit(10))

print("APPOINTMENT FACT TABLE: GENERATED")

# COMMAND ----------

# MAGIC %md
# MAGIC Validate fact table grain and measures

# COMMAND ----------

appointment_metrics = validate_gold_key(
    df_fact_appointments,
    "AppointmentKey"
)

assert (
    appointment_metrics["TotalRecords"]
    == expected_appointment_count
)

invalid_appointments = (

    df_fact_appointments.filter(

        F.col("DurationMinutes").isNull() |

        (F.col("DurationMinutes") <= 0) |

        F.col("BookingLeadDays").isNull() |

        (F.col("BookingLeadDays") < 0) |

        F.col("AppointmentStatus").isNull() |

        ~F.col("AppointmentStatus").isin(
            "Completed",
            "Cancelled",
            "No Show"
        ) |

        F.col("CompletedCount").isNull() |

        F.col("CancelledCount").isNull() |

        F.col("NoShowCount").isNull() |

        (
            F.col("CompletedCount") +
            F.col("CancelledCount") +
            F.col("NoShowCount") != 1
        )
    ).count()
)

assert invalid_appointments == 0

print("APPOINTMENT FACT GRAIN: PASSED")

print("APPOINTMENT MEASURE VALIDATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Validate dimension relationships

# COMMAND ----------

APPOINTMENT_RELATIONSHIPS = [

    ("PatientKey", "dim_patient", "PatientKey"),

    ("HospitalKey", "dim_hospital", "HospitalKey"),

    ("PractitionerKey", "dim_practitioner", "PractitionerKey"),

    ("AppointmentDateKey", "dim_date", "DateKey"),

    ("BookingDateKey", "dim_date", "DateKey")
]

relationship_results = []

for fact_key, dimension_name, dimension_key in APPOINTMENT_RELATIONSHIPS:

    df_dimension = read_gold(dimension_name)

    orphan_count = (

        df_fact_appointments.alias("f")

        .join(

            df_dimension.alias("d"),

            F.col(f"f.{fact_key}") ==
            F.col(f"d.{dimension_key}"),

            "left_anti"

        ).count()
    )

    relationship_results.append((

        fact_key,

        dimension_name,

        orphan_count,

        "PASSED" if orphan_count == 0 else "FAILED"
    ))

df_appointment_relationships = spark.createDataFrame(

    relationship_results,

    [
        "FactKey",
        "DimensionTable",
        "OrphanRecords",
        "ValidationStatus"
    ]
)

display(df_appointment_relationships)

assert (
    df_appointment_relationships
    .filter(F.col("ValidationStatus") != "PASSED")
    .count() == 0
)

print("APPOINTMENT REFERENTIAL INTEGRITY: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Persist Gold Appointment fact table

# COMMAND ----------

write_gold_table(
    df_fact_appointments,
    "fact_appointments"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Validate persistence and reconcile measures

# COMMAND ----------

df_fact_appointments_readback = read_gold("fact_appointments")

assert (
    df_fact_appointments_readback.count()
    == expected_appointment_count
)

validate_gold_key(
    df_fact_appointments_readback,
    "AppointmentKey"
)

silver_metrics = df_appointments_silver.agg(

    F.count("*").alias("TotalAppointments"),

    F.sum("DurationMinutes").alias("TotalDuration"),

    F.sum(
        F.col("IsCompleted").cast("int")
    ).alias("Completed"),

    F.sum(
        F.col("IsCancelled").cast("int")
    ).alias("Cancelled"),

    F.sum(
        F.col("IsNoShow").cast("int")
    ).alias("NoShow")

).first()

gold_metrics = df_fact_appointments_readback.agg(

    F.sum("AppointmentCount").alias("TotalAppointments"),

    F.sum("DurationMinutes").alias("TotalDuration"),

    F.sum("CompletedCount").alias("Completed"),

    F.sum("CancelledCount").alias("Cancelled"),

    F.sum("NoShowCount").alias("NoShow")

).first()

assert silver_metrics.asDict() == gold_metrics.asDict()

assert not any(

    column_name in df_fact_appointments_readback.columns

    for column_name in [
        "AppointmentID",
        "PatientID",
        "HospitalID",
        "PractitionerID"
    ]
)

print("APPOINTMENT MEASURE RECONCILIATION: PASSED")

print("APPOINTMENT DATA MINIMISATION: PASSED")

print("APPOINTMENT FACT PERSISTENCE: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Generate appointment business KPIs

# COMMAND ----------

df_appointment_kpis = (

    df_fact_appointments_readback.agg(

        F.sum("AppointmentCount").alias("TotalAppointments"),

        F.sum("CompletedCount").alias("CompletedAppointments"),

        F.sum("CancelledCount").alias("CancelledAppointments"),

        F.sum("NoShowCount").alias("NoShowAppointments"),

        F.sum("UrgentAppointmentCount").alias("UrgentAppointments"),

        F.sum("CompletedDurationMinutes").alias(
            "TotalCompletedDurationMinutes"
        ),

        F.round(
            F.avg("BookingLeadDays"), 2
        ).alias("AverageBookingLeadDays")
    )

    .withColumn(
        "CompletionRatePct",
        F.round(
            F.try_divide(
                F.col("CompletedAppointments"),
                F.col("TotalAppointments")
            ) * 100, 2
        )
    )

    .withColumn(
        "CancellationRatePct",
        F.round(
            F.try_divide(
                F.col("CancelledAppointments"),
                F.col("TotalAppointments")
            ) * 100, 2
        )
    )

    .withColumn(
        "NoShowRatePct",
        F.round(
            F.try_divide(
                F.col("NoShowAppointments"),
                F.col("TotalAppointments")
            ) * 100, 2
        )
    )

    .withColumn(
        "AverageCompletedDurationMinutes",
        F.round(
            F.try_divide(
                F.col("TotalCompletedDurationMinutes"),
                F.col("CompletedAppointments")
            ), 2
        )
    )
)

display(df_appointment_kpis)

print("=" * 50)

print(f"Appointment fact records: {expected_appointment_count:,}")

print("GOLD APPOINTMENT FACT: COMPLETED")