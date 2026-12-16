# Databricks notebook source
# MAGIC %md
# MAGIC Load Gold Configuration

# COMMAND ----------

# MAGIC %run ./00_Gold_Configuration

# COMMAND ----------

# MAGIC %md
# MAGIC Generate the base date DataFrame

# COMMAND ----------

# Generate the base calendar DataFrame

number_of_days = (
    DATE_DIM_END - DATE_DIM_START
).days + 1

df_date = (
    spark.range(number_of_days)
    .select(
        F.date_add(
            F.lit(DATE_DIM_START),
            F.col("id").cast("int")
        ).alias("CalendarDate")
    )
)

date_count = df_date.count()

assert date_count == number_of_days

display(df_date.limit(10))

print(f"Calendar records: {date_count:,}")
print("BASE DATE GENERATION: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Generate Calendar date

# COMMAND ----------

df_dim_date = (

    df_date

    .withColumn(
        "DateKey",
        generate_date_key("CalendarDate")
    )

    .withColumn("Year", F.year("CalendarDate"))

    .withColumn("Quarter", F.quarter("CalendarDate"))

    .withColumn("Month", F.month("CalendarDate"))

    .withColumn(
        "MonthName",
        F.date_format("CalendarDate", "MMMM")
    )

    .withColumn(
        "MonthShortName",
        F.date_format("CalendarDate", "MMM")
    )

    .withColumn(
        "YearMonth",
        F.date_format("CalendarDate", "yyyy-MM")
    )

    .withColumn(
        "YearMonthKey",
        F.date_format("CalendarDate", "yyyyMM").cast("int")
    )

    .withColumn(
        "WeekOfYear",
        F.weekofyear("CalendarDate")
    )

    .withColumn(
        "DayOfMonth",
        F.dayofmonth("CalendarDate")
    )

    .withColumn(
        "DayOfWeek",
        F.weekday("CalendarDate") + 1
    )

    .withColumn(
        "DayName",
        F.date_format("CalendarDate", "EEEE")
    )

    .withColumn(
        "IsWeekend",
        F.col("DayOfWeek").isin(6, 7)
    )

    .withColumn(
        "DayType",
        F.when(
            F.col("IsWeekend"),
            "Weekend"
        ).otherwise("Weekday")
    )

    .withColumn(
        "IsMonthStart",
        F.col("DayOfMonth") == 1
    )

    .withColumn(
        "IsMonthEnd",
        F.col("CalendarDate") ==
        F.last_day("CalendarDate")
    )
)

display(df_dim_date.limit(10))

print("CALENDAR ATTRIBUTES: GENERATED")

# COMMAND ----------

# MAGIC %md
# MAGIC Generate financial calendar attributes

# COMMAND ----------

df_dim_date = (

    df_dim_date

    .withColumn(
        "FinancialYearStart",

        F.when(
            F.col("Month") >= 4,
            F.col("Year")
        ).otherwise(F.col("Year") - 1)
    )

    .withColumn(
        "FinancialYear",

        F.concat(
            F.col("FinancialYearStart").cast("string"),
            F.lit("/"),
            F.substring(
                (F.col("FinancialYearStart") + 1)
                .cast("string"),
                3,
                2
            )
        )
    )

    .withColumn(
        "FinancialMonth",
        F.pmod(F.col("Month") - 4, F.lit(12)) + 1
    )

    .withColumn(
        "FinancialQuarter",
        F.ceil(F.col("FinancialMonth") / 3).cast("int")
    )

    .withColumn(
        "IsFutureDate",
        F.col("CalendarDate") >
        F.lit(REFERENCE_DATE).cast("date")
    )
)

display(
    df_dim_date.select(
        "CalendarDate",
        "Year",
        "Quarter",
        "FinancialYear",
        "FinancialQuarter",
        "FinancialMonth"
    ).filter(
        F.col("CalendarDate").isin(
            "2026-03-31",
            "2026-04-01",
            "2026-12-31",
            "2027-01-01"
        )
    ).orderBy("CalendarDate")
)

print("FINANCIAL CALENDAR: GENERATED")

# COMMAND ----------

# MAGIC %md
# MAGIC Validate Date dimensions

# COMMAND ----------

expected_date_count = (
    DATE_DIM_END - DATE_DIM_START
).days + 1


date_metrics = validate_gold_key(
    df_dim_date,
    "DateKey"
)

assert date_metrics["TotalRecords"] == expected_date_count

date_range = df_dim_date.agg(

    F.min("CalendarDate").alias("StartDate"),

    F.max("CalendarDate").alias("EndDate"),

    F.countDistinct("CalendarDate").alias("UniqueDates")

).first()

assert date_range["StartDate"] == DATE_DIM_START

assert date_range["EndDate"] == DATE_DIM_END

assert date_range["UniqueDates"] == expected_date_count

invalid_financial_attributes = (

    df_dim_date.filter(

        F.col("FinancialMonth").isNull() |

        ~F.col("FinancialMonth").between(1, 12) |

        F.col("FinancialQuarter").isNull() |

        ~F.col("FinancialQuarter").between(1, 4)
    ).count()
)

assert invalid_financial_attributes == 0

print("DATE KEY INTEGRITY: PASSED")

print("CALENDAR CONTINUITY: PASSED")

print("FINANCIAL ATTRIBUTES: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC Persist Gold data dimensions

# COMMAND ----------

df_dim_date = df_dim_date.select(

    "DateKey",

    *[
        column_name
        for column_name in df_dim_date.columns
        if column_name != "DateKey"
    ]
)

write_gold_table(
    df_dim_date,
    "dim_date"
)

# COMMAND ----------

# MAGIC %md
# MAGIC Verify Persisted Dimension

# COMMAND ----------

df_dim_date_readback = read_gold("dim_date")

assert (
    df_dim_date_readback.count()
    == expected_date_count
)

validate_gold_key(
    df_dim_date_readback,
    "DateKey"
)

display(
    df_dim_date_readback
    .groupBy("Year", "DayType")
    .count()
    .orderBy("Year", "DayType")
)

display(
    df_dim_date_readback
    .orderBy("CalendarDate")
    .limit(10)
)

print("=" * 50)

print(f"Date dimension records: {expected_date_count:,}")

print("DATE DIMENSION PERSISTENCE: PASSED")

print("GOLD DATE DIMENSION: COMPLETED")