from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.window import Window


def clean_text(df, columns):


    return df.withColumns(
        {
            column_name: F.trim(F.col(column_name))
            for column_name in columns
        }
    )


def to_date_safe(df, column_name, date_format):


    return df.withColumn(
        column_name,
        F.expr(
            f"try_to_timestamp({column_name}, '{date_format}')"
        ).cast("date")
    )


def to_number_safe(df, column_name, data_type):


    return df.withColumn(
        column_name,
        F.expr(
            f"try_cast({column_name} AS {data_type})"
        )
    )


def add_duplicate_rule(df, key_column):


    duplicate_window = (
        Window
        .partitionBy(key_column)
    )


    return df.withColumn(
        "duplicate_count",
        F.count("*").over(duplicate_window)
    )


def add_validation(df, rules):


    rejection_reasons = [
        F.when(
            ~F.coalesce(condition, F.lit(False)),
            F.lit(reason)
        )
        for condition, reason in rules
    ]


    df = (
        df
        .withColumn(
            "validation_reason",
            F.concat_ws("; ", *rejection_reasons)
        )
        .withColumn(
            "record_status",
            F.when(
                F.col("validation_reason") == "",
                F.lit("VALID")
            ).otherwise(F.lit("REJECTED"))
        )
    )


    return df


def add_rejection_metadata(df):


    return (
        df
        .withColumn(
            "rejected_timestamp",
            F.current_timestamp()
        )
    )


@dp.materialized_view(name="silver_collections_validated")
def silver_collections_validated():


    df = spark.read.table("bronze_collections")


    df = clean_text(
        df,
        [
            "collection_id",
            "loan_id",
            "contact_channel",
            "agent_id",
            "contact_outcome"
        ]
    )


    df = (
        df
        .withColumn("contact_channel", F.upper("contact_channel"))
        .withColumn("agent_id", F.upper("agent_id"))
        .withColumn("contact_outcome", F.upper("contact_outcome"))
    )


    df = to_date_safe(df, "contact_date", "yyyy-MM-dd")


    df = add_duplicate_rule(df, "collection_id")


    rules = [
        (
            F.col("collection_id").isNotNull() &
            (F.col("collection_id") != ""),
            "MISSING_COLLECTION_ID"
        ),
        (
            F.col("loan_id").isNotNull() &
            (F.col("loan_id") != ""),
            "MISSING_LOAN_ID"
        ),
        (
            F.col("contact_date").isNotNull() &
            (F.col("contact_date") <= F.current_date()),
            "INVALID_CONTACT_DATE"
        ),
        (
            F.col("contact_channel").isin(
                "CALL",
                "SMS",
                "EMAIL",
                "VISIT"
            ),
            "INVALID_CONTACT_CHANNEL"
        ),
        (
            F.col("agent_id").isNotNull() &
            (F.col("agent_id") != ""),
            "MISSING_AGENT_ID"
        ),
        (
            F.col("contact_outcome").isin(
                "PAID",
                "PROMISE_TO_PAY",
                "NO_RESPONSE",
                "DISPUTE",
                "WRONG_NUMBER"
            ),
            "INVALID_CONTACT_OUTCOME"
        ),
        (
            F.col("duplicate_count") == 1,
            "DUPLICATE_COLLECTION_ID"
        )
    ]


    return add_validation(df, rules)




@dp.materialized_view(name="silver_collections")
def silver_collections():


    return (
        spark.read.table("silver_collections_validated")
        .filter(F.col("record_status") == "VALID")
        .drop(
            "record_status",
            "validation_reason",
            "duplicate_count"
        )
    )




@dp.materialized_view(name="silver_collections_rejected")
def silver_collections_rejected():


    df = (
        spark.read.table("silver_collections_validated")
        .filter(F.col("record_status") == "REJECTED")
    )


    return add_rejection_metadata(df)
