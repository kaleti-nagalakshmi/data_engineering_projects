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


@dp.materialized_view(name="silver_loans_validated")
def silver_loans_validated():


    df = spark.read.table("bronze_loans")


    df = clean_text(
        df,
        [
            "loan_id",
            "customer_id",
            "branch_id",
            "branch_name",
            "loan_type",
            "loan_status"
        ]
    )


    df = (
        df
        .withColumn("branch_name", F.initcap("branch_name"))
        .withColumn("loan_type", F.upper("loan_type"))
        .withColumn("loan_status", F.upper("loan_status"))
    )


    df = to_date_safe(df, "disbursement_date", "yyyy-MM-dd")


    for column_name in [
        "loan_amount",
        "interest_rate",
        "emi_amount"
    ]:


        df = to_number_safe(df, column_name, "double")


    df = to_number_safe(df, "tenure_months", "int")


    df = add_duplicate_rule(df, "loan_id")


    rules = [
        (
            F.col("loan_id").isNotNull() &
            (F.col("loan_id") != ""),
            "MISSING_LOAN_ID"
        ),
        (
            F.col("customer_id").isNotNull() &
            (F.col("customer_id") != ""),
            "MISSING_CUSTOMER_ID"
        ),
        (
            F.col("branch_id").isNotNull() &
            (F.col("branch_id") != ""),
            "MISSING_BRANCH_ID"
        ),
        (
            F.col("loan_type").isin(
                "HOME",
                "PERSONAL",
                "AUTO",
                "EDUCATION",
                "BUSINESS"
            ),
            "INVALID_LOAN_TYPE"
        ),
        (
            F.col("loan_amount").isNotNull() &
            (F.col("loan_amount") > 0),
            "INVALID_LOAN_AMOUNT"
        ),
        (
            F.col("interest_rate").between(1, 40),
            "INVALID_INTEREST_RATE"
        ),
        (
            F.col("tenure_months").isNotNull() &
            (F.col("tenure_months") > 0),
            "INVALID_TENURE"
        ),
        (
            F.col("emi_amount").isNotNull() &
            (F.col("emi_amount") > 0),
            "INVALID_EMI_AMOUNT"
        ),
        (
            F.col("disbursement_date").isNotNull(),
            "INVALID_DISBURSEMENT_DATE"
        ),
        (
            F.col("loan_status").isin(
                "ACTIVE",
                "CLOSED",
                "DEFAULTED"
            ),
            "INVALID_LOAN_STATUS"
        ),
        (
            F.col("duplicate_count") == 1,
            "DUPLICATE_LOAN_ID"
        )
    ]


    return add_validation(df, rules)




@dp.materialized_view(name="silver_loans")
def silver_loans():


    return (
        spark.read.table("silver_loans_validated")
        .filter(F.col("record_status") == "VALID")
        .drop(
            "record_status",
            "validation_reason",
            "duplicate_count"
        )
    )




@dp.materialized_view(name="silver_loans_rejected")
def silver_loans_rejected():


    df = (
        spark.read.table("silver_loans_validated")
        .filter(F.col("record_status") == "REJECTED")
    )


    return add_rejection_metadata(df)
