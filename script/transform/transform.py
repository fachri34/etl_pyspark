from pyspark.sql import DataFrame
from pyspark.sql.functions import (
    col,
    regexp_replace,
    floor,
    to_date,
    when,
    year,
    concat,
    lpad,
    lit,
    trim,
    coalesce,
    date_add
)
from pyspark.sql.types import IntegerType, DecimalType


def transform_education_status(df: DataFrame) -> DataFrame:

    return (
        df.dropDuplicates()
        .withColumn("value", trim(col("value")))
    )


def transform_marital_status(df: DataFrame) -> DataFrame:

    return (
        df.dropDuplicates()
        .withColumn("value", trim(col("value")))
    )


def transform_marketing_campaign(df: DataFrame) -> DataFrame:

    return (
        df.dropDuplicates()

        .withColumn(
            "balance",
            regexp_replace(col("balance"), "[$,]", "")
            .cast(IntegerType())
        )

        .withColumn(
            "duration_in_year",
            floor(col("duration") / 365)
            .cast(IntegerType())
        )

        .withColumnRenamed(
            "pdays",
            "days_since_last_campaign"
        )

        .withColumnRenamed(
            "previous",
            "previous_campaign_contacts"
        )

        .withColumnRenamed(
            "poutcome",
            "previous_campaign_outcome"
        )
    )

def transform_customers(df: DataFrame) -> DataFrame:

    df = (
        df.select(
            trim(col("CustomerID")).alias("customer_id"),
            trim(col("CustomerDOB")).alias("birth_date"),
            trim(col("CustGender")).alias("gender"),
            trim(col("CustLocation")).alias("location"),
            trim(col("CustAccountBalance")).alias("account_balance")
        )

        # remove duplicate customer_id
        .dropDuplicates(["customer_id"])
    )

    df = df.withColumn(
        "birth_date",
        coalesce(
            to_date(col("birth_date"), "d/M/yyyy"),
            to_date(col("birth_date"), "dd/MM/yyyy"),
            to_date(col("birth_date"), "d/M/yy"),
            to_date(col("birth_date"), "dd/MM/yy")
        )
    )

    df = df.withColumn(
        "birth_date",
        when(
            year(col("birth_date")) < 100,
            date_add(col("birth_date"), 365 * 1900)
        ).otherwise(col("birth_date"))
    )

    df = df.withColumn(
        "gender",
        when(col("gender") == "M", "Male")
        .when(col("gender") == "F", "Female")
        .otherwise("Other")
    )

    df = df.withColumn(
        "account_balance",
        regexp_replace(
            col("account_balance"),
            ",",
            ""
        ).cast(DecimalType(18, 2))
    )

    return df


def transform_transactions(df: DataFrame) -> DataFrame:

    df = (
        df.select(
            trim(col("TransactionID")).alias("transaction_id"),
            trim(col("CustomerID")).alias("customer_id"),
            trim(col("TransactionDate")).alias("transaction_date"),
            trim(col("TransactionTime")).alias("transaction_time"),
            trim(col("TransactionAmount (INR)")).alias("transaction_amount")
        )

        .dropDuplicates(["transaction_id"])
    )

    df = df.withColumn(
        "transaction_date",
        coalesce(
            to_date(col("transaction_date"), "d/M/yyyy"),
            to_date(col("transaction_date"), "dd/MM/yyyy"),
            to_date(col("transaction_date"), "d/M/yy"),
            to_date(col("transaction_date"), "dd/MM/yy")
        )
    )

    df = df.withColumn(
        "transaction_date",
        when(
            year(col("transaction_date")) < 100,
            date_add(col("transaction_date"), 365 * 1900)
        ).otherwise(col("transaction_date"))
    )

    df = df.withColumn(
        "transaction_time",
        lpad(col("transaction_time").cast("string"), 4, "0")
    )

    df = df.withColumn(
        "transaction_time",
        concat(
            col("transaction_time").substr(1, 2),
            lit(":"),
            col("transaction_time").substr(3, 2),
            lit(":00")
        )
    )


    df = df.withColumn(
        "transaction_amount",
        regexp_replace(
            col("transaction_amount"),
            ",",
            ""
        ).cast(DecimalType(18, 2))
    )

    return df