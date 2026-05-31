from helper.utils import logging_process
from helper.connection import db_connection
from pyspark.sql import SparkSession, DataFrame
from dotenv import load_dotenv
import logging
import os

load_dotenv(".env")

logging_process()

DB_HOST = os.getenv("DB_HOST")
DB_PORT = os.getenv("DB_PORT")
DB_USER = os.getenv("DB_USER")
DB_PASS = os.getenv("DB_PASS")
DB_NAME = os.getenv("DB_NAME")


def extract(spark: SparkSession, table: str, format_data: str) -> DataFrame:

    DB_URL = db_connection(
                        DB_HOST,
                        DB_PORT,
                        DB_NAME
                    )

    connection_properties = {
        "user": DB_USER,
        "password": DB_PASS,
        "driver": "org.postgresql.Driver",
    }

    try:

        logging.info(f"[EXTRACT][START] {table}")

        if format_data.lower() == "csv":
            file_path = f"data/{table}.csv"

            if not os.path.exists(file_path):
                raise FileNotFoundError(
                    f"File not found: {file_path}"
                )

            df = (
                spark.read
                .option("header", True)
                .option("inferSchema", True)
                .csv(file_path)
                )

        elif format_data.lower() == "db":

            df = spark.read.jdbc(
                url=DB_URL,
                table=table,
                properties=connection_properties
            )

        else:
            raise ValueError(
                f"Unsupported format: {format_data}"
            )

        logging.info(f"[EXTRACT][SUCCESS] {table}")

        return df

    except Exception as e:

        logging.error(
            f"[EXTRACT][FAILED] {table}: {e}"
        )

        raise