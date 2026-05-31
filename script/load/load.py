from helper.utils import logging_process
from helper.connection import db_connection
from pyspark.sql import DataFrame
from dotenv import load_dotenv
import logging
import os

load_dotenv()

logging_process()

DB_HOST_TARGET = os.getenv("DB_HOST_TARGET")
DB_PORT = os.getenv("DB_PORT_TARGET")
DB_NAME_TARGET = os.getenv("DB_NAME_TARGET")
DB_USER_TARGET = os.getenv("DB_USER_TARGET")
DB_PASS_TARGET = os.getenv("DB_PASS_TARGET")


def load(df_result: DataFrame,table_name: str,mode: str = "append") -> None:

    try:

        if df_result is None:
            raise ValueError("DataFrame is None")
        
        df_result = df_result.dropDuplicates()

        DB_URL = db_connection(
                            DB_HOST_TARGET,
                            DB_PORT,
                            DB_NAME_TARGET
                        )
        connection_properties = {
            "user": DB_USER_TARGET,
            "password": DB_PASS_TARGET,
            "driver": "org.postgresql.Driver",
        }

        logging.info(f"[LOAD][START] {table_name}")

        df_result.write.jdbc(
            url=DB_URL,
            table=table_name,
            mode=mode,
            properties=connection_properties,
        )

        logging.info(f"[LOAD][SUCCESS] {table_name}")

    except Exception as e:

        logging.error(
            f"[LOAD][FAILED] {table_name}: {e}"
        )

        raise