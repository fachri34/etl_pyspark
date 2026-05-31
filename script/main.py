from extract.extract import extract
from transform.transform import (
    transform_education_status,
    transform_marital_status,
    transform_marketing_campaign,
    transform_customers,
    transform_transactions
)
from load.load import load
from helper.utils import init_spark_session

import logging

spark = init_spark_session()
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)


PIPELINES = [

    {
        "source_name": "education_status",
        "source_type": "db",
        "transform_function": transform_education_status,
        "target_table": "education_status"
    },

    {
        "source_name": "marital_status",
        "source_type": "db",
        "transform_function": transform_marital_status,
        "target_table": "marital_status"
    },

    {
        "source_name": "marketing_campaign_deposit",
        "source_type": "db",
        "transform_function": transform_marketing_campaign,
        "target_table": "marketing_campaign_deposit"
    },

    {
        "source_name": "new_bank_transaction",
        "source_type": "csv",
        "transform_function": transform_customers,
        "target_table": "customers"
    },

    {
        "source_name": "new_bank_transaction",
        "source_type": "csv",
        "transform_function": transform_transactions,
        "target_table": "transactions"
    }

]


def run_pipeline():

    for config in PIPELINES:

        source_name = config["source_name"]
        source_type = config["source_type"]
        transform_function = config["transform_function"]
        target_table = config["target_table"]

        try:

            logging.info(f"===== START ETL {target_table} =====")

            # EXTRACT
            df = extract(
                spark= spark,
                table=source_name,
                format_data=source_type
            )

            # TRANSFORM
            df_transformed = transform_function(df)

            # LOAD
            load(
                df_result=df_transformed,
                table_name=target_table
            )

            logging.info(f"===== SUCCESS ETL {target_table} =====")

        except Exception as e:

            logging.error(f"===== FAILED ETL {target_table} =====")
            logging.error(e)

            raise Exception(e)
        
if __name__ == "__main__":
    run_pipeline()


