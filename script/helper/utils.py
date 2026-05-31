import logging
from pyspark.sql import SparkSession


def logging_process():
    # Configure logging
    logging.basicConfig(
        filename=r"D:\Bootcamp\Pacmann\8. Pipeline PySpark\Mentoring3\log\info.log",
        level=logging.INFO,
        format="%(asctime)s - %(levelname)s - %(message)s",
    )


def init_spark_session():
    spark = (
            SparkSession.builder
            .appName("Mentoring Week6")
            .config("spark.hadoop.fs.file.impl", "org.apache.hadoop.fs.LocalFileSystem")
            .config("spark.hadoop.fs.file.impl.disable.cache", "true")
            .config("spark.sql.legacy.timeParserPolicy", "LEGACY")
            .getOrCreate()
)
    return spark