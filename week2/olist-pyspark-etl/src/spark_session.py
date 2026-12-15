
from pyspark.sql import SparkSession

def create_spark_session():
    spark = (
        SparkSession.builder
        .appName("Olist ETL Pipeline")
        .getOrCreate()
    )

    return spark
