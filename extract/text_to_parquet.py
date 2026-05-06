from pyspark.sql import SparkSession
from pyspark.sql.dataframe import DataFrame

def read_text_files() -> DataFrame:
    spark = (
        SparkSession.builder
        .appName("TextToParquet")
        .getOrCreate()
    )
    df = (
        spark.read
        .option("header", "false")
        .option("delimiter", "|")
        .csv("data/raw/*.txt")
    )
    print("file read successfully")
    return df