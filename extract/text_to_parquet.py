import os
from dotenv import load_dotenv
from pyspark.sql import SparkSession
from pyspark.sql.dataframe import DataFrame

load_dotenv()

spark = (
        SparkSession.builder
        .appName("AFE_Raw_loan_level_Extraction")
        .config("spark.driver.memory", os.getenv("SPARK_DRIVER_MEMORY"))
        .config("spark.executor.memory", os.getenv("SPARK_EXECUTOR_MEMORY"))
        .getOrCreate()
)

# Working with only loan_level files for now
def extract_raw_to_parquet() -> DataFrame:
    raw_path = os.getenv("Raw_Path_input", "data/raw/loan_level/")
    output_path = os.getenv("Raw_Path_output", "data/processed/")

    print(f"Reading raw data from: {raw_path}")

    enriched_df = (
        spark.read
        .option("delimiter", "|")
        .option("header", "false")
        .option("inferSchema", "false")
        .csv(f"{raw_path}*.txt")
    )

    enriched_df.write.mode("overwrite").parquet(output_path)

    print("Extraction and parquet conversion complete")
    return enriched_df
    
if __name__ == "__main__":
    df = extract_raw_to_parquet()
    df_parquet = spark.read.parquet("data/processed/")
    df_parquet.show(5)
    df_parquet.printSchema()
    df_parquet.dtypes
    df_parquet.groupBy("_c0").count().show()
    df_parquet.select("_c0").distinct().show()