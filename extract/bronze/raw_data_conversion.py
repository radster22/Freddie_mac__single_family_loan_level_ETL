import os
from pyspark.sql import SparkSession
import pyspark.sql.functions as F

spark = (
    SparkSession.builder
    .appName("AFE_Category_Extraction")
    .getOrCreate()
)

Base_input = "./data/raw/loan_level/"
Base_output = "./data/categorized/"

Categories = ["DNA", "HQA", "SPH", "SPL", "HRP", "SPI", "AFH"]

raw_df = (
    spark.read
    .text(f"{Base_input}*.txt")
    .withColumn("source_file", F.input_file_name())
)

raw_df = raw_df.withColumn(
    "category",
    F.regexp_extract(
        F.col("source_file"),
        r"/\d{2}([A-Z]+)\d*_",
        1
    )
)

for cat in Categories:
    print(f"Processing category: {cat}")
    category_df = raw_df.filter(F.col("category") == cat)

    count = category_df.count()

    if count == 0:
        print(f"No files found for category: {cat}")
        continue

    print(f"Rows found: {count}")

    output_path = f"{Base_output}{cat}/"

    (
        category_df
        .write
        .mode("overwrite")
        .parquet(output_path)
    )
    print(f"Stored {cat} parquet -> {output_path}")

print("Finished categorizing raw files.")