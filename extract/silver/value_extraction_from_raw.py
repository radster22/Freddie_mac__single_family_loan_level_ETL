import os
from dotenv import load_dotenv
from pyspark.sql import SparkSession
import pyspark.sql.functions as F

load_dotenv()

spark = (
    SparkSession.builder
    .appName("AFE_Value_Extraction")
    .config("spark.driver.memory", os.getenv("SPARK_DRIVER_MEMORY"))
    .config("spark.executor.memory", os.getenv("SPARK_EXECUTOR_MEMORY"))
    .getOrCreate()
)

categories = ["DNA", "HQA", "HRP", "AFH", "SPI", "SPH", "SPL"]

def create_value_extracted_layer():
    bronze_base = "data/bronze/categorized_raw/"
    silver_base = "data/silver/categorized_values/"

    for cat in categories:
        print(f"\nProcessing category: {cat}\n")
        input_path = f"{bronze_base}{cat}/"
        output_path = f"{silver_base}{cat}/"

        try:
            df = spark.read.parquet(input_path)

            print(f"Loaded {cat} bronze data")

            if "source_file" in df.columns:
                df = df.drop("source_file")

            df = df.withColumn("parts", F.split(F.col("value"), r"\|"))

            max_cols = df.select(F.max(F.size("parts"))).collect()[0][0]

            print(f"{cat} max columns found: {max_cols}")

            for i in range(max_cols):
                df = df.withColumn(f"col_{i+1}", F.element_at("parts", i + 1))

            df = df.drop("value", "parts")
            
            print(f"\n{cat} final column count: {len(df.columns)}")

            (
                df.write
                .mode("overwrite")
                .parquet(output_path)
            )

            print(f"Stored {cat} silver values -> {output_path}")

        except Exception as e:
            print(f"Error processing category {cat}: {e}")

if __name__ == "__main__":
    create_value_extracted_layer()

    print("\n___validation___\n")

    validation_df = spark.read.parquet("data/silver/categorized_values/DNA/")

    validation_df.show(5, truncate=False)

    validation_df.printSchema()

    print(f"Total Columns: {len(validation_df.columns)}")