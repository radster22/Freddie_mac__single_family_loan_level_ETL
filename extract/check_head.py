import os
from dotenv import load_dotenv
from pyspark.sql import SparkSession
from pyspark.sql.functions import split, col

# Load environment variables
load_dotenv()

# Create Spark session
spark = (
    SparkSession.builder
    .appName("AFE_Raw_Extraction")
    .config("spark.driver.memory", os.getenv("SPARK_DRIVER_MEMORY"))
    .config("spark.executor.memory", os.getenv("SPARK_EXECUTOR_MEMORY"))
    .getOrCreate()
)

if __name__ == "__main__":

    # Path to raw txt files
    raw_path = os.getenv("Raw_Path_input", "data/raw/")

    print(f"Reading raw files from: {raw_path}")

    # STEP 1: Read raw file as TEXT
    # This preserves each line exactly as-is
    raw_df = spark.read.text(f"{raw_path}*.txt")

    print("\n===== RAW LINES =====")
    raw_df.show(10, truncate=False)

    # STEP 2: Extract record type (10 / 20 / 50)
    typed_df = raw_df.withColumn(
        "record_type",
        split(col("value"), "\\|").getItem(0)
    )

    print("\n===== DISTINCT RECORD TYPES =====")
    typed_df.select("record_type").distinct().sort("record_type").show()

    
    # STEP 3: Count each record type
    print("\n===== RECORD TYPE COUNTS =====")
    typed_df.groupBy("record_type").count().sort("record_type").show()


'''
    # STEP 4: Separate different schemas
    df10 = typed_df.filter(col("record_type") == "10")
    df20 = typed_df.filter(col("record_type") == "20")
    df50 = typed_df.filter(col("record_type") == "50")

    # STEP 5: View samples from each schema
    print("\n===== SAMPLE 10 RECORDS =====")
    df10.show(5, truncate=False)

    print("\n===== SAMPLE 20 RECORDS =====")
    df20.show(5, truncate=False)

    print("\n===== SAMPLE 50 RECORDS =====")
    df50.show(5, truncate=False)
'''