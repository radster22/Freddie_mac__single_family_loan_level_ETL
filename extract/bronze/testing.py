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

    df_dna = spark.read.parquet("data/categorized_raw/DNA/")
    df_hqa = spark.read.parquet("data/categorized_raw/HQA/")
    df_hrp = spark.read.parquet("data/categorized_raw/HRP/")
    df_afh = spark.read.parquet("data/categorized_raw/AFH/")
    df_spi = spark.read.parquet("data/categorized_raw/SPI/")
    df_sph = spark.read.parquet("data/categorized_raw/SPH/")
    df_spl = spark.read.parquet("data/categorized_raw/SPL/")
    
    df_dna.show(5)
    df_dna.printSchema()
    df_dna.dtypes
    print("\n DNA COMPLETED \n")
    df_hqa.show(5)
    df_hqa.printSchema()
    df_hqa.dtypes
    print("\n HQA COMPLETED \n")
    df_hrp.show(5)
    df_hrp.printSchema()
    df_hrp.dtypes
    print("\n HRP COMPLETED \n")
    df_afh.show(5)
    df_afh.printSchema()
    df_afh.dtypes   
    print("\n AFH COMPLETED \n")
    df_spi.show(5)
    df_spi.printSchema()
    df_spi.dtypes
    print("\n SPI COMPLETED \n")
    df_sph.show(5)
    df_sph.printSchema()
    df_sph.dtypes
    print("\n SPH COMPLETED \n")
    df_spl.show(5)
    df_spl.printSchema()
    df_spl.dtypes
    print("\n SPL COMPLETED \n")

    print("\n SAMPLE VALUES \n")
    df_dna.sample(withReplacement=False, fraction=0.01).select("value").show()
    df_hqa.sample(withReplacement=False, fraction=0.01).select("value").show()
    df_hrp.sample(withReplacement=False, fraction=0.01).select("value").show()
    df_afh.sample(withReplacement=False, fraction=0.01).select("value").show()
    df_spi.sample(withReplacement=False, fraction=0.01).select("value").show()
    df_sph.sample(withReplacement=False, fraction=0.01).select("value").show()
    df_spl.sample(withReplacement=False, fraction=0.01).select("value").show()