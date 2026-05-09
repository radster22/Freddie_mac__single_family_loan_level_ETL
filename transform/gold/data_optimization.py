from pyspark.sql import SparkSession
from pyspark.sql.functions import *
import os
from dotenv import load_dotenv
# Spark Dynamic Resource Allocation
# each executor has a fixed amount of resourced(CPU, Memory)

load_dotenv()

spark = (
    SparkSession
    .builder
    .config("spark.executor.memory", "2g")
    .config("spark.driver.memory", "2g")
    .config("spark.sql.shuffle.partitions", "8")
    .config("spark.sql.adaptive.enabled", "true")
    .config("spark.dynamicAllocation.enabled", "true")
    .config("spark.shuffle.service.enabled", "true")
    .config("spark.dynamicAllocation.minExecutors", "2")
    .config("spark.dynamicAllocation.initialExecutors", "4")
    .config("spark.dynamicAllocation.maxExecutors", "10")
    .appName("Data Optimization")
    .getOrCreate()
)


# Adaptive Query Execution (AQE)
# AQE is a feature that allows Spark to automatically optimize query perfomance
# config("spark.sql.adaptive.enabled", "true") 
# Dynamically Coalesce the partitions
# Optimizing the Join Strategy during runtime
# Optimize the skewness
    # if partition is skewed(too big), we will get OOM error(Driver out of memory)


def optimize_query():
    # Example of a query that can benefit from AQE
    input_path = "/app/data/gold/cleaned_performance_data"
    df = spark.read.parquet(input_path)
    # add cache() if transformations required

    # TODO: perform transformations if requiered


    output_path = "/app/data/gold/final_performance_data"
    df.write.mode("overwrite").partitionBy("reporting_period").parquet(output_path)
    return df

if __name__ == "__main__":
    optimize_query()
    