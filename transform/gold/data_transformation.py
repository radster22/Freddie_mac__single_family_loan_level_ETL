import os
from dotenv import load_dotenv
from pyspark.sql import SparkSession
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

load_dotenv()

spark = (
    SparkSession.builder
    .appName("Gold Cleaning Layer")
    .config("spark.executor.memory", os.getenv("SPARK_EXECUTOR_MEMORY"))
    .getOrCreate()
)
# only needed when i am performing a shuffle operation like repartition, join, groupby, etc.
# Coalesce is not a shuffle operation, so it can be used without increasing memory.
#    .config("spark.driver.memory", os.getenv("SPARK_DRIVER_MEMORY"))

'''
##  IMP:

shuffle operations are join, repartition, 
groupby, reduceByKey(), sorting operations

shuffle operations are expensive coz they perform multiple backend steps
like serialization-deserialization, compression, encryption, 
data reorganization (sorting, hashing)
'''

'''
Least Expensive opertions are:
filter, where, select, withColumn, drop, rename, union, coalesce etc. 
coz these are row level operations 
and do not require data movement across the cluster. 
'''


def run_data_cleaning() -> DataFrame:
    input_path = "data/gold/unified_performance_data/"
    output_path = "data/gold/cleaned_performance_data/"

    df = spark.read.parquet(input_path)
    # Do not use .repartition(n) coz it also shuffles the data points, which makes it expensive
    # Repartition before transformations to optimize performance
    
    cleaned_df = df.select(
            "category",
            "reporting_period",
            "deal_id",
            "loan_id",
            "orig_loan_term",
            "current_interest_rate",
            "original_upb",
            "current_actual_upb",
            "borrower_credit_score",
            "original_ltv",
            "original_cltv",
            "original_dti",
            "servicer_name",
            "loan_age",
            "remaining_months_to_maturity",
            "actual_loss_amount",
            "modification_flag",
            "prepayment_flag"
    ).filter(
            (df.borrower_credit_score.between(300, 850)) &
            (df.original_dti.between(0, 65)) &
            (df.original_ltv.between(6, 105)) &
            (df.original_cltv >= df.original_ltv) &
            (df.original_cltv.between(6, 200)) &
            (df.loan_age >= 0)
    )
    cleaned_df = cleaned_df.withColumn("modification_flag", F.when(F.trim(cleaned_df.modification_flag) == "", "N").otherwise(cleaned_df.modification_flag))

    print(f"Earlier partitions: {cleaned_df.rdd.getNumPartitions()}")
    #checked current partitions = 18

    # 18 repartitions will be turned back to 20 larger files to save memory and speed up downstream processing
    cleaned_df.coalesce(10).write.mode("overwrite").parquet(output_path)
    print(f"Phase A complete: Cleaned gold layer stored at: {output_path}")
    print(f"Current partitions: {cleaned_df.rdd.getNumPartitions()}")
    return cleaned_df

if __name__ == "__main__":
    run_data_cleaning()