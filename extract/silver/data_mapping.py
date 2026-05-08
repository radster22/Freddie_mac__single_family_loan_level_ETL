import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, DoubleType, IntegerType, IntegerType
from pyspark.sql.dataframe import DataFrame

CRT_MAPPING = {
    "col_1": ("reporting_period", StringType()),
    "col_2": ("deal_id", StringType()), 
    "col_3": ("loan_id", StringType()), 
    "col_11": ("orig_loan_term", IntegerType()), 
    "col_12": ("current_interest_rate", DoubleType()),
    "col_13": ("original_upb", DoubleType()),   
    "col_41": ("current_actual_upb", DoubleType()),     # change from 14 to 41
    "col_23": ("borrower_credit_score", IntegerType()),  # change from 24 to 23
    "col_24": ("original_ltv", IntegerType()),          # change from 25 to 24
    "col_25": ("original_cltv", IntegerType()),     # change from 26 to 25
    "col_26": ("original_dti", IntegerType()),      # change from 27 to 26
    "col_33": ("servicer_name", StringType()),  
    "col_34": ("loan_age", IntegerType()),  # change from 35 to 34
    "col_35": ("remaining_months_to_maturity", IntegerType()), # change from 36 to 35
    "col_42": ("actual_loss_amount", DoubleType()), # change from 40 to 42
    "col_46": ("modification_flag", StringType()),  #Should contain Y(Current Period modification)/P(Prior period modification)/N(Not Modified) values, change from 41 to 46
    "col_89": ("prepayment_flag", StringType())     #Should contain Y/N values, change from 43 to 89
}

spark = (
    SparkSession.builder
    .appName("AFE_Gold_Layer_Creation")
    .getOrCreate()
)

def create_unified_gold_layer() -> DataFrame:
    silver_base = "data/silver/categorized_values/"

    categories = ["DNA", "HQA", "HRP", "AFH", "SPH", "SPL"]
    unified_df = None
    
    for cat in categories:
        print(f"Mapping and Unioning: {cat}")
        path = f"{silver_base}{cat}/"
        df = spark.read.parquet(path)

        select_exprs = []
        for col_name, (new_col, data_type) in CRT_MAPPING.items():
            # I tried using try_cast to handle any potential data issues during type conversion, but its not available in this version of Spark. 
            # For now, I'll just select the columns as strings and we can handle type conversion later if needed.
            type_str = data_type.simpleString().upper()
            select_exprs.append(F.expr(f"try_cast({col_name} AS {type_str})").alias(new_col))        
        
        cleaner_df = df.select("category", *select_exprs)

        if unified_df is None:
            unified_df = cleaner_df
        else:
            unified_df = unified_df.union(cleaner_df)

    output_path = "data/gold/unified_performance_data/"
    unified_df.write.mode("overwrite").partitionBy("category").parquet(output_path)
    print(f"Unified gold layer stored at: {output_path}")
    return unified_df

if __name__ == "__main__":
    unified_df = create_unified_gold_layer()
    unified_df.show(10)
    unified_df.printSchema()

