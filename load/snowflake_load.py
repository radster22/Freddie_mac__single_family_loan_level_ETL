import os
from dotenv import load_dotenv
import snowflake.connector 
import glob

load_dotenv()

connection_parameters = {
    "account": os.getenv("SNOWFLAKE_ACCOUNT"),
    "user": os.getenv("SNOWFLAKE_USER"),
    "authenticator": "externalbrowser",   #will open a new browser for auth
    "private_key_file": "/app/rsa_key.p8",
    "role": os.getenv("SNOWFLAKE_ROLE"),
    "warehouse": os.getenv("SNOWFLAKE_WAREHOUSE"),
    "database": "MORTGAGE_DB",
    "schema": "GOLD_LAYER"
}

def load_data():
    conn = snowflake.connector.connect(**connection_parameters)

    cur = conn.cursor()

    stage_name = "Performance_GOLD_STAGE"
    input_path = "/app/data/gold/final_performance_data/"
    files = glob.glob(input_path + "**/*.parquet", recursive=True)

    print("Uploading files to the stage")

    for f in files:
        cur.execute(f"""
            PUT file://{f} @{stage_name}
            AUTO_COMPRESS=TRUE
            OVERWRITE=TRUE                
        """)
    print("Loading data into table...")

    cur.execute(f"""
        COPY INTO Financial_performance_table
        FROM @{stage_name}
        FILE_FORMAT = (TYPE = PARQUET)
        MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
        ON_ERROR = 'ABORT_STATEMENT'
    """)
    print("Successfully loaded 40mil records into Snowflake")

    cur.close()
    conn.close()
    

if __name__ == "__main__":
    load_data()

