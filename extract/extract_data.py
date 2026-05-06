import snowflake.connector
from typing import Any
import os
from dotenv import load_dotenv

# Load environment variables from .env file
load_dotenv()

def get_snowflake_connection(self) -> Any:
    return snowflake.connector.connect(
        account=os.getenv("SNOWFLAKE_ACCOUNT"),
        user=os.getenv("SNOWFLAKE_USER"),
        password=os.getenv("SNOWFLAKE_PASSWORD"),
        warehouse=os.getenv("SNOWFLAKE_WAREHOUSE"),
        database=os.getenv("SNOWFLAKE_DATABASE"),
        schema=os.getenv("SNOWFLAKE_SCHEMA"),
        role=os.getenv("SNOWFLAKE_ROLE")
    )
# snowflake doesnt have any data, i need to extract from data/raw
def extract_raw_data(self, file_path: str) -> Any:
    # Implement the logic to extract data from the specified raw file
    pass

def extract_data(self, query: str) -> Any:
    conn = self.get_snowflake_connection()
    cursor = conn.cursor()
    cursor.execute(query)
    return cursor.fetchall()
