import os
from snowflake.snowpark import Session
import snowflake.connector
from snowflake.snowpark.session import Session
from snowflake.snowpark import functions as F
from snowflake.snowpark.types import *
from snowflake.snowpark.functions import udf
import datetime as dt
import configparser
from dotenv import load_dotenv



"""CONNECTION_PARAMETERS = {
    "account": os.environ[""ODKJGHM-RT35652""],
    "user": os.environ["OMKUSHWAHA"],
    "password": os.environ["Omprakash@698765"],
    "role": "ACCOUNTADMIN",
    "database": "CAPSTONE_BRONZE_DB",
    "warehouse": "CAPSTONE_WH",
    "schema": "RAW",
}
conn = snowflake.connector.connect(
    user="OMKUSHWAHA",
    password="Omprakash@698765",
    account="OODKJGHM-RT35652.snowflakecomputing.com",
    warehouse="CAPSTONE_WH",
    database="CAPSTONE_BRONZE_DB",
    schema="RAW" """
    


CONNECTION_PARAMETERS = {
    "account": "Oodkjghm-rt35652.snowflakecomputing.com",
    "user": "OMKUSHWAHA",
    "password": "XXXXX",
    "role": "ACCOUNTADMIN",
    "database": "CAPSTONE_BRONZE_DB",
    "warehouse": "COMPUTE_WH",
    "schema": "PUBLIC",
}


session = Session.builder.configs(CONNECTION_PARAMETERS).create()

row = session.sql("""
    SELECT
      CURRENT_ACCOUNT() AS account,
      CURRENT_USER() AS user,
      CURRENT_ROLE() AS role,
      CURRENT_WAREHOUSE() AS warehouse,
      CURRENT_DATABASE() AS database,
      CURRENT_SCHEMA() AS schema,
      CURRENT_VERSION() AS version
""").collect()[0]

print("Connection OK:", row)

session.close()
