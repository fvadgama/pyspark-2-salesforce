"""
PySpark script to connect to Salesforce and retrieve the 10 latest Accounts.

Dependencies:
    pip install spark-salesforce
    OR use the spark-xml / spark-avro connector with the Salesforce Bulk API.

The recommended approach uses the open-source Spark Salesforce connector:
    https://github.com/springml/spark-salesforce

Submit with:
    spark-submit \
        --packages com.springml:spark-salesforce_2.12:1.1.3 \
        salesforce_accounts.py
"""

import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# ---------------------------------------------------------------------------
# 1. Configuration — prefer environment variables over hard-coded secrets
# ---------------------------------------------------------------------------
SF_USERNAME  = os.environ.get("SF_USERNAME",  "your_salesforce_username@example.com")
SF_PASSWORD  = os.environ.get("SF_PASSWORD",  "your_salesforce_password")
SF_TOKEN     = os.environ.get("SF_TOKEN",     "your_salesforce_security_token")   # append to password if login fails
SF_LOGIN_URL = os.environ.get("SF_LOGIN_URL", "https://login.salesforce.com")     # use test.salesforce.com for sandbox

# SOQL query — fetch the 10 most recently created Accounts
SOQL_QUERY = """
    SELECT
        Id,
        Name,
        Type,
        Industry,
        AnnualRevenue,
        NumberOfEmployees,
        BillingCity,
        BillingCountry,
        Phone,
        Website,
        OwnerId,
        CreatedDate,
        LastModifiedDate
    FROM Account
    ORDER BY CreatedDate DESC
    LIMIT 10
"""

# ---------------------------------------------------------------------------
# 2. Create Spark Session
# ---------------------------------------------------------------------------
spark = (
    SparkSession.builder
    .appName("Salesforce_Latest_Accounts")
    # The connector jar must be on the classpath — added via --packages at submit time
    .config("spark.jars.packages", "com.springml:spark-salesforce_2.12:1.1.3")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# ---------------------------------------------------------------------------
# 3. Read from Salesforce using the Spark Salesforce connector
# ---------------------------------------------------------------------------
print("Connecting to Salesforce and executing SOQL query …")

sf_df = (
    spark.read
    .format("com.springml.spark.salesforce")
    .option("username",  SF_USERNAME)
    .option("password",  SF_PASSWORD + SF_TOKEN)   # password + security token concatenated
    .option("login",     SF_LOGIN_URL)
    .option("soql",      SOQL_QUERY)
    .option("version",   "56.0")                   # Salesforce API version
    .load()
)

# ---------------------------------------------------------------------------
# 4. Basic transformations / type casting
# ---------------------------------------------------------------------------
accounts_df = (
    sf_df
    .withColumn("CreatedDate",      F.to_timestamp("CreatedDate"))
    .withColumn("LastModifiedDate", F.to_timestamp("LastModifiedDate"))
    .withColumn("AnnualRevenue",    F.col("AnnualRevenue").cast("double"))
    .withColumn("NumberOfEmployees",F.col("NumberOfEmployees").cast("integer"))
    # Ensure the result is ordered latest-first even after Spark shuffle
    .orderBy(F.col("CreatedDate").desc())
)

# ---------------------------------------------------------------------------
# 5. Show results
# ---------------------------------------------------------------------------
print(f"\n{'='*60}")
print("Top 10 Latest Salesforce Accounts")
print('='*60)

accounts_df.show(10, truncate=False)
accounts_df.printSchema()

print(f"\nTotal records fetched: {accounts_df.count()}")

# ---------------------------------------------------------------------------
# 6. Optional — persist results (uncomment as needed)
# ---------------------------------------------------------------------------

# --- Save as Parquet ---
# output_path = "s3://your-bucket/salesforce/accounts/latest/"
# accounts_df.write.mode("overwrite").parquet(output_path)
# print(f"Results written to Parquet: {output_path}")

# --- Save as CSV ---
# accounts_df.coalesce(1).write.mode("overwrite").option("header", True).csv("./output/accounts_csv")

# --- Write to a Delta table (requires Delta Lake) ---
# accounts_df.write.format("delta").mode("overwrite").save("./output/accounts_delta")

# ---------------------------------------------------------------------------
# 7. Clean up
# ---------------------------------------------------------------------------
spark.stop()
print("\nSpark session stopped. Done.")
