import json
import sys
import time

from awsglue.utils import getResolvedOptions
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

start = time.time()

# 1. Get the bucket name and start Spark
args = getResolvedOptions(sys.argv, ["bucket"])
BASE = f"s3://{args['bucket']}"
spark = SparkSession.builder.getOrCreate()


def to_number(column):
    """Turn money text like '€101348.88' into the number 101348.88."""
    return F.regexp_replace(column, "[^0-9.-]", "").cast("double")


def yes_no(column):
    """Turn Yes/No into 1/0. Anything else becomes empty."""
    return F.when(F.col(column) == "Yes", 1).when(F.col(column) == "No", 0)


# 2. EXTRACT: every column starts as text
raw_customers = spark.read.csv(f"{BASE}/raw/customers.csv", header=True)
raw_accounts = spark.read.csv(f"{BASE}/raw/accounts.csv", header=True)

# 3. Count, remove exact duplicates, count again
rows_read = raw_customers.count() + raw_accounts.count()
raw_customers = raw_customers.dropDuplicates()
raw_accounts = raw_accounts.dropDuplicates()
duplicates = rows_read - raw_customers.count() - raw_accounts.count()

# 4. TRANSFORM: fix the problems in data_issues.md
customers = raw_customers.select(                      # Surname is left out
    F.col("CustomerId").alias("customer_id"),
    F.col("CreditScore").cast("int").alias("credit_score"),
    F.when(F.col("Geography").isin("FRA", "French"), "France")
     .otherwise(F.col("Geography")).alias("country"),
    F.col("Gender").alias("gender"),
    F.col("Age").cast("double").cast("int").alias("age"),
    F.col("Tenure").cast("int").alias("tenure"),
    to_number("EstimatedSalary").alias("salary"),
)

# 5. The fake salary (-999999) becomes empty
customers = customers.withColumn(
    "salary", F.when(F.col("salary") >= 0, F.col("salary")))

accounts = raw_accounts.select(                        # HasCrCard and Tenure are left out
    F.col("CustomerId").alias("customer_id"),
    to_number("Balance").alias("balance"),
    F.col("NumOfProducts").cast("int").alias("products"),
    yes_no("IsActiveMember").alias("is_active"),
    F.col("Exited").cast("int").alias("churned"),
)

# 6. Full join, so customers missing from either file still show up
joined = customers.join(accounts, "customer_id", "full")

# 7. VALIDATE: give every bad row a reason, then split good from bad
checked = joined.withColumn(
    "reason",
    F.when(F.col("customer_id").isNull(), "missing_customer_id")
     .when(F.col("credit_score").isNull(), "missing_customer_info")
     .when(F.col("churned").isNull(), "missing_account_info")
     .when(F.col("balance").isNull() | (F.col("balance") < 0), "bad_balance")
     .when(~F.col("country").isin("France", "Germany", "Spain"), "unknown_country"),
).cache()

good = checked.filter(F.col("reason").isNull()).drop("reason")
rejected = checked.filter(F.col("reason").isNotNull())

total = checked.count()
rows_rejected = rejected.count()
rows_written = good.count()

# 8. Stop the job if something is seriously wrong
if good.select("customer_id").distinct().count() != rows_written:
    raise ValueError("A customer appears more than once")
if rows_rejected > 0.05 * total:
    raise ValueError(f"Too many bad rows: {rows_rejected} of {total}")

# 9. LOAD: overwrite means a re-run replaces the old output
good.coalesce(1).write.mode("overwrite").parquet(f"{BASE}/curated/customers/")
rejected.coalesce(1).write.mode("overwrite").parquet(f"{BASE}/rejected/customers/")

# 10. One JSON line for the logs
print(json.dumps({
    "rows_read": rows_read,
    "duplicates": duplicates,
    "rows_rejected": rows_rejected,
    "rows_written": rows_written,
    "run_seconds": round(time.time() - start, 1),
}))