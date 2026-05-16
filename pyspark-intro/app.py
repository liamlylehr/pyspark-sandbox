from pyspark.sql import SparkSession

# SparkSession is the entry point to all PySpark functionality.
# Every PySpark app starts by creating one.
# .builder sets config, .getOrCreate() returns existing session or creates a new one.
spark = SparkSession.builder \
    .appName("PySpark Learning App") \
    .getOrCreate()

# Suppress verbose logs so output is readable
spark.sparkContext.setLogLevel("ERROR")

print("Spark session started!")
print(f"Spark version: {spark.version}")

# --- Step 2: Create a DataFrame ---

# Raw data as a list of tuples
data = [
    ("Alice", "Engineering", 95000),
    ("Bob",   "Marketing",   72000),
    ("Carol", "Engineering", 105000),
    ("Dave",  "Marketing",   68000),
    ("Eve",   "Engineering", 88000),
    ("Frank", "HR",          61000),
]

# Column names for the DataFrame
columns = ["name", "department", "salary"]

# createDataFrame() converts the Python list into a distributed Spark DataFrame.
# Spark infers the schema (data types) from the data automatically.
df = spark.createDataFrame(data, schema=columns)

# printSchema() shows the column names and inferred data types
df.printSchema()

# show() prints the first N rows in a table format (default 20)
df.show()

# --- Step 3: Filter and Select ---

# select() picks specific columns — like SELECT in SQL
# Returns a new DataFrame (Spark DataFrames are immutable)
df.select("name", "salary").show()

# filter() keeps only rows that match a condition
# You can write conditions using column expressions or SQL-style strings
engineers = df.filter(df["department"] == "Engineering")
engineers.show()

# Chain them together: select only name/salary from engineers
engineers.select("name", "salary").filter(df["department"] == "Engineering").show()

# --- Step 4: groupBy and Aggregations ---
from pyspark.sql import functions as F

# groupBy() groups rows by a column — like SQL GROUP BY
# You must follow it with an aggregation function
df.groupBy("department").count().show()

# avg(), sum(), min(), max() are aggregation functions from pyspark.sql.functions
# alias() renames the resulting column
df.groupBy("department") \
    .agg(
        F.avg("salary").alias("avg_salary"),
        F.max("salary").alias("max_salary"),
        F.count("name").alias("headcount")
    ).show()

# --- Step 5: withColumn ---

# withColumn() adds a new column or replaces an existing one.
# First arg is the new column name, second is the expression to compute it.

# Compute annual bonus as 10% of salary
df_with_bonus = df.withColumn("bonus", F.round(df["salary"] * 0.10, 2))
df_with_bonus.show()

# You can also derive a column from a condition using F.when() — like SQL CASE WHEN
# F.when(condition, value).otherwise(value)
df_with_level = df_with_bonus.withColumn(
    "level",
    F.when(df["salary"] >= 90000, "Senior")
     .when(df["salary"] >= 70000, "Mid")
     .otherwise("Junior")
)
df_with_level.show()

# --- Step 6: Write results to disk ---

# write.csv() saves the DataFrame as a CSV file.
# Spark writes one file per partition — so the output is a folder, not a single file.
# mode="overwrite" replaces the folder if it already exists.
# header=True includes column names in the output.
df_with_level.write.csv("output/employees", mode="overwrite", header=True)
print("Written to output/employees/")

# You can also write as Parquet — a columnar format preferred in production
# because it's faster to read and much smaller on disk than CSV.
df_with_level.write.parquet("output/employees_parquet", mode="overwrite")
print("Written to output/employees_parquet/")

# Stop the Spark session when done to free resources
spark.stop()
print("Done.")
