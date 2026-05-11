# Databricks notebook source
# 01_bronze_ingestion.py
# Bronze Layer - Raw Ingestion into Delta Tables

# COMMAND ----------

# Import required libraries
from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip
from pyspark.sql.functions import current_timestamp, lit, col, when, rand
from pyspark.sql.types import StringType
import pyspark.sql.functions as F

# Initialize Spark session with Delta Lake support (for local execution)
spark = configure_spark_with_delta_pip(SparkSession.builder.appName("DarkStoreReplenishment")).getOrCreate()

# COMMAND ----------

# Define file paths (adjust based on your Databricks file store location)
# Assuming files are uploaded to dbfs:/FileStore/data/
base_path = "file:///home/suri/proj/celebla/darkstore/data/"

orders_path = base_path + "orders.csv"
order_products_prior_path = base_path + "order_products__prior.csv"
order_products_train_path = base_path + "order_products__train.csv"
products_path = base_path + "products.csv"
aisles_path = base_path + "aisles.csv"
departments_path = base_path + "departments.csv"

# COMMAND ----------

# Read raw CSV files
print("Reading raw CSV files...")

orders_df = spark.read.csv(orders_path, header=True, inferSchema=True)
order_products_prior_df = spark.read.csv(order_products_prior_path, header=True, inferSchema=True)
order_products_train_df = spark.read.csv(order_products_train_path, header=True, inferSchema=True)
products_df = spark.read.csv(products_path, header=True, inferSchema=True)
aisles_df = spark.read.csv(aisles_path, header=True, inferSchema=True)
departments_df = spark.read.csv(departments_path, header=True, inferSchema=True)

# COMMAND ----------

# Add metadata columns
print("Adding metadata columns...")

orders_df = orders_df.withColumn("_ingest_ts", current_timestamp()) \
                     .withColumn("source_file", lit("orders.csv"))

order_products_prior_df = order_products_prior_df.withColumn("_ingest_ts", current_timestamp()) \
                                                 .withColumn("source_file", lit("order_products__prior.csv"))

order_products_train_df = order_products_train_df.withColumn("_ingest_ts", current_timestamp()) \
                                                 .withColumn("source_file", lit("order_products__train.csv"))

products_df = products_df.withColumn("_ingest_ts", current_timestamp()) \
                         .withColumn("source_file", lit("products.csv"))

aisles_df = aisles_df.withColumn("_ingest_ts", current_timestamp()) \
                     .withColumn("source_file", lit("aisles.csv"))

departments_df = departments_df.withColumn("_ingest_ts", current_timestamp()) \
                               .withColumn("source_file", lit("departments.csv"))

# COMMAND ----------

# Create simulated dark_store_id for orders
# Simulate regional segmentation based on user_id patterns
print("Creating simulated dark_store_id...")

# Define store zones
store_zones = ["Residential_North", "Corporate_Zone", "College_Area", "IT_Hub", "Mall_Vicinity", "Hospital_Zone"]

# Assign dark_store_id based on user_id modulo
orders_df = orders_df.withColumn("dark_store_id",
    when((col("user_id") % 6) == 0, "DS001")
    .when((col("user_id") % 6) == 1, "DS002")
    .when((col("user_id") % 6) == 2, "DS003")
    .when((col("user_id") % 6) == 3, "DS004")
    .when((col("user_id") % 6) == 4, "DS005")
    .otherwise("DS006")
)

# Map to store zones
store_zone_mapping = {
    "DS001": "Residential_North",
    "DS002": "Corporate_Zone",
    "DS003": "College_Area",
    "DS004": "IT_Hub",
    "DS005": "Mall_Vicinity",
    "DS006": "Hospital_Zone"
}

orders_df = orders_df.withColumn("store_zone",
    when(col("dark_store_id") == "DS001", "Residential_North")
    .when(col("dark_store_id") == "DS002", "Corporate_Zone")
    .when(col("dark_store_id") == "DS003", "College_Area")
    .when(col("dark_store_id") == "DS004", "IT_Hub")
    .when(col("dark_store_id") == "DS005", "Mall_Vicinity")
    .otherwise("Hospital_Zone")
)

# COMMAND ----------

# Create Bronze Delta tables
print("Creating Bronze Delta tables...")

# Define local paths for Delta tables
delta_base_path = "/tmp/delta"
bronze_path = f"{delta_base_path}/bronze"

# Create directories
import os
os.makedirs(bronze_path, exist_ok=True)

# Write tables to Delta format
orders_df.write.format("delta").mode("overwrite").save(f"{bronze_path}/orders")
order_products_prior_df.write.format("delta").mode("overwrite").save(f"{bronze_path}/order_products_prior")
order_products_train_df.write.format("delta").mode("overwrite").save(f"{bronze_path}/order_products_train")
products_df.write.format("delta").mode("overwrite").save(f"{bronze_path}/products")
aisles_df.write.format("delta").mode("overwrite").save(f"{bronze_path}/aisles")
departments_df.write.format("delta").mode("overwrite").save(f"{bronze_path}/departments")

# Create tables from Delta paths
spark.sql(f"CREATE DATABASE IF NOT EXISTS bronze")
spark.sql(f"CREATE TABLE IF NOT EXISTS bronze.orders USING DELTA LOCATION '{bronze_path}/orders'")
spark.sql(f"CREATE TABLE IF NOT EXISTS bronze.order_products_prior USING DELTA LOCATION '{bronze_path}/order_products_prior'")
spark.sql(f"CREATE TABLE IF NOT EXISTS bronze.order_products_train USING DELTA LOCATION '{bronze_path}/order_products_train'")
spark.sql(f"CREATE TABLE IF NOT EXISTS bronze.products USING DELTA LOCATION '{bronze_path}/products'")
spark.sql(f"CREATE TABLE IF NOT EXISTS bronze.aisles USING DELTA LOCATION '{bronze_path}/aisles'")
spark.sql(f"CREATE TABLE IF NOT EXISTS bronze.departments USING DELTA LOCATION '{bronze_path}/departments'")

# COMMAND ----------

# Verify tables
print("Verifying Bronze tables...")
spark.sql("SHOW TABLES IN bronze").display()

# COMMAND ----------

print("Bronze layer ingestion completed successfully!")
print("Simulated dark stores created with regional segmentation.")