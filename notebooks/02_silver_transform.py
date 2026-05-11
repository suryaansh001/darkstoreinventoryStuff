# Databricks notebook source
# 02_silver_transform.py
# Silver Layer - Data Cleaning and Enrichment

# COMMAND ----------

# Import required libraries
from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip
from pyspark.sql.functions import col, when, dayofweek, hour, concat, lit, row_number, monotonically_increasing_id
from pyspark.sql.window import Window
import pyspark.sql.functions as F

# Initialize Spark session with Delta Lake support (for local execution)
spark = configure_spark_with_delta_pip(SparkSession.builder.appName("DarkStoreReplenishment")).getOrCreate()

# COMMAND ----------

# Read Bronze tables
print("Reading Bronze tables...")

orders_bronze = spark.table("bronze.orders")
order_products_prior = spark.table("bronze.order_products_prior")
products_bronze = spark.table("bronze.products")
aisles_bronze = spark.table("bronze.aisles")
departments_bronze = spark.table("bronze.departments")

# COMMAND ----------

# Create Silver database
spark.sql("CREATE DATABASE IF NOT EXISTS silver")

# COMMAND ----------

# Enrich order_products_prior with product details
print("Enriching order products with product metadata...")

order_products_enriched = order_products_prior \
    .join(products_bronze.select("product_id", "product_name", "aisle_id", "department_id"),
          on="product_id", how="left") \
    .join(aisles_bronze.select("aisle_id", "aisle"),
          on="aisle_id", how="left") \
    .join(departments_bronze.select("department_id", "department"),
          on="department_id", how="left")

# COMMAND ----------

# Join with orders to create master enriched table
print("Creating master enriched orders table...")

enriched_orders = order_products_enriched \
    .join(orders_bronze.select("order_id", "user_id", "order_number", "order_dow", "order_hour_of_day",
                               "days_since_prior_order", "dark_store_id", "store_zone"),
          on="order_id", how="left")

# COMMAND ----------

# Add temporal features
print("Adding temporal features...")

enriched_orders = enriched_orders \
    .withColumn("is_weekend", when(col("order_dow").isin([0, 6]), 1).otherwise(0)) \
    .withColumn("time_bucket",
                when((col("order_hour_of_day") >= 6) & (col("order_hour_of_day") < 12), "morning")
                .when((col("order_hour_of_day") >= 12) & (col("order_hour_of_day") < 17), "afternoon")
                .when((col("order_hour_of_day") >= 17) & (col("order_hour_of_day") < 22), "evening")
                .otherwise("night"))

# COMMAND ----------

# Add reorder session flag
print("Adding reorder session flag...")

enriched_orders = enriched_orders \
    .withColumn("reorder_session_flag", when(col("reordered") == 1, 1).otherwise(0))

# COMMAND ----------

# Create pseudo-temporal progression for trend analysis
print("Creating pseudo-temporal week buckets...")

# Window for user order sequence
user_window = Window.partitionBy("user_id").orderBy("order_number")

enriched_orders = enriched_orders \
    .withColumn("user_order_sequence", row_number().over(user_window)) \
    .withColumn("pseudo_week", ((col("user_order_sequence") - 1) / 7).cast("int") + 1)

# COMMAND ----------

# Select final columns for silver.enriched_orders
silver_enriched_orders = enriched_orders.select(
    "order_id",
    "product_id",
    "product_name",
    "department",
    "aisle",
    "user_id",
    "order_number",
    "user_order_sequence",
    "pseudo_week",
    "order_dow",
    "order_hour_of_day",
    "is_weekend",
    "time_bucket",
    "days_since_prior_order",
    "reordered",
    "reorder_session_flag",
    "dark_store_id",
    "store_zone",
    "add_to_cart_order"
)

# COMMAND ----------

# Write to Silver Delta table
print("Writing to Silver Delta table...")

# Define local paths for Delta tables
delta_base_path = "/tmp/delta"
silver_path = f"{delta_base_path}/silver"
import os
os.makedirs(f"{silver_path}/enriched_orders", exist_ok=True)

silver_enriched_orders.write.format("delta").mode("overwrite").save(f"{silver_path}/enriched_orders")

# Create table from Delta path
spark.sql("CREATE DATABASE IF NOT EXISTS silver")
spark.sql(f"CREATE TABLE IF NOT EXISTS silver.enriched_orders USING DELTA LOCATION '{silver_path}/enriched_orders'")

# COMMAND ----------

# Verify table
print("Verifying Silver table...")
spark.sql("SELECT COUNT(*) as total_records FROM silver.enriched_orders").display()
spark.sql("SELECT dark_store_id, store_zone, COUNT(*) as orders FROM silver.enriched_orders GROUP BY dark_store_id, store_zone ORDER BY dark_store_id").display()

# COMMAND ----------

print("Silver layer transformation completed successfully!")
print("Enriched orders table created with temporal features and regional simulation metadata.")