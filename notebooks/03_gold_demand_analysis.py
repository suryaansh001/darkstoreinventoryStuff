# Databricks notebook source
# 03_gold_demand_analysis.py
# Gold Demand Analytics - SKU Velocity + ABC Analysis

# COMMAND ----------

# Import required libraries
from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip
from pyspark.sql.functions import col, count, sum, avg, stddev, when, percentile_approx, expr, round
from pyspark.sql.window import Window
import pyspark.sql.functions as F

# Initialize Spark session with Delta Lake support (for local execution)
spark = configure_spark_with_delta_pip(SparkSession.builder.appName("DarkStoreReplenishment")).getOrCreate()

# COMMAND ----------

# Read Silver table
print("Reading Silver enriched orders...")

enriched_orders = spark.table("silver.enriched_orders")

# COMMAND ----------

# Create Gold database
spark.sql("CREATE DATABASE IF NOT EXISTS gold")

# COMMAND ----------

# SKU Velocity Analysis per dark_store × product
print("Computing SKU velocity metrics...")

sku_velocity = enriched_orders.groupBy("dark_store_id", "product_id", "product_name", "department") \
    .agg(
        count("order_id").alias("total_orders"),
        sum("reordered").alias("total_reorders"),
        count("user_id").alias("unique_customers"),
        avg("reorder_session_flag").alias("reorder_rate"),
        stddev("pseudo_week").alias("demand_volatility_raw")
    ) \
    .withColumn("reorder_rate", round(col("reorder_rate"), 3)) \
    .withColumn("demand_volatility", 
                when(col("demand_volatility_raw").isNull(), 0)
                .otherwise(round(col("demand_volatility_raw") / col("total_orders"), 3)))

# COMMAND ----------

# ABC Analysis using Pareto principle
print("Performing ABC/Pareto analysis...")

# Calculate total orders per store
store_totals = sku_velocity.groupBy("dark_store_id") \
    .agg(sum("total_orders").alias("store_total_orders"))

# Join and calculate cumulative percentage
abc_analysis = sku_velocity.join(store_totals, on="dark_store_id", how="left") \
    .withColumn("order_percentage", round((col("total_orders") / col("store_total_orders")) * 100, 2))

# Window for cumulative sum
abc_window = Window.partitionBy("dark_store_id").orderBy(col("order_percentage").desc())

abc_analysis = abc_analysis \
    .withColumn("cumulative_percentage", 
                sum("order_percentage").over(abc_window)) \
    .withColumn("abc_class",
                when(col("cumulative_percentage") <= 80, "A")
                .when(col("cumulative_percentage") <= 95, "B")
                .otherwise("C"))

# COMMAND ----------

# Store-SKU Affinity Index
print("Computing store-SKU affinity index...")

# City-wide average orders per product
city_avg = enriched_orders.groupBy("product_id") \
    .agg(avg(count("order_id").over(Window.partitionBy("product_id"))).alias("city_avg_orders"))

# Per store orders
store_product_orders = enriched_orders.groupBy("dark_store_id", "product_id") \
    .agg(count("order_id").alias("store_product_orders"))

# Calculate affinity
affinity_df = store_product_orders \
    .join(city_avg, on="product_id", how="left") \
    .withColumn("affinity_index", 
                when(col("city_avg_orders") == 0, 1.0)
                .otherwise(round(col("store_product_orders") / col("city_avg_orders"), 2)))

# Join affinity back to main analysis
demand_analysis = abc_analysis \
    .join(affinity_df.select("dark_store_id", "product_id", "affinity_index"), 
          on=["dark_store_id", "product_id"], how="left")

# COMMAND ----------

# Final SKU velocity table
gold_sku_velocity = demand_analysis.select(
    "dark_store_id",
    "product_id", 
    "product_name",
    "department",
    "total_orders",
    "total_reorders",
    "unique_customers",
    "reorder_rate",
    "demand_volatility",
    "abc_class",
    "affinity_index"
)

# COMMAND ----------

# Write to Gold Delta table
print("Writing to Gold Delta table...")

# Define local paths for Delta tables
delta_base_path = "/tmp/delta"
gold_path = f"{delta_base_path}/gold"
import os
os.makedirs(f"{gold_path}/sku_velocity", exist_ok=True)

gold_sku_velocity.write.format("delta").mode("overwrite").save(f"{gold_path}/sku_velocity")

# Create table from Delta path
spark.sql("CREATE DATABASE IF NOT EXISTS gold")
spark.sql(f"CREATE TABLE IF NOT EXISTS gold.sku_velocity USING DELTA LOCATION '{gold_path}/sku_velocity'")

# COMMAND ----------

# Verify table
print("Verifying Gold SKU velocity table...")
spark.sql("SELECT COUNT(*) as total_sku_store_combinations FROM gold.sku_velocity").display()
spark.sql("SELECT dark_store_id, abc_class, COUNT(*) as skus FROM gold.sku_velocity GROUP BY dark_store_id, abc_class ORDER BY dark_store_id, abc_class").display()

# COMMAND ----------

print("Gold demand analytics completed successfully!")
print("SKU velocity, ABC analysis, and affinity indexing computed.")