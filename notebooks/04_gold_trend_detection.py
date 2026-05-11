# Databricks notebook source
# 04_gold_trend_detection.py
# Gold Trend Detection - LAG-based Trend Analysis

# COMMAND ----------

# Import required libraries
from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip
from pyspark.sql.functions import col, lag, avg, when, round, expr
from pyspark.sql.window import Window
import pyspark.sql.functions as F

# Initialize Spark session with Delta Lake support (for local execution)
spark = configure_spark_with_delta_pip(SparkSession.builder.appName("DarkStoreReplenishment")).getOrCreate()

# COMMAND ----------

# Read Silver enriched orders
print("Reading Silver enriched orders for trend analysis...")

enriched_orders = spark.table("silver.enriched_orders")

# COMMAND ----------

# Aggregate weekly demand per dark_store × product
print("Aggregating weekly demand patterns...")

weekly_demand = enriched_orders.groupBy("dark_store_id", "product_id", "pseudo_week") \
    .agg(
        count("order_id").alias("weekly_orders"),
        sum("reordered").alias("weekly_reorders")
    )

# COMMAND ----------

# Compute rolling averages and LAG comparisons
print("Computing trend metrics using window functions...")

# Window for trend analysis
trend_window = Window.partitionBy("dark_store_id", "product_id").orderBy("pseudo_week")

weekly_demand_trends = weekly_demand \
    .withColumn("prev_week_orders", lag("weekly_orders", 1).over(trend_window)) \
    .withColumn("prev_2week_orders", lag("weekly_orders", 2).over(trend_window)) \
    .withColumn("rolling_3w_avg", avg("weekly_orders").over(trend_window.rowsBetween(-2, 0)))

# COMMAND ----------

# Calculate week-over-week growth
weekly_demand_trends = weekly_demand_trends \
    .withColumn("wow_growth", 
                when(col("prev_week_orders") == 0, 
                     when(col("weekly_orders") > 0, 999, 0))
                .otherwise(round(((col("weekly_orders") - col("prev_week_orders")) / col("prev_week_orders")) * 100, 2)))

# COMMAND ----------

# Determine trend labels
print("Assigning trend labels...")

weekly_demand_trends = weekly_demand_trends \
    .withColumn("trend_label",
                when(col("wow_growth") > 50, "EMERGING")
                .when(col("wow_growth") > 10, "GROWING")
                .when((col("wow_growth") >= -10) & (col("wow_growth") <= 10), "STABLE")
                .when(col("wow_growth") > -50, "DECLINING")
                .otherwise("CRITICAL_DECLINE"))

# COMMAND ----------

# Aggregate to product level for final trends table
print("Aggregating to product-level trend summary...")

product_trends = weekly_demand_trends.groupBy("dark_store_id", "product_id") \
    .agg(
        avg("wow_growth").alias("avg_wow_growth"),
        avg("rolling_3w_avg").alias("avg_rolling_3w_demand"),
        F.collect_list("trend_label").alias("trend_labels_list")
    ) \
    .withColumn("trend_label", 
                when(F.array_contains(col("trend_labels_list"), "CRITICAL_DECLINE"), "CRITICAL_DECLINE")
                .when(F.array_contains(col("trend_labels_list"), "DECLINING"), "DECLINING")
                .when(F.array_contains(col("trend_labels_list"), "EMERGING"), "EMERGING")
                .when(F.array_contains(col("trend_labels_list"), "GROWING"), "GROWING")
                .otherwise("STABLE"))

# COMMAND ----------

# Calculate trend decline severity for InventoryRiskScore
product_trends = product_trends \
    .withColumn("trend_decline_score",
                when(col("trend_label") == "CRITICAL_DECLINE", 1.0)
                .when(col("trend_label") == "DECLINING", 0.7)
                .when(col("trend_label") == "STABLE", 0.3)
                .when(col("trend_label") == "GROWING", 0.1)
                .otherwise(0.0))

# COMMAND ----------

# Final gold trends table
gold_sku_trends = product_trends.select(
    "dark_store_id",
    "product_id",
    "avg_wow_growth",
    "avg_rolling_3w_demand",
    "trend_label",
    "trend_decline_score"
)

# COMMAND ----------

# Write to Gold Delta table
print("Writing to Gold Delta table...")

# Define local paths for Delta tables
delta_base_path = "/tmp/delta"
gold_path = f"{delta_base_path}/gold"
import os
os.makedirs(f"{gold_path}/sku_trends", exist_ok=True)

gold_sku_trends.write.format("delta").mode("overwrite").save(f"{gold_path}/sku_trends")

# Create table from Delta path
spark.sql("CREATE DATABASE IF NOT EXISTS gold")
spark.sql(f"CREATE TABLE IF NOT EXISTS gold.sku_trends USING DELTA LOCATION '{gold_path}/sku_trends'")

# COMMAND ----------

# Verify table
print("Verifying Gold trends table...")
spark.sql("SELECT trend_label, COUNT(*) as products FROM gold.sku_trends GROUP BY trend_label ORDER BY products DESC").display()

# COMMAND ----------

print("Gold trend detection completed successfully!")
print("Trend analysis using LAG window functions and pseudo-temporal progression.")