# Databricks notebook source
# 06_replenishment_plan.py
# Replenishment Intelligence Engine

# COMMAND ----------

# Import required libraries
from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip
from pyspark.sql.functions import col, when, round, expr
import pyspark.sql.functions as F

# Initialize Spark session with Delta Lake support (for local execution)
spark = configure_spark_with_delta_pip(SparkSession.builder.appName("DarkStoreReplenishment")).getOrCreate()

# COMMAND ----------

# Read Gold tables
print("Reading Gold tables for replenishment planning...")

inventory_risk = spark.table("gold.inventory_risk")
sku_velocity = spark.table("gold.sku_velocity")
sku_trends = spark.table("gold.sku_trends")

# COMMAND ----------

# Join all relevant data
print("Joining replenishment data...")

replenishment_data = inventory_risk \
    .join(sku_velocity.select("dark_store_id", "product_id", "store_zone", "abc_class", "affinity_index"), 
          on=["dark_store_id", "product_id"], how="left") \
    .join(sku_trends.select("dark_store_id", "product_id", "avg_rolling_3w_demand"), 
          on=["dark_store_id", "product_id"], how="left")

# COMMAND ----------

# Determine replenishment action based on business logic
print("Applying replenishment decision logic...")

replenishment_plan = replenishment_data \
    .withColumn("replenishment_action",
                when((col("abc_class") == "A") & (col("risk_level") == "LOW"), "SEND_MUST")
                .when((col("abc_class").isin(["A", "B"])) & (col("risk_level") == "MEDIUM") & (col("trend_label") != "CRITICAL_DECLINE"), "SEND_SHOULD")
                .when((col("trend_label") == "EMERGING") & (col("risk_level").isin(["LOW", "MEDIUM"])), "WATCH")
                .when((col("trend_label").isin(["DECLINING", "CRITICAL_DECLINE"])) & (col("risk_level") == "HIGH"), "STOP")
                .when((col("abc_class") == "C") & (col("affinity_index") < 1.0), "STOP")
                .otherwise("REVIEW"))

# COMMAND ----------

# Calculate recommended weekly quantity
print("Calculating recommended weekly quantities...")

replenishment_plan = replenishment_plan \
    .withColumn("safety_buffer", 
                when(col("risk_level") == "HIGH", 1.5)
                .when(col("risk_level") == "MEDIUM", 1.2)
                .otherwise(1.1)) \
    .withColumn("demand_multiplier",
                when(col("affinity_index") > 1.5, 1.3)
                .when(col("affinity_index") > 1.2, 1.2)
                .when(col("affinity_index") < 0.8, 0.8)
                .otherwise(1.0)) \
    .withColumn("recommended_weekly_qty",
                round(col("avg_rolling_3w_demand") * col("safety_buffer") * col("demand_multiplier"), 0))

# COMMAND ----------

# Final replenishment plan table
gold_replenishment_plan = replenishment_plan.select(
    "dark_store_id",
    "store_zone",
    "product_id",
    "product_name",
    "department",
    "abc_class",
    "reorder_rate",
    "trend_label",
    "affinity_index",
    "inventory_risk_score",
    "risk_level",
    "replenishment_action",
    "recommended_weekly_qty"
)

# COMMAND ----------

# Write to Gold Delta table
print("Writing to Gold Delta table...")

# Define local paths for Delta tables
delta_base_path = "/tmp/delta"
gold_path = f"{delta_base_path}/gold"
import os
os.makedirs(f"{gold_path}/replenishment_plan", exist_ok=True)

gold_replenishment_plan.write.format("delta").mode("overwrite").save(f"{gold_path}/replenishment_plan")

# Create table from Delta path
spark.sql("CREATE DATABASE IF NOT EXISTS gold")
spark.sql(f"CREATE TABLE IF NOT EXISTS gold.replenishment_plan USING DELTA LOCATION '{gold_path}/replenishment_plan'")

# COMMAND ----------

# Generate summary outputs
print("Generating SEND/STOP/WATCH summaries...")

# SEND LIST
send_list = replenishment_plan.filter(col("replenishment_action").isin(["SEND_MUST", "SEND_SHOULD"]))
send_summary = send_list.groupBy("dark_store_id", "store_zone") \
    .agg(count("product_id").alias("products_to_send"))

# STOP LIST  
stop_list = replenishment_plan.filter(col("replenishment_action") == "STOP")
stop_summary = stop_list.groupBy("dark_store_id", "store_zone") \
    .agg(count("product_id").alias("products_to_stop"))

# WATCH LIST
watch_list = replenishment_plan.filter(col("replenishment_action") == "WATCH")
watch_summary = watch_list.groupBy("dark_store_id", "store_zone") \
    .agg(count("product_id").alias("products_to_watch"))

# COMMAND ----------

# Display summaries
print("SEND LIST Summary:")
send_summary.display()

print("STOP LIST Summary:")
stop_summary.display()

print("WATCH LIST Summary:")
watch_summary.display()

# COMMAND ----------

# Export sample results (optional - for demo purposes)
print("Exporting sample results...")

replenishment_sample = replenishment_plan.limit(100)
replenishment_sample.write.mode("overwrite").csv("file:///home/suri/proj/celebla/darkstore/results/replenishment_plan_sample.csv", header=True)

# COMMAND ----------

print("Replenishment intelligence engine completed successfully!")
print("SEND/STOP/WATCH recommendations generated with operational KPIs.")