# Databricks notebook source
# 05_inventory_risk_engine.py
# Inventory Risk Scoring Engine

# COMMAND ----------

# Import required libraries
from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip
from pyspark.sql.functions import col, round, when
import pyspark.sql.functions as F

# Initialize Spark session with Delta Lake support (for local execution)
spark = configure_spark_with_delta_pip(SparkSession.builder.appName("DarkStoreReplenishment")).getOrCreate()

# COMMAND ----------

# Read Gold tables
print("Reading Gold tables for risk scoring...")

sku_velocity = spark.table("gold.sku_velocity")
sku_trends = spark.table("gold.sku_trends")

# COMMAND ----------

# Join velocity and trends
print("Joining velocity and trend data...")

risk_data = sku_velocity.join(sku_trends, on=["dark_store_id", "product_id"], how="left")

# COMMAND ----------

# Compute InventoryRiskScore components
print("Computing InventoryRiskScore components...")

risk_scored = risk_data \
    .withColumn("low_reorder_risk", round(1 - col("reorder_rate"), 3)) \
    .withColumn("demand_volatility_norm", 
                when(col("demand_volatility") > 1, 1.0)
                .otherwise(col("demand_volatility"))) \
    .withColumn("trend_decline", col("trend_decline_score"))

# COMMAND ----------

# Calculate InventoryRiskScore
print("Calculating InventoryRiskScore...")

risk_scored = risk_scored \
    .withColumn("inventory_risk_score", 
                round((0.4 * col("demand_volatility_norm")) + 
                      (0.3 * col("low_reorder_risk")) + 
                      (0.3 * col("trend_decline")), 3))

# COMMAND ----------

# Classify risk levels
risk_scored = risk_scored \
    .withColumn("risk_level",
                when(col("inventory_risk_score") >= 0.7, "HIGH")
                .when(col("inventory_risk_score") >= 0.4, "MEDIUM")
                .otherwise("LOW"))

# COMMAND ----------

# Final inventory risk table
gold_inventory_risk = risk_scored.select(
    "dark_store_id",
    "product_id",
    "product_name",
    "department",
    "total_orders",
    "reorder_rate",
    "demand_volatility",
    "trend_label",
    "low_reorder_risk",
    "trend_decline",
    "inventory_risk_score",
    "risk_level"
)

# COMMAND ----------

# Write to Gold Delta table
print("Writing to Gold Delta table...")

# Define local paths for Delta tables
delta_base_path = "/tmp/delta"
gold_path = f"{delta_base_path}/gold"
import os
os.makedirs(f"{gold_path}/inventory_risk", exist_ok=True)

gold_inventory_risk.write.format("delta").mode("overwrite").save(f"{gold_path}/inventory_risk")

# Create table from Delta path
spark.sql("CREATE DATABASE IF NOT EXISTS gold")
spark.sql(f"CREATE TABLE IF NOT EXISTS gold.inventory_risk USING DELTA LOCATION '{gold_path}/inventory_risk'")

# COMMAND ----------

# Verify table
print("Verifying Gold inventory risk table...")
spark.sql("SELECT risk_level, COUNT(*) as products FROM gold.inventory_risk GROUP BY risk_level ORDER BY products DESC").display()
spark.sql("SELECT dark_store_id, ROUND(AVG(inventory_risk_score), 3) as avg_risk FROM gold.inventory_risk GROUP BY dark_store_id ORDER BY avg_risk DESC").display()

# COMMAND ----------

print("Inventory risk scoring completed successfully!")
print("Explainable InventoryRiskScore computed for replenishment prioritization.")