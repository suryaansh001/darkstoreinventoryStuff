# Databricks notebook source
# 07_optional_ml_forecasting.py
# Optional ML Forecasting Layer

# COMMAND ----------

# Import required libraries
from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip
from pyspark.sql.functions import col, lag, avg, when, round, row_number
from pyspark.sql.window import Window
import mlflow
import mlflow.spark
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import GBTRegressor
from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml.tuning import ParamGridBuilder, CrossValidator
import pandas as pd

# Initialize Spark session with Delta Lake support (for local execution)
spark = configure_spark_with_delta_pip(SparkSession.builder.appName("DarkStoreReplenishment")).getOrCreate()

# COMMAND ----------

# Read Gold tables
print("Reading Gold tables for ML forecasting...")

weekly_demand = spark.table("silver.enriched_orders") \
    .groupBy("dark_store_id", "product_id", "pseudo_week") \
    .agg(count("order_id").alias("weekly_orders"))

inventory_risk = spark.table("gold.inventory_risk")

# COMMAND ----------

# Identify high-velocity, volatile SKUs for forecasting
print("Identifying SKUs for ML forecasting...")

forecast_candidates = inventory_risk \
    .filter((col("abc_class") == "A") & (col("risk_level").isin(["MEDIUM", "HIGH"]))) \
    .select("dark_store_id", "product_id")

# COMMAND ----------

# Prepare forecasting data
print("Preparing forecasting dataset...")

forecast_data = weekly_demand \
    .join(forecast_candidates, on=["dark_store_id", "product_id"], how="inner") \
    .withColumn("lag_1", lag("weekly_orders", 1).over(Window.partitionBy("dark_store_id", "product_id").orderBy("pseudo_week"))) \
    .withColumn("lag_2", lag("weekly_orders", 2).over(Window.partitionBy("dark_store_id", "product_id").orderBy("pseudo_week"))) \
    .withColumn("rolling_avg_3", avg("weekly_orders").over(Window.partitionBy("dark_store_id", "product_id").orderBy("pseudo_week").rowsBetween(-2, -1))) \
    .na.drop()

# COMMAND ----------

# Split train/test
train_data, test_data = forecast_data.randomSplit([0.8, 0.2], seed=42)

# COMMAND ----------

# Feature engineering
print("Performing feature engineering...")

assembler = VectorAssembler(
    inputCols=["lag_1", "lag_2", "rolling_avg_3"],
    outputCol="features"
)

train_assembled = assembler.transform(train_data)
test_assembled = assembler.transform(test_data)

# COMMAND ----------

# MLflow experiment
print("Starting MLflow experiment...")

mlflow.set_experiment("intelligent-dark-store-forecasting")

with mlflow.start_run():
    # Train GBT Regressor
    gbt = GBTRegressor(
        featuresCol="features",
        labelCol="weekly_orders",
        maxIter=50,
        maxDepth=5
    )
    
    # Hyperparameter tuning
    paramGrid = ParamGridBuilder() \
        .addGrid(gbt.maxIter, [20, 50]) \
        .addGrid(gbt.maxDepth, [3, 5]) \
        .build()
    
    evaluator = RegressionEvaluator(
        labelCol="weekly_orders",
        predictionCol="prediction",
        metricName="mae"
    )
    
    cv = CrossValidator(
        estimator=gbt,
        estimatorParamMaps=paramGrid,
        evaluator=evaluator,
        numFolds=3
    )
    
    # Train model
    cv_model = cv.fit(train_assembled)
    
    # Best model
    best_model = cv_model.bestModel
    
    # Predictions
    predictions = best_model.transform(test_assembled)
    
    # Evaluate
    mae = evaluator.evaluate(predictions)
    
    # Log metrics and model
    mlflow.log_metric("mae", mae)
    mlflow.log_param("model_type", "GradientBoostedTrees")
    mlflow.spark.log_model(best_model, "model")
    
    print(f"Best model MAE: {mae}")

# COMMAND ----------

# Generate forecast for next week
print("Generating forecasts for next week...")

# Get latest data for forecasting
latest_data = forecast_data \
    .withColumn("rn", row_number().over(Window.partitionBy("dark_store_id", "product_id").orderBy(col("pseudo_week").desc()))) \
    .filter(col("rn") == 1) \
    .select("dark_store_id", "product_id", "lag_1", "lag_2", "rolling_avg_3")

forecast_assembled = assembler.transform(latest_data)
forecasts = best_model.transform(forecast_assembled)

forecast_results = forecasts.select(
    "dark_store_id",
    "product_id", 
    round("prediction", 0).alias("forecasted_weekly_orders")
)

# COMMAND ----------

# Save forecast results
print("Saving forecast results...")

# Define local paths for Delta tables
delta_base_path = "/tmp/delta"
gold_path = f"{delta_base_path}/gold"
import os
os.makedirs(f"{gold_path}/ml_forecast", exist_ok=True)

forecast_results.write.format("delta").mode("overwrite").save(f"{gold_path}/ml_forecast")

# Create table from Delta path
spark.sql("CREATE DATABASE IF NOT EXISTS gold")
spark.sql(f"CREATE TABLE IF NOT EXISTS gold.ml_forecast USING DELTA LOCATION '{gold_path}/ml_forecast'")

# COMMAND ----------

print("Optional ML forecasting completed successfully!")
print("MLflow-tracked forecasting for high-velocity volatile SKUs.")