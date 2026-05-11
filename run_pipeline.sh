#!/bin/bash

# Intelligent Dark Store Replenishment Intelligence System
# Pipeline Execution Script

echo "=========================================="
echo "Intelligent Dark Store Replenishment System"
echo "=========================================="
echo ""

# Set the project root directory
PROJECT_ROOT="/home/suri/proj/celebla/darkstore"
cd "$PROJECT_ROOT"

echo "Project root: $PROJECT_ROOT"
echo "Starting pipeline execution..."
echo ""

# Function to run a notebook and check for errors
run_notebook() {
    local notebook=$1
    local description=$2

    echo "----------------------------------------"
    echo "Running: $description"
    echo "Notebook: $notebook"
    echo "----------------------------------------"

    if python "notebooks/$notebook"; then
        echo "✅ $description completed successfully"
        echo ""
    else
        echo "❌ $description failed"
        echo "Stopping pipeline execution"
        exit 1
    fi
}

# Execute notebooks in order
run_notebook "01_bronze_ingestion.py" "Bronze Layer - Raw Ingestion"
run_notebook "02_silver_transform.py" "Silver Layer - Data Enrichment"
run_notebook "03_gold_demand_analysis.py" "Gold Demand Analytics"
run_notebook "04_gold_trend_detection.py" "Gold Trend Detection"
run_notebook "05_inventory_risk_engine.py" "Inventory Risk Scoring"
run_notebook "06_replenishment_plan.py" "Replenishment Intelligence Engine"
run_notebook "07_optional_ml_forecasting.py" "Optional ML Forecasting"

echo "=========================================="
echo "🎉 Pipeline execution completed successfully!"
echo "=========================================="
echo ""
echo "Results available in:"
echo "- results/replenishment_plan_sample.csv"
echo "- results/inventory_risk_distribution.csv"
echo "- results/send_stop_watch_summary.csv"
echo ""
echo "Check your Spark UI for table details:"
echo "- bronze.* tables"
echo "- silver.enriched_orders"
echo "- gold.* tables"