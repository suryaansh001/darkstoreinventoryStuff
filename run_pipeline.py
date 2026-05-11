#!/usr/bin/env python3
"""
Intelligent Dark Store Replenishment Intelligence System
Pipeline Execution Script (Python Version)

This script runs all notebooks in sequence for the dark store replenishment pipeline.
"""

import subprocess
import sys
import os
from pathlib import Path

def run_notebook(notebook_path, description):
    """Run a single notebook and return success status."""
    print("=" * 50)
    print(f"Running: {description}")
    print(f"Notebook: {notebook_path}")
    print("=" * 50)

    try:
        result = subprocess.run([sys.executable, notebook_path],
                              capture_output=True, text=True, cwd=PROJECT_ROOT)

        if result.returncode == 0:
            print("✅ SUCCESS")
            print(result.stdout)
            return True
        else:
            print("❌ FAILED")
            print("STDOUT:", result.stdout)
            print("STDERR:", result.stderr)
            return False

    except Exception as e:
        print(f"❌ ERROR: {e}")
        return False

def main():
    # Set project root
    global PROJECT_ROOT
    PROJECT_ROOT = Path(__file__).parent

    print("==========================================")
    print("Intelligent Dark Store Replenishment System")
    print("==========================================")
    print(f"Project root: {PROJECT_ROOT}")
    print("Starting pipeline execution...")
    print()

    # Define notebooks to run
    notebooks = [
        ("notebooks/01_bronze_ingestion.py", "Bronze Layer - Raw Ingestion"),
        ("notebooks/02_silver_transform.py", "Silver Layer - Data Enrichment"),
        ("notebooks/03_gold_demand_analysis.py", "Gold Demand Analytics"),
        ("notebooks/04_gold_trend_detection.py", "Gold Trend Detection"),
        ("notebooks/05_inventory_risk_engine.py", "Inventory Risk Scoring"),
        ("notebooks/06_replenishment_plan.py", "Replenishment Intelligence Engine"),
        ("notebooks/07_optional_ml_forecasting.py", "Optional ML Forecasting"),
    ]

    # Execute each notebook
    for notebook, description in notebooks:
        notebook_path = PROJECT_ROOT / notebook
        if not notebook_path.exists():
            print(f"❌ Notebook not found: {notebook_path}")
            sys.exit(1)

        if not run_notebook(notebook_path, description):
            print("Stopping pipeline execution due to failure")
            sys.exit(1)

    print()
    print("==========================================")
    print("🎉 Pipeline execution completed successfully!")
    print("==========================================")
    print()
    print("Results available in:")
    print("- results/replenishment_plan_sample.csv")
    print("- results/inventory_risk_distribution.csv")
    print("- results/send_stop_watch_summary.csv")
    print()
    print("Check your Spark tables:")
    print("- bronze.* tables")
    print("- silver.enriched_orders")
    print("- gold.* tables")

if __name__ == "__main__":
    main()