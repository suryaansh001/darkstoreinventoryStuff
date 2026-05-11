#!/bin/bash

# Intelligent Dark Store Replenishment System
# Setup Script for Local Environment

echo "=========================================="
echo "Setting up Intelligent Dark Store System"
echo "=========================================="
echo ""

# Check Python version
echo "Checking Python version..."
python --version
if [ $? -ne 0 ]; then
    echo "❌ Python not found. Please install Python 3.7+"
    exit 1
fi

# Check Java
echo "Checking Java version..."
java -version
if [ $? -ne 0 ]; then
    echo "❌ Java not found. Please install Java 8+"
    echo "  Ubuntu/Debian: sudo apt install openjdk-11-jdk"
    echo "  CentOS/RHEL: sudo yum install java-11-openjdk"
    echo "  macOS: brew install openjdk@11"
    exit 1
fi

# Install Python dependencies
echo "Installing Python dependencies..."
pip install -r requirements.txt

if [ $? -ne 0 ]; then
    echo "❌ Failed to install Python dependencies"
    exit 1
fi

# Verify Delta Lake installation
echo "Verifying Delta Lake installation..."
python -c "from delta import configure_spark_with_delta_pip; print('✅ Delta Lake configured successfully')"
if [ $? -ne 0 ]; then
    echo "❌ Delta Lake configuration failed"
    echo "Try reinstalling: pip install --upgrade delta-spark"
    exit 1
fi

echo "✅ Dependencies installed successfully"
echo ""

# Create necessary directories
echo "Creating result directories..."
mkdir -p results
mkdir -p mlflow_experiments

echo "✅ Setup completed!"
echo ""
echo "To run the pipeline:"
echo "  ./run_pipeline.sh"
echo "  # or"
echo "  python run_pipeline.py"
echo ""
echo "For Databricks:"
echo "  Upload files to Databricks workspace"
echo "  Update paths in notebooks to use /dbfs/FileStore/"
echo "  Run notebooks sequentially"