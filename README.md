PROJECT 2

Intelligent Dark Store Replenishment Intelligence System
Region-Aware Product Replenishment Engine for Quick Commerce Dark Stores

Platform: Databricks Community Edition (Free)
Dataset: Instacart Market Basket Analysis + Simulated Regional Dark Store Layer

Tech Stack:
PySpark | Spark SQL | Delta Lake | MLflow | Statistical Analysis | Window Functions | XGBoost (Optional Forecasting)

Built for:
Celebal Technologies Data Science Internship

---

1. Why This Project Is an Excellent Choice

---

This is an enterprise-style operational analytics project inspired by how quick-commerce companies like Blinkit, Zepto, Swiggy Instamart, Myntra, and Ajio manage replenishment decisions across dark stores and regional fulfillment centers.

The project focuses on scalable replenishment intelligence using Spark SQL analytics, statistical trend detection, and explainable operational KPIs instead of relying entirely on heavy ML.

Why this project is strong for Celebal:

• Directly aligned with Celebal’s retail, e-commerce, and supply-chain analytics verticals
• Demonstrates enterprise-grade Databricks workflow using Bronze/Silver/Gold Medallion architecture
• Uses PySpark + Spark SQL + Delta Lake + MLflow - core enterprise analytics technologies
• Focuses on operational intelligence instead of isolated model accuracy
• Demonstrates real business KPIs such as stockout risk, SKU velocity, replenishment prioritization, and inventory stability
• Combines explainable analytics with lightweight ML forecasting where appropriate
• Simulates realistic quick-commerce replenishment workflows used by modern dark-store systems

---

2. Real-World Context and Business Problem

---

2.1 How Quick Commerce Dark Stores Work

Quick-commerce companies like Blinkit, Zepto, and Swiggy Instamart operate dark stores - small micro-warehouses located close to residential and commercial areas to support rapid delivery.

Unlike traditional supermarkets:
• customers do not walk into these stores
• products are stocked specifically for delivery demand
• shelf capacity is extremely limited
• replenishment decisions must be highly optimized

A typical city may contain:
• 10-25 dark stores
• each serving a unique demand profile
• with different buying behavior depending on geography

Examples:
• College areas → instant food and beverages
• Corporate zones → office snacks and ready-to-eat items
• Residential zones → family groceries and essentials

The operational challenge:
Every day, the system must decide:
• which products to replenish
• which products to stop stocking
• which emerging SKUs should be introduced
• and how to prioritize limited shelf space

---

## 2.2 Current Industry Challenges

Most replenishment systems today rely heavily on:
• manual judgment
• static reorder thresholds
• non-contextual replenishment rules

Common problems:
• Overstocking slow-moving SKUs
• Missing emerging demand trends
• Stockouts of fast-moving products
• Poor regional demand awareness
• Shelf-space inefficiency
• Increased wastage and operational costs

---

## 2.3 What This Project Builds

This project builds an Intelligent Dark Store Replenishment Intelligence System that:

• analyzes SKU demand behavior across simulated dark stores
• identifies high-moving vs low-moving products
• detects emerging demand trends
• estimates replenishment urgency
• computes explainable inventory-risk signals
• and generates actionable SEND / STOP / WATCH replenishment recommendations

Final Outputs:
• SEND LIST → products to actively replenish
• STOP LIST → products to phase out
• WATCH LIST → emerging products needing proactive monitoring

---

3. Formal Problem Statement

---

Given historical grocery order data across multiple simulated dark stores, build a scalable analytics pipeline that:

• identifies high-demand SKUs per store
• detects declining and emerging products
• estimates replenishment priority
• computes inventory-risk indicators
• generates explainable replenishment recommendations
• supports operational decision-making using Spark SQL analytics and scalable data engineering

The solution should:
• prioritize explainability
• remain business-oriented
• use lightweight ML only where forecasting value justifies complexity

---

4. Dataset Strategy

---

4.1 Primary Dataset

Dataset:
Instacart Market Basket Analysis

Source:
https://www.kaggle.com/datasets/psparks/instacart-market-basket-analysis

Dataset Size:
• 3.4M+ orders
• 200K+ users
• 50K+ products
• 134 aisles
• 21 departments

Why this dataset fits:
The dataset contains:
• order sequences
• reorder behavior
• product hierarchy
• day-of-week demand
• customer ordering cadence

which closely resemble quick-commerce grocery operations.

---

## 4.2 Simulated Regional Dark Store Layer

The Instacart dataset does not contain:
• real dark-store IDs
• regional warehouse information
• shelf-capacity metadata
• inventory systems

To simulate realistic multi-store operational analytics, the project introduces a synthetic dark_store_id layer.

This is not fake data generation.
It is a standard analytics simulation technique used when public datasets lack operational dimensions.

Purpose:
• simulate regional demand segmentation
• emulate multiple dark-store behaviors
• support replenishment intelligence analysis

Example Simulated Store Profiles:
• Residential_North
• Corporate_Zone
• College_Area
• IT_Hub
• Mall_Vicinity
• Hospital_Zone

Synthetic assignment is performed using user segmentation logic.

---

## 4.3 Files Used

| File                      | Purpose                             |
| ------------------------- | ----------------------------------- |
| orders.csv                | Order cadence and temporal behavior |
| order_products__prior.csv | Historical product demand           |
| order_products__train.csv | Validation and forecasting          |
| products.csv              | Product metadata                    |
| aisles.csv                | Product sub-categories              |
| departments.csv           | Product category hierarchy          |

---

## 4.4 Practical Assumptions and Simulation Constraints

Since publicly available quick-commerce datasets do not contain real dark-store inventory, shelf-capacity, or procurement data, the project simulates dark-store operational behavior using transactional demand patterns.

The following assumptions are explicitly documented:

• Synthetic dark_store_id values are generated to simulate multiple regional micro-warehouses
• Replenishment recommendations are demand-driven, not inventory-led
• Exact warehouse stock levels are unavailable in the dataset
• Procurement lead times and supplier delays are not modeled
• Shelf-capacity optimization is approximated using ABC analysis and SKU prioritization
• Demand forecasting is intended for replenishment decision support, not exact procurement quantities
• SKU demand is represented using order-frequency signals rather than exact units consumed
• Pseudo-temporal week buckets approximate trend progression due to limited timestamp granularity

The system is designed as a scalable replenishment intelligence and operational analytics prototype focused on explainability and enterprise realism.

---

5. Architecture - Medallion Pipeline

---

Data Flow:

Raw CSV
→ Bronze Delta Tables
→ Silver Analytical Tables
→ Gold Demand Analytics
→ Trend Detection
→ Inventory Risk Scoring
→ Replenishment Intelligence Engine
→ Final SEND / STOP / WATCH Plan

---

## 5.1 Pipeline Overview

| Layer                | Notebook                      | Purpose                           | Output                  |
| -------------------- | ----------------------------- | --------------------------------- | ----------------------- |
| Bronze               | 01_bronze_ingestion.py        | Raw ingestion into Delta tables   | bronze tables           |
| Silver               | 02_silver_transform.py        | Full enrichment and time features | silver.enriched_orders  |
| Gold Demand          | 03_gold_demand_analysis.py    | SKU velocity + ABC analysis       | gold.sku_velocity       |
| Gold Trends          | 04_gold_trend_detection.py    | Trend analysis using LAG          | gold.sku_trends         |
| Risk Engine          | 05_inventory_risk_engine.py   | InventoryRiskScore computation    | gold.inventory_risk     |
| Replenishment Engine | 06_replenishment_plan.py      | SEND / STOP / WATCH logic         | gold.replenishment_plan |
| Optional ML          | 07_optional_ml_forecasting.py | Forecasting for volatile SKUs     | gold.ml_forecast        |

---

6. Bronze Layer - Raw Ingestion

---

Purpose:
• ingest raw CSV files
• create Delta Lake Bronze tables
• preserve immutable raw data

Additional Logic:
• create simulated dark_store_id values
• attach metadata columns
• support reprocessing and auditability

Metadata Columns:
• _ingest_ts
• source_file

---

7. Silver Layer - Data Cleaning and Enrichment

---

Purpose:
Create a master analytical table combining:
• orders
• products
• departments
• aisle hierarchy
• temporal features
• regional simulation metadata

Key Features Added:
• is_weekend
• time_bucket
• reorder_session_flag
• store_zone
• pseudo-temporal progression

Output Table:
silver.enriched_orders

---

8. Gold Demand Analytics

---

Purpose:
Analyze demand behavior for each:
(dark_store × SKU) pair.

Core Analytical Methods:

---

## 8.1 SKU Velocity Analysis

Measures:
• order frequency
• reorder behavior
• customer penetration
• demand stability

Business Use:
Primary replenishment demand signal.

---

## 8.2 ABC / Pareto Analysis

Classifies products into:
• A → top 80% contributors
• B → moderate contributors
• C → low contributors

Business Use:
• A items always prioritized
• C items reviewed for elimination

---

## 8.3 Store-SKU Affinity Index

Measures:
How much more a SKU sells at a specific store compared to city average.

Interpretation:
• affinity > 1.5 → strong regional demand signal
• affinity < 1.0 → below-average relevance

Business Use:
Supports region-aware stocking decisions.

---

## 8.4 Demand Volatility Analysis

Measures:
Stability of weekly demand using coefficient of variation.

Interpretation:
• low volatility → predictable demand
• high volatility → unstable replenishment behavior

---

9. Trend Detection Engine

---

Purpose:
Identify:
• emerging SKUs
• stable products
• declining products
• dead-stock risk

Techniques Used:
• pseudo-week generation
• LAG window functions
• rolling averages
• week-over-week growth

Trend Labels:
• EMERGING
• GROWING
• STABLE
• DECLINING
• CRITICAL_DECLINE

---

## 9.1 Pseudo-Temporal Week Logic

Since the Instacart dataset does not contain exact transactional calendar progression for all users, pseudo-week buckets are constructed using order progression sequences.

This approximates temporal behavior for trend analysis while maintaining analytical consistency across customers.

---

## 9.2 Inventory Risk Score

The project computes an explainable operational KPI called:

InventoryRiskScore

Formula:

InventoryRiskScore =
0.4 × DemandVolatility +
0.3 × LowReorderRisk +
0.3 × TrendDecline

Component Meaning:

• DemandVolatility
Measures instability in weekly demand patterns

• LowReorderRisk
Higher risk when reorder_rate is low, indicating weak repeat purchasing behavior

• TrendDecline
Captures declining demand momentum using trend analysis

Business Interpretation:

| InventoryRiskScore | Meaning                                              |
| ------------------ | ---------------------------------------------------- |
| High               | Inventory is unstable or likely to become dead stock |
| Medium             | Monitor replenishment carefully                      |
| Low                | Stable replenishment behavior                        |

Usage:
• High risk + declining trend → STOP candidate
• High velocity + low risk → SEND_MUST
• Emerging demand + medium risk → WATCH candidate

---

10. Replenishment Intelligence Engine

---

Purpose:
Generate actionable replenishment decisions.

Final Actions:
• SEND_MUST
• SEND_SHOULD
• WATCH
• STOP
• REVIEW

---

## 10.1 Replenishment Logic

| Action      | Business Logic                              |
| ----------- | ------------------------------------------- |
| SEND_MUST   | High velocity + low inventory risk          |
| SEND_SHOULD | Moderate demand + healthy reorder behavior  |
| WATCH       | Emerging trends requiring monitoring        |
| STOP        | Declining + high-risk dead-stock candidates |
| REVIEW      | Borderline operational cases                |

---

## 10.2 Recommended Quantity Logic

Recommended Quantity Formula:

RecommendedQty =
rolling_3w_avg × safety_buffer × demand_multiplier

Purpose:
Estimate replenishment guidance using:
• recent demand trends
• operational buffers
• demand variability

---

11. Optional ML Forecasting Layer

---

Purpose:
ML is used selectively for:
• high-velocity SKUs
• volatile demand products
• emerging trend forecasting

The project intentionally avoids excessive ML complexity.

Why?
Because:
• most replenishment decisions are explainable using SQL analytics
• operational interpretability is more important than black-box models
• lightweight forecasting is sufficient for decision support

Optional Models:
• XGBoost Regressor
• Gradient Boosting Regressor

MLflow Tracks:
• MAE
• feature importance
• hyperparameters
• forecasting artifacts

---

12. Final Output Tables

---

Final Replenishment Plan Columns:

• dark_store_id
• store_zone
• product_id
• product_name
• department
• abc_class
• reorder_rate
• trend_label
• affinity_index
• inventory_risk_score
• replenishment_action
• recommended_weekly_qty

Final Outputs:
• SEND LIST
• STOP LIST
• WATCH LIST

---

13. Business Metrics

---

Operational KPIs:

• SKU velocity
• reorder rate
• inventory stability
• demand volatility
• stockout-risk indicators
• inventory-risk score
• replenishment prioritization efficiency
• shelf-space optimization signals

---

14. GitHub Repository Structure

---

intelligent-dark-store-replenishment-system/
│
├── README.md
├── notebooks/
│   ├── 01_bronze_ingestion.py
│   ├── 02_silver_transform.py
│   ├── 03_gold_demand_analysis.py
│   ├── 04_gold_trend_detection.py
│   ├── 05_inventory_risk_engine.py
│   ├── 06_replenishment_plan.py
│   └── 07_optional_ml_forecasting.py
│
├── data/
│   └── README.md
│
├── results/
│   ├── replenishment_plan_sample.csv
│   ├── inventory_risk_distribution.csv
│   └── send_stop_watch_summary.csv
│
├── mlflow_screenshots/
│   └── forecasting_experiment.png
│
└── architecture/
└── medallion_pipeline.png

---

15. Interview Talking Points

---

15.1 90-Second Summary

'I built an Intelligent Dark Store Replenishment Intelligence System inspired by how quick-commerce companies like Blinkit and Zepto manage regional replenishment across dark stores.

Using the Instacart dataset with 3.4 million orders, I built a Medallion pipeline on Databricks using PySpark, Delta Lake, and Spark SQL to analyze SKU demand behavior across simulated regional dark stores.

The system performs ABC/Pareto analysis, SKU velocity analysis, week-over-week trend detection using LAG window functions, and store-SKU affinity indexing to identify region-specific high movers and dead-stock candidates.

The pipeline also computes an explainable InventoryRiskScore combining demand volatility, reorder behavior, and trend decline signals to identify unstable SKUs and improve replenishment prioritization.

The final system generates SEND, STOP, and WATCH replenishment recommendations with optional ML-based forecasting for volatile SKUs. The project is intentionally analytics-first and operationally explainable, with ML used selectively where forecasting value justifies additional complexity.'

---

## 15.2 Likely Interview Questions

Q. Why not use ML for everything?
→ Most replenishment decisions are explainable using SQL analytics, ABC analysis, and trend logic. ML is reserved for volatile or emerging demand scenarios where forecasting value justifies added complexity.

Q. What is affinity index?
→ It measures how much more a SKU sells at a specific store compared to city average. High affinity indicates strong regional demand relevance.

Q. Why simulate dark stores?
→ Public grocery datasets lack operational warehouse metadata. Simulated regional segmentation enables realistic replenishment analytics while maintaining analytical transparency.

Q. What is InventoryRiskScore?
→ An explainable operational KPI combining demand volatility, reorder weakness, and declining trends to identify unstable inventory behavior and dead-stock risk.

Q. Why use Delta Lake?
→ Delta Lake provides ACID transactions, versioning, reliable reprocessing, and scalable Medallion architecture support for enterprise analytics workflows.

## Quick Start

### Automated Setup
```bash
./setup.sh
```

This will:
- Check system requirements (Python, Java)
- Install all dependencies
- Create necessary directories
- Provide run instructions

### Manual Setup
1. Ensure Python 3.7+ and Java 8+ are installed
2. Install dependencies: `pip install -r requirements.txt`
3. Run the pipeline: `./run_pipeline.sh`

### Prerequisites
- Python 3.7+
- Java 8+ (required for PySpark)
- PySpark with Delta Lake support
- MLflow (for optional ML forecasting)
- XGBoost (for optional ML forecasting)

**Note**: The notebooks use Delta Lake for table storage. Ensure delta-spark is properly configured for local execution.

### Option 1: Bash Script (Recommended)
```bash
./run_pipeline.sh
```

### Option 2: Python Script
```bash
python run_pipeline.py
```

### Option 3: Manual Execution
Run notebooks individually:
```bash
python notebooks/01_bronze_ingestion.py
python notebooks/02_silver_transform.py
# ... continue with remaining notebooks
```

### For Databricks
1. Upload all files to your Databricks workspace
2. Update file paths in notebooks to use `/dbfs/FileStore/data/` instead of local paths
3. Run notebooks sequentially in Databricks

---

Built an Intelligent Dark Store Replenishment Intelligence System on Databricks processing 3.4M+ Instacart orders via PySpark Medallion architecture; applied Spark SQL ABC/Pareto analysis, LAG-based trend detection, store-SKU affinity indexing, and explainable InventoryRiskScore analytics to generate SEND/STOP/WATCH replenishment recommendations for simulated regional dark stores, with MLflow-tracked forecasting for high-velocity SKUs.

End of Project Documentation