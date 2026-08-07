 Intelligent Dark Store Replenishment System

A region-aware product replenishment engine for quick-commerce dark stores built on PySpark, Spark SQL, Delta Lake, and MLflow using a Medallion Architecture.

---

## 1. Executive Overview

Quick-commerce platforms rely on **dark stores**—small micro-fulfillment centers situated close to high-density customer zones to enable rapid delivery. Because shelf capacity in dark stores is severely constrained, stock management requires precise, data-driven replenishment.

This project implements an enterprise-grade analytics pipeline that processes multi-million row order datasets to evaluate regional demand patterns, detect emerging and declining product trends, compute explainable operational risk scores, and generate actionable inventory replenishment actions (**SEND**, **STOP**, **WATCH**).

### Key Highlights
* **Medallion Architecture**: Fully modular Bronze, Silver, and Gold Delta Lake pipelines.
* **Region-Aware Analytics**: Synthetic dark store layer to model store-specific demand variances across residential, corporate, and campus micro-zones.
* **Explainable Operational KPIs**: Combines ABC/Pareto classification, store-SKU affinity, and multi-factor inventory risk scoring.
* **Hybrid Approach**: SQL-first analytical decision rules complemented by optional ML-based demand forecasting (XGBoost / Gradient Boosting) tracked with MLflow.

---

## 2. Business Problem & Operational Context

### Challenges in Quick-Commerce Replenishment
* **Space Constraints**: Dark stores cannot hold bulk inventory; every SKU on a shelf must have high velocity or strategic demand.
* **Demand Heterogeneity**: Buying patterns differ dramatically across geographic zones (e.g., instant snacks in corporate zones vs. family staples in residential suburbs).
* **Dead-Stock & Stockout Risks**: Traditional static reorder thresholds often cause simultaneous overstocking of declining items and stockouts of fast-moving products.

### Proposed Solution
An end-to-end intelligence engine that ingests transactional order streams, computes regional velocity and risk profiles, and generates four operational action flags:
* **SEND_MUST / SEND_SHOULD**: High-velocity or essential items that require immediate restocking.
* **WATCH**: Emerging trend items or high-volatility products that require monitoring before major capital commitment.
* **STOP**: Declining or dead-stock items recommended for phase-out to free up shelf space.
* **REVIEW**: Borderline operational cases requiring human review.

---

## 3. Dataset Strategy

### Primary Dataset
The core transaction engine uses the **Instacart Market Basket Analysis** dataset:
* **3.4M+** Orders
* **200K+** Users
* **50K+** Products
* **134** Aisles & **21** Departments

### Simulated Regional Dark Store Layer
Because public e-commerce datasets lack physical warehouse identifiers, a synthetic `dark_store_id` layer is assigned based on user segmentation and order profiles to model realistic micro-fulfillment hubs:

| Simulated Store Zone | Customer Profile / Buying Persona |
| :--- | :--- |
| `Residential_North` | High volume of weekly staples, dairy, and organic produce |
| `Corporate_Zone` | Single-serve coffee, ready-to-eat meals, snacks |
| `College_Area` | Energy drinks, instant noodles, late-night snacks |
| `IT_Hub` | High weekend grocery spikes, quick lunches |
| `Mall_Vicinity` | High impulse purchase behavior |
| `Hospital_Zone` | Health beverages, hydration, packaged items |

### Simulation Assumptions & Constraints
1. **Demand-Driven**: Replenishment recommendations are derived from consumer demand velocity and reorder trends.
2. **Pseudo-Temporal Granularity**: Sequenced order progression is mapped into rolling pseudo-week buckets to simulate temporal trends.
3. **Capacity Constraints**: Shelf optimization uses relative ABC demand tiers rather than exact physical dimension bounds.

---

## 4. System Architecture

```
Raw Data (CSV)
   │
   ▼
┌────────────────────────────────────────────────────────┐
│ Bronze Layer: Ingestion & Raw Delta Tables             │
│  - Raw schema preservation, metadata attachment        │
└───────────────────────────┬────────────────────────────┘
                            │
                            ▼
┌────────────────────────────────────────────────────────┐
│ Silver Layer: Data Cleaning & Enrichment               │
│  - Entity joins, time bucket features, zone mapping    │
└───────────────────────────┬────────────────────────────┘
                            │
                            ▼
┌────────────────────────────────────────────────────────┐
│ Gold Layer: Analytical Engine                          │
│  ├── 03_gold_demand_analysis (ABC / Affinity / CV)     │
│  ├── 04_gold_trend_detection (LAG / Moving Averages)   │
│  └── 05_inventory_risk_engine (Risk Scoring)           │
└───────────────────────────┬────────────────────────────┘
                            │
                            ▼
┌────────────────────────────────────────────────────────┐
│ Replenishment Engine & Output                          │
│  ├── 06_replenishment_plan (SEND / STOP / WATCH Logic) │
│  └── 07_optional_ml_forecasting (XGBoost / MLflow)    │
└────────────────────────────────────────────────────────┘
```

---

## 5. Pipeline Modules & Analytics Methodology

### 5.1 Gold Demand Analytics
* **SKU Velocity**: Tracks total order counts, unique customer penetration, and reorder frequency.
* **ABC / Pareto Analysis**: Categorizes products per store:
  * **Class A**: Top 80% of cumulative demand (critical availability).
  * **Class B**: Next 15% of cumulative demand (balanced stocking).
  * **Class C**: Bottom 5% of cumulative demand (pruning candidates).
* **Store-SKU Affinity Index**: Quantifies relative local popularity versus city-wide baseline:
  $$	ext{Affinity Index} = rac{	ext{Store SKU Demand Share}}{	ext{City-wide SKU Demand Share}}$$
  * $	ext{Affinity} > 1.5$: High regional demand preference.
  * $	ext{Affinity} < 1.0$: Lower relevance than average.

### 5.2 Trend Detection Engine
Utilizes Spark SQL window functions (`LAG`, rolling sums) over sequential pseudo-weeks to label demand trajectory:
* **EMERGING**: Rapid week-over-week acceleration from a low baseline.
* **GROWING**: Consistent positive week-over-week growth.
* **STABLE**: Low variance in rolling demand.
* **DECLINING**: Consecutive week-over-week order drop.
* **CRITICAL_DECLINE**: Sharp downward velocity (dead-stock candidate).

### 5.3 Inventory Risk Score
An explainable operational risk metric bounded between 0 and 1:

$$	ext{InventoryRiskScore} = 0.4 	imes 	ext{DemandVolatility} + 0.3 	imes 	ext{LowReorderRisk} + 0.3 	imes 	ext{TrendDecline}$$

* **DemandVolatility**: Coefficient of Variation ($CV = rac{\sigma}{\mu}$) of weekly orders.
* **LowReorderRisk**: Inverse reorder rate ($1 - 	ext{Reorder Rate}$).
* **TrendDecline**: Normalized penalty based on negative velocity magnitude.

### 5.4 Replenishment Decision Rules
The engine combines ABC class, Trend Label, and Inventory Risk Score to assign operational actions:

```sql
CASE 
  WHEN abc_class = 'A' AND inventory_risk_score < 0.4 THEN 'SEND_MUST'
  WHEN abc_class IN ('A', 'B') AND trend_label IN ('GROWING', 'STABLE') THEN 'SEND_SHOULD'
  WHEN trend_label = 'EMERGING' OR (abc_class = 'B' AND inventory_risk_score >= 0.5) THEN 'WATCH'
  WHEN trend_label IN ('DECLINING', 'CRITICAL_DECLINE') AND inventory_risk_score > 0.6 THEN 'STOP'
  ELSE 'REVIEW'
END AS replenishment_action
```

### Recommended Order Quantity Logic:
$$	ext{RecommendedQty} = 	ext{Rolling 3-Week Avg} 	imes 	ext{Safety Buffer} 	imes 	ext{Demand Multiplier}$$

---

## 6. Optional ML Forecasting Layer

For volatile or high-velocity Class A products, an optional XGBoost / Gradient Boosting regression module forecasts next-period order quantities using historical lag features, rolling demand stats, and store zone encodings.
* **MLflow Tracking**: Logs parameters, MAE/RMSE metrics, and model artifacts.
* **Fallback Mechanics**: If ML inference fails or lacks historical depth, the system defaults to the deterministic SQL rolling average calculation.

---

## 7. Repository Structure

```text
intelligent-dark-store-replenishment-system/
│
├── README.md
├── requirements.txt
├── setup.sh
├── run_pipeline.py
│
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
└── architecture/
    └── medallion_pipeline.png
```

---

## 8. Quick Start & Execution

### Prerequisites
* Python 3.8+
* Java 8 or 11 (Required for PySpark)
* Apache Spark 3.x with Delta Lake support

### Option 1: Automated Script (Local PySpark)
```bash
# Clone the repository
git clone https://github.com/your-username/intelligent-dark-store-replenishment-system.git
cd intelligent-dark-store-replenishment-system

# Run setup
chmod +x setup.sh
./setup.sh

# Execute entire pipeline
python run_pipeline.py
```

### Option 2: Databricks Deployment
1. Import the `notebooks/` directory into your Databricks workspace.
2. Upload the raw dataset to DBFS or Unity Catalog (`/dbfs/FileStore/data/`).
3. Attach notebooks to a cluster running **Databricks Runtime 10.4+ LTS** (includes PySpark & Delta Lake).
4. Run `01_bronze_ingestion.py` through `06_replenishment_plan.py` sequentially.

---

## 9. Output Schema Example

### `gold.replenishment_plan`

| Field | Type | Description |
| :--- | :--- | :--- |
| `dark_store_id` | String | Simulated micro-fulfillment store ID |
| `store_zone` | String | Geographic zone profile (e.g., Corporate_Zone) |
| `product_id` | Integer | Unique SKU identifier |
| `product_name` | String | SKU name |
| `abc_class` | String | Pareto demand category (`A`, `B`, `C`) |
| `affinity_index` | Double | Relative local demand concentration |
| `trend_label` | String | Demand trajectory flag (`EMERGING`, `STABLE`, etc.) |
| `inventory_risk_score` | Double | Operational risk score (0.0 to 1.0) |
| `replenishment_action` | String | Recommendation (`SEND_MUST`, `SEND_SHOULD`, `WATCH`, `STOP`, `REVIEW`) |
| `recommended_weekly_qty`| Integer | Suggested units to transfer |

---

## 10. License

This project is open-source under the [MIT License](LICENSE).
