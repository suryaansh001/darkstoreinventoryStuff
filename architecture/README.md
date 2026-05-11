# Architecture Diagrams

This directory contains architecture diagrams for the project.

## medallion_pipeline.png

Diagram showing the Medallion architecture:

Bronze Layer:
- Raw CSV ingestion
- Delta Lake tables
- Metadata columns (_ingest_ts, source_file)
- Simulated dark_store_id creation

Silver Layer:
- Data enrichment and cleaning
- Temporal features (is_weekend, time_bucket)
- Regional simulation metadata
- Master analytical table: enriched_orders

Gold Layer:
- Demand Analytics: SKU velocity, ABC analysis, affinity index
- Trend Detection: LAG-based analysis, pseudo-temporal progression
- Inventory Risk Scoring: InventoryRiskScore computation
- Replenishment Intelligence: SEND/STOP/WATCH recommendations

Optional ML Layer:
- Forecasting for volatile SKUs
- MLflow tracking
- XGBoost/GBT models

Note: This is a placeholder file. In a real implementation, this would be an actual architecture diagram image.