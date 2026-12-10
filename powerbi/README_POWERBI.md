# Connecting Power BI Desktop to the Live Fraud Detection Pipeline

The Dockerized pipeline already includes a **real-time web dashboard** at `http://localhost:8080` (with 1.5-second Server-Sent Events streaming for the real-time bonus). You can **also** connect **Power BI Desktop** directly to the exact same live MongoDB data in 30 seconds — with zero ODBC driver setup:

## Option 1 — Instant Web CSV Feed (Recommended for Demos)
1. Start the Docker stack:
   ```powershell
   docker compose up -d
   ```
2. Open **Power BI Desktop** → **Get Data** → **Web**.
3. Paste:
   ```text
   http://localhost:8080/api/export.csv?limit=10000
   ```
4. Click **Load**. Click **Refresh** at any time during the demo to pull the latest Spark-scored transactions and corrective actions directly from MongoDB.

## Option 2 — JSON KPI Snapshot API
- Connect **Get Data → Web** to `http://localhost:8080/api/snapshot` for pre-aggregated KPIs, channel fraud rates, country exposure, and corrective action counts.

## Recommended Power BI Visuals (Insights & Corrective Actions)
- **KPI Cards:** Total Scored Transactions, Fraud Alerts (`SUM(predicted_fraud)`), Fraud Rate %, Blocked Financial Exposure (`CALCULATE(SUM(amount), predicted_fraud = 1)`).
- **Clustered Bar Chart:** Fraud Rate by `transaction_type` (`ONLINE`, `TRANSFER`, `POS`, `ATM`) and `merchant_category` (`ELECTRONICS`, `TRAVEL`).
- **Map / Bar Chart:** Blocked Exposure ($) by `country` (`EG`, `US`, `GB`, `AE`, `SA`).
- **Donut / Funnel Chart:** Breakdown of automated `corrective_action` interventions (`AUTO_BLOCK_AND_LOCK_ACCOUNT`, `BLOCK_AND_GEO_VERIFY`, `HOLD_AND_STEP_UP_MFA`, `SOFT_MONITOR_AND_LOG`).
- **Action Table:** Filter `predicted_fraud = 1` sorted by `fraud_probability DESC` showing `transaction_id`, `amount`, `amount_ratio`, `risk_signal_count`, and `corrective_action`.
