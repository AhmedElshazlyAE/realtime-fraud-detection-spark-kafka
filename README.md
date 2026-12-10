# Real-Time Banking Fraud Detection Pipeline (Apache Spark + Kafka + MongoDB + CUDA GPU + SHAP)

End-to-end big-data fraud detection platform built in two phases:
- **Phase 1 (`Fraud_Detection_Phase1.ipynb`):** Generates a realistic **3.712 GB (3.457 GiB, 35.4M rows)** synthetic banking transaction dataset, converts to Snappy Parquet (`68.02%` storage reduction), performs leakage-free chronological EDA, builds a reusable 7-stage Spark MLlib feature engineering pipeline (`62` features), benchmarks **Spark CPU (LR / RF / GBT)**, **GPU Spark (`mapInPandas` CUDA)**, and **Direct CUDA XGBoost** on an NVIDIA RTX 3060, explains predictions via **GPU-accelerated TreeSHAP**, and exports the winning production pipeline.
- **Phase 2 (`docker-compose.yml`):** Fully Dockerized real-time streaming analytics architecture (**Kafka → Spark Structured Streaming + Phase 1 MLlib `PipelineModel` → MongoDB → Real-Time SSE Dashboard + Power BI Export API**) with automated corrective actions and live attack simulation.

---

## Architecture

```mermaid
flowchart LR
    A["Data Sources<br/>(Live Banking Producer)"] --> B["Apache Kafka<br/>(Topic: fraud_transactions)"]
    B --> C["Spark Structured Streaming<br/>(Kafka Consumer + Phase 1 MLlib GBT)"]
    C --> D["MongoDB<br/>(scored_transactions &amp; fraud_alerts)"]
    D --> E["Real-Time Dashboard<br/>(FastAPI + SSE @ :8080)"]
    D --> F["Power BI Desktop<br/>(Web Feed /api/export.csv)"]
```

---

## Quick Start (One Command with Docker)

> **Prerequisite:** Docker Desktop running. No local Spark, Kafka, Java, or MongoDB installation required.

```bash
docker compose up --build -d
```

Once containers are healthy (~30–60 seconds):
1. **Open the Real-Time Fraud Operations Dashboard:** [http://localhost:8080](http://localhost:8080)
2. **Watch Live Streaming:** Transactions flow continuously from the producer → Kafka → Spark Structured Streaming (scoring every 2 seconds with the saved Phase 1 MLlib `PipelineModel`) → MongoDB → Dashboard charts & alert queue via Server-Sent Events (1.5s live refresh).
3. **Demo Button:** Click **Simulate fraud attack** in the top bar to inject 12 coordinated Account Takeover / Cross-Border / Velocity Drain transactions straight into Kafka and watch the live charts, blocked exposure KPI, corrective action playbook, and analyst resolution queue update in real time.
4. **Optional Power BI Connection:** In Power BI Desktop → **Get Data → Web** → `http://localhost:8080/api/export.csv` (see [`powerbi/README_POWERBI.md`](powerbi/README_POWERBI.md)).

To stop everything cleanly:
```bash
docker compose down
```

---

## Phase 1 Model Benchmark & SHAP Results

Evaluated on **200,151 strictly held-out chronological test transactions** (`2025-11-07` to `2025-12-31`) using frozen validation thresholds (trained on `999,997` transactions from `2025-01-01` to `2025-09-14`):

| Model | Device | Fit Time | Test Precision | Test Recall | Test F1 | Test ROC-AUC | Test PR-AUC |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| **Spark GPU XGBoost (`mapInPandas` CUDA)** | RTX 3060 (Spark) | **10.61 s** | **88.89%** | **86.72%** | **87.79%** | **0.9975** | **0.9523** |
| **XGBoost (CUDA GPU)** | RTX 3060 (`cuda`) | **5.33 s** | **88.89%** | **86.72%** | **87.79%** | **0.9975** | **0.9523** |
| XGBoost (CPU) | 16-thread CPU | 26.30 s | 90.52% | 85.58% | 87.98% | 0.9974 | 0.9527 |
| **Spark GBT (Phase 2 Production Pipeline)** | Spark CPU (`local[4]`) | 106.27 s | **83.47%** | **83.72%** | **83.59%** | **0.9967** | **0.9231** |
| Spark Random Forest | Spark CPU (`local[4]`) | 85.27 s | 84.79% | 77.10% | 80.77% | 0.9956 | 0.8994 |
| Spark Logistic Regression | Spark CPU (`local[4]`) | 27.08 s | 77.68% | 80.89% | 79.25% | 0.9942 | 0.8771 |

### Top Global SHAP Fraud Drivers (GPU TreeSHAP, 5,000 test rows in 0.154 s)
1. `amount_ratio` (mean `|SHAP| = 2.571`) — spend multiple vs. customer baseline
2. `risk_signal_count` (`1.741`) — composite count of concurrent red flags
3. `log_amount_ratio` (`0.729`) — log-scaled spend spike
4. `amount_diff` (`0.654`) — dollar deviation above typical spend
5. `distance_from_home_filled` (`0.573`) — geographic jump in km

---

## Automated Corrective Actions Engine (Phase 2)

Every transaction scored by Spark Structured Streaming receives a real-time intervention policy stored in MongoDB and displayed in the live dashboard:

| Corrective Action | Trigger Policy | Automated Business Action |
| --- | --- | --- |
| `AUTO_BLOCK_AND_LOCK_ACCOUNT` | Fraud prob ≥ 98.5% or (Flagged + ≥ 2 failed logins + new device) | Auto-decline payment, revoke active sessions, alert fraud desk & customer |
| `BLOCK_AND_GEO_VERIFY` | Flagged fraud + international origin or distance ≥ 150 km | Block cross-border charge; send out-of-band SMS/app travel confirmation |
| `HOLD_AND_STEP_UP_MFA` | Flagged fraud (≥ `0.9513` frozen threshold), domestic profile | Temporary settlement hold pending biometric/OTP verification + velocity cap |
| `SOFT_MONITOR_AND_LOG` | Elevated risk (`0.70 ≤ prob < threshold`) | Approve with 24-hour elevated velocity watch |
| `APPROVE` | Low risk (`prob < 0.70`) | Clear automatically |

---

## Repository Structure

```text
.
├── Fraud_Detection_Phase1.ipynb        # Full Phase 1 notebook (EDA, Spark MLlib, GPU Spark, SHAP)
├── docker-compose.yml                  # 5-service Docker stack (Kafka, MongoDB, Producer, Spark, Dashboard)
├── streaming/
│   ├── producer/                       # Real-time banking transaction Kafka producer
│   └── spark_consumer/                 # Spark 4.2 Structured Streaming Kafka consumer + MLlib scorer -> MongoDB
├── dashboard/
│   ├── app.py                          # FastAPI + SSE real-time backend + Power BI CSV/JSON endpoints
│   └── static/                         # Live FraudOps real-time dashboard (HTML/CSS/Chart.js)
├── powerbi/
│   └── README_POWERBI.md               # Power BI Desktop live Web Feed setup guide
└── results/
    ├── best_fraud_pipeline/            # Saved Phase 1 Spark MLlib PipelineModel (mounted into Docker)
    ├── best_model_metadata.json        # Frozen validation threshold (0.9513) & test metrics
    ├── best_xgboost_gpu.json           # Saved CUDA GPU XGBoost booster
    ├── spark_gpu_xgboost.ubj           # Saved Spark GPU XGBoost booster
    └── *.csv, *.png                    # All EDA, scaling, CPU vs. GPU benchmark, and SHAP plots
```

---

## Saturday Live Demo Walkthrough (~3 Minutes)

1. **Start stack:** Run `docker compose up -d` and show all 5 healthy containers with `docker compose ps`.
2. **Show live Spark logs:** `docker compose logs -f spark-streaming` to display 2-second micro-batches consuming from Kafka, scoring with Phase 1's MLlib GBT `PipelineModel`, and inserting into MongoDB.
3. **Open Real-Time Dashboard (`http://localhost:8080`):** Walk through live KPIs, 5-second throughput chart, channel/country insights, and the Corrective Actions playbook.
4. **Trigger live attack:** Click **Simulate fraud attack** — within 2–4 seconds the live chart spikes, blocked exposure jumps, and new `AUTO_BLOCK_AND_LOCK_ACCOUNT` / `BLOCK_AND_GEO_VERIFY` alerts appear in the queue.
5. **Analyst resolution:** Click **Confirm block** or **Mark safe** on an alert to show MongoDB persistence in real time, and show `/api/export.csv` for Power BI integration.
