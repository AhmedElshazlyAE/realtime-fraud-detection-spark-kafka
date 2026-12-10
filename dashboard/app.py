"""FastAPI real-time fraud monitoring dashboard backed by MongoDB + SSE + Kafka demo injector."""
import asyncio
import csv
import io
import json
import os
import random
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
from kafka import KafkaProducer
from pydantic import BaseModel
from pymongo import DESCENDING, MongoClient

MONGO_URI = os.getenv("MONGO_URI", "mongodb://mongodb:27017")
MONGO_DB = os.getenv("MONGO_DB", "fraud_db")
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "fraud_transactions")
METADATA_PATH = Path(os.getenv("METADATA_PATH", "/app/models/best_model_metadata.json"))

app = FastAPI(title="Real-Time Fraud Detection Operations Dashboard")
app.mount("/static", StaticFiles(directory=Path(__file__).parent / "static"), name="static")

mongo_client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=3000)
db = mongo_client[MONGO_DB]
tx_col = db["scored_transactions"]
alerts_col = db["fraud_alerts"]


def load_model_metadata() -> dict:
    if METADATA_PATH.exists():
        return json.loads(METADATA_PATH.read_text(encoding="utf-8"))
    return {
        "model_name": "Gradient Boosted Trees",
        "decision_threshold": 0.9513,
        "test_precision": 0.8347,
        "test_recall": 0.8372,
        "test_f1": 0.8359,
        "test_pr_auc": 0.9231,
    }


MODEL_META = load_model_metadata()


def compute_snapshot() -> dict:
    """Aggregate live KPIs, time-series throughput, risk insights, and recent alerts from MongoDB."""
    now = datetime.now(timezone.utc)
    since_60s = now - timedelta(seconds=60)
    since_3m = now - timedelta(minutes=3)

    # 1. Overall KPIs
    kpi_agg = list(tx_col.aggregate([
        {
            "$group": {
                "_id": None,
                "total_tx": {"$sum": 1},
                "fraud_tx": {"$sum": "$predicted_fraud"},
                "total_volume": {"$sum": {"$ifNull": ["$amount", 0]}},
                "blocked_volume": {
                    "$sum": {
                        "$cond": [{"$eq": ["$predicted_fraud", 1]}, {"$ifNull": ["$amount", 0]}, 0]
                    }
                },
                "avg_prob": {"$avg": "$fraud_probability"},
                "tp_sim": {
                    "$sum": {
                        "$cond": [
                            {"$and": [{"$eq": ["$predicted_fraud", 1]}, {"$eq": ["$simulated_label", 1]}]},
                            1, 0,
                        ]
                    }
                },
                "fp_sim": {
                    "$sum": {
                        "$cond": [
                            {"$and": [{"$eq": ["$predicted_fraud", 1]}, {"$eq": ["$simulated_label", 0]}]},
                            1, 0,
                        ]
                    }
                },
                "fn_sim": {
                    "$sum": {
                        "$cond": [
                            {"$and": [{"$eq": ["$predicted_fraud", 0]}, {"$eq": ["$simulated_label", 1]}]},
                            1, 0,
                        ]
                    }
                },
            }
        }
    ]))

    if kpi_agg:
        k = kpi_agg[0]
        total_tx = int(k["total_tx"])
        fraud_tx = int(k["fraud_tx"])
        total_vol = float(k["total_volume"])
        blocked_vol = float(k["blocked_volume"])
        avg_prob = float(k["avg_prob"] or 0.0)
        tp, fp, fn = int(k["tp_sim"]), int(k["fp_sim"]), int(k["fn_sim"])
        live_prec = tp / (tp + fp) if (tp + fp) else 0.0
        live_rec = tp / (tp + fn) if (tp + fn) else 0.0
    else:
        total_tx = fraud_tx = 0
        total_vol = blocked_vol = avg_prob = live_prec = live_rec = 0.0

    recent_60s = tx_col.count_documents({"processed_at": {"$gte": since_60s}})
    tps = round(recent_60s / 60.0, 2)

    # 2. Live 5-second time series over last 3 minutes
    ts_agg = list(tx_col.aggregate([
        {"$match": {"processed_at": {"$gte": since_3m}}},
        {
            "$group": {
                "_id": {
                    "$toDate": {
                        "$subtract": [
                            {"$toLong": "$processed_at"},
                            {"$mod": [{"$toLong": "$processed_at"}, 5000]},
                        ]
                    }
                },
                "total": {"$sum": 1},
                "fraud": {"$sum": "$predicted_fraud"},
                "blocked_amt": {
                    "$sum": {
                        "$cond": [{"$eq": ["$predicted_fraud", 1]}, {"$ifNull": ["$amount", 0]}, 0]
                    }
                },
            }
        },
        {"$sort": {"_id": 1}},
    ]))
    timeseries = [
        {
            "bucket": r["_id"].strftime("%H:%M:%S"),
            "total": int(r["total"]),
            "fraud": int(r["fraud"]),
            "blocked_amt": round(float(r["blocked_amt"]), 2),
        }
        for r in ts_agg
    ]

    # 3. Breakdown by channel
    channel_agg = list(tx_col.aggregate([
        {
            "$group": {
                "_id": "$transaction_type",
                "total": {"$sum": 1},
                "fraud": {"$sum": "$predicted_fraud"},
                "blocked_amt": {
                    "$sum": {
                        "$cond": [{"$eq": ["$predicted_fraud", 1]}, {"$ifNull": ["$amount", 0]}, 0]
                    }
                },
            }
        },
        {"$sort": {"fraud": -1}},
    ]))
    by_channel = [
        {
            "channel": r["_id"] or "Unknown",
            "total": int(r["total"]),
            "fraud": int(r["fraud"]),
            "fraud_rate": round(100.0 * r["fraud"] / max(r["total"], 1), 2),
            "blocked_amt": round(float(r["blocked_amt"]), 2),
        }
        for r in channel_agg
    ]

    # 4. Breakdown by country
    country_agg = list(tx_col.aggregate([
        {
            "$group": {
                "_id": "$country",
                "total": {"$sum": 1},
                "fraud": {"$sum": "$predicted_fraud"},
                "blocked_amt": {
                    "$sum": {
                        "$cond": [{"$eq": ["$predicted_fraud", 1]}, {"$ifNull": ["$amount", 0]}, 0]
                    }
                },
            }
        },
        {"$sort": {"blocked_amt": -1}},
    ]))
    by_country = [
        {
            "country": r["_id"] or "Unknown",
            "total": int(r["total"]),
            "fraud": int(r["fraud"]),
            "fraud_rate": round(100.0 * r["fraud"] / max(r["total"], 1), 2),
            "blocked_amt": round(float(r["blocked_amt"]), 2),
        }
        for r in country_agg
    ]

    # 5. Breakdown by merchant category
    merchant_agg = list(tx_col.aggregate([
        {
            "$group": {
                "_id": {"$ifNull": ["$merchant_category", "Unknown"]},
                "total": {"$sum": 1},
                "fraud": {"$sum": "$predicted_fraud"},
            }
        },
        {"$sort": {"fraud": -1}},
    ]))
    by_merchant = [
        {
            "merchant": r["_id"],
            "total": int(r["total"]),
            "fraud": int(r["fraud"]),
            "fraud_rate": round(100.0 * r["fraud"] / max(r["total"], 1), 2),
        }
        for r in merchant_agg
    ]

    # 6. Automated Corrective Actions distribution
    actions_agg = list(tx_col.aggregate([
        {
            "$group": {
                "_id": "$corrective_action",
                "count": {"$sum": 1},
                "volume": {"$sum": {"$ifNull": ["$amount", 0]}},
            }
        },
        {"$sort": {"count": -1}},
    ]))
    by_action = [
        {
            "action": r["_id"] or "APPROVE",
            "count": int(r["count"]),
            "volume": round(float(r["volume"]), 2),
        }
        for r in actions_agg
    ]

    # 7. Latest 25 flagged fraud alerts
    recent_alerts = []
    for doc in alerts_col.find({}, {"_id": 0}).sort("processed_at", DESCENDING).limit(25):
        p_at = doc.get("processed_at")
        recent_alerts.append({
            "transaction_id": int(doc["transaction_id"]),
            "customer_id": int(doc.get("customer_id", 0)),
            "processed_at": p_at.strftime("%H:%M:%S UTC") if isinstance(p_at, datetime) else str(p_at),
            "transaction_type": doc.get("transaction_type", ""),
            "country": doc.get("country", ""),
            "merchant_category": doc.get("merchant_category") or "Unknown",
            "amount": round(float(doc.get("amount") or 0.0), 2),
            "amount_ratio": round(float(doc.get("amount_ratio") or 0.0), 2),
            "fraud_probability": round(float(doc.get("fraud_probability") or 0.0), 4),
            "risk_tier": doc.get("risk_tier", "HIGH"),
            "corrective_action": doc.get("corrective_action", "HOLD_AND_STEP_UP_MFA"),
            "corrective_action_detail": doc.get("corrective_action_detail", ""),
            "risk_reasons": doc.get("risk_reasons", []),
            "status": doc.get("status", "OPEN"),
        })

    open_alerts = alerts_col.count_documents({"status": "OPEN"})

    return {
        "server_time": now.strftime("%Y-%m-%d %H:%M:%S UTC"),
        "model": MODEL_META,
        "kpis": {
            "total_tx": total_tx,
            "fraud_tx": fraud_tx,
            "fraud_rate": round(100.0 * fraud_tx / max(total_tx, 1), 2),
            "total_volume": round(total_vol, 2),
            "blocked_volume": round(blocked_vol, 2),
            "avg_prob": round(avg_prob, 4),
            "tps": tps,
            "open_alerts": open_alerts,
            "live_precision": round(100.0 * live_prec, 1),
            "live_recall": round(100.0 * live_rec, 1),
        },
        "timeseries": timeseries,
        "by_channel": by_channel,
        "by_country": by_country,
        "by_merchant": by_merchant,
        "by_action": by_action,
        "alerts": recent_alerts,
    }


@app.get("/")
def index():
    return FileResponse(Path(__file__).parent / "static" / "index.html")


@app.get("/api/health")
def health():
    mongo_client.admin.command("ping")
    return {
        "status": "ok",
        "mongodb": "connected",
        "total_scored": tx_col.count_documents({}),
        "total_alerts": alerts_col.count_documents({}),
        "model": MODEL_META,
    }


@app.get("/api/snapshot")
def snapshot():
    return compute_snapshot()


@app.get("/api/stream")
async def stream():
    async def event_generator():
        while True:
            try:
                payload = await asyncio.to_thread(compute_snapshot)
                yield f"data: {json.dumps(payload)}\n\n"
            except Exception as err:
                yield f"data: {json.dumps({'error': str(err)})}\n\n"
            await asyncio.sleep(1.5)

    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


class AlertActionPayload(BaseModel):
    status: str


@app.post("/api/alerts/{transaction_id}/resolve")
def resolve_alert(transaction_id: int, body: AlertActionPayload):
    allowed = {"OPEN", "CONFIRMED_FRAUD", "FALSE_POSITIVE", "ESCALATED"}
    if body.status not in allowed:
        raise HTTPException(status_code=400, detail=f"Status must be one of {sorted(allowed)}")
    res = alerts_col.update_one(
        {"transaction_id": transaction_id},
        {"$set": {"status": body.status, "reviewed_at": datetime.now(timezone.utc)}},
    )
    if res.matched_count == 0:
        raise HTTPException(status_code=404, detail="Alert not found")
    return {"transaction_id": transaction_id, "status": body.status}


@app.post("/api/simulate-burst")
def simulate_burst(count: int = 12):
    """Inject a controlled wave of high-risk fraud attacks directly into Kafka for live demos."""
    count = max(1, min(count, 40))
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: str(k).encode("utf-8"),
    )
    now = datetime.now(timezone.utc)
    base_id = int(time.time() * 1000) + 900_000_000
    try:
        for i in range(count):
            mode = i % 3  # cycle ATO, Cross-Border, Velocity Drain
            avg_amt = round(random.uniform(45, 220), 2)
            if mode == 0:
                tx_type, country, is_intl = "ONLINE", "EG", 0
                amount = round(min(avg_amt * random.uniform(4.0, 6.5), 2400.0), 2)
                bal = round(random.uniform(1200, 9000), 2)
                failed, new_dev, daily_tx, dist, hour = random.randint(3, 5), 1, random.randint(5, 14), round(random.uniform(60, 260), 2), random.randint(0, 4)
                merch = "ELECTRONICS"
            elif mode == 1:
                tx_type, country, is_intl = "ONLINE", random.choice(["US", "GB", "AE", "SA"]), 1
                amount = round(min(avg_amt * random.uniform(3.5, 6.0), 2400.0), 2)
                bal = round(random.uniform(1500, 12000), 2)
                failed, new_dev, daily_tx, dist, hour = random.randint(1, 3), 1, random.randint(6, 16), round(random.uniform(220, 395), 2), random.randint(1, 5)
                merch = "TRAVEL"
            else:
                tx_type, country, is_intl = "TRANSFER", "EG", 0
                bal = round(random.uniform(600, 1800), 2)
                amount = round(min(bal * random.uniform(0.95, 1.25), 2000.0), 2)
                failed, new_dev, daily_tx, dist, hour = random.randint(2, 4), 1, random.randint(18, 28), round(random.uniform(140, 320), 2), random.randint(0, 4)
                merch = "ELECTRONICS"

            event = {
                "transaction_id": base_id + i,
                "customer_id": random.randint(100_000, 999_999),
                "transaction_time": now.replace(hour=hour).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z",
                "transaction_type": tx_type,
                "amount": amount,
                "account_balance": bal,
                "average_amount": avg_amt,
                "country": country,
                "device_type": "MOBILE",
                "merchant_category": merch,
                "transaction_hour": hour,
                "daily_transactions": daily_tx,
                "failed_attempts": failed,
                "distance_from_home": dist,
                "is_new_device": new_dev,
                "is_international": is_intl,
                "simulated_label": 1,
                "event_emitted_at": now.isoformat(),
            }
            producer.send(KAFKA_TOPIC, key=event["customer_id"], value=event)
        producer.flush()
    finally:
        producer.close()
    return {"injected": count, "topic": KAFKA_TOPIC}


@app.get("/api/export.csv")
def export_csv(limit: int = 5000):
    """Live CSV export endpoint compatible with Power BI Desktop (Get Data -> Web)."""
    limit = max(1, min(limit, 50_000))
    fields = [
        "transaction_id", "customer_id", "processed_at", "transaction_type",
        "country", "device_type", "merchant_category", "amount", "account_balance",
        "average_amount", "amount_ratio", "balance_ratio", "daily_transactions",
        "failed_attempts", "distance_from_home", "is_new_device", "is_international",
        "risk_signal_count", "fraud_probability", "predicted_fraud", "risk_tier",
        "corrective_action", "simulated_label",
    ]
    buf = io.StringIO()
    writer = csv.DictWriter(buf, fieldnames=fields, extrasaction="ignore")
    writer.writeheader()
    for doc in tx_col.find({}, {"_id": 0}).sort("processed_at", DESCENDING).limit(limit):
        if isinstance(doc.get("processed_at"), datetime):
            doc["processed_at"] = doc["processed_at"].isoformat()
        writer.writerow(doc)
    buf.seek(0)
    return StreamingResponse(
        iter([buf.getvalue()]),
        media_type="text/csv",
        headers={"Content-Disposition": "attachment; filename=live_fraud_transactions.csv"},
    )
