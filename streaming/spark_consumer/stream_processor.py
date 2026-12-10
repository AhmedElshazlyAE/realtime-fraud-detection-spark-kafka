"""Spark Structured Streaming Kafka Consumer + Phase 1 MLlib PipelineModel -> MongoDB."""
import json
import os
import time
from datetime import datetime, timezone
from pathlib import Path

from pymongo import ASCENDING, DESCENDING, MongoClient
from pymongo.errors import BulkWriteError
from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (
    DoubleType, IntegerType, LongType, StringType, StructField, StructType,
)

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "fraud_transactions")
MONGO_URI = os.getenv("MONGO_URI", "mongodb://mongodb:27017")
MONGO_DB = os.getenv("MONGO_DB", "fraud_db")
MODEL_DIR = Path(os.getenv("MODEL_DIR", "/app/models/best_fraud_pipeline"))
METADATA_PATH = Path(os.getenv("METADATA_PATH", "/app/models/best_model_metadata.json"))
CHECKPOINT_DIR = os.getenv("CHECKPOINT_DIR", "/tmp/spark-checkpoints/fraud-stream")
TRIGGER_SECONDS = int(os.getenv("TRIGGER_SECONDS", "2"))

EVENT_SCHEMA = StructType([
    StructField("transaction_id", LongType(), True),
    StructField("customer_id", LongType(), True),
    StructField("transaction_time", StringType(), True),
    StructField("transaction_type", StringType(), True),
    StructField("amount", DoubleType(), True),
    StructField("account_balance", DoubleType(), True),
    StructField("average_amount", DoubleType(), True),
    StructField("country", StringType(), True),
    StructField("device_type", StringType(), True),
    StructField("merchant_category", StringType(), True),
    StructField("transaction_hour", IntegerType(), True),
    StructField("daily_transactions", IntegerType(), True),
    StructField("failed_attempts", IntegerType(), True),
    StructField("distance_from_home", DoubleType(), True),
    StructField("is_new_device", IntegerType(), True),
    StructField("is_international", IntegerType(), True),
    StructField("simulated_label", IntegerType(), True),
    StructField("event_emitted_at", StringType(), True),
])


def determine_corrective_action(row: dict, threshold: float) -> tuple[str, str, str, list[str]]:
    """Map MLlib fraud probability and risk signals to concrete operational corrective actions."""
    prob = float(row["fraud_probability"])
    pred = int(row["predicted_fraud"])
    amount = float(row["amount"] or 0.0)
    avg_amt = float(row["average_amount"] or 1.0)
    bal = float(row["account_balance"] or 1.0)
    failed = int(row["failed_attempts"] or 0)
    new_dev = int(row["is_new_device"] or 0)
    intl = int(row["is_international"] or 0)
    dist = float(row["distance_from_home"] or 0.0)
    daily_tx = int(row["daily_transactions"] or 0)
    hour = int(row["transaction_hour"] or 12)

    ratio = amount / max(avg_amt, 1.0)
    bal_ratio = amount / max(bal, 1.0)

    reasons = []
    if ratio >= 2.5:
        reasons.append(f"Spend spike ({ratio:.1f}x customer avg)")
    if bal_ratio >= 0.6:
        reasons.append(f"High balance drain ({bal_ratio:.0%} of balance)")
    if new_dev == 1:
        reasons.append("Unrecognized device")
    if intl == 1:
        reasons.append(f"Cross-border ({row.get('country')})")
    if failed >= 2:
        reasons.append(f"{failed} failed logins")
    if dist >= 120:
        reasons.append(f"Far from home ({dist:.0f} km)")
    if daily_tx >= 12:
        reasons.append(f"High daily velocity ({daily_tx} tx)")
    if 0 <= hour <= 5:
        reasons.append(f"Late-night hour ({hour:02d}:00 UTC)")

    if pred == 1 and (prob >= 0.985 or (failed >= 2 and new_dev == 1)):
        return (
            "CRITICAL",
            "AUTO_BLOCK_AND_LOCK_ACCOUNT",
            "Auto-declined transaction, locked compromised session, and queued immediate customer callback.",
            reasons,
        )
    if pred == 1 and (intl == 1 or dist >= 150):
        return (
            "HIGH",
            "BLOCK_AND_GEO_VERIFY",
            "Blocked cross-border charge; triggered out-of-band SMS/app travel confirmation.",
            reasons,
        )
    if pred == 1:
        return (
            "HIGH",
            "HOLD_AND_STEP_UP_MFA",
            "Held settlement pending biometric/OTP step-up verification and velocity cap.",
            reasons,
        )
    if prob >= 0.70:
        return (
            "MEDIUM",
            "SOFT_MONITOR_AND_LOG",
            "Approved transaction under elevated velocity watch for 24 hours.",
            reasons,
        )
    return (
        "LOW",
        "APPROVE",
        "Cleared automatically — normal behavioral profile.",
        reasons,
    )


def init_mongo():
    for attempt in range(1, 31):
        try:
            client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=3000)
            client.admin.command("ping")
            db = client[MONGO_DB]
            tx_col = db["scored_transactions"]
            alerts_col = db["fraud_alerts"]
            tx_col.create_index([("processed_at", DESCENDING)])
            tx_col.create_index([("predicted_fraud", ASCENDING), ("processed_at", DESCENDING)])
            tx_col.create_index([("transaction_id", ASCENDING)], unique=True)
            tx_col.create_index([("country", ASCENDING)])
            tx_col.create_index([("transaction_type", ASCENDING)])
            tx_col.create_index([("merchant_category", ASCENDING)])
            tx_col.create_index([("corrective_action", ASCENDING)])
            alerts_col.create_index([("processed_at", DESCENDING)])
            alerts_col.create_index([("transaction_id", ASCENDING)], unique=True)
            alerts_col.create_index([("status", ASCENDING)])
            print(f"[spark-streaming] Connected to MongoDB at {MONGO_URI}/{MONGO_DB}", flush=True)
            return client, tx_col, alerts_col
        except Exception as err:
            print(f"[spark-streaming] Waiting for MongoDB ({attempt}/30): {err}", flush=True)
            time.sleep(2)
    raise RuntimeError("Could not connect to MongoDB")


def main():
    meta = json.loads(METADATA_PATH.read_text(encoding="utf-8"))
    decision_threshold = float(meta["decision_threshold"])
    model_name = meta.get("model_name", "Gradient Boosted Trees")
    print(f"[spark-streaming] Phase 1 model: {model_name} | Frozen threshold: {decision_threshold:.4f}", flush=True)

    mongo_client, tx_col, alerts_col = init_mongo()

    spark = (
        SparkSession.builder
        .appName("FraudDetectionStreamingPipeline")
        .master("local[2]")
        .config("spark.driver.memory", "2g")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.0")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    print(f"[spark-streaming] Loading Phase 1 MLlib PipelineModel from {MODEL_DIR}...", flush=True)
    pipeline_model = PipelineModel.load(str(MODEL_DIR.resolve()))
    print(f"[spark-streaming] Loaded PipelineModel ({len(pipeline_model.stages)} stages)", flush=True)

    raw_stream = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load()
    )

    parsed_stream = (
        raw_stream
        .select(F.from_json(F.col("value").cast("string"), EVENT_SCHEMA).alias("data"))
        .select("data.*")
        .filter(F.col("transaction_id").isNotNull())
        .withColumn("transaction_time", F.to_timestamp("transaction_time"))
    )

    def score_and_sink(batch_df, batch_id: int):
        if batch_df.isEmpty():
            return
        t0 = time.perf_counter()
        scored = (
            pipeline_model.transform(batch_df)
            .withColumn("fraud_probability", vector_to_array("probability")[1])
            .withColumn("predicted_fraud", (F.col("fraud_probability") >= F.lit(decision_threshold)).cast("int"))
            .select(
                "transaction_id", "customer_id", "transaction_time", "transaction_type",
                "amount", "account_balance", "average_amount", "country", "device_type",
                "merchant_category", "transaction_hour", "daily_transactions",
                "failed_attempts", "distance_from_home", "is_new_device",
                "is_international", "simulated_label", "event_emitted_at",
                "amount_ratio", "balance_ratio", "risk_signal_count",
                "fraud_probability", "predicted_fraud",
            )
            .collect()
        )
        now_utc = datetime.now(timezone.utc)
        tx_docs = []
        alert_docs = []
        for r in scored:
            doc = r.asDict()
            risk_tier, action_code, action_detail, reasons = determine_corrective_action(doc, decision_threshold)
            doc["risk_tier"] = risk_tier
            doc["corrective_action"] = action_code
            doc["corrective_action_detail"] = action_detail
            doc["risk_reasons"] = reasons
            doc["decision_threshold"] = decision_threshold
            doc["model_name"] = model_name
            doc["processed_at"] = now_utc
            doc["batch_id"] = int(batch_id)
            tx_docs.append(doc)
            if doc["predicted_fraud"] == 1:
                alert_doc = dict(doc)
                alert_doc["status"] = "OPEN"
                alert_docs.append(alert_doc)

        if tx_docs:
            try:
                tx_col.insert_many(tx_docs, ordered=False)
            except BulkWriteError as err:
                non_dup = [e for e in err.details.get("writeErrors", []) if e.get("code") != 11000]
                if non_dup:
                    raise
        if alert_docs:
            try:
                alerts_col.insert_many(alert_docs, ordered=False)
            except BulkWriteError as err:
                non_dup = [e for e in err.details.get("writeErrors", []) if e.get("code") != 11000]
                if non_dup:
                    raise

        elapsed_ms = (time.perf_counter() - t0) * 1000
        print(
            f"[spark-streaming] Batch {batch_id}: scored {len(tx_docs)} tx "
            f"({len(alert_docs)} fraud alerts) -> MongoDB in {elapsed_ms:.0f} ms",
            flush=True,
        )

    query = (
        parsed_stream.writeStream
        .foreachBatch(score_and_sink)
        .option("checkpointLocation", CHECKPOINT_DIR)
        .trigger(processingTime=f"{TRIGGER_SECONDS} seconds")
        .start()
    )
    print(f"[spark-streaming] Listening on Kafka topic '{KAFKA_TOPIC}' (trigger={TRIGGER_SECONDS}s)...", flush=True)
    try:
        query.awaitTermination()
    finally:
        mongo_client.close()
        spark.stop()


if __name__ == "__main__":
    main()
