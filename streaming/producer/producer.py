"""Real-time banking transaction producer streaming Phase 1 schema events to Apache Kafka."""
import json
import os
import random
import time
from datetime import datetime, timezone

from kafka import KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import KafkaError, TopicAlreadyExistsError

BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "fraud_transactions")
TX_PER_SEC = float(os.getenv("TRANSACTIONS_PER_SEC", "6"))
DEMO_FRAUD_RATE = float(os.getenv("FRAUD_RATE", "0.06"))

FOREIGN_COUNTRIES = ["SA", "AE", "GB", "US"]


def ensure_topic():
    for attempt in range(1, 31):
        try:
            admin = KafkaAdminClient(bootstrap_servers=BOOTSTRAP_SERVERS, client_id="fraud-topic-init")
            try:
                admin.create_topics([NewTopic(name=TOPIC, num_partitions=3, replication_factor=1)])
                print(f"[producer] Created Kafka topic '{TOPIC}'", flush=True)
            except TopicAlreadyExistsError:
                print(f"[producer] Kafka topic '{TOPIC}' already exists", flush=True)
            finally:
                admin.close()
            return
        except KafkaError as err:
            print(f"[producer] Waiting for Kafka ({attempt}/30): {err}", flush=True)
            time.sleep(2)
    raise RuntimeError("Could not connect to Kafka broker")


def generate_transaction(tx_id: int, force_mode: int | None = None) -> dict:
    """Generate one realistic transaction matching Phase 1's exact 16-feature schema."""
    now = datetime.now(timezone.utc)

    if force_mode is not None:
        is_fraud = 1 if force_mode >= 0 else 0
        mode = force_mode
    else:
        is_fraud = 1 if random.random() < DEMO_FRAUD_RATE else 0
        if is_fraud:
            u = random.random()
            mode = 0 if u < 0.38 else (1 if u < 0.72 else (2 if u < 0.94 else 3))
        else:
            mode = -1

    hard_neg = (is_fraud == 0) and (random.random() < 0.04)

    # Hour skew for ATO (0) and Velocity Drain (2)
    u_hs = random.random()
    if mode in (0, 2):
        tx_hour = random.randint(0, 5) if u_hs < 0.60 else random.randint(6, 23)
    elif hard_neg:
        tx_hour = random.randint(0, 5) if u_hs < 0.30 else random.randint(6, 23)
    else:
        tx_hour = random.randint(0, 5) if u_hs < 0.14 else random.randint(6, 23)

    tx_time = now.replace(hour=tx_hour).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"

    # Transaction channel
    u_t = random.random()
    if mode == 0:
        tx_type = "ONLINE" if u_t < 0.55 else ("TRANSFER" if u_t < 0.88 else "POS")
    elif mode == 1:
        tx_type = "ONLINE" if u_t < 0.55 else ("POS" if u_t < 0.85 else "TRANSFER")
    elif mode == 2:
        tx_type = "TRANSFER" if u_t < 0.45 else ("ATM" if u_t < 0.80 else "ONLINE")
    else:
        tx_type = "POS" if u_t < 0.35 else ("ONLINE" if u_t < 0.65 else ("ATM" if u_t < 0.85 else "TRANSFER"))

    avg_amt = round(15.0 + 550.0 * (random.random() ** 2.0), 2)
    acct_bal = round(250.0 + 28_000.0 * (random.random() ** 1.9), 2)

    u_a = random.random()
    if mode == 0:
        raw_amount = avg_amt * (2.40 + 4.80 * (u_a ** 1.3))
    elif mode == 1:
        raw_amount = avg_amt * (2.10 + 4.40 * (u_a ** 1.4))
    elif mode == 2:
        raw_amount = min(acct_bal * (0.65 + 0.65 * u_a), 2000.0)
    elif mode == 3:
        raw_amount = avg_amt * (1.20 + 2.80 * (u_a ** 1.8))
    elif hard_neg:
        raw_amount = avg_amt * (1.60 + 3.20 * (u_a ** 1.5))
    else:
        raw_amount = avg_amt * (0.20 + 2.30 * (u_a ** 2.3))
    amount = round(min(max(raw_amount, 5.0), 2500.0), 2)

    if mode == 2:
        acct_bal = round(max(100.0, amount * (0.70 + 1.10 * random.random())), 2)

    p_intl = 0.80 if mode == 1 else (0.28 if mode == 0 else (0.18 if mode in (2, 3) else (0.35 if hard_neg else 0.04)))
    country = random.choice(FOREIGN_COUNTRIES) if random.random() < p_intl else "EG"
    is_international = 1 if country != "EG" else 0

    device_type = "ATM_TERMINAL" if tx_type == "ATM" else ("MOBILE" if random.random() < 0.62 else "DESKTOP")

    u_m = random.random()
    if mode in (0, 1):
        merchant = (
            "ELECTRONICS" if u_m < 0.42 else ("TRAVEL" if u_m < 0.72 else ("RETAIL" if u_m < 0.88 else ("DINING" if u_m < 0.95 else "GROCERY")))
        )
    else:
        merchant = (
            "GROCERY" if u_m < 0.30 else ("RETAIL" if u_m < 0.55 else ("DINING" if u_m < 0.77 else ("TRAVEL" if u_m < 0.90 else "ELECTRONICS")))
        )

    u_d = random.random()
    if mode == 2:
        daily_tx = int(11 + 19 * (u_d ** 0.8))
    elif mode in (0, 1):
        daily_tx = int(20 * (u_d ** 1.3))
    elif hard_neg:
        daily_tx = int(22 * (u_d ** 1.4))
    else:
        daily_tx = int(16 * (u_d ** 2.3))

    p_fail = 0.78 if mode == 0 else (0.55 if mode == 2 else (0.32 if mode == 1 else (0.20 if mode == 3 else (0.25 if hard_neg else 0.035))))
    if random.random() < p_fail:
        if mode == 0:
            failed_attempts = int(2 + 4 * random.random())
        elif mode in (1, 2):
            failed_attempts = int(1 + 4 * random.random())
        else:
            failed_attempts = int(1 + 3 * (random.random() ** 1.8))
    else:
        failed_attempts = 0

    u_dist = random.random()
    if mode == 1:
        dist = round(120 + 280 * (u_dist ** 0.9), 2)
    elif mode == 2:
        dist = round(50 + 300 * (u_dist ** 1.2), 2)
    elif mode == 0:
        dist = round(30 + 320 * (u_dist ** 1.4), 2)
    elif is_international == 1:
        dist = round(80 + 300 * (u_dist ** 1.2), 2)
    elif hard_neg:
        dist = round(20 + 250 * (u_dist ** 1.6), 2)
    else:
        dist = round(1 + 140 * (u_dist ** 2.8), 2)

    p_new = 0.82 if mode == 0 else (0.62 if mode == 1 else (0.45 if mode == 2 else (0.30 if mode == 3 else (0.40 if hard_neg else 0.07))))
    is_new_device = 1 if random.random() < p_new else 0

    # Inject realistic ~1% missing values in the 4 nullable columns
    if random.random() < 0.01:
        acct_bal = None
    if random.random() < 0.01:
        avg_amt = None
    if random.random() < 0.01:
        device_type = None
    if random.random() < 0.01:
        merchant = None

    return {
        "transaction_id": tx_id,
        "customer_id": random.randint(0, 999_999),
        "transaction_time": tx_time,
        "transaction_type": tx_type,
        "amount": amount,
        "account_balance": acct_bal,
        "average_amount": avg_amt,
        "country": country,
        "device_type": device_type,
        "merchant_category": merchant,
        "transaction_hour": tx_hour,
        "daily_transactions": daily_tx,
        "failed_attempts": failed_attempts,
        "distance_from_home": dist,
        "is_new_device": is_new_device,
        "is_international": is_international,
        "simulated_label": is_fraud,
        "event_emitted_at": now.isoformat(),
    }


def main():
    ensure_topic()
    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: str(k).encode("utf-8"),
        linger_ms=50,
    )
    print(f"[producer] Streaming to '{TOPIC}' at ~{TX_PER_SEC} tx/s (fraud_rate={DEMO_FRAUD_RATE:.1%})", flush=True)

    tx_id = int(time.time() * 1000)
    interval = 1.0 / max(TX_PER_SEC, 0.5)
    sent = 0
    try:
        while True:
            tx_id += 1
            event = generate_transaction(tx_id)
            producer.send(TOPIC, key=event["customer_id"], value=event)
            sent += 1
            if sent % 50 == 0:
                producer.flush()
                print(f"[producer] Published {sent:,} transactions (latest tx_id={tx_id})", flush=True)
            time.sleep(interval)
    finally:
        producer.flush()
        producer.close()


if __name__ == "__main__":
    main()
