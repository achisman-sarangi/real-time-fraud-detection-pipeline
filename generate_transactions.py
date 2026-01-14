import json
import time
import random
from uuid import uuid4
from datetime import datetime, UTC

from confluent_kafka import Producer
from faker import Faker

# -----------------------
# Kafka Configuration
# -----------------------
KAFKA_CONFIG = {
    "bootstrap.servers": "localhost:9092",
    "linger.ms": 10,
    "acks": "all"
}

TOPIC = "transactions"
EVENTS_PER_SECOND = 5

producer = Producer(KAFKA_CONFIG)
fake = Faker()

# -----------------------
# Delivery Callback
# -----------------------
def delivery_report(err, msg):
    if err is not None:
        print(f"❌ Delivery failed: {err}")

# -----------------------
# Transaction Generator
# -----------------------
def generate_transaction(is_fraud: bool = False) -> dict:
    amount = random.randint(600, 1200)

    # Fraud pattern: high-value transaction
    if is_fraud:
        amount = round(random.uniform(800, 2000), 2)

    return {
        "transaction_id": str(uuid4()),
        "user_id": f"user_{random.randint(1, 100)}",
        "card_id": f"card_{random.randint(1, 50)}",
        "merchant_id": f"merchant_{random.randint(1, 30)}",
        "merchant_category": random.choice(
            ["electronics", "grocery", "travel", "fuel", "fashion"]
        ),
        "amount": amount,
        "currency": "USD",
        "payment_method": random.choice(["chip", "swipe", "online"]),
        "device_id": f"device_{random.randint(1, 80)}",
        "ip_address": fake.ipv4_public(),

        # 🔑 FIX: Faker returns Decimal → convert to float
        "latitude": round(float(fake.latitude()), 6),
        "longitude": round(float(fake.longitude()), 6),

        # 🔑 FIX: timezone-aware UTC datetime (Python 3.14 compliant)
        "event_time": datetime.now(UTC).isoformat()
    }

# -----------------------
# Main Producer Loop
# -----------------------
print("🚀 Kafka producer started (Python 3.14)")

try:
    while True:
        for _ in range(EVENTS_PER_SECOND):
            is_fraud = random.random() < 0.6  # ~6% fraud rate
            txn = generate_transaction(is_fraud)

            producer.produce(
                topic=TOPIC,
                key=txn["user_id"],
                value=json.dumps(txn),
                on_delivery=delivery_report
            )

            producer.poll(0)
            print(f"Sent {txn['transaction_id']} | fraud={is_fraud}")

        time.sleep(1)

except KeyboardInterrupt:
    print("\n🛑 Producer stopped")

finally:
    producer.flush()
