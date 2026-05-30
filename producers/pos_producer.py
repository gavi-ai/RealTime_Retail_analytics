import time
import json
import uuid
import random
import argparse
from datetime import datetime
from faker import Faker
from kafka import KafkaProducer

fake = Faker()

STORE_IDS = [f"STORE_{str(i).zfill(3)}" for i in range(1, 51)]
SKUS = [f"SKU_{str(i).zfill(5)}" for i in range(1, 501)]

def create_producer():
    return KafkaProducer(
        bootstrap_servers=['localhost:9092'],
        value_serializer=lambda v: json.dumps(v).encode('utf-8'),
        key_serializer=lambda k: str(k).encode('utf-8') if k else None,
        retries=3
    )

def generate_pos_event():
    return {
        "transaction_id": str(uuid.uuid4()),
        "store_id": random.choice(STORE_IDS),
        "pos_terminal": f"TERM_{random.randint(1, 10)}",
        "sku": random.choice(SKUS),
        "amount": round(random.uniform(5.0, 500.0), 2),
        "currency": "USD",
        "timestamp": datetime.utcnow().isoformat() + "Z"
    }

def run_producer(tps: int):
    producer = create_producer()
    topic = "pos-transactions"
    sleep_interval = 1.0 / tps if tps > 0 else 0
    
    print(f"🚀 Starting POS Producer on topic '{topic}' at {tps} TPS...")
    
    try:
        messages_sent = 0
        start_time = time.time()
        while True:
            event = generate_pos_event()
            producer.send(topic, key=event["store_id"], value=event)
            messages_sent += 1
            if messages_sent % 1000 == 0:
                elapsed = time.time() - start_time
                print(f"✅ Sent {messages_sent} events... (Actual TPS: {round(1000/elapsed, 2)})")
                start_time = time.time()
            if sleep_interval > 0:
                time.sleep(sleep_interval)
    except KeyboardInterrupt:
        print("\n🛑 Producer stopped manually.")
    finally:
        producer.flush()
        producer.close()
        print("🔌 Kafka connection closed.")

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Retail POS Kafka Producer")
    parser.add_argument("--tps", type=int, default=10, help="Transactions per second to generate")
    args = parser.parse_args()
    run_producer(args.tps)
