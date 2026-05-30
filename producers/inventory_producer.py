import time
import json
import uuid
import random
import argparse
from datetime import datetime
from kafka import KafkaProducer

STORE_IDS = [f"STORE_{str(i).zfill(3)}" for i in range(1, 51)]
SKUS = [f"SKU_{str(i).zfill(5)}" for i in range(1, 501)]

def create_producer():
    return KafkaProducer(
        bootstrap_servers=['localhost:9092'],
        value_serializer=lambda v: json.dumps(v).encode('utf-8'),
        key_serializer=lambda k: str(k).encode('utf-8') if k else None
    )

def generate_inventory_event():
    return {
        "update_id": str(uuid.uuid4()),
        "store_id": random.choice(STORE_IDS),
        "sku": random.choice(SKUS),
        "quantity_change": random.randint(-5, 20), # Negative for sales, positive for restocks
        "reason": random.choice(["sale", "restock", "return", "shrinkage"]),
        "timestamp": datetime.utcnow().isoformat() + "Z"
    }

def run_producer(tps: int):
    producer = create_producer()
    topic = "inventory-updates"
    sleep_interval = 1.0 / tps if tps > 0 else 0
    
    print(f"📦 Starting Inventory Producer on '{topic}' at {tps} TPS...")
    
    try:
        while True:
            event = generate_inventory_event()
            # Keyed by SKU so all updates for a product hit the same partition
            producer.send(topic, key=event["sku"], value=event)
            if sleep_interval > 0:
                time.sleep(sleep_interval)
    except KeyboardInterrupt:
        print("\n🛑 Inventory Producer stopped.")
    finally:
        producer.close()

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--tps", type=int, default=5, help="TPS for inventory")
    args = parser.parse_args()
    run_producer(args.tps)