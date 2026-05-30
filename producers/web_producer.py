import time
import json
import uuid
import random
import argparse
from datetime import datetime
from kafka import KafkaProducer

USER_IDS = [f"USER_{str(i).zfill(4)}" for i in range(1, 1001)]
SKUS = [f"SKU_{str(i).zfill(5)}" for i in range(1, 501)]
EVENT_TYPES = ["page_view", "add_to_cart", "remove_from_cart", "checkout"]

def create_producer():
    return KafkaProducer(
        bootstrap_servers=['localhost:9092'],
        value_serializer=lambda v: json.dumps(v).encode('utf-8'),
        key_serializer=lambda k: str(k).encode('utf-8') if k else None
    )

def generate_web_event():
    return {
        "event_id": str(uuid.uuid4()),
        "user_id": random.choice(USER_IDS),
        "event_type": random.choice(EVENT_TYPES),
        "sku": random.choice(SKUS),
        "device_type": random.choice(["mobile", "desktop", "tablet"]),
        "timestamp": datetime.utcnow().isoformat() + "Z"
    }

def run_producer(tps: int):
    producer = create_producer()
    topic = "web-events"
    sleep_interval = 1.0 / tps if tps > 0 else 0
    
    print(f"🚀 Starting Web Clickstream Producer on '{topic}' at {tps} TPS...")
    
    try:
        while True:
            event = generate_web_event()
            # Keyed by user_id to keep user session sequences in order
            producer.send(topic, key=event["user_id"], value=event)
            if sleep_interval > 0:
                time.sleep(sleep_interval)
    except KeyboardInterrupt:
        print("\n🛑 Web Producer stopped.")
    finally:
        producer.close()

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--tps", type=int, default=15, help="TPS for web events")
    args = parser.parse_args()
    run_producer(args.tps)