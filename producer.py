import json
import os
import time
import random
from datetime import datetime
from kafka import KafkaProducer

# Read config from environment (set in docker-compose.yml)
BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "jaipur-traffic-data")

producer = KafkaProducer(
    bootstrap_servers=[BOOTSTRAP_SERVERS],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

LOCATIONS = ["Tonk Phatak", "MI Road", "Sitapura", "Sanganer", "Malpura Gate"]

print(f"Jaipur Traffic Producer is LIVE...")
print(f"  -> Kafka: {BOOTSTRAP_SERVERS}")
print(f"  -> Topic: {TOPIC}")
print(f"  -> Locations: {LOCATIONS}")
print("=" * 60)

try:
    while True:
        location = random.choice(LOCATIONS)
        data = {
            "location": location,
            "vehicle_count": random.randint(10, 150),
            "avg_speed": random.randint(15, 60),
            "timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        }

        # Use location as the partition key.
        # Kafka hashes the key -> same location always goes to the same partition.
        # This makes it easy to see "which partition gets what data".
        key = location.encode('utf-8')
        future = producer.send(TOPIC, key=key, value=data)

        # Wait for the send to complete so we can log the partition
        metadata = future.get(timeout=10)
        print(f"[partition {metadata.partition}] Sent: {location} | {data['avg_speed']} km/h | {data['vehicle_count']} vehicles")

        time.sleep(0.5)
except KeyboardInterrupt:
    print("Stopping Producer...")
finally:
    producer.close()