import json
import time
import random
from datetime import datetime
from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

LOCATIONS = ["Tonk Phatak", "MI Road", "Sitapura", "Sanganer", "Malpura Gate"]

print("🚀 Jaipur Traffic Producer is LIVE...")

try:
    while True:
        data = {
            "location": random.choice(LOCATIONS),
            "vehicle_count": random.randint(10, 150),
            "avg_speed": random.randint(15, 60),
            "timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        }
        producer.send('jaipur-traffic-data', value=data)
        print(f"📡 Data Sent: {data['location']} | {data['avg_speed']} km/h")
        time.sleep(2)
except KeyboardInterrupt:
    print("🛑 Stopping Producer...")
finally:
    producer.close()