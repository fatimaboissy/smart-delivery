import os
"""
producer.py — Simule les livreurs à vélo avec confluent-kafka.
"""

import json
import time
import random
from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic

KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC = "delivery-locations"

DRIVERS = [
    {"id": "DRV_001", "name": "Alice Martin",  "lat": 48.8566, "lon": 2.3522, "battery": random.uniform(60, 100)},
    {"id": "DRV_002", "name": "Bob Dupont",    "lat": 48.8606, "lon": 2.3376, "battery": random.uniform(20, 60)},
    {"id": "DRV_003", "name": "Carla Morin",   "lat": 48.8496, "lon": 2.3440, "battery": random.uniform(5, 25)},
    {"id": "DRV_004", "name": "David Leroy",   "lat": 48.8534, "lon": 2.3488, "battery": random.uniform(40, 90)},
    {"id": "DRV_005", "name": "Emma Bernard",  "lat": 48.8620, "lon": 2.3580, "battery": random.uniform(10, 50)},
]

def ensure_topics():
    admin = AdminClient({"bootstrap.servers": KAFKA_BOOTSTRAP})
    topics = [
        NewTopic("delivery-locations", num_partitions=3, replication_factor=1),
        NewTopic("urgent-maintenance", num_partitions=1, replication_factor=1),
    ]
    fs = admin.create_topics(topics)
    for t, f in fs.items():
        try:
            f.result()
            print(f"✅ Topic '{t}' créé")
        except Exception as e:
            print(f"ℹ️  Topic '{t}' : {e}")

def simulate_movement(driver):
    driver["lat"] += random.uniform(-0.001, 0.001)
    driver["lon"] += random.uniform(-0.001, 0.001)
    driver["battery"] = max(0, driver["battery"] - random.uniform(0.1, 0.5))
    return driver

def delivery_report(err, msg):
    if err:
        print(f"❌ Erreur envoi : {err}")

def main():
    ensure_topics()
    producer = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP})
    print(f"✅ Producteur connecté à Kafka")
    print(f"🚴 Démarrage de la simulation pour {len(DRIVERS)} livreurs...\n")

    cycle = 0
    try:
        while True:
            cycle += 1
            for driver in DRIVERS:
                driver = simulate_movement(driver)
                message = {
                    "driver_id": driver["id"],
                    "name":      driver["name"],
                    "lat":       round(driver["lat"], 6),
                    "lon":       round(driver["lon"], 6),
                    "battery":   round(driver["battery"], 1),
                    "timestamp": time.time(),
                    "cycle":     cycle,
                }
                producer.produce(
                    TOPIC,
                    key=driver["id"],
                    value=json.dumps(message),
                    callback=delivery_report,
                )
                icon = "🔴" if message["battery"] < 15 else ("🟡" if message["battery"] < 30 else "🟢")
                print(f"  {icon} {driver['id']} | bat: {message['battery']:.1f}% | ({message['lat']:.4f}, {message['lon']:.4f})")

            producer.flush()
            print(f"─── Cycle {cycle} envoyé {'─'*30}")
            time.sleep(5)

    except KeyboardInterrupt:
        print("\n🛑 Producteur arrêté.")

if __name__ == "__main__":
    main()