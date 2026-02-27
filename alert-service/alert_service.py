import os
"""
alert_service.py — Consommateur "Alert-Service" avec confluent-kafka.
"""

import json
import time
from confluent_kafka import Consumer, Producer, KafkaError

KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
SOURCE_TOPIC = "delivery-locations"
ALERT_TOPIC = "urgent-maintenance"
GROUP_ID = "alert-service-group"
BATTERY_THRESHOLD = 15.0

def main():
    consumer = Consumer({
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "group.id": GROUP_ID,
        "auto.offset.reset": "latest",
    })
    consumer.subscribe([SOURCE_TOPIC])

    producer = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP})

    print(f"✅ Alert-Service connecté à Kafka")
    print(f"🔍 Alert-Service actif — seuil batterie critique : {BATTERY_THRESHOLD}%")
    print(f"   Écoute sur '{SOURCE_TOPIC}', alertes → '{ALERT_TOPIC}'\n")

    alert_count = 0
    try:
        while True:
            msg = consumer.poll(timeout=1.0)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() != KafkaError._PARTITION_EOF:
                    print(f"❌ Erreur Kafka : {msg.error()}")
                continue

            data = json.loads(msg.value().decode("utf-8"))
            battery = data.get("battery", 100)
            driver_id = data.get("driver_id", "?")
            name = data.get("name", driver_id)

            if battery < BATTERY_THRESHOLD:
                alert_count += 1
                print(f"🚨 ALERTE CRITIQUE #{alert_count} | {driver_id} ({name})")
                print(f"   Batterie : {battery:.1f}% | Position : ({data['lat']:.4f}, {data['lon']:.4f})")
                print(f"   ➡️  Envoi vers '{ALERT_TOPIC}'\n")

                alert_message = {**data, "alert_type": "LOW_BATTERY", "alert_threshold": BATTERY_THRESHOLD}
                producer.produce(ALERT_TOPIC, key=driver_id, value=json.dumps(alert_message))
                producer.flush()

    except KeyboardInterrupt:
        print(f"\n🛑 Alert-Service arrêté. {alert_count} alertes émises.")
    finally:
        consumer.close()

if __name__ == "__main__":
    main()