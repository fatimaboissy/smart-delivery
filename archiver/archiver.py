"""
archiver.py — Consommateur "Archiver" avec confluent-kafka.
Consumer Group différent → reçoit tous les messages indépendamment.
Sauvegarde dans CSV + SQLite.
"""

import json
import csv
import sqlite3
import time
import os
from datetime import datetime
from confluent_kafka import Consumer, KafkaError

KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC = "delivery-locations"
GROUP_ID = "archiver-group"
CSV_FILE = "delivery_log.csv"
DB_FILE = "delivery.db"

def init_csv():
    if not os.path.exists(CSV_FILE):
        with open(CSV_FILE, "w", newline="") as f:
            csv.writer(f).writerow(["timestamp", "driver_id", "name", "lat", "lon", "battery", "cycle"])
        print(f"📄 Fichier CSV créé : {CSV_FILE}")
    else:
        print(f"📄 Fichier CSV existant : {CSV_FILE}")

def init_db():
    conn = sqlite3.connect(DB_FILE)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS positions (
            id        INTEGER PRIMARY KEY AUTOINCREMENT,
            timestamp TEXT,
            driver_id TEXT,
            name      TEXT,
            lat       REAL,
            lon       REAL,
            battery   REAL,
            cycle     INTEGER
        )
    """)
    conn.commit()
    print(f"🗄️  Base SQLite initialisée : {DB_FILE}")
    return conn

def main():
    init_csv()
    db = init_db()

    consumer = Consumer({
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "group.id": GROUP_ID,
        "auto.offset.reset": "latest",
    })
    consumer.subscribe([TOPIC])

    print(f"✅ Archiver connecté à Kafka (group: {GROUP_ID})")
    print(f"📦 Archiver actif — sauvegarde CSV + SQLite en cours...\n")

    count = 0
    try:
        while True:
            msg = consumer.poll(timeout=1.0)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() != KafkaError._PARTITION_EOF:
                    print(f"❌ Erreur : {msg.error()}")
                continue

            data = json.loads(msg.value().decode("utf-8"))
            ts = datetime.fromtimestamp(data.get("timestamp", time.time())).isoformat()
            row = [ts, data["driver_id"], data.get("name",""), data["lat"], data["lon"], data["battery"], data.get("cycle", 0)]

            with open(CSV_FILE, "a", newline="") as f:
                csv.writer(f).writerow(row)

            db.execute(
                "INSERT INTO positions (timestamp, driver_id, name, lat, lon, battery, cycle) VALUES (?,?,?,?,?,?,?)",
                row
            )
            db.commit()

            count += 1
            print(f"💾 [{count}] {data['driver_id']} | {data['battery']:.1f}% bat | sauvegardé")

    except KeyboardInterrupt:
        print(f"\n🛑 Archiver arrêté. {count} positions sauvegardées.")
    finally:
        consumer.close()
        db.close()

if __name__ == "__main__":
    main()