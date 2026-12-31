import json
import os
import time
from kafka import KafkaConsumer
from pymongo import MongoClient, UpdateOne

KAFKA_SERVER = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "telemetry")
CONSUMER_GROUP = os.getenv("KAFKA_GROUP_ID", "pdm-telemetry-consumer")
CONSUMER_TIMEOUT_MS = int(os.getenv("CONSUMER_TIMEOUT_MS", "15000"))

MONGO_URI = os.getenv("MONGO_URI", "mongodb://mongodb:27017/")
DATABASE = os.getenv("MONGO_DB", "predictive_maintenance")
COLLECTION = os.getenv("MONGO_COLLECTION", "telemetry")
BATCH_SIZE = 500


def parse_float(raw):
    if raw is None:
        return None
    if isinstance(raw, (int, float)):
        return float(raw)
    return float(str(raw).strip().replace(",", "."))


def create_consumer(retries=6, delay=5):
    last_error = None
    for attempt in range(1, retries + 1):
        try:
            return KafkaConsumer(
                TOPIC,
                bootstrap_servers=KAFKA_SERVER,
                group_id=CONSUMER_GROUP,
                auto_offset_reset="earliest",
                enable_auto_commit=False,
                consumer_timeout_ms=CONSUMER_TIMEOUT_MS,
                value_deserializer=lambda value: json.loads(value.decode("utf-8")),
            )
        except Exception as err:
            last_error = err
            print(f"Menunggu Kafka Consumer ({attempt}/{retries}): {err}")
            time.sleep(delay)
    raise last_error


def main():
    client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=10000)
    db = client[DATABASE]
    collection = db[COLLECTION]
    collection.create_index([("machineID", 1), ("datetime", 1)], unique=True)

    consumer = create_consumer()
    print(f"Consumer berjalan: topic='{TOPIC}', group='{CONSUMER_GROUP}', timeout={CONSUMER_TIMEOUT_MS}ms")

    ops = []
    total_diproses = 0

    try:
        for message in consumer:
            raw = message.value
            data = {
                "datetime": str(raw["datetime"]).strip(),
                "machineID": int(float(str(raw["machineID"]).replace(",", "."))),
                "volt": parse_float(raw.get("volt")),
                "rotate": parse_float(raw.get("rotate")),
                "pressure": parse_float(raw.get("pressure")),
                "vibration": parse_float(raw.get("vibration")),
            }

            ops.append(
                UpdateOne(
                    {"machineID": data["machineID"], "datetime": data["datetime"]},
                    {"$set": data},
                    upsert=True,
                )
            )
            total_diproses += 1

            if len(ops) >= BATCH_SIZE:
                collection.bulk_write(ops, ordered=True)
                consumer.commit()
                ops.clear()
                print(f"Batch tersimpan & commit. Total diproses: {total_diproses}")

        if ops:
            collection.bulk_write(ops, ordered=True)
            consumer.commit()
            ops.clear()

        total_di_mongo = collection.count_documents({})
        print(f"Consumer selesai. Pesan diproses={total_diproses}, total dokumen di MongoDB={total_di_mongo}")

        if total_di_mongo == 0:
            raise RuntimeError("Koleksi telemetry masih kosong setelah consumer berjalan.")
    finally:
        consumer.close()
        client.close()
        print("Koneksi Kafka & MongoDB ditutup.")


if __name__ == "__main__":
    main()