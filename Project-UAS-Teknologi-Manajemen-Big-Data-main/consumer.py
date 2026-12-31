import json
from kafka import KafkaConsumer
from pymongo import MongoClient

KAFKA_SERVER = "localhost:9092"
TOPIC = "telemetry"
CONSUMER_GROUP = "pdm-telemetry-consumer"

MONGO_URI = "mongodb://<username>:<password>@localhost:27017/?authSource=admin"
DATABASE = "predictive_maintenance"
COLLECTION = "telemetry"

client = MongoClient(MONGO_URI)
db = client[DATABASE]
collection = db[COLLECTION]

consumer = KafkaConsumer(
    TOPIC,
    bootstrap_servers=KAFKA_SERVER,
    group_id=CONSUMER_GROUP,
    auto_offset_reset="earliest",
    enable_auto_commit=False,
    value_deserializer=lambda value: json.loads(value.decode("utf-8"))
)

print("Kafka Consumer berjalan...")
print("Menunggu data telemetry...")

try:
    for message in consumer:
        data = message.value

        collection.update_one(
            {
                "machineID": data["machineID"],
                "datetime": data["datetime"]
            },
            {
                "$set": data
            },
            upsert=True
        )

        consumer.commit()

        print(
            f"Data tersimpan: machineID={data['machineID']}, "
            f"datetime={data['datetime']}"
        )

except KeyboardInterrupt:
    print("\nConsumer dihentikan.")

finally:
    consumer.close()
    client.close()
    print("Koneksi ditutup.")