import csv
import json
from kafka import KafkaProducer

KAFKA_SERVER = "localhost:9092"
TOPIC = "telemetry"

CSV_FILE = (
    r"C:\Users\Nitro\Downloads\Teknologi dan Manajemen Big Data"
    r"\Dataset Project Teknologi dan Manajemen Big Data"
    r"\PdM_telemetry.csv"
)

BATAS_DATA = 100000

producer = KafkaProducer(
    bootstrap_servers=KAFKA_SERVER,
    key_serializer=lambda key: key.encode("utf-8"),
    value_serializer=lambda value: json.dumps(value).encode("utf-8")
)

jumlah_terkirim = 0

try:
    with open(CSV_FILE, mode="r", encoding="utf-8-sig", newline="") as file:
        reader = csv.DictReader(file, delimiter=";")

        for row in reader:
            data = {
                "datetime": row["datetime"],
                "machineID": int(row["machineID"]),
                "volt": row["volt"],
                "rotate": row["rotate"],
                "pressure": row["pressure"],
                "vibration": row["vibration"]
            }

            producer.send(
                TOPIC,
                key=str(data["machineID"]),
                value=data
            )

            jumlah_terkirim += 1

            if jumlah_terkirim % 1000 == 0:
                producer.flush()
                print(f"Data terkirim: {jumlah_terkirim}")

            if jumlah_terkirim >= BATAS_DATA:
                break

    producer.flush()

    print("\nPengiriman data selesai!")
    print(f"Total data terkirim: {jumlah_terkirim}")

except Exception as error:
    print("Terjadi kesalahan:", error)

finally:
    producer.close()
