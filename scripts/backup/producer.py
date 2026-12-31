import csv
import json
import math
import os
import time
from kafka import KafkaProducer

KAFKA_SERVER = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "telemetry")
CSV_FILE = os.getenv("CSV_FILE", "/opt/airflow/data/PdM_telemetry.csv")
MAX_ROWS = int(os.getenv("MAX_ROWS", "10000"))

FIELD_CENTERS = {
    "volt": 170.0,       # akurat untuk rentang ~54 s.d. ~538
    "rotate": 350.0,     # akurat untuk rentang ~111 s.d. ~1107
    "pressure": 100.0,   # akurat untuk rentang ~32 s.d. ~316
    "vibration": 40.0,   # akurat untuk rentang ~13 s.d. ~126
}


def detect_delimiter(filepath):
    with open(filepath, mode="r", encoding="utf-8-sig", newline="") as f:
        header = f.readline()
    return ";" if header.count(";") >= header.count(",") else ","


def parse_telemetry_float(raw, field):
    val = str(raw).strip()
    if val == "":
        raise ValueError(f"Nilai kosong pada kolom '{field}'")

    center = FIELD_CENTERS[field]
    low = center / math.sqrt(10)
    high = center * math.sqrt(10)

    # Jika CSV sudah berformat standar (maksimal 1 tanda titik/koma) dan masuk akal
    if val.count(".") <= 1 and val.count(",") <= 1:
        try:
            num = float(val.replace(",", "."))
            if low <= num < high:
                return num
        except ValueError:
            pass

    # Pulihkan angka dari format bertitik Excel (termasuk yang nol belakangnya terpotong)
    digits = "".join(ch for ch in val if ch.isdigit()).lstrip("0")
    if not digits:
        return 0.0

    best = None
    best_dist = None
    for pos in range(1, 5):
        if pos <= len(digits):
            cand = float(f"{digits[:pos]}.{digits[pos:]}")
        else:
            cand = float(digits + "0" * (pos - len(digits)))
        dist = abs(math.log(cand / center))
        if best_dist is None or dist < best_dist:
            best = cand
            best_dist = dist
    return best


def create_producer(bootstrap_servers, retries=6, delay=5):
    last_error = None
    for attempt in range(1, retries + 1):
        try:
            return KafkaProducer(
                bootstrap_servers=bootstrap_servers,
                key_serializer=lambda key: key.encode("utf-8"),
                value_serializer=lambda value: json.dumps(value).encode("utf-8"),
                acks="all",
                retries=3,
                request_timeout_ms=30000,
            )
        except Exception as err:
            last_error = err
            print(f"Menunggu Kafka ({attempt}/{retries}): {err}")
            time.sleep(delay)
    raise last_error


def main():
    delimiter = detect_delimiter(CSV_FILE)
    print(f"Mengirim dari {CSV_FILE} (delimiter='{delimiter}') ke {KAFKA_SERVER} topic='{TOPIC}' max={MAX_ROWS}")

    producer = create_producer(KAFKA_SERVER)
    jumlah_terkirim = 0

    try:
        with open(CSV_FILE, mode="r", encoding="utf-8-sig", newline="") as file:
            reader = csv.DictReader(file, delimiter=delimiter)

            for row in reader:
                clean = {k.strip(): v.strip() for k, v in row.items() if k is not None and v is not None}
                data = {
                    "datetime": clean["datetime"],
                    "machineID": int(float(clean["machineID"].replace(",", "."))),
                    "volt": parse_telemetry_float(clean["volt"], "volt"),
                    "rotate": parse_telemetry_float(clean["rotate"], "rotate"),
                    "pressure": parse_telemetry_float(clean["pressure"], "pressure"),
                    "vibration": parse_telemetry_float(clean["vibration"], "vibration"),
                }

                if jumlah_terkirim < 3:
                    print(f"Contoh baris {jumlah_terkirim + 1}: {data}")

                producer.send(TOPIC, key=str(data["machineID"]), value=data)
                jumlah_terkirim += 1

                if jumlah_terkirim % 1000 == 0:
                    producer.flush()
                    print(f"Data terkirim: {jumlah_terkirim}")

                if MAX_ROWS > 0 and jumlah_terkirim >= MAX_ROWS:
                    break

        producer.flush()
        print(f"Pengiriman selesai! Total data terkirim: {jumlah_terkirim}")
    finally:
        producer.close()


if __name__ == "__main__":
    main()