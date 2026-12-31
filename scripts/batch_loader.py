import csv
import os
from pymongo import MongoClient, UpdateOne

DATA_DIR = os.getenv("DATA_DIR", "/opt/airflow/data")
MONGO_URI = os.getenv("MONGO_URI", "mongodb://mongodb:27017/")
DATABASE = os.getenv("MONGO_DB", "predictive_maintenance")
LOAD_TELEMETRY_BATCH = os.getenv("LOAD_TELEMETRY_BATCH", "0") == "1"
TELEMETRY_BATCH_LIMIT = int(os.getenv("TELEMETRY_BATCH_LIMIT", "0"))
BATCH_SIZE = 1000

CSV_CONFIGS = [
    ("PdM_machines.csv", "machines", ["machineID"], True),
    ("PdM_maint.csv", "maint", ["machineID", "datetime", "comp"], False),
    ("PdM_errors.csv", "errors", ["machineID", "datetime", "errorID"], False),
    ("PdM_failures.csv", "failures", ["machineID", "datetime", "failure"], False),
]


def detect_delimiter(filepath):
    with open(filepath, mode="r", encoding="utf-8-sig", newline="") as f:
        header = f.readline()
    return ";" if header.count(";") >= header.count(",") else ","


def parse_value(key, raw):
    if raw is None:
        return None
    val = raw.strip()
    if val == "":
        return None
    if key in ("machineID", "age"):
        try:
            return int(float(val.replace(",", ".")))
        except ValueError:
            return val
    if key in ("volt", "rotate", "pressure", "vibration"):
        try:
            return float(val.replace(",", "."))
        except ValueError:
            return val
    return val


def load_csv_to_collection(db, filename, collection_name, key_fields, unique_idx=False, limit=0):
    filepath = os.path.join(DATA_DIR, filename)
    delimiter = detect_delimiter(filepath)
    col = db[collection_name]

    col.create_index([(k, 1) for k in key_fields], unique=unique_idx)

    ops = []
    total = 0
    with open(filepath, mode="r", encoding="utf-8-sig", newline="") as f:
        reader = csv.DictReader(f, delimiter=delimiter)
        for row in reader:
            doc = {k.strip(): parse_value(k.strip(), v) for k, v in row.items() if k is not None}
            filt = {k: doc.get(k) for k in key_fields}
            ops.append(UpdateOne(filt, {"$set": doc}, upsert=True))
            total += 1

            if len(ops) >= BATCH_SIZE:
                col.bulk_write(ops, ordered=True)
                ops.clear()

            if limit > 0 and total >= limit:
                break

    if ops:
        col.bulk_write(ops, ordered=True)

    print(
        f"[{collection_name}] delimiter='{delimiter}', diproses={total}, "
        f"total_dokumen={col.count_documents({})}"
    )


def main():
    client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=10000)
    try:
        db = client[DATABASE]
        print(f"Terhubung ke MongoDB: {MONGO_URI} | DB: {DATABASE}")

        for filename, collection_name, key_fields, unique_idx in CSV_CONFIGS:
            load_csv_to_collection(db, filename, collection_name, key_fields, unique_idx=unique_idx)

        db["telemetry"].create_index([("machineID", 1), ("datetime", 1)], unique=True)
        if LOAD_TELEMETRY_BATCH:
            load_csv_to_collection(
                db,
                "PdM_telemetry.csv",
                "telemetry",
                ["machineID", "datetime"],
                unique_idx=True,
                limit=TELEMETRY_BATCH_LIMIT,
            )
        else:
            print("[telemetry] Indeks unik siap. Data telemetry diisi lewat Kafka producer -> consumer.")

        print("Batch loader MongoDB selesai.")
    finally:
        client.close()


if __name__ == "__main__":
    main()