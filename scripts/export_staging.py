import csv
import os
from pymongo import MongoClient

MONGO_URI = os.getenv("MONGO_URI", "mongodb://mongodb:27017/")
DATABASE = os.getenv("MONGO_DB", "predictive_maintenance")
STAGING_DIR = os.getenv("STAGING_DIR", "/opt/airflow/staging")

COLLECTIONS = {
    "machines": ["machineID", "model", "age"],
    "maint": ["datetime", "machineID", "comp"],
    "errors": ["datetime", "machineID", "errorID"],
    "failures": ["datetime", "machineID", "failure"],
    "telemetry": ["datetime", "machineID", "volt", "rotate", "pressure", "vibration"],
}


def main():
    os.makedirs(STAGING_DIR, exist_ok=True)
    client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=10000)

    try:
        db = client[DATABASE]
        for col_name, preferred_cols in COLLECTIONS.items():
            col = db[col_name]
            count = col.count_documents({})
            if count == 0:
                raise RuntimeError(f"Koleksi '{col_name}' kosong di database '{DATABASE}'.")

            out_path = os.path.join(STAGING_DIR, f"{col_name}.csv")
            first_doc = col.find_one({}, {"_id": 0})
            extra_cols = [k for k in first_doc.keys() if k not in preferred_cols]
            fieldnames = [c for c in preferred_cols if c in first_doc] + extra_cols

            written = 0
            with open(out_path, mode="w", encoding="utf-8", newline="") as f:
                writer = csv.DictWriter(f, fieldnames=fieldnames, extrasaction="ignore")
                writer.writeheader()
                for doc in col.find({}, {"_id": 0}).batch_size(2000):
                    writer.writerow(doc)
                    written += 1

            print(f"[EXPORT] {col_name} -> {out_path} ({written} baris)")

        print("Ekspor staging selesai.")
    finally:
        client.close()


if __name__ == "__main__":
    main()