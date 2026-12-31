import json
import os
import re
import sys
import pandas as pd
import psycopg2
from psycopg2 import sql

INPUT_CSV = os.getenv("DATABRICKS_OUTPUT_CSV", "/opt/airflow/databricks_output/pdm_transformed.csv")
REPORT_PATH = os.getenv("VALIDATION_REPORT_PATH", "/opt/airflow/staging/dw_validation_report.json")

PG_HOST = os.getenv("PG_HOST", "postgres_dw")
PG_PORT = int(os.getenv("PG_PORT", "5432"))
PG_DB = os.getenv("PG_DB", "pdm_dw")
PG_USER = os.getenv("PG_USER", "pdm_user")
PG_PASSWORD = os.getenv("PG_PASSWORD", "pdm_password")


def detect_delimiter(filepath):
    with open(filepath, mode="r", encoding="utf-8-sig", newline="") as f:
        header = f.readline()
    return ";" if header.count(";") >= header.count(",") else ","


def normalize_col(name):
    return re.sub(r"[^a-z0-9_]+", "_", str(name).strip().lower()).strip("_") or "col"


def main():
    delimiter = detect_delimiter(INPUT_CSV)
    csv_df = pd.read_csv(INPUT_CSV, sep=delimiter, encoding="utf-8-sig")
    csv_rows = len(csv_df)
    csv_cols = [normalize_col(c) for c in csv_df.columns]

    machine_col = next((c for c in csv_cols if c in ("machine_id", "machineid")), None)
    time_col = next((c for c in csv_cols if c in ("datetime", "event_datetime", "timestamp")), None)

    conn = psycopg2.connect(
        host=PG_HOST,
        port=PG_PORT,
        dbname=PG_DB,
        user=PG_USER,
        password=PG_PASSWORD,
    )

    failures = []
    report = {
        "database": PG_DB,
        "csv_rows": csv_rows,
        "checks": {},
    }

    try:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT table_name FROM information_schema.tables
                WHERE table_schema = 'public';
            """)
            tables = {row[0] for row in cur.fetchall()}

            for tbl in ("dim_machine", "fact_pdm_transformed"):
                exists = tbl in tables
                print(f"[{'PASS' if exists else 'FAIL'}] Tabel '{tbl}' tersedia: {exists}")
                report["checks"][f"table_exists_{tbl}"] = exists
                if not exists:
                    failures.append(f"Tabel {tbl} tidak ditemukan.")

            if failures:
                sys.exit(1)

            cur.execute("SELECT COUNT(*) FROM dim_machine;")
            dim_machine_count = cur.fetchone()[0]
            cur.execute("SELECT COUNT(*) FROM fact_pdm_transformed;")
            fact_count = cur.fetchone()[0]

            report["checks"]["dim_machine_rows"] = dim_machine_count
            report["checks"]["fact_pdm_transformed_rows"] = fact_count

            dim_ok = dim_machine_count > 0
            print(f"[{'PASS' if dim_ok else 'FAIL'}] Jumlah baris dim_machine: {dim_machine_count}")
            if not dim_ok:
                failures.append("dim_machine kosong.")

            reconcile_ok = fact_count > 0 and fact_count == csv_rows
            print(f"[{'PASS' if reconcile_ok else 'FAIL'}] Rekonsiliasi baris fact={fact_count} vs CSV={csv_rows}")
            if not reconcile_ok:
                failures.append(f"Jumlah baris tidak cocok: fact={fact_count}, csv={csv_rows}")

            if machine_col:
                cur.execute(
                    sql.SQL("SELECT COUNT(*) FROM fact_pdm_transformed WHERE {} IS NULL;").format(
                        sql.Identifier(machine_col)
                    )
                )
                null_mid = cur.fetchone()[0]
                ok = null_mid == 0
                report["checks"]["null_machine_id"] = null_mid
                print(f"[{'PASS' if ok else 'FAIL'}] NULL pada '{machine_col}': {null_mid}")
                if not ok:
                    failures.append(f"Ditemukan {null_mid} NULL pada {machine_col}.")

                cur.execute(
                    sql.SQL("""
                        SELECT COUNT(*) FROM fact_pdm_transformed f
                        LEFT JOIN dim_machine d ON CAST(f.{} AS INT) = d.machine_id
                        WHERE f.{} IS NOT NULL AND d.machine_id IS NULL;
                    """).format(sql.Identifier(machine_col), sql.Identifier(machine_col))
                )
                orphan_mid = cur.fetchone()[0]
                ok = orphan_mid == 0
                report["checks"]["orphan_machine_id"] = orphan_mid
                print(f"[{'PASS' if ok else 'FAIL'}] Referensi '{machine_col}' tanpa pasangan di dim_machine: {orphan_mid}")
                if not ok:
                    failures.append(f"Ditemukan {orphan_mid} orphan machine_id.")

            if time_col:
                cur.execute(
                    sql.SQL("SELECT COUNT(*) FROM fact_pdm_transformed WHERE {} IS NULL;").format(
                        sql.Identifier(time_col)
                    )
                )
                null_dt = cur.fetchone()[0]
                ok = null_dt == 0
                report["checks"]["null_datetime"] = null_dt
                print(f"[{'PASS' if ok else 'FAIL'}] NULL pada '{time_col}': {null_dt}")
                if not ok:
                    failures.append(f"Ditemukan {null_dt} NULL pada {time_col}.")

            if machine_col and time_col:
                cur.execute(
                    sql.SQL("""
                        SELECT COUNT(*) FROM (
                            SELECT {}, {}, COUNT(*) AS cnt
                            FROM fact_pdm_transformed
                            GROUP BY {}, {}
                            HAVING COUNT(*) > 1
                        ) dup;
                    """).format(
                        sql.Identifier(machine_col),
                        sql.Identifier(time_col),
                        sql.Identifier(machine_col),
                        sql.Identifier(time_col),
                    )
                )
                dup_groups = cur.fetchone()[0]
                report["checks"]["duplicate_machine_time_groups"] = dup_groups
                label = "PASS" if dup_groups == 0 else "WARN"
                print(f"[{label}] Duplikasi grup ({machine_col}, {time_col}): {dup_groups}")

        os.makedirs(os.path.dirname(REPORT_PATH), exist_ok=True)
        with open(REPORT_PATH, mode="w", encoding="utf-8") as rf:
            json.dump(report, rf, indent=2)
        print(f"Laporan validasi disimpan ke: {REPORT_PATH}")

        if failures:
            print("VALIDASI GAGAL:", "; ".join(failures))
            sys.exit(1)

        print("SEMUA VALIDASI DATA WAREHOUSE LULUS!")
    finally:
        conn.close()


if __name__ == "__main__":
    main()