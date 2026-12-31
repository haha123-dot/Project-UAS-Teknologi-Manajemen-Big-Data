import csv
import os
import re
import pandas as pd
import psycopg2
from psycopg2 import sql
from psycopg2.extras import execute_values

DATA_DIR = os.getenv("DATA_DIR", "/opt/airflow/data")
INPUT_CSV = os.getenv("DATABRICKS_OUTPUT_CSV", "/opt/airflow/databricks_output/pdm_transformed.csv")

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
    cleaned = re.sub(r"[^a-z0-9_]+", "_", str(name).strip().lower()).strip("_")
    return cleaned or "col"


def read_csv_smart(filepath):
    delimiter = detect_delimiter(filepath)
    df = pd.read_csv(filepath, sep=delimiter, encoding="utf-8-sig")
    df.columns = [normalize_col(c) for c in df.columns]

    if delimiter == ";":
        for col in df.columns:
            if df[col].dtype == object:
                non_null = df[col].dropna().astype(str).str.strip()
                if len(non_null) == 0:
                    continue
                if non_null.str.match(r"^-?\d+,\d+$").mean() >= 0.95:
                    df[col] = pd.to_numeric(df[col].astype(str).str.replace(",", ".", regex=False), errors="coerce")

    return df


def infer_pg_type(series):
    if pd.api.types.is_bool_dtype(series):
        return "BOOLEAN"
    if pd.api.types.is_integer_dtype(series):
        return "BIGINT"
    if pd.api.types.is_float_dtype(series):
        return "DOUBLE PRECISION"
    if pd.api.types.is_datetime64_any_dtype(series):
        return "TIMESTAMP"
    return "TEXT"


def clean_val(v):
    if v is None or pd.isna(v):
        return None
    if isinstance(v, pd.Timestamp):
        return v.to_pydatetime()
    if hasattr(v, "item"):
        return v.item()
    return v


def main():
    if not os.path.exists(INPUT_CSV):
        raise FileNotFoundError(f"File tidak ditemukan: {INPUT_CSV}")

    df = read_csv_smart(INPUT_CSV)
    if df.empty:
        raise ValueError(f"File {INPUT_CSV} kosong.")

    machine_col = next((c for c in df.columns if c in ("machine_id", "machineid")), None)
    time_col = next((c for c in df.columns if c in ("datetime", "event_datetime", "timestamp")), None)

    if machine_col:
        parsed_mid = pd.to_numeric(df[machine_col], errors="coerce")
        if parsed_mid.notna().all() and (parsed_mid % 1 == 0).all():
            df[machine_col] = parsed_mid.astype("int64")

    if time_col:
        parsed_dt = pd.to_datetime(df[time_col], errors="coerce")
        if parsed_dt.notna().mean() >= 0.95:
            df[time_col] = parsed_dt

    conn = psycopg2.connect(
        host=PG_HOST,
        port=PG_PORT,
        dbname=PG_DB,
        user=PG_USER,
        password=PG_PASSWORD,
    )

    try:
        with conn:
            with conn.cursor() as cur:
                # 1. dim_machine dari PdM_machines.csv
                cur.execute("""
                    CREATE TABLE IF NOT EXISTS dim_machine (
                        machine_id INT PRIMARY KEY,
                        model TEXT,
                        age INT
                    );
                """)
                machines_path = os.path.join(DATA_DIR, "PdM_machines.csv")
                if os.path.exists(machines_path):
                    mdf = read_csv_smart(machines_path)
                    mid_key = "machineid" if "machineid" in mdf.columns else "machine_id"
                    machine_rows = [
                        (
                            int(float(str(r[mid_key]).replace(",", "."))),
                            str(r["model"]).strip() if pd.notna(r.get("model")) else None,
                            int(float(str(r["age"]).replace(",", "."))) if pd.notna(r.get("age")) else None,
                        )
                        for _, r in mdf.iterrows()
                    ]
                    execute_values(
                        cur,
                        """
                        INSERT INTO dim_machine (machine_id, model, age)
                        VALUES %s
                        ON CONFLICT (machine_id) DO UPDATE
                        SET model = EXCLUDED.model, age = EXCLUDED.age;
                        """,
                        machine_rows,
                    )
                    print(f"[dim_machine] {len(machine_rows)} baris di-upsert.")

                # 2. dim_time dari kolom waktu di pdm_transformed.csv (jika valid timestamp)
                if time_col and pd.api.types.is_datetime64_any_dtype(df[time_col]):
                    cur.execute("""
                        CREATE TABLE IF NOT EXISTS dim_time (
                            event_datetime TIMESTAMP PRIMARY KEY,
                            year INT,
                            month INT,
                            day INT,
                            hour INT,
                            day_of_week INT
                        );
                    """)
                    unique_ts = df[time_col].dropna().drop_duplicates().sort_values()
                    time_rows = [
                        (ts.to_pydatetime(), ts.year, ts.month, ts.day, ts.hour, ts.dayofweek)
                        for ts in unique_ts
                    ]
                    if time_rows:
                        execute_values(
                            cur,
                            """
                            INSERT INTO dim_time (event_datetime, year, month, day, hour, day_of_week)
                            VALUES %s
                            ON CONFLICT (event_datetime) DO NOTHING;
                            """,
                            time_rows,
                            page_size=2000,
                        )
                        print(f"[dim_time] {len(time_rows)} timestamp unik diproses.")

                # 3. fact_pdm_transformed (dinamis mengikuti kolom output Databricks)
                col_defs = []
                for col in df.columns:
                    pg_type = "INT" if col == machine_col and pd.api.types.is_integer_dtype(df[col]) else infer_pg_type(df[col])
                    col_defs.append(sql.SQL("{} {}").format(sql.Identifier(col), sql.SQL(pg_type)))

                cur.execute("DROP TABLE IF EXISTS fact_pdm_transformed CASCADE;")
                cur.execute(
                    sql.SQL("CREATE TABLE fact_pdm_transformed ({})").format(
                        sql.SQL(", ").join(col_defs)
                    )
                )

                cols_ident = sql.SQL(", ").join(sql.Identifier(c) for c in df.columns)
                insert_stmt = sql.SQL("INSERT INTO fact_pdm_transformed ({}) VALUES %s").format(cols_ident)

                rows = [tuple(clean_val(x) for x in r) for r in df.itertuples(index=False, name=None)]
                execute_values(cur, insert_stmt.as_string(conn), rows, page_size=2000)

                print(f"[fact_pdm_transformed] {len(rows)} baris & {len(df.columns)} kolom dimuat ke {PG_DB}.")
    finally:
        conn.close()


if __name__ == "__main__":
    main()