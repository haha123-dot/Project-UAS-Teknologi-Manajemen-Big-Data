from datetime import datetime, timedelta
from airflow import DAG

try:
    from airflow.providers.standard.operators.bash import BashOperator
    from airflow.providers.standard.sensors.filesystem import FileSensor
except ImportError:
    from airflow.operators.bash import BashOperator
    from airflow.sensors.filesystem import FileSensor

default_args = {
    "owner": "febriana",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="pdm_end_to_end_pipeline",
    default_args=default_args,
    description="Orkestrasi Bab IV: CSV -> MongoDB/Kafka -> Databricks -> PostgreSQL 17",
    start_date=datetime(2026, 12, 1),
    schedule=None,
    catchup=False,
    tags=["uas", "pdm", "bab4"],
) as dag:

    cek_file_sumber = BashOperator(
        task_id="cek_file_sumber",
        bash_command="""
        for f in PdM_machines.csv PdM_telemetry.csv PdM_maint.csv PdM_errors.csv PdM_failures.csv; do
            if [ ! -s "/opt/airflow/data/$f" ]; then
                echo "File tidak ditemukan atau kosong: $f"
                exit 1
            fi
        done
        echo "Semua 5 file PdM_*.csv valid dan tersedia."
        """,
    )

    batch_loader_mongodb = BashOperator(
        task_id="batch_loader_mongodb",
        bash_command="python /opt/airflow/scripts/batch_loader.py",
    )

    kafka_producer_telemetry = BashOperator(
        task_id="kafka_producer_telemetry",
        bash_command="MAX_ROWS=10000 python /opt/airflow/scripts/producer.py",
    )

    kafka_consumer_telemetry = BashOperator(
        task_id="kafka_consumer_telemetry",
        bash_command="python /opt/airflow/scripts/consumer.py",
    )

    ekspor_staging = BashOperator(
        task_id="ekspor_staging",
        bash_command="python /opt/airflow/scripts/export_staging.py",
    )

    tunggu_output_databricks = FileSensor(
        task_id="tunggu_output_databricks",
        fs_conn_id="fs_default",
        filepath="/opt/airflow/databricks_output/pdm_transformed.csv",
        poke_interval=30,
        timeout=60 * 30,
        mode="reschedule",
    )

    load_ke_postgresql = BashOperator(
        task_id="load_ke_postgresql",
        bash_command="python /opt/airflow/scripts/load_dw.py",
    )

    validasi_dw = BashOperator(
        task_id="validasi_dw",
        bash_command="python /opt/airflow/scripts/validate_dw.py",
    )

    (
        cek_file_sumber
        >> batch_loader_mongodb
        >> kafka_producer_telemetry
        >> kafka_consumer_telemetry
        >> ekspor_staging
        >> tunggu_output_databricks
        >> load_ke_postgresql
        >> validasi_dw
    )
