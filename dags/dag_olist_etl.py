import os
import sys
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from sqlalchemy import text

# BẮT BUỘC đặt đoạn này TRƯỚC khi import bất kỳ module nào từ src/ hoặc dags/
AIRFLOW_HOME = os.getenv("AIRFLOW_HOME", "/opt/airflow")
if AIRFLOW_HOME not in sys.path:
    sys.path.insert(0, AIRFLOW_HOME)

# Ghi đè cấu hình kết nối cho môi trường Docker Linux
os.environ["SQL_SERVER_HOST"] = "sqlserver-dw"
os.environ["SQL_SERVER_PORT"] = "1433"
os.environ["SQL_SERVER_DRIVER"] = "ODBC Driver 18 for SQL Server"
os.environ["RAW_DATA_DIR"] = "/opt/airflow/data/raw"

# Sau khi đã thêm sys.path mới được import các module của dự án
from dags.common.alerts import task_failure_alert_callback
from src.utils.db_connector import get_sql_server_engine
from src.extract.extract_orders import run_bronze_ingestion
from src.transform.clean_orders import run_silver_pipeline
from src.load.load_dw import run_gold_warehouse_load


def check_sql_server_health():
    """Task 1: Kiểm tra kết nối tới SQL Server DWH trước khi chạy ETL."""
    engine = get_sql_server_engine()
    with engine.connect() as conn:
        result = conn.execute(text("SELECT 1")).scalar()
        if result != 1:
            raise ConnectionError("Không thể xác thực kết nối tới SQL Server DWH!")
    print("✅ Kết nối SQL Server Data Warehouse (sqlserver-dw) ổn định.")


default_args = {
    "owner": "data_engineer",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
    "execution_timeout": timedelta(minutes=15),
    "on_failure_callback": task_failure_alert_callback,
}

with DAG(
    dag_id="olist_medallion_batch_etl",
    description="End-to-End Batch ETL Pipeline: Extract Bronze -> Transform Silver -> Load Gold",
    default_args=default_args,
    schedule="0 0 * * *",
    start_date=datetime(2026, 11, 1),
    catchup=False,
    max_active_runs=1,
    tags=["olist", "medallion", "etl", "week6"],
) as dag:
    t1_check_db = PythonOperator(
        task_id="check_db_connection",
        python_callable=check_sql_server_health,
        execution_timeout=timedelta(minutes=2),
    )

    t2_extract_bronze = PythonOperator(
        task_id="extract_bronze_layer",
        python_callable=run_bronze_ingestion,
        execution_timeout=timedelta(minutes=10),
    )

    t3_transform_silver = PythonOperator(
        task_id="transform_silver_layer",
        python_callable=run_silver_pipeline,
        execution_timeout=timedelta(minutes=15),
    )

    t4_load_gold = PythonOperator(
        task_id="load_gold_layer",
        python_callable=run_gold_warehouse_load,
        execution_timeout=timedelta(minutes=15),
    )

    t1_check_db >> t2_extract_bronze >> t3_transform_silver >> t4_load_gold