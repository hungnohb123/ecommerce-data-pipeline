import os
import sys
import logging
from datetime import datetime
import pandas as pd
from sqlalchemy import text

# Đưa đường dẫn gốc (thư mục Project/) vào sys.path để import module
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "../..")))
from src.utils.db_connector import get_sql_server_engine

# Thiết lập thư mục logs và định dạng logging
os.makedirs("logs", exist_ok=True)
log_filename = f"logs/ingestion_{datetime.now().strftime('%Y%m%d')}.log"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[
        logging.FileHandler(log_filename, encoding="utf-8"),
        logging.StreamHandler(sys.stdout)
    ]
)

DATA_DIR = os.getenv("RAW_DATA_DIR", "data/raw")

# Ánh xạ tên file CSV vào bảng tương ứng trong tầng Bronze
SOURCE_TO_BRONZE_MAP = {
    "olist_orders_dataset.csv": "raw_orders",
    "olist_order_items_dataset.csv": "raw_order_items",
    "olist_customers_dataset.csv": "raw_customers",
    "olist_products_dataset.csv": "raw_products",
    "olist_sellers_dataset.csv": "raw_sellers"
}

def ingest_file_to_bronze(file_name: str, table_name: str, engine, chunksize: int = 20000):
    """
    Đọc file CSV và nạp toàn bộ dữ liệu thô (chuỗi) vào bảng bronze.*
    Lưu vết kiểm toán với trường _ingested_at.
    """
    file_path = os.path.join(DATA_DIR, file_name)
    if not os.path.exists(file_path):
        logging.warning(f"Bỏ qua: Không tìm thấy file {file_path}")
        return

    logging.info(f"==> Bắt đầu nạp {file_name} vào bronze.{table_name}")
    start_time = datetime.now()
    total_rows = 0

    try:
        # Làm trống bảng trước khi nạp batch mới để đảm bảo tính Idempotent
        with engine.begin() as conn:
            conn.execute(text(f"TRUNCATE TABLE bronze.{table_name};"))
            logging.info(f"Đã TRUNCATE bảng bronze.{table_name}")

        # Đọc theo từng chunk, ép toàn bộ thành chuỗi (string) để bảo toàn As-Is
        chunk_iter = pd.read_csv(
            file_path,
            dtype=str,
            keep_default_na=False,
            chunksize=chunksize
        )

        for idx, chunk in enumerate(chunk_iter):
            # Thêm trường dấu vết kiểm toán (Audit Trail)
            chunk["_ingested_at"] = datetime.now()

            # Nạp vào SQL Server qua bulk insert
            chunk.to_sql(
                name=table_name,
                schema="bronze",
                con=engine,
                if_exists="append",
                index=False
            )
            total_rows += len(chunk)
            logging.info(f"Chunk {idx + 1}: Đã nạp {len(chunk)} dòng (Tổng cộng: {total_rows} dòng)")

        duration = (datetime.now() - start_time).total_seconds()
        logging.info(f"Hoàn thành bronze.{table_name}: {total_rows} dòng trong {duration:.2f}s\n")

    except Exception as e:
        logging.error(f"Lỗi khi nạp bronze.{table_name}: {str(e)}", exc_info=True)
        raise e

def run_bronze_ingestion():
    logging.info("==================================================")
    logging.info("BẮT ĐẦU TIẾN TRÌNH INGESTION TẦNG BRONZE")
    logging.info("==================================================")
    
    engine = get_sql_server_engine()

    for file_name, table_name in SOURCE_TO_BRONZE_MAP.items():
        ingest_file_to_bronze(file_name, table_name, engine)

    logging.info("HOÀN TẤT TOÀN BỘ TIẾN TRÌNH INGESTION TUẦN 3")

if __name__ == "__main__":
    run_bronze_ingestion()