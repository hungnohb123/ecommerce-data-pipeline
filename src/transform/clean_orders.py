import os
import sys
import json
import logging
from datetime import datetime
import pandas as pd
import numpy as np
from sqlalchemy import text

# Thêm đường dẫn gốc dự án để import db_connector
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "../..")))
from src.utils.db_connector import get_sql_server_engine # pyright: ignore[reportMissingImports]

# Cấu hình ghi log cho Tầng Silver
os.makedirs("logs", exist_ok=True)
log_filename = f"logs/transform_silver_{datetime.now().strftime('%Y%m%d')}.log"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[
        logging.FileHandler(log_filename, encoding="utf-8"),
        logging.StreamHandler(sys.stdout)
    ]
)

DATA_DIR = os.getenv("RAW_DATA_DIR", "data/raw")


def send_to_quarantine(engine, df_bad: pd.DataFrame, source_table: str, key_cols: list, reason: str):
    """Đẩy các bản ghi vi phạm quy tắc chất lượng vào bảng silver.quarantine_records."""
    if df_bad.empty:
        return

    quarantine_rows = []
    for _, row in df_bad.iterrows():
        key_val = "|".join([str(row[c]) for c in key_cols if c in row])
        # Chuyển dòng dữ liệu thành chuỗi JSON an toàn để lưu vết
        payload_dict = {k: (None if pd.isna(v) else str(v)) for k, v in row.items()}
        quarantine_rows.append({
            "source_table": source_table,
            "record_key": key_val,
            "error_reason": reason,
            "raw_payload": json.dumps(payload_dict, ensure_ascii=False),
            "_quarantined_at": datetime.now()
        })

    df_q = pd.DataFrame(quarantine_rows)
    df_q.to_sql("quarantine_records", schema="silver", con=engine, if_exists="append", index=False)
    logging.warning(f"[Quarantine] Đã cách ly {len(df_q)} bản ghi lỗi từ {source_table} (Lý do: {reason})")


def transform_orders(engine):
    """Làm sạch orders: Ép kiểu DATETIME2 an toàn, chuẩn hóa NULL, gắn cờ is_tracking_anomaly."""
    logging.info("==> [Silver] Bắt đầu xử lý bảng orders...")
    df = pd.read_sql("SELECT * FROM bronze.raw_orders", engine)

    # 1. Chuẩn hóa ô trống/khoảng trắng thành None (NULL)
    df = df.replace(r'^\s*$', None, regex=True)

    # 2. Kiểm tra khóa chính NULL -> Đẩy sang Quarantine
    bad_pk = df[df["order_id"].isna() | df["customer_id"].isna()]
    send_to_quarantine(engine, bad_pk, "bronze.raw_orders", ["order_id"], "Khóa chính order_id hoặc customer_id bị NULL")
    df = df.dropna(subset=["order_id", "customer_id"])

    # 3. Khử trùng lặp theo order_id
    df = df.drop_duplicates(subset=["order_id"], keep="first")

    # 4. Ép kiểu DATETIME2 an toàn (errors='coerce' chuyển lỗi/rỗng thành NaT -> SQL NULL)
    datetime_cols = [
        "order_purchase_timestamp",
        "order_approved_at",
        "order_delivered_carrier_date",
        "order_delivered_customer_date",
        "order_estimated_delivery_date"
    ]
    for col in datetime_cols:
        df[col] = pd.to_datetime(df[col], errors="coerce")

    # 5. Gắn cờ cảnh báo bất thường (Data Quality Flag): is_tracking_anomaly
    # Đơn hàng đã giao (delivered) nhưng thiếu mốc duyệt thanh toán hoặc thiếu mốc bàn giao vận chuyển
    cond_anomaly = (df["order_status"] == "delivered") & (
        df["order_approved_at"].isna() | df["order_delivered_carrier_date"].isna()
    )
    df["is_tracking_anomaly"] = np.where(cond_anomaly, 1, 0)
    anomaly_count = int(df["is_tracking_anomaly"].sum())
    logging.info(f"[DQ Flag] Phát hiện {anomaly_count} đơn hàng 'delivered' thiếu lịch sử vận chuyển (is_tracking_anomaly = 1).")

    # 6. Chuẩn bị metadata & Idempotent Load
    df["_cleaned_at"] = datetime.now()
    if "_ingested_at" in df.columns:
        df = df.drop(columns=["_ingested_at"])

    with engine.begin() as conn:
        conn.execute(text("TRUNCATE TABLE silver.cleaned_orders;"))
    df.to_sql("cleaned_orders", schema="silver", con=engine, if_exists="append", index=False)
    logging.info(f"Hoàn thành nạp silver.cleaned_orders: {len(df)} dòng.")


def transform_order_items(engine):
    """Làm sạch order_items: Ép kiểu DECIMAL(10,2), INT, áp dụng cổng DQ price > 0 & freight_value >= 0."""
    logging.info("==> [Silver] Bắt đầu xử lý bảng order_items...")
    df = pd.read_sql("SELECT * FROM bronze.raw_order_items", engine)

    # 1. Chuẩn hóa chuỗi rỗng thành None
    df = df.replace(r'^\s*$', None, regex=True)

    # 2. Ép kiểu an toàn
    df["order_item_id"] = pd.to_numeric(df["order_item_id"], errors="coerce")
    df["price"] = pd.to_numeric(df["price"], errors="coerce").round(2)
    df["freight_value"] = pd.to_numeric(df["freight_value"], errors="coerce").round(2)
    df["shipping_limit_date"] = pd.to_datetime(df["shipping_limit_date"], errors="coerce")

    # 3. Cổng kiểm soát chất lượng (Data Quality Gates)
    # Điều kiện hợp lệ: khóa không NULL, price > 0, freight_value >= 0
    valid_mask = (
        df["order_id"].notna() &
        df["order_item_id"].notna() &
        (df["price"] > 0) &
        (df["freight_value"] >= 0)
    )
    df_bad = df[~valid_mask]
    send_to_quarantine(
        engine, df_bad, "bronze.raw_order_items",
        ["order_id", "order_item_id"],
        "Vi phạm DQ Gate: price <= 0, freight_value < 0 hoặc lỗi ép kiểu số"
    )

    df_clean = df[valid_mask].copy()
    df_clean["order_item_id"] = df_clean["order_item_id"].astype(int)

    # 4. Khử trùng lặp theo cặp khóa (order_id, order_item_id)
    df_clean = df_clean.drop_duplicates(subset=["order_id", "order_item_id"], keep="first")

    df_clean["_cleaned_at"] = datetime.now()
    if "_ingested_at" in df_clean.columns:
        df_clean = df_clean.drop(columns=["_ingested_at"])

    # 5. Idempotent Load
    with engine.begin() as conn:
        conn.execute(text("TRUNCATE TABLE silver.cleaned_order_items;"))
    df_clean.to_sql("cleaned_order_items", schema="silver", con=engine, if_exists="append", index=False)
    logging.info(f"Hoàn thành nạp silver.cleaned_order_items: {len(df_clean)} dòng.")


def transform_products(engine):
    """Làm sạch products: Ghép bảng dịch tiếng Anh, gán nhãn 'unknown', ép kiểu INT."""
    logging.info("==> [Silver] Bắt đầu xử lý bảng products...")
    df = pd.read_sql("SELECT * FROM bronze.raw_products", engine)

    # 1. Chuẩn hóa ô trống thành None
    df = df.replace(r'^\s*$', None, regex=True)

    # 2. Khử trùng lặp theo product_id
    df = df.dropna(subset=["product_id"]).drop_duplicates(subset=["product_id"], keep="first")

    # 3. Ghép bảng dịch tên danh mục tiếng Anh
    translation_path = os.path.join(DATA_DIR, "product_category_name_translation.csv")
    if os.path.exists(translation_path):
        df_trans = pd.read_csv(translation_path, dtype=str)
        df_trans = df_trans.replace(r'^\s*$', None, regex=True).drop_duplicates(subset=["product_category_name"])
        df = df.merge(df_trans, on="product_category_name", how="left")
    else:
        logging.warning("Không tìm thấy file dịch danh mục, sử dụng tên gốc.")
        df["product_category_name_english"] = df["product_category_name"]

    # 4. Điền nhãn danh mục khuyết thiếu 'unknown'
    df["product_category_name"] = df["product_category_name"].fillna("unknown")
    df["category_name_english"] = df["product_category_name_english"].fillna("unknown")

    # 5. Ép kiểu INT an toàn cho các thông số đo lường vật lý
    int_cols = [
        "product_name_lenght", "product_description_lenght",
        "product_photos_qty", "product_weight_g",
        "product_length_cm", "product_height_cm", "product_width_cm"
    ]
    for col in int_cols:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce").fillna(0).astype(int)

    df["_cleaned_at"] = datetime.now()
    drop_cols = ["_ingested_at", "product_category_name_english"]
    df = df.drop(columns=[c for c in drop_cols if c in df.columns])

    # 6. Idempotent Load
    with engine.begin() as conn:
        conn.execute(text("TRUNCATE TABLE silver.cleaned_products;"))
    df.to_sql("cleaned_products", schema="silver", con=engine, if_exists="append", index=False)
    logging.info(f"Hoàn thành nạp silver.cleaned_products: {len(df)} dòng.")


def transform_customers_and_sellers(engine):
    """Làm sạch customers & sellers: Chuẩn hóa chuỗi, khử trùng lặp."""
    logging.info("==> [Silver] Bắt đầu xử lý bảng customers & sellers...")

    # Customers
    df_cust = pd.read_sql("SELECT * FROM bronze.raw_customers", engine)
    df_cust = df_cust.replace(r'^\s*$', None, regex=True)
    df_cust = df_cust.dropna(subset=["customer_id"]).drop_duplicates(subset=["customer_id"], keep="first")
    df_cust["customer_city"] = df_cust["customer_city"].str.strip().str.title()
    df_cust["customer_state"] = df_cust["customer_state"].str.strip().str.upper()
    df_cust["_cleaned_at"] = datetime.now()
    if "_ingested_at" in df_cust.columns:
        df_cust = df_cust.drop(columns=["_ingested_at"])

    with engine.begin() as conn:
        conn.execute(text("TRUNCATE TABLE silver.cleaned_customers;"))
    df_cust.to_sql("cleaned_customers", schema="silver", con=engine, if_exists="append", index=False)
    logging.info(f"Hoàn thành nạp silver.cleaned_customers: {len(df_cust)} dòng.")

    # Sellers
    df_sell = pd.read_sql("SELECT * FROM bronze.raw_sellers", engine)
    df_sell = df_sell.replace(r'^\s*$', None, regex=True)
    df_sell = df_sell.dropna(subset=["seller_id"]).drop_duplicates(subset=["seller_id"], keep="first")
    df_sell["seller_city"] = df_sell["seller_city"].str.strip().str.title()
    df_sell["seller_state"] = df_sell["seller_state"].str.strip().str.upper()
    df_sell["_cleaned_at"] = datetime.now()
    if "_ingested_at" in df_sell.columns:
        df_sell = df_sell.drop(columns=["_ingested_at"])

    with engine.begin() as conn:
        conn.execute(text("TRUNCATE TABLE silver.cleaned_sellers;"))
    df_sell.to_sql("cleaned_sellers", schema="silver", con=engine, if_exists="append", index=False)
    logging.info(f"Hoàn thành nạp silver.cleaned_sellers: {len(df_sell)} dòng.")


def run_silver_pipeline():
    logging.info("==================================================")
    logging.info("KHỞI CHẠY PIPELINE TRANSFORMATION TẦNG SILVER (TUẦN 4)")
    logging.info("==================================================")
    engine = get_sql_server_engine()

    # Làm sạch bảng Quarantine trước mỗi lần chạy lại toàn phần để đảm bảo Idempotency
    with engine.begin() as conn:
        conn.execute(text("TRUNCATE TABLE silver.quarantine_records;"))

    transform_orders(engine)
    transform_order_items(engine)
    transform_products(engine)
    transform_customers_and_sellers(engine)

    logging.info("HOÀN TẤT TOÀN BỘ TIẾN TRÌNH TRANSFORMATION TẦNG SILVER")


if __name__ == "__main__":
    run_silver_pipeline()