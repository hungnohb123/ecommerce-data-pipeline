import os
import sys
import logging
from datetime import datetime
import pandas as pd
from sqlalchemy import text

# Đưa đường dẫn gốc vào sys.path để import db_connector
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "../..")))
from src.utils.db_connector import get_sql_server_engine

# Thiết lập logging cho tầng Gold
os.makedirs("logs", exist_ok=True)
log_filename = f"logs/load_gold_{datetime.now().strftime('%Y%m%d')}.log"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[
        logging.FileHandler(log_filename, encoding="utf-8"),
        logging.StreamHandler(sys.stdout)
    ]
)

def ensure_fact_columns(conn):
    """Đảm bảo bảng gold.fact_order_items có đủ cột phái sinh của Tuần 5."""
    sql_alter = """
    IF COL_LENGTH('gold.fact_order_items', 'order_status') IS NULL
        ALTER TABLE gold.fact_order_items ADD order_status VARCHAR(20) NOT NULL DEFAULT 'unknown';
    IF COL_LENGTH('gold.fact_order_items', 'cancellation_stage') IS NULL
        ALTER TABLE gold.fact_order_items ADD cancellation_stage NVARCHAR(50) NOT NULL DEFAULT N'Bình thường';
    """
    conn.execute(text(sql_alter))

def load_dimensions(conn):
    """Bước 1: Nạp các bảng Dimension trước để sinh Surrogate Key tự tăng."""
    logging.info("==> [Gold - Bước 1] Bắt đầu nạp các bảng Dimension...")

    # 1. dim_customer
    sql_dim_customer = """
    MERGE INTO gold.dim_customer AS target
    USING silver.cleaned_customers AS source
    ON target.customer_id = source.customer_id
    WHEN MATCHED THEN
        UPDATE SET
            target.customer_unique_id = source.customer_unique_id,
            target.customer_city      = source.customer_city,
            target.customer_state     = source.customer_state
    WHEN NOT MATCHED BY TARGET THEN
        INSERT (customer_id, customer_unique_id, customer_city, customer_state)
        VALUES (source.customer_id, source.customer_unique_id, source.customer_city, source.customer_state);
    """
    res_cust = conn.execute(text(sql_dim_customer))
    logging.info(f"   + gold.dim_customer: Đã đồng bộ ({res_cust.rowcount} dòng tác động).")

    # 2. dim_product
    sql_dim_product = """
    MERGE INTO gold.dim_product AS target
    USING silver.cleaned_products AS source
    ON target.product_id = source.product_id
    WHEN MATCHED THEN
        UPDATE SET
            target.category_name_english = source.category_name_english,
            target.product_weight_g      = source.product_weight_g,
            target.product_length_cm     = source.product_length_cm,
            target.product_height_cm     = source.product_height_cm,
            target.product_width_cm      = source.product_width_cm
    WHEN NOT MATCHED BY TARGET THEN
        INSERT (product_id, category_name_english, product_weight_g, product_length_cm, product_height_cm, product_width_cm)
        VALUES (source.product_id, source.category_name_english, source.product_weight_g, source.product_length_cm, source.product_height_cm, source.product_width_cm);
    """
    res_prod = conn.execute(text(sql_dim_product))
    logging.info(f"   + gold.dim_product:  Đã đồng bộ ({res_prod.rowcount} dòng tác động).")

    # 3. dim_seller
    sql_dim_seller = """
    MERGE INTO gold.dim_seller AS target
    USING silver.cleaned_sellers AS source
    ON target.seller_id = source.seller_id
    WHEN MATCHED THEN
        UPDATE SET
            target.seller_city  = source.seller_city,
            target.seller_state = source.seller_state
    WHEN NOT MATCHED BY TARGET THEN
        INSERT (seller_id, seller_city, seller_state)
        VALUES (source.seller_id, source.seller_city, source.seller_state);
    """
    res_sell = conn.execute(text(sql_dim_seller))
    logging.info(f"   + gold.dim_seller:   Đã đồng bộ ({res_sell.rowcount} dòng tác động).")

def load_fact_order_items(conn):
    """Bước 2: Nạp bảng Fact sau cùng thông qua SQL JOIN đa bảng và tính trường phái sinh."""
    logging.info("==> [Gold - Bước 2] Bắt đầu nạp gold.fact_order_items...")

    conn.execute(text("TRUNCATE TABLE gold.fact_order_items;"))

    sql_load_fact = """
    INSERT INTO gold.fact_order_items (
        order_id,
        order_item_id,
        customer_key,
        product_key,
        seller_key,
        order_date_id,
        delivered_date_id,
        order_status,
        price,
        freight_value,
        total_item_value,
        delivery_duration_days,
        delivery_delay_days,
        is_delayed,
        cancellation_stage
    )
    SELECT
        oi.order_id,
        oi.order_item_id,
        COALESCE(dc.customer_key, -1) AS customer_key,
        COALESCE(dp.product_key, -1)  AS product_key,
        COALESCE(ds.seller_key, -1)   AS seller_key,
        COALESCE(dd_ord.date_id, -1)  AS order_date_id,
        COALESCE(dd_del.date_id, -1)  AS delivered_date_id,
        o.order_status,
        oi.price,
        oi.freight_value,
        CAST(oi.price + oi.freight_value AS DECIMAL(10, 2)) AS total_item_value,
        CASE
            WHEN o.order_status = 'delivered' AND o.order_delivered_customer_date IS NOT NULL
            THEN DATEDIFF(DAY, o.order_purchase_timestamp, o.order_delivered_customer_date)
            ELSE NULL
        END AS delivery_duration_days,
        CASE
            WHEN o.order_status = 'delivered' AND o.order_delivered_customer_date IS NOT NULL
            THEN DATEDIFF(DAY, o.order_estimated_delivery_date, o.order_delivered_customer_date)
            ELSE NULL
        END AS delivery_delay_days,
        CASE
            WHEN o.order_status = 'delivered'
                 AND o.order_delivered_customer_date IS NOT NULL
                 AND DATEDIFF(DAY, o.order_estimated_delivery_date, o.order_delivered_customer_date) > 0
            THEN 1
            ELSE 0
        END AS is_delayed,
        CASE
            WHEN o.order_status = 'canceled' AND o.order_approved_at IS NULL
                THEN N'Hủy trước khi duyệt'
            WHEN o.order_status = 'canceled' AND o.order_delivered_carrier_date IS NULL
                THEN N'Hủy khi đóng gói'
            WHEN o.order_status = 'canceled' AND o.order_delivered_customer_date IS NULL
                THEN N'Hủy/Thất lạc khi giao hàng'
            WHEN o.order_status = 'canceled' AND o.order_delivered_customer_date IS NOT NULL
                THEN N'Đổi trả sau khi nhận'
            ELSE N'Bình thường'
        END AS cancellation_stage
    FROM silver.cleaned_order_items oi
    INNER JOIN silver.cleaned_orders o
        ON oi.order_id = o.order_id
    LEFT JOIN gold.dim_customer dc
        ON o.customer_id = dc.customer_id
    LEFT JOIN gold.dim_product dp
        ON oi.product_id = dp.product_id
    LEFT JOIN gold.dim_seller ds
        ON oi.seller_id = ds.seller_id
    LEFT JOIN gold.dim_date dd_ord
        ON CONVERT(INT, CONVERT(VARCHAR(8), o.order_purchase_timestamp, 112)) = dd_ord.date_id
    LEFT JOIN gold.dim_date dd_del
        ON CONVERT(INT, CONVERT(VARCHAR(8), o.order_delivered_customer_date, 112)) = dd_del.date_id;
    """
    res_fact = conn.execute(text(sql_load_fact))
    logging.info(f"   + gold.fact_order_items: Đã nạp thành công {res_fact.rowcount} dòng.")

def run_fk_integrity_report(engine):
    """Bước 3: Chạy báo cáo đối soát toàn vẹn khóa ngoại (FK Integrity Check Report)."""
    logging.info("==================================================")
    logging.info("BÁO CÁO ĐỐI SOÁT TOÀN VẸN KHÓA NGOẠI (FK INTEGRITY)")
    logging.info("==================================================")

    fk_check_sql = """
    SELECT 'FK_fact_customer (customer_key)' AS fk_constraint,
           COUNT(*) AS total_fact_rows,
           SUM(CASE WHEN d.customer_key IS NULL THEN 1 ELSE 0 END) AS orphan_rows,
           SUM(CASE WHEN f.customer_key = -1 THEN 1 ELSE 0 END) AS unknown_member_rows
    FROM gold.fact_order_items f
    LEFT JOIN gold.dim_customer d ON f.customer_key = d.customer_key

    UNION ALL

    SELECT 'FK_fact_product (product_key)',
           COUNT(*),
           SUM(CASE WHEN d.product_key IS NULL THEN 1 ELSE 0 END),
           SUM(CASE WHEN f.product_key = -1 THEN 1 ELSE 0 END)
    FROM gold.fact_order_items f
    LEFT JOIN gold.dim_product d ON f.product_key = d.product_key

    UNION ALL

    SELECT 'FK_fact_seller (seller_key)',
           COUNT(*),
           SUM(CASE WHEN d.seller_key IS NULL THEN 1 ELSE 0 END),
           SUM(CASE WHEN f.seller_key = -1 THEN 1 ELSE 0 END)
    FROM gold.fact_order_items f
    LEFT JOIN gold.dim_seller d ON f.seller_key = d.seller_key

    UNION ALL

    SELECT 'FK_fact_order_date (order_date_id)',
           COUNT(*),
           SUM(CASE WHEN d.date_id IS NULL THEN 1 ELSE 0 END),
           SUM(CASE WHEN f.order_date_id = -1 THEN 1 ELSE 0 END)
    FROM gold.fact_order_items f
    LEFT JOIN gold.dim_date d ON f.order_date_id = d.date_id

    UNION ALL

    SELECT 'FK_fact_delivered_date (delivered_date_id)',
           COUNT(*),
           SUM(CASE WHEN d.date_id IS NULL THEN 1 ELSE 0 END),
           SUM(CASE WHEN f.delivered_date_id = -1 THEN 1 ELSE 0 END)
    FROM gold.fact_order_items f
    LEFT JOIN gold.dim_date d ON f.delivered_date_id = d.date_id;
    """
    df_report = pd.read_sql(fk_check_sql, engine)
    df_report["status"] = df_report["orphan_rows"].apply(lambda x: "PASS" if x == 0 else "FAIL")
    logging.info("\n" + df_report.to_string(index=False))

    # Kiểm tra đối soát phân loại chặng hủy đơn & chỉ số giao vận phái sinh
    derived_sql = """
    SELECT
        cancellation_stage,
        COUNT(*) AS item_count,
        AVG(CAST(delivery_duration_days AS FLOAT)) AS avg_duration_days,
        AVG(CAST(delivery_delay_days AS FLOAT)) AS avg_delay_days,
        SUM(CAST(is_delayed AS INT)) AS delayed_items
    FROM gold.fact_order_items
    GROUP BY cancellation_stage
    ORDER BY item_count DESC;
    """
    df_derived = pd.read_sql(derived_sql, engine)
    logging.info("\n--- THỐNG KÊ CỘT PHÁI SINH & PHÂN LOẠI CHẶNG HỦY ĐƠN ---")
    logging.info("\n" + df_derived.to_string(index=False))

    assert (df_report["orphan_rows"] == 0).all(), "CẢNH BÁO: Phát hiện bản ghi mồ côi vi phạm khóa ngoại!"
    logging.info(">>> KẾT LUẬN: 100% KHÓA NGOẠI ĐẠT CHUẨN TOÀN VẸN (0 ORPHAN RECORDS)!")

def run_gold_warehouse_load():
    start_time = datetime.now()
    logging.info("==================================================")
    logging.info("BẮT ĐẦU TIẾN TRÌNH NẠP KHO DỮ LIỆU TẦNG GOLD (TUẦN 5)")
    logging.info("==================================================")

    engine = get_sql_server_engine()

    with engine.begin() as conn:
        ensure_fact_columns(conn)
        load_dimensions(conn)
        load_fact_order_items(conn)

    run_fk_integrity_report(engine)

    duration = (datetime.now() - start_time).total_seconds()
    logging.info(f"HOÀN TẤT NẠP TẦNG GOLD TRONG {duration:.2f}s")

if __name__ == "__main__":
    run_gold_warehouse_load()