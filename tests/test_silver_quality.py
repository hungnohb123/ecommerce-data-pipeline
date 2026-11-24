import os
import sys
import pandas as pd
from sqlalchemy import text

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
from src.utils.db_connector import get_sql_server_engine


def run_data_quality_test_suite():
    engine = get_sql_server_engine()
    print("==========================================================")
    print("BẮT ĐẦU CHẠY BIÊN BẢN KIỂM THỬ CHẤT LƯỢNG DỮ LIỆU (SILVER)")
    print("==========================================================")

    tests = [
        {
            "id": "TC_01",
            "name": "Kiểm tra tính duy nhất khóa chính silver.cleaned_orders (Deduplication)",
            "query": "SELECT COUNT(*) - COUNT(DISTINCT order_id) AS failed_rows FROM silver.cleaned_orders"
        },
        {
            "id": "TC_02",
            "name": "Kiểm tra tính duy nhất khóa kép silver.cleaned_order_items",
            "query": """
                SELECT COUNT(*) - COUNT(DISTINCT CONCAT(order_id, '_', order_item_id)) AS failed_rows 
                FROM silver.cleaned_order_items
            """
        },
        {
            "id": "TC_03",
            "name": "Kiểm tra ràng buộc giá trị dương: price > 0",
            "query": "SELECT COUNT(*) AS failed_rows FROM silver.cleaned_order_items WHERE price <= 0 OR price IS NULL"
        },
        {
            "id": "TC_04",
            "name": "Kiểm tra ràng buộc phí vận chuyển: freight_value >= 0",
            "query": "SELECT COUNT(*) AS failed_rows FROM silver.cleaned_order_items WHERE freight_value < 0 OR freight_value IS NULL"
        },
        {
            "id": "TC_05",
            "name": "Kiểm tra chuẩn hóa danh mục khuyết thiếu thành 'unknown' và dịch tiếng Anh",
            "query": """
                SELECT COUNT(*) AS failed_rows 
                FROM silver.cleaned_products 
                WHERE category_name_english IS NULL OR LTRIM(RTRIM(category_name_english)) = ''
            """
        },
        {
            "id": "TC_06",
            "name": "Kiểm tra chuẩn hóa chuỗi rỗng thành NULL thực sự trên cột thời gian",
            "query": """
                SELECT COUNT(*) AS failed_rows 
                FROM silver.cleaned_orders 
                WHERE order_status = 'created' AND order_approved_at IS NOT NULL
            """
        },
        {
            "id": "TC_07",
            "name": "Kiểm tra logic gắn cờ bất thường is_tracking_anomaly",
            "query": """
                SELECT COUNT(*) AS failed_rows 
                FROM silver.cleaned_orders 
                WHERE order_status = 'delivered' 
                  AND (order_approved_at IS NULL OR order_delivered_carrier_date IS NULL)
                  AND is_tracking_anomaly <> 1
            """
        }
    ]

    passed_count = 0
    for t in tests:
        with engine.connect() as conn:
            failed = conn.execute(text(t["query"])).scalar()
        status = "PASS" if failed == 0 else f"FAIL  (Phát hiện {failed} dòng lỗi)"
        if failed == 0:
            passed_count += 1
        print(f"[{t['id']}] {t['name']}: {status}")

    print("----------------------------------------------------------")
    print(f"TỔNG KẾT KIỂM THỬ: {passed_count}/{len(tests)} Test Cases ĐẠT CHUẨN.")
    print("==========================================================")


if __name__ == "__main__":
    run_data_quality_test_suite()