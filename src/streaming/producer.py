import os
import sys
import time
import logging
from datetime import datetime
import pandas as pd
import redis

# Tự động lưu log kiểm thử của Producer ra thư mục logs/
os.makedirs("logs", exist_ok=True)
log_filename = f"logs/streaming_producer_{datetime.now().strftime('%Y%m%d')}.log"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [PRODUCER] %(levelname)s - %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
    handlers=[
        logging.FileHandler(log_filename, encoding="utf-8"),
        logging.StreamHandler(sys.stdout),
    ],
)
logger = logging.getLogger(__name__)

# CÁC HẰNG SỐ CẤU HÌNH BẮT BUỘC PHẢI ĐẦY ĐỦ Ở ĐÂY
STREAM_KEY = "olist_order_events"
REDIS_HOST = os.getenv("REDIS_HOST", "localhost")
REDIS_PORT = int(os.getenv("REDIS_PORT", 6379))


def build_event_timeline(orders_path: str, items_path: str, sample_orders: int = 30) -> list[dict]:
    """Đọc dữ liệu Olist và chuyển đổi thành chuỗi sự kiện theo dòng thời gian."""
    logger.info("Đang nạp dữ liệu mẫu từ CSV để mô phỏng luồng sự kiện...")
    orders_df = pd.read_csv(orders_path)
    items_df = pd.read_csv(items_path)

    # Lấy hạn chót đóng gói sớm nhất của mỗi đơn hàng
    limit_df = (
        items_df.groupby("order_id", as_index=False)["shipping_limit_date"]
        .min()
    )
    merged = pd.merge(orders_df, limit_df, on="order_id", how="inner")

    # Lấy mẫu bao gồm cả đơn bình thường và đơn bị giao bưu cục trễ hạn (shipped > limit)
    delayed_sample = merged[
        merged["order_delivered_carrier_date"].notna()
        & (merged["order_delivered_carrier_date"] > merged["shipping_limit_date"])
    ].head(10)

    normal_sample = merged[
        merged["order_delivered_carrier_date"].notna()
        & (merged["order_delivered_carrier_date"] <= merged["shipping_limit_date"])
    ].head(sample_orders - 10)

    sample_df = pd.concat([delayed_sample, normal_sample]).drop_duplicates("order_id")

    events = []
    for _, row in sample_df.iterrows():
        order_id = str(row["order_id"])
        customer_id = str(row["customer_id"])
        shipping_limit = str(row["shipping_limit_date"])

        # 1. Sự kiện Created (Khách đặt đơn)
        if pd.notna(row["order_purchase_timestamp"]):
            events.append({
                "event_type": "ORDER_CREATED",
                "order_id": order_id,
                "customer_id": customer_id,
                "event_timestamp": str(row["order_purchase_timestamp"]),
                "shipping_limit_date": shipping_limit,
            })

        # 2. Sự kiện Approved (Duyệt thanh toán - Bắt đầu tính thời gian đóng gói)
        if pd.notna(row["order_approved_at"]):
            events.append({
                "event_type": "ORDER_APPROVED",
                "order_id": order_id,
                "customer_id": customer_id,
                "event_timestamp": str(row["order_approved_at"]),
                "shipping_limit_date": shipping_limit,
            })

        # 3. Sự kiện Shipped (Bàn giao đơn vị vận chuyển)
        if pd.notna(row["order_delivered_carrier_date"]):
            events.append({
                "event_type": "ORDER_SHIPPED",
                "order_id": order_id,
                "customer_id": customer_id,
                "event_timestamp": str(row["order_delivered_carrier_date"]),
                "shipping_limit_date": shipping_limit,
            })

    # Sắp xếp toàn bộ sự kiện theo trục thời gian phát sinh thực tế
    events.sort(key=lambda x: x["event_timestamp"])
    return events


def run_producer(delay_sec: float = 0.2):
    r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)
    r.ping()
    logger.info(f"Kết nối thành công tới Redis Streams ({REDIS_HOST}:{REDIS_PORT})")

    # Không xóa STREAM_KEY ở Producer để tránh làm mất Consumer Group của Consumer đang lắng nghe
    # (Consumer sẽ tự reset stream khi khởi động)

    events = build_event_timeline(
        orders_path="data/raw/olist_orders_dataset.csv",
        items_path="data/raw/olist_order_items_dataset.csv",
        sample_orders=30,
    )
    logger.info(f"Bắt đầu phát {len(events)} sự kiện vòng đời đơn hàng vào stream '{STREAM_KEY}'...")

    for idx, event in enumerate(events, start=1):
        msg_id = r.xadd(STREAM_KEY, event)
        logger.info(
            f"[{idx:03d}/{len(events):03d}] Sent {event['event_type']:<14} | "
            f"Order: {event['order_id'][:10]}... | EventTime: {event['event_timestamp']} | MsgID: {msg_id}"
        )
        time.sleep(delay_sec)

    logger.info("Hoàn tất phát luồng sự kiện giả lập.")


if __name__ == "__main__":
    run_producer(delay_sec=0.6)