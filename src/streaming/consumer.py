import os
import sys
import logging
from datetime import datetime
from collections import defaultdict
import redis
from sqlalchemy import text

# Đảm bảo import được module từ thư mục gốc Project
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "../..")))
from src.utils.db_connector import get_sql_server_engine

# Tạo thư mục logs nếu chưa có để lưu minh chứng chạy kiểm thử
os.makedirs("logs", exist_ok=True)
log_filename = f"logs/streaming_consumer_{datetime.now().strftime('%Y%m%d')}.log"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [CONSUMER] %(levelname)s - %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
    handlers=[
        logging.FileHandler(log_filename, encoding="utf-8"),
        logging.StreamHandler(sys.stdout),
    ],
)
logger = logging.getLogger(__name__)

# CÁC HẰNG SỐ CẤU HÌNH BẮT BUỘC PHẢI KHAI BÁO Ở ĐÂY
STREAM_KEY = "olist_order_events"
GROUP_NAME = "order_monitor_group"
CONSUMER_NAME = "worker_01"
REDIS_HOST = os.getenv("REDIS_HOST", "localhost")
REDIS_PORT = int(os.getenv("REDIS_PORT", 6379))


def parse_ts(ts_str: str) -> datetime:
    return datetime.strptime(ts_str[:19], "%Y-%m-%d %H:%M:%S")


def ensure_realtime_table(engine):
    """Tái tạo bảng gold.realtime_order_events chuẩn cấu trúc cột cho Power BI DirectQuery."""
    ddl_sql = """
    DROP TABLE IF EXISTS gold.realtime_order_events;
    CREATE TABLE gold.realtime_order_events (
        event_id INT IDENTITY(1,1) PRIMARY KEY,
        order_id VARCHAR(32) NOT NULL,
        customer_id VARCHAR(32) NOT NULL,
        event_type VARCHAR(30) NOT NULL,
        event_timestamp DATETIME2 NOT NULL,
        shipping_limit_date DATETIME2 NOT NULL,
        is_sla_breach BIT DEFAULT 0,
        delay_hours FLOAT DEFAULT 0,
        _processed_at DATETIME2 DEFAULT SYSDATETIME()
    );
    """
    with engine.begin() as conn:
        conn.execute(text(ddl_sql))
    logger.info("Đã khởi tạo mới bảng gold.realtime_order_events chuẩn cấu trúc trên SQL Server.")


def run_consumer():
    r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)
    r.ping()
    logger.info(f"Kết nối thành công tới Redis ({REDIS_HOST}:{REDIS_PORT})")

    # Khởi tạo kết nối SQL Server và tái tạo bảng đích chuẩn cột
    engine = get_sql_server_engine()
    ensure_realtime_table(engine)

    # Reset stream cũ và tạo mới Consumer Group khi khởi động Consumer
    r.delete(STREAM_KEY)
    try:
        r.xgroup_create(name=STREAM_KEY, groupname=GROUP_NAME, id="0", mkstream=True)
        logger.info(f"Đã khởi tạo Consumer Group '{GROUP_NAME}' trên stream '{STREAM_KEY}'")
    except redis.exceptions.ResponseError as e:
        if "BUSYGROUP" not in str(e):
            raise

    # Bộ nhớ trạng thái (Stateful Tracking)
    hourly_new_orders = defaultdict(int)          # Đếm đơn mới theo khung giờ YYYY-MM-DD HH:00
    packing_orders = {}                           # Các đơn đang đóng gói: {order_id: {approved_at, limit_dt, alerted}}
    sla_breach_orders = set()                     # Danh sách đơn bị kẹt khâu đóng gói quá hạn chót
    total_processed = 0

    logger.info("Đang lắng nghe sự kiện đơn hàng theo thời gian thực (Nhấn Ctrl+C để dừng)...")

    try:
        while True:
            # Đọc từng batch nhỏ từ Redis Stream (block tối đa 2000ms)
            messages = r.xreadgroup(
                groupname=GROUP_NAME,
                consumername=CONSUMER_NAME,
                streams={STREAM_KEY: ">"},
                count=5,
                block=2000,
            )

            if not messages:
                continue

            for _, event_list in messages:
                for msg_id, data in event_list:
                    total_processed += 1
                    event_type = data["event_type"]
                    order_id = data["order_id"]
                    event_dt = parse_ts(data["event_timestamp"])
                    limit_dt = parse_ts(data["shipping_limit_date"])

                    is_breach = 0
                    delay_val = 0.0

                    # 1. Xử lý sự kiện đơn mới tiếp nhận -> Đếm theo giờ
                    if event_type == "ORDER_CREATED":
                        hour_bucket = event_dt.strftime("%Y-%m-%d %H:00")
                        hourly_new_orders[hour_bucket] += 1
                        logger.info(
                            f"[NEW ORDER] Đơn {order_id[:10]}... tiếp nhận lúc {event_dt} | "
                            f"Tổng đơn khung giờ [{hour_bucket}]: {hourly_new_orders[hour_bucket]}"
                        )

                    # 2. Xử lý sự kiện duyệt đơn -> Đưa vào danh sách theo dõi đóng gói
                    elif event_type == "ORDER_APPROVED":
                        packing_orders[order_id] = {
                            "approved_at": event_dt,
                            "limit_dt": limit_dt,
                            "alerted": False,
                        }
                        logger.info(
                            f"[PACKING START] Đơn {order_id[:10]}... đã duyệt lúc {event_dt} | "
                            f"Hạn chót giao bưu cục: {limit_dt}"
                        )

                    # 3. Xử lý sự kiện bàn giao vận chuyển -> Kiểm tra trễ hạn đóng gói
                    elif event_type == "ORDER_SHIPPED":
                        if event_dt > limit_dt:
                            delay_val = round((event_dt - limit_dt).total_seconds() / 3600, 1)
                            is_breach = 1
                            sla_breach_orders.add(order_id)
                            logger.warning(
                                f"[SLA BREACH - SHIPPED LATE] Đơn {order_id[:10]}... bàn giao vận chuyển lúc {event_dt} "
                                f"(Quá hạn chót {limit_dt} tới {delay_val} giờ!)"
                            )
                        else:
                            logger.info(
                                f"[SHIPPED ON-TIME] Đơn {order_id[:10]}... bàn giao đúng hạn lúc {event_dt}"
                            )
                        packing_orders.pop(order_id, None)

                    # 4. Quét các đơn đang kẹt trong kho đóng gói so với đồng hồ sự kiện hiện tại (Watermark)
                    for pending_id, info in list(packing_orders.items()):
                        if not info["alerted"] and event_dt > info["limit_dt"]:
                            stuck_hours = round((event_dt - info["limit_dt"]).total_seconds() / 3600, 1)
                            info["alerted"] = True
                            sla_breach_orders.add(pending_id)
                            logger.warning(
                                f"[SLA ALERT - STUCK IN PACKING] Đơn {pending_id[:10]}... đang kẹt tại kho! "
                                f"Hạn chót: {info['limit_dt']} | Mốc sự kiện hiện tại: {event_dt} (Trễ {stuck_hours} giờ)"
                            )
                            # Cập nhật trạng thái cảnh báo SLA cho đơn đang kẹt ngay trong SQL Server
                            with engine.begin() as conn:
                                conn.execute(
                                    text("""
                                        UPDATE gold.realtime_order_events
                                        SET is_sla_breach = 1, delay_hours = :delay
                                        WHERE order_id = :oid
                                    """),
                                    {"delay": stuck_hours, "oid": pending_id},
                                )

                    # 5. Ghi sự kiện hiện tại vào SQL Server để Power BI truy vấn DirectQuery
                    with engine.begin() as conn:
                        conn.execute(
                            text("""
                                INSERT INTO gold.realtime_order_events 
                                (order_id, customer_id, event_type, event_timestamp, shipping_limit_date, is_sla_breach, delay_hours)
                                VALUES (:oid, :cid, :etype, :ets, :slimit, :breach, :delay)
                            """),
                            {
                                "oid": order_id,
                                "cid": data["customer_id"],
                                "etype": event_type,
                                "ets": event_dt,
                                "slimit": limit_dt,
                                "breach": is_breach,
                                "delay": delay_val,
                            },
                        )

                    # Xác nhận đã xử lý xong message (ACK)
                    r.xack(STREAM_KEY, GROUP_NAME, msg_id)

    except KeyboardInterrupt:
        logger.info("=== TỔNG KẾT PHIÊN GIÁM SÁT STREAMING ===")
        logger.info(f"Tổng sự kiện đã xử lý: {total_processed}")
        logger.info(f"Tổng số khung giờ ghi nhận đơn mới: {len(hourly_new_orders)}")
        logger.info(f"Tổng số đơn phát hiện kẹt/trễ hạn đóng gói (SLA Breach): {len(sla_breach_orders)}")


if __name__ == "__main__":
    run_consumer()