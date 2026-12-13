# Tài liệu Hướng dẫn Sử dụng Dashboard & Phân tích Business Insights (Tuần 8)

**Dự án:** Xây dựng Hệ thống End-to-End Data Pipeline & Data Warehouse (Olist E-Commerce)  
**Công cụ BI:** Power BI Desktop (Mô hình dữ liệu hỗn hợp: **Import** + **DirectQuery**)  
**Tệp thiết kế:** `docs/bi_assets/olist_enterprise_dashboard.pbix`

---

## 1. Kiến trúc Kết nối Dữ liệu (Hybrid Storage Model)

Dashboard kết hợp hai chế độ kết nối trên SQL Server (`ecommerce_dw`, Schema `gold`) để vừa tối ưu tốc độ phân tích lịch sử vừa giám sát được luồng sự kiện thời gian thực:

| Trang báo cáo | Bảng nguồn sử dụng | Chế độ kết nối | Mục đích |
| :--- | :--- | :--- | :--- |
| **Trang 1:** `OLAP Business & Logistics` | `gold.fact_order_items`, `gold.dim_customer`, `gold.dim_product`, `gold.dim_seller`, `gold.dim_date` | **Import** | Lưu trữ nén trong bộ nhớ Power BI, phản hồi tức thì các thao tác lọc (Slicer), Drill-down và tính toán DAX trên 112.650 bản ghi. |
| **Trang 2:** `Real-time Streaming Monitor` | `gold.realtime_order_events` | **DirectQuery** | Truy vấn trực tiếp SQL Server theo chu kỳ **Auto Page Refresh (5 giây/lần)** để cập nhật tức thì sự kiện từ Redis Streams (`consumer.py`). |
| **Trang 3 (Ẩn):** `Tooltip_Delivery` | `gold.fact_order_items`, `gold.dim_customer` | **Import** | Custom Tooltip động hiển thị chi tiết thời gian giao hàng khi di chuột vào từng bang trên Trang 1. |

---

## 2. Hướng dẫn Sử dụng Từng Trang Dashboard

### 2.1. Trang 1: `OLAP Business & Logistics` (Phân tích Kinh doanh & Vận hành)
* **Thanh Header & Bộ lọc động (Slicers):**
  * Dùng bộ lọc **`customer_state`** (Bang của khách hàng) và **`year`** (Năm: `2016`, `2017`, `2018`) ở góc trên bên phải để lọc đồng bộ toàn bộ 4 thẻ KPI và 4 biểu đồ bên dưới.
* **Hàng 1 — 4 Thẻ KPI Tổng quan:**
  * **Total GMV (`13.59M`):** Tổng giá trị hàng hóa bán ra (`SUM(price)`).
  * **Total Orders (`99K`):** Tổng số đơn hàng duy nhất (`DISTINCTCOUNT(order_id)`).
  * **AOV (`160.58`):** Giá trị trung bình mỗi đơn hàng (`Total Revenue / Total Orders`).
  * **Late Delivery Rate (`6.62%`):** Tỷ lệ đơn giao trễ so với ngày dự kiến (`is_delayed = 1`).
* **Hàng 2 — Doanh thu & Danh mục Sản phẩm:**
  * **Monthly Revenue (GMV) & Order Volume Trend:** Kết hợp biểu đồ cột (`Total GMV`) và đường (`Total Orders`) theo trục thời gian `year → month_name` (đã gắn khóa sắp xếp theo `month`). Hỗ trợ Drill-up/Drill-down theo năm và tháng.
  * **Top 10 Product Categories by GMV:** Xếp hạng 10 ngành hàng đóng góp doanh số cao nhất (đã chuẩn hóa danh mục tiếng Anh).
* **Hàng 3 — Hiệu suất Giao vận & Phân tích Đơn hủy:**
  * **Late Delivery Rate by Customer State:** Xếp hạng tỷ lệ giao trễ theo bang với quy tắc tô màu cảnh báo tự động:
    * 🔴 **Đỏ (`#EF4444`):** Tỷ lệ trễ $\ge 15\%$.
    * 🟡 **Vàng (`#F59E0B`):** Tỷ lệ trễ từ $8\% - 15\%$.
    * 🟢 **Xanh ngọc (`#10B981`):** Tỷ lệ trễ $< 8\%$.
  * **Custom Tooltip (`Tooltip_Delivery`):** Khi di chuột vào bất kỳ thanh ngang nào của biểu đồ tỷ lệ trễ, khung Tooltip tự động bật lên hiển thị **`Avg Delay (Days)`** và **`Avg Duration (Days)`** của riêng bang đó.
  * **Order Cancellation Breakdown by Stage:** Biểu đồ phễu bóc tách số lượng mặt hàng bị hủy theo từng chặng vòng đời (đã lọc bỏ trạng thái `Bình thường`).

### 2.2. Trang 2: `Real-time Streaming Monitor` (Giám sát Luồng Thời gian Thực)
* **Điều kiện vận hành:** Container `sqlserver-dw` (và `redis-stream` khi chạy demo) phải đang hoạt động. Trang tự động làm mới mỗi **5 giây** (`Fixed interval: 5 seconds`).
* **Quy trình chạy Demo Live:**
  1. Terminal 1: `python src/streaming/consumer.py` *(chờ thông báo đang lắng nghe)*.
  2. Terminal 2: `python src/streaming/producer.py` *(phát 90 sự kiện vòng đời đơn hàng mẫu)*.
* **Các thành phần hiển thị:**
  * **3 Thẻ KPI:** `RT Total Events` (tổng sự kiện đã ghi nhận), `RT SLA Breach Orders` (số đơn vi phạm hạn chót đóng gói), `Avg SLA Delay (Hours)` (độ trễ SLA trung bình tính bằng giờ).
  * **Real-time Order Events by Lifecycle Stage:** Biểu đồ cột đếm số sự kiện theo 3 trạng thái (`ORDER_CREATED`, `ORDER_APPROVED`, `ORDER_SHIPPED`).
  * **Live Order Events & SLA Alert Log:** Bảng nhật ký chi tiết sắp xếp theo `event_timestamp` mới nhất lên đầu, tự động tô nền đỏ nhạt (`#FEE2E2`) cho các bản ghi vi phạm SLA (`is_sla_breach = 1`).

---

## 3. Rút trích Business Insights & Khuyến nghị Vận hành

Dựa trên số liệu thực tế quan sát từ Dashboard:

1. **Tính mùa vụ & Điểm rơi tăng trưởng (Seasonality):**
   * Doanh thu (GMV) và lượng đơn hàng tăng trưởng ổn định từ đầu năm 2017 đến giữa năm 2018, đạt đỉnh đột biến vào **tháng 11/2017 (Black Friday)**.
   * *Khuyến nghị:* Tăng cường năng lực kho bãi và đối tác vận chuyển trước tháng 11 hàng năm để tránh quá tải khâu đóng gói.

2. **Ngành hàng chủ lực (Core Categories):**
   * Nhóm ngành hàng dẫn đầu doanh thu gồm **`health_beauty`**, **`watches_gifts`**, **`bed_bath_table`**, **`sports_leisure`** và **`computers_accessories`**.
   * *Khuyến nghị:* Tập trung ngân sách marketing và tối ưu tồn kho cho Top 5 danh mục này vì đây là động lực chính tạo nên tổng GMV `13.59M`.

3. **Điểm nghẽn Giao vận Vùng miền (Logistics Bottleneck):**
   * Tỷ lệ giao trễ trung bình toàn sàn là **`6.62%`**, nhưng phân bổ rất không đồng đều theo địa lý: các bang phía Bắc/Đông Bắc như **`AL` (`20.7%`)**, **`MA` (`16.9%`)**, **`SE` (`14.8%`)**, **`PI` (`13.4%`)**, **`CE` (`13.3%`)** có tỷ lệ trễ cao gấp 2–3 lần mức trung bình.
   * Qua Custom Tooltip tại bang **`AL`**, thời gian giao thực tế trung bình lên tới **`24.45 ngày`** (dù giao sớm hơn dự kiến trung bình `-8.74 ngày`, tức sàn đã phải đặt thời gian cam kết rất dài nhưng vẫn có hơn 1/5 số đơn bị trễ).
   * *Khuyến nghị:* Cần mở rộng mạng lưới kho trung chuyển (Fulfillment Hub) tại khu vực Đông Bắc Brazil hoặc điều chỉnh lại SLA cam kết cho các tuyến liên bang xa.

4. **Phân tích Điểm gãy Vòng đời Đơn hủy (Cancellation Funnel):**
   * Trong tổng số **542 mặt hàng bị hủy**, có tới **466 mặt hàng (`86.0%`) bị hủy ở chặng `Hủy khi đóng gói`** (đã duyệt thanh toán nhưng người bán không bàn giao cho đơn vị vận chuyển), **69 mặt hàng (`12.7%`)** hủy/thất lạc khi giao hàng và chỉ **7 mặt hàng (`1.3%`)** đổi trả sau khi nhận.
   * *Khuyến nghị:* Vấn đề lớn nhất không nằm ở khâu giao nhận cuối mà ở **tốc độ xử lý và quản lý tồn kho của người bán (Seller)**. Hệ thống cảnh báo Real-time (`SLA Breach Monitor` — phát hiện **11 đơn vi phạm** với độ trễ đóng gói TB **`45.25 giờ`** trên tập mẫu 30 đơn) giải quyết trực tiếp bài toán này bằng cách cảnh báo sớm các đơn bị kẹt tại kho trước khi khách hàng bấm hủy.
