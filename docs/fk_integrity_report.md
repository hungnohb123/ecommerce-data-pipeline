1. Phân tích & Nghiệm thu Số liệu Thực tế (Tuần 5)Nạp bảng Dimension  
(Bước 1):
gold.dim_customer: Đồng bộ thành công 99.441 dòng (sinh Surrogate Key tự tăng customer_key).
gold.dim_product: Đồng bộ thành công 32.951 dòng (sinh Surrogate Key tự tăng product_key).
gold.dim_seller: Đồng bộ thành công 3.095 dòng (sinh Surrogate Key tự tăng seller_key).   
Nạp bảng Fact & Kiểm soát Khóa ngoại (Bước 2 & 3):gold.fact_order_items: Nạp đầy đủ 112.650 dòng mặt hàng (khớp tuyệt đối 100% với tầng Silver và Bronze).
Toàn vẹn Khóa ngoại (FK Integrity): Tất cả 5 ràng buộc khóa ngoại (customer_key, product_key, seller_key, order_date_id, delivered_date_id) đều đạt trạng thái PASS với 0 bản ghi mồ côi.
Cơ chế khóa mặc định (-1): Cột delivered_date_id ghi nhận chính xác 2.454 bản ghi sử dụng khóa mặc định -1 (các đơn chưa giao hoàn tất hoặc bị hủy trước khi giao), giúp bảo toàn 100% doanh thu khi truy vấn OLAP.
Thống kê Chỉ số Phái sinh & Phân loại Chặng Hủy Đơn:Đơn bình thường (Bình thường): 112.108 mặt hàng; 
thời gian giao hàng trung bình thực tế (avg_duration_days) là 12,41 ngày; 
giao sớm hơn dự kiến trung bình 12,03 ngày (avg_delay_days = -12.029041);
có 7.264 mặt hàng giao trễ hạn (is_delayed = 1).
Phân loại 4 chặng hủy đơn (Tổng 542 mặt hàng thuộc đơn canceled):Hủy khi đóng gói: 466 mặt hàng.
Hủy/Thất lạc khi giao hàng: 69 mặt hàng.Đổi trả sau khi nhận: 7 mặt hàng.