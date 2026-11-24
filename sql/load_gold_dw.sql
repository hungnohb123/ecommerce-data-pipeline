-- Script: sql/load_gold_dw.sql
-- Mục đích: Nạp dữ liệu từ tầng Silver vào Star Schema tầng Gold (Idempotent)
USE ecommerce_dw;
GO
SET NOCOUNT ON;

-- BƯỚC 1: NẠP CÁC BẢNG DIMENSION TRƯỚC (MERGE ĐỂ SINH SURROGATE KEY TỰ TĂNG)
-- 1.1. Nạp gold.dim_customer
MERGE INTO gold.dim_customer as target
USING silver.cleaned_customers as source
ON target.customer_id = source.customer_id
WHEN MATCHED THEN
	UPDATE SET
		target.customer_unique_id = source.customer_unique_id,
		target.customer_city = source.customer_city,
		target.customer_state = source.customer_state
WHEN NOT MATCHED BY TARGET THEN
	INSERT (customer_id,customer_unique_id,customer_city,customer_state)
	VALUES (source.customer_id,source.customer_unique_id,source.customer_city,source.customer_state);
GO

-- 1.2. Nạp gold.dim_product
MERGE INTO gold.dim_product AS target
USING silver.cleaned_products AS source
ON target.product_id = source.product_id
WHEN MATCHED THEN
	UPDATE SET
		target.category_name_english = source.category_name_english,
		target.product_weight_g = source.product_weight_g,
		target.product_length_cm = source.product_length_cm,
		target.product_width_cm = source.product_width_cm
WHEN NOT MATCHED BY TARGET THEN
	INSERT(product_id, category_name_english, product_weight_g, product_length_cm, product_height_cm, product_width_cm)
	VALUES(source.product_id, source.category_name_english, source.product_weight_g, source.product_length_cm, source.product_height_cm, source.product_width_cm);
GO

-- 1.3. Nạp gold.dim_seller
MERGE INTO gold.dim_seller AS target
USING silver.cleaned_sellers AS source
ON target.seller_id = source.seller_id
WHEN MATCHED THEN
	UPDATE SET
		target.seller_city = source.seller_city,
		target.seller_state = source.seller_state
WHEN NOT MATCHED BY TARGET THEN
	INSERT(seller_id, seller_city, seller_state)
	VALUES(source.seller_id, source.seller_city, source.seller_state);
GO
-- BƯỚC 2: NẠP BẢNG FACT SAU CÙNG (SQL JOIN ĐA BẢNG + CỘT PHÁI SINH)
-- Xóa dữ liệu cũ của bảng Fact trước khi nạp lại toàn bộ từ Silver (Idempotent Load)
TRUNCATE TABLE gold.fact_order_items;
GO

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
	-- Ánh xạ Surrogate Key (Gán -1 nếu không tìm thấy để chống đứt gãy FK)
	COALESCE(dc.customer_key, -1) as customer_key,
	COALESCE(dp.product_key, -1) as product_key,
	COALESCE(ds.seller_key, -1) as seller_key,
	-- Ánh xạ khóa ngày mua (YYYYMMDD)
	COALESCE(dd_del.date_id, -1) as order_date_id,
	-- Ánh xạ khóa ngày giao thực tế (NULL -> -1)
	COALESCE(dd_del.date_id, -1) as delivered_date_id,

	o.order_status,
	-- Chỉ số đo lường tài chính (Measures)
	oi.price,
	oi.freight_value,
	CAST(oi.price + oi.freight_value as decimal(10,2)) as total_item_value,
	-- Phái sinh 1: Thời gian giao hàng thực tế (chỉ tính cho đơn đã giao thành công)
	CASE
		WHEN o.order_status = 'delivered' AND o.order_delivered_customer_date IS NOT NULL
		THEN DATEDIFF(DAY, o.order_purchase_timestamp, o.order_delivered_customer_date)
		ELSE NULl
	END AS delivery_duration_days,
	-- Phái sinh 2: Độ trễ giao hàng (Dương = trễ hẹn, Âm/0 = đúng hoặc sớm hẹn)
	CASE
		WHEN o.order_status = 'delivered' AND o.order_delivered_customer_date IS NOT NULL
		THEN DATEDIFF(DAY, o.order_estimated_delivery_date, o.order_delivered_customer_date)
		ELSE NULL
	END AS delivery_delay_days,
	-- Phái sinh 3: Cờ đánh dấu giao trễ (1 = trễ, 0 = không trễ)
	CASE	
		WHEN o.order_status = 'delivered'
			AND o.order_delivered_customer_date IS NOT NULL
			AND DATEDIFF(DAY, o.order_estimated_delivery_date, o.order_delivered_customer_date) > 0
		THEN 1
		ELSE 0
	END AS is_delayed,
	-- Phái sinh 4: Phân loại chi tiết 4 chặng hủy đơn theo vòng đời
	CASE
		WHEN O.order_status = 'canceled' AND o.order_approved_at IS NULL
			THEN N'Huy truoc khi duyet'
		WHEN O.order_status = 'canceled' and o.order_delivered_carrier_date IS NULL
			THEN N'Huy truoc khi dong goi'
		WHEN o.order_status = 'canceled' AND o.order_delivered_customer_date IS NULL
            THEN N'Huy/That lac khi giao hang'
        WHEN o.order_status = 'canceled' AND o.order_delivered_customer_date IS NOT NULL
            THEN N'Doi tra sau khi nhan'
        ELSE N'Binh thuong'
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
GO