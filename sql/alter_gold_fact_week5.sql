USE ecommerce_dw;
GO
IF COL_LENGTH('gold.fact_order_items','order_status') IS NULL
BEGIN
	ALTER TABLE gold.fact_order_items ADD order_status VARCHAR(20) NOT NULL DEFAULT 'unknown';
END;
GO

IF COL_LENGTH('gold.fact_order_items','cancellation_stage') IS NULL
BEGIN
	ALTER TABLE gold.fact_order_items ADD cancellation_stage NVARCHAR(50) NOT NULL DEFAULT N'Bình thường';
END;
GO
