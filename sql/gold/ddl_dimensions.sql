-- Gold layer star schema (reference DDL)
-- Built programmatically by etl/gold/build_star_schema.py

-- DIM_DATE: one row per calendar day with orders
-- DIM_CUSTOMER: one row per customer_id
-- DIM_PRODUCT: one row per product_id
-- DIM_SELLER: one row per seller_id
-- FACT_SALES: grain = order_id + order_item_id (one line item per row)
