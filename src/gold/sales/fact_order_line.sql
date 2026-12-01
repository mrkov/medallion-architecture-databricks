-- gold_sales.fact_order_line
-- Grain: one row per order line. Integrates order headers with their lines.
CREATE OR REFRESH MATERIALIZED VIEW fact_order_line (
  CONSTRAINT order_has_header EXPECT (order_date IS NOT NULL),
  CONSTRAINT net_amount_not_negative EXPECT (net_amount >= 0)
)
COMMENT 'Order lines with amounts. Join to gold_core.dim_customer and gold_core.dim_product.'
AS
SELECT
  l.order_id,
  l.line_number,
  o.order_date,
  o.customer_id,
  l.product_id,
  o.campaign_code,
  o.order_status,
  l.quantity,
  l.unit_price,
  -- Business rules: how amounts are calculated.
  CAST(l.quantity * l.unit_price AS DECIMAL(14,2))                              AS gross_amount,
  CAST(l.quantity * l.unit_price * coalesce(l.discount_percent, 0) / 100
       AS DECIMAL(14,2))                                                        AS discount_amount,
  CAST(l.quantity * l.unit_price * (1 - coalesce(l.discount_percent, 0) / 100)
       AS DECIMAL(14,2))                                                        AS net_amount,
  -- Business rule: only paid or shipped orders count as revenue.
  coalesce(o.order_status IN ('PAID', 'SHIPPED'), false)                        AS is_revenue
FROM silver_erp.order_lines AS l
LEFT JOIN silver_erp.orders AS o USING (order_id)
-- Business rule: lines without a positive quantity are not sales.
WHERE l.quantity > 0;
