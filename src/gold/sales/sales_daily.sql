-- gold_sales.sales_daily
-- Daily revenue by product category and customer country.
CREATE OR REFRESH MATERIALIZED VIEW sales_daily
COMMENT 'Revenue per day, product category and customer country (revenue orders only).'
AS
SELECT
  f.order_date,
  p.category,
  c.country_code,
  count(DISTINCT f.order_id)   AS orders,
  sum(f.quantity)              AS units,
  sum(f.net_amount)            AS net_revenue
FROM fact_order_line AS f
LEFT JOIN gold_core.dim_product  AS p USING (product_id)
LEFT JOIN gold_core.dim_customer AS c USING (customer_id)
WHERE f.is_revenue
GROUP BY ALL;
