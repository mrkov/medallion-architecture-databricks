-- gold_sales.v_sales_by_segment
-- Plain view (always current, nothing stored): revenue per customer segment.
CREATE VIEW v_sales_by_segment
COMMENT 'Revenue and order count per customer segment (revenue orders only).'
AS
SELECT
  c.customer_segment,
  count(DISTINCT f.customer_id)  AS customers,
  count(DISTINCT f.order_id)     AS orders,
  sum(f.net_amount)              AS net_revenue
FROM fact_order_line AS f
LEFT JOIN gold_core.dim_customer AS c USING (customer_id)
WHERE f.is_revenue
GROUP BY c.customer_segment;
