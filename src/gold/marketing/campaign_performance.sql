-- gold_marketing.campaign_performance
-- Integrates ad spend (ads) with attributed revenue (sales domain).
CREATE OR REFRESH MATERIALIZED VIEW campaign_performance
COMMENT 'Spend, attributed revenue and return on ad spend per campaign.'
AS
WITH spend AS (
  SELECT
    campaign_code,
    max(campaign_name)  AS campaign_name,
    max(channel)        AS channel,
    sum(cost_eur)       AS spend_eur,
    sum(clicks)         AS clicks
  FROM fact_campaign_spend_daily
  GROUP BY campaign_code
),
revenue AS (
  -- Business rule: an order is attributed to the campaign code recorded on it.
  SELECT
    campaign_code,
    count(DISTINCT order_id)  AS attributed_orders,
    sum(net_amount)           AS attributed_revenue_eur
  FROM gold_sales.fact_order_line
  WHERE is_revenue AND campaign_code IS NOT NULL
  GROUP BY campaign_code
)
SELECT
  s.campaign_code,
  s.campaign_name,
  s.channel,
  s.spend_eur,
  s.clicks,
  coalesce(r.attributed_orders, 0)                             AS attributed_orders,
  coalesce(r.attributed_revenue_eur, 0)                        AS attributed_revenue_eur,
  -- Business rule: ROAS = attributed revenue / spend.
  CAST(try_divide(coalesce(r.attributed_revenue_eur, 0), s.spend_eur)
       AS DECIMAL(12,2))                                       AS return_on_ad_spend
FROM spend AS s
LEFT JOIN revenue AS r USING (campaign_code);
