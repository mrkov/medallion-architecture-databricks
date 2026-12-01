-- gold_marketing.fact_campaign_spend_daily
-- Grain: one row per campaign and day.
CREATE OR REFRESH MATERIALIZED VIEW fact_campaign_spend_daily (
  CONSTRAINT campaign_is_known EXPECT (campaign_name IS NOT NULL)
)
COMMENT 'Daily ad spend per campaign with campaign attributes and efficiency ratios.'
AS
SELECT
  s.campaign_code,
  s.spend_date,
  c.campaign_name,
  c.channel,
  s.impressions,
  s.clicks,
  s.cost_eur,
  -- Business rules: marketing efficiency ratios.
  CAST(try_divide(s.clicks, s.impressions) AS DECIMAL(9,4))   AS click_through_rate,
  CAST(try_divide(s.cost_eur, s.clicks) AS DECIMAL(12,4))    AS cost_per_click_eur
FROM silver_ads.spend AS s
LEFT JOIN silver_ads.campaigns AS c USING (campaign_code);
