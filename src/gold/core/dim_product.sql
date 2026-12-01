-- gold_core.dim_product
-- Shared product dimension.
CREATE OR REFRESH MATERIALIZED VIEW dim_product (
  CONSTRAINT product_id_is_present EXPECT (product_id IS NOT NULL) ON VIOLATION FAIL UPDATE
)
COMMENT 'One row per product with reporting attributes.'
AS
SELECT
  product_id,
  product_name,
  coalesce(category, 'Uncategorised')                            AS category,
  list_price,
  -- Business rule: price bands used in all sales reporting.
  CASE
    WHEN list_price IS NULL OR list_price < 0 THEN 'Unknown'
    WHEN list_price < 50                      THEN 'Entry'
    WHEN list_price < 200                     THEN 'Mid'
    ELSE 'Premium'
  END                                                            AS price_band
FROM silver_erp.products;
