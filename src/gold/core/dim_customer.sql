-- gold_core.dim_customer
-- Shared customer dimension. Integrates ERP customers with their CRM contact.
CREATE OR REFRESH MATERIALIZED VIEW dim_customer (
  CONSTRAINT customer_id_is_present EXPECT (customer_id IS NOT NULL) ON VIOLATION FAIL UPDATE
)
COMMENT 'One row per customer: ERP master data enriched with CRM segment and consent.'
AS
WITH crm_contact AS (
  -- A customer can have several CRM contacts; the most recently modified one wins.
  SELECT * EXCEPT (recency)
  FROM (
    SELECT *, row_number() OVER (PARTITION BY customer_id ORDER BY modified_at DESC) AS recency
    FROM silver_crm.contacts
    WHERE customer_id IS NOT NULL
  )
  WHERE recency = 1
)
SELECT
  c.customer_id,
  c.customer_name,
  coalesce(c.email, crm.email)                                   AS email,
  c.country_code,
  c.created_date,
  -- Business rule: customers unknown to the CRM are reported as 'Unassigned'.
  coalesce(crm.segment, 'Unassigned')                            AS customer_segment,
  -- Business rule: marketable = explicit consent and a reachable e-mail address.
  coalesce(crm.has_marketing_consent, false)
    AND coalesce(c.email, crm.email) IS NOT NULL                 AS is_marketable,
  crm.contact_id                                                 AS crm_contact_id
FROM silver_erp.customers AS c
LEFT JOIN crm_contact AS crm USING (customer_id);
