# Follow one order through the POC

Use an empty catalog for this sample, because the staged-arrival demo checks that it is starting from
empty source data. Existing deployments can use the independent key/history demos instead; no demo clears data.
Enable examples and initialize with:

```bash
uv run python scripts/setup_poc.py --profile medallion-poc --catalog main --demos
databricks bundle run medallion_poc_demo --profile medallion-poc -t dev --var catalog=main
```

This optional job writes CSV files from source ODCS fixtures, runs each source job in turn, and observes
results. It never invokes Gold itself. You can inspect each layer while its observation task waits.

| Arrival | Source processing | What Gold does after its trigger | What Platinum shows |
|---|---|---|---|
| ERP first | ERP job appends raw files to Bronze, then cleans/deduplicates Silver | Builds order line `OL100` with `ERP_ONLY` status | The sale exists in `platinum_sales.sales_detail` |
| CRM later | CRM job updates only CRM Bronze/Silver | The same attribution row becomes `CRM_ENRICHED` | Customer details reflect the new enrichment |
| Ads last | Ads job updates only Ads Bronze/Silver | Attribution becomes `COMPLETE`; ad spend is available | The Marketing refresh job updates campaign performance |

Gold may show intermediate results while sources are arriving. The observation tasks wait for convergence.
The final example has CHF 59.80 attributed revenue, CHF 20.00 spend and ROAS 2.99.

Start with the raw sale, then compare the cleaned and analytical versions:

```sql
SELECT * FROM main.bronze_erp.erp_order_lines WHERE order_line_id = 'OL100';
SELECT * FROM main.silver_erp.erp_order_lines WHERE order_line_id = 'OL100';
SELECT * FROM main.gold_common.fact_sales WHERE order_line_id = 'OL100';
SELECT * FROM main.gold_common.fact_attributed_sales WHERE order_line_id = 'OL100';
SELECT * FROM main.platinum_sales.sales_detail WHERE order_line_id = 'OL100';
SELECT * FROM main.platinum_marketing.fact_campaign_performance;
```

To understand the code, read these definitions in order:

1. `contracts/source/erp.odcs.yaml`, object `erp_order_lines`: raw string columns and sample records.
2. `contracts/silver/erp.odcs.yaml`, object `erp_order_lines`: per-column cleaning/casts, primary key and latest-row order.
3. `contracts/gold/commerce_model.odcs.yaml`, object `fact_sales`, `poc.query`: the complete Silver order/line join and amount calculation.
4. In that same contract, `fact_attributed_sales`, `poc.query`: the complete joins that permit late CRM and Ads enrichment.
5. `contracts/platinum/sales_mart.odcs.yaml`, object `sales_detail`, `poc.query`: the Gold fact/dimension join used for reporting.
6. `contracts/platinum/marketing_mart.odcs.yaml`, object `fact_campaign_performance`, `poc.query`: the Gold aggregation.

The Python entrypoints register the contracted datasets with Lakeflow. They do not contain a second copy
of the business transformations. Source cleaning uses the Silver column expressions; Gold/Platinum execute
their full contract queries with declared output types and quality checks.

For the derived-column example, compare Bronze `erp_products.product_hierarchy` with Silver
`product_family`, `product_tier`, `product_format` and `product_orientation`. Search `product_family` in
the Silver ERP contract to see the exact delimiter expression. Product `P_BAD` demonstrates quarantine.

The source jobs can run at entirely different times. Jobs table-update triggers start downstream work;
Lakeflow orders the datasets inside each pipeline. Sales views read Gold immediately when queried, while
the Marketing aggregate is persisted and needs its own triggered update.
