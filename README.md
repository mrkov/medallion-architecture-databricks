# Four layers, three independent sources

This POC shows one idea: **ERP, CRM and advertising data arrive independently; Gold refreshes when its
Silver inputs change, and Platinum serves the results.** ODCS contracts define the data and transformations.

```mermaid
flowchart LR
  ERP[ERP job: Bronze → Silver] --> G[Gold refresh job: facts and dimensions]
  CRM[CRM job: Bronze → Silver] --> G
  ADS[Ads job: Bronze → Silver] --> G
  G --> V[Platinum ordinary views]
  G --> M[Marketing refresh job: materialized aggregate]
```

Arrows between jobs represent table-update triggers. Ordinary views read Gold when queried.
A **pipeline** defines and owns datasets. A **job** starts a pipeline and records its run/completion.

## Set up with one command

Prerequisites: `uv`, the Databricks CLI, an authenticated `medallion-poc` profile, a Unity Catalog catalog
and permission to create schemas, volumes, jobs and serverless pipelines. If authentication has expired,
run `databricks auth login --host <your-workspace-url> --profile medallion-poc` first.

From this checkout:

```bash
uv run python scripts/setup_poc.py --profile medallion-poc --catalog main
```

The command checks authentication and existing runs, deploys without table watchers, initializes
Bronze → Silver → Gold → Platinum, then enables automatic refresh. It pauses configured schedules during
initialization and restores them afterwards. Stop manually launching other runs while setup is in progress.
If initialization fails, it stops with watchers removed: fix the reported task error and rerun the same command.
You no longer need to generate bootstrap YAML, deploy twice and enable triggers yourself.

The same command works for a fresh catalog and an existing deployment of the current POC. It keeps the
bundle name `medallion-architecture-poc-v2`, the five pipeline resource keys, table names and source checkpoints.
Use your original deployment user, target and catalog. Normal setup never requests a full refresh.
A default deployment removes the old optional demo/maintenance **job definitions**, while retaining all five
pipelines and their data. To retain the demo jobs, add `--demos`.

Only when upgrading an older deployment with STRING hash keys to this project's BINARY keys, add `--upgrade`.
That explicitly rebuilds derived Gold/Platinum outputs; it never full-refreshes a source pipeline.

## What you run normally

The default deployment has **five operational jobs and one `[SETUP]` job**. Filter Jobs by tag
`poc_role=operations` to show only the normal workflow. All five pipelines use triggered serverless execution.

| Job key | What it does | When it runs |
|---|---|---|
| `ingest_erp` | ERP files → `bronze_erp` → `silver_erp` | You run it when ERP files arrive |
| `ingest_crm` | CRM files → `bronze_crm` → `silver_crm` | You run it when CRM files arrive |
| `ingest_ads` | Advertising files → `bronze_ads` → `silver_ads` | You run it when Ads files arrive |
| `refresh_gold` | Silver → facts/dimensions in `gold_common` | Automatically after relevant Silver changes |
| `refresh_platinum_marketing` | Gold → campaign performance in `platinum_marketing` | Automatically after relevant Gold changes |

`setup_poc` is the initialization job used by the setup command. `platinum_sales` contains ordinary views,
so it needs no recurring refresh job. Source jobs also record completion in `bronze_operations.load_events`.
Use the jobs as entry points; starting a pipeline directly bypasses those receipts.

In this POC, source arrivals are immutable CSV files, for example:

```text
/Volumes/main/bronze_erp/landing/erp_orders/new-orders.csv
/Volumes/main/bronze_crm/landing/crm_contacts/new-contacts.csv
/Volumes/main/bronze_ads/landing/ads_campaigns/new-campaigns.csv
```

### Generate files locally

Use a source ODCS contract to generate a CSV for each of its tables:

```bash
uv run python scripts/generate_data.py contracts/source/erp.odcs.yaml --rows 100 --batch trial1
```

This creates `generated/erp/erp_customers/TRIAL1.csv`, `generated/erp/erp_products/TRIAL1.csv`,
`generated/erp/erp_orders/TRIAL1.csv` and `generated/erp/erp_order_lines/TRIAL1.csv`.
`--rows` means rows **per table** and defaults to 10. Use `--table erp_orders` to generate only one table,
or `--output /some/folder` to choose the output directory. No Databricks connection is needed.

For matching CRM contacts and Ads campaigns, use the same batch and row count:

```bash
uv run python scripts/generate_data.py contracts/source/crm.odcs.yaml --rows 100 --batch trial1
uv run python scripts/generate_data.py contracts/source/ads.odcs.yaml --rows 100 --batch trial1
```

Upload each CSV to the corresponding table folder, for example
`generated/erp/erp_orders/TRIAL1.csv` → `/Volumes/main/bronze_erp/landing/erp_orders/TRIAL1.csv`.
Upload all four ERP files before starting ERP ingestion. CRM and Ads can arrive later.
The script only creates local files; it does not upload or run jobs.

Each source object's ODCS `poc.synthetic_row` defines the generated values. `{batch}` and `{row}`
are the only substitutions; columns and their order come from ODCS `properties`. Matching ID templates
keep related rows linked across sources. Dates and other attributes are fixed examples, not random data;
edit the templates to try other values. These templates are a POC extension, not a standard ODCS generation feature.
They produce clean examples, separate from the optional demos' deliberately invalid records.

Choose a new batch for another set of new entities. Omitting `--batch` generates a unique identifier,
but separate invocations then won't share IDs. Existing local files are never overwritten. This generates
new entities; it does not simulate updates or SCD2 changes to existing entities.

After uploading files, run the corresponding job (or choose **Run now** in Jobs):

```bash
databricks bundle run ingest_erp --profile medallion-poc -t dev --var catalog=main
```

Repeat with `ingest_crm` or `ingest_ads` as those sources arrive. Observe `refresh_gold` and the Marketing
refresh job, then query:

```sql
SELECT order_line_id, completeness_status FROM main.gold_common.fact_attributed_sales;
SELECT * FROM main.platinum_sales.sales_detail;
SELECT * FROM main.platinum_marketing.fact_campaign_performance;
```

## Where the transformations live

Open these files rather than tracing registration helpers:

| Question | Authoritative contract |
|---|---|
| Which columns arrive from each source? | [ERP](contracts/source/erp.odcs.yaml), [CRM](contracts/source/crm.odcs.yaml), [Ads](contracts/source/ads.odcs.yaml) |
| How is each field cleaned, cast or split? | [ERP Silver](contracts/silver/erp.odcs.yaml), [CRM Silver](contracts/silver/crm.odcs.yaml), [Ads Silver](contracts/silver/ads.odcs.yaml): `transformLogic` on each column |
| How are facts and dimensions built? | [Commerce Gold](contracts/gold/commerce_model.odcs.yaml): complete SQL under each object's `poc.query` |
| What do analysts query? | [Sales](contracts/platinum/sales_mart.odcs.yaml), [Marketing](contracts/platinum/marketing_mart.odcs.yaml): complete SQL under `poc.query` |

Gold and Platinum now contain whole readable SELECT statements, including their joins, instead of splitting
SQL expressions across individual column definitions. Column names, types, grain and quality rules remain
in ODCS. Query aliases must match the contract's columns. `{{ alias }}` refers to a declared preceding-layer
input; `POC_KEY(...)` uses the shared namespaced key definition from the Gold contract.

For the product-splitting example, find `product_family` in ERP Silver:

```yaml
transformLogic: trim(try_element_at(split(src.product_hierarchy, '[|]', -1), 1))
```

`PHOTOBOOK|PREMIUM|A4|LANDSCAPE` becomes family, tier, format and orientation. Invalid records remain in
Bronze and appear in `silver_erp.contract_quarantine`. Silver normalizes business IDs and retains the latest
valid record per key. Gold reads only Silver; Platinum reads only Gold. No same-layer table dependencies.
After editing contracts, rerun the setup command to deploy definitions, refresh outputs and publish views.

The official ODCS Python library loads the YAML. `poc.query` and the other `poc` settings are this repository's
execution extension, explained in [the contract reference](docs/contract-execution.md).

## Follow one order, then explore optional examples

The [walkthrough](docs/walkthrough.md) follows order line `OL100` from ERP-only data to CRM and Ads enrichment.
It explains which job runs and what changes at each layer. The [optional demos](docs/demos.md) include
staged arrivals, UNKNOWN/late dimensions, SCD2 and the daily completion gate. They are excluded by default.

## Practical limits

- Automatic refresh is eventual. A 60-second quiet period / 120-second minimum trigger interval batches
  changes; it does not certify that every source completed a business day. The optional daily gate uses receipts.
- MVs store results, but their refresh may recompute data. History and quality windows need measurement at scale.
- UNKNOWN is only for a missing dimension ID. A present but late ID keeps its deterministic key and matches later.
- Gold facts keep entity keys. Platinum resolves customer history by event time in `[valid_from, valid_to)`.
- Local Spark tests cannot prove Databricks trigger delivery, Auto Loader behavior or live incremental refresh.
- Use distinct catalogs for distinct environments; `dev` and `prod` do not automatically change the catalog.

For development checks: `uv sync --locked --extra dev`, then `uv run python scripts/validate_contracts.py`,
`uv run pytest`, `uv run ruff check .`, and `uv run python scripts/generate_bundle_resources.py --check`.
The last check expects the default resource set. Regenerate without flags after local demo deployments
before committing generated YAML. See [the migration notes](docs/guide-alignment.md) for older deployments.
