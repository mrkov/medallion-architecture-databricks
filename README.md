# Lakehouse POC — contract-driven medallion on Databricks

Source files reach silver because a **data contract** (ODCS v3.2.0) says how.
Gold is plain **SQL files**. Everything runs as Lakeflow Declarative Pipelines,
deployed with a Databricks Asset Bundle.

```
 landing volume            bronze_<source>           silver_<source>             gold_core / gold_<domain>
 /Volumes/<cat>/landing/   raw strings,              renamed, trimmed, typed,    business rules,
 <source>/<table>/         append-only               deduplicated                data integration
        │                        │                         │                            │
        └── ingest_bronze_<source> ──► pl_silver_<source> ─┘                            │
            └────────── job_load_<source> ───────────┘      table changed?              │
              (file arrival or schedule)                         └── job_gold_<domain> ─┘
                                                                     └ pl_gold_<domain> (src/gold/<domain>/*.sql)
        driven by contracts/<source>.odcs.yaml                       driven by SQL files
```

## Where to look

| You want to understand… | Read |
|---|---|
| what a source looks like and how it is cleaned | `contracts/<source>.odcs.yaml` |
| how bronze is built | `src/pipelines/bronze.py` (35 lines) → `src/lakehouse/bronze.py` |
| how silver is built | `src/pipelines/silver.py` (60 lines) → `src/lakehouse/silver.py`, `quality.py` |
| a gold table | `src/gold/<domain>/<table>.sql` — one file, one object |
| what runs when | `resources/load_<source>.yml`, `resources/gold_<domain>.yml` |

The reusable code is five small modules in `src/lakehouse/`:

| Module | Does |
|---|---|
| `contract.py` | reads the ODCS YAML into `Contract` → `Table` → `Column` |
| `bronze.py` | Auto Loader read of the landing folder, all columns as strings, lineage columns |
| `silver.py` | rename, trim, cast (`clean`) and the silver schema with column comments |
| `quality.py` | contract → `drop` / `warn` expectations |
| `logger.py` | JSON-lines logger used by every layer |

## How the contract drives bronze and silver

| In the contract (ODCS field) | Effect |
|---|---|
| `name` (contract) | schemas `bronze_<name>`, `silver_<name>` |
| `schema[].name` | table name in both schemas |
| `customProperties.landing` | folder, file format and reader options for Auto Loader |
| `customProperties.sequenceBy` | which row is newest when deduplicating (default: latest ingested) |
| `properties[].transformSourceObjects` | source column that feeds the silver column (rename) |
| `properties[].transformLogic` | optional SQL over source columns, for cleansing such as `lower(trim(EMAIL))` |
| `properties[].physicalType` | silver type; uncastable values become NULL and are counted |
| `properties[].logicalTypeOptions.format` | date/timestamp pattern in the source, e.g. `dd.MM.yyyy` |
| `properties[].primaryKey` | dedup key: newest row per key wins (AUTO CDC, SCD type 1) |
| `properties[].required` | rows with NULL are **dropped** and counted |
| `properties[].enum` | **warn** when the value is not in the list |
| `properties[].quality` (`type: custom`, `engine: lakeflow`) | row-level SQL rule; `severity: error` drops, anything else warns |
| `properties[].description` | silver column comment |

Files with columns the contract does not know keep loading; the extras go to
`_rescued_data` in bronze and raise the `no_columns_outside_contract` warning.

Silver does cleansing, renaming, typing and deduplication only. Keep
`transformLogic` technical — anything that needs a business decision or a
second table belongs in a gold SQL file.

## Naming convention

Names are `[<target>] <name>`; the first word of `<name>` tells you what it is.

| Kind | Pattern | Example |
|---|---|---|
| Ingestion pipeline (files → bronze) | `ingest_bronze_<source>` | `[dev] ingest_bronze_erp` |
| Transformation pipeline | `pl_<layer>_<source or domain>` | `[dev] pl_silver_erp`, `[dev] pl_gold_sales` |
| Job | `job_<load or gold>_<source or domain>` | `[dev] job_load_erp`, `[dev] job_gold_sales` |
| Job task | verb_layer | `ingest_bronze`, `transform_silver`, `refresh_gold`, `log_run` |
| Schema | `bronze_<source>`, `silver_<source>`, `gold_<domain>`, `gold_core`, `ops` | `silver_erp` |
| Gold object | `dim_…`, `fact_…`, `v_…` (plain view), aggregates by subject | `dim_customer` |
| Event log table | `ops.event_log_<pipeline>` | `ops.event_log_pl_silver_erp` |

`tests/test_bundle.py` enforces the pipeline and job patterns.

## What triggers what

| Job | Trigger | Tasks |
|---|---|---|
| `job_load_erp`, `job_load_crm` | file arrival in the source's landing volume | `ingest_bronze` → `transform_silver` → `log_run` |
| `job_load_ads` | schedule, daily 06:00 | same |
| `job_gold_core` | table update on `silver_erp.customers`, `silver_erp.products`, `silver_crm.contacts` | `refresh_gold` → `log_run` |
| `job_gold_sales` | table update on `silver_erp.orders`, `silver_erp.order_lines`, `gold_core.dim_*` | same |
| `job_gold_marketing` | table update on `silver_ads.*`, `gold_sales.fact_order_line` | same |

A gold job only starts when a table its SQL reads has changed, so loading ads
never refreshes sales. The trigger list must equal the tables the SQL reads;
`tests/test_bundle.py` fails when they drift.

## Monitoring

Every pipeline publishes its event log to `ops.event_log_<pipeline>`. The last
task of every job (`log_run`, runs even after a failure) condenses the latest
update into two tables and prints the same facts as JSON log lines:

```sql
-- what ran, did it work, how many rows
SELECT logged_at, job_name, pipeline_name, table_name, status, rows_written, rows_dropped, duration_seconds, error_message
FROM <catalog>.ops.run_log ORDER BY logged_at DESC;

-- which contract rules are being broken
SELECT logged_at, pipeline_name, table_name, expectation, rows_passed, rows_failed
FROM <catalog>.ops.quality_log WHERE rows_failed > 0 ORDER BY logged_at DESC;
```

## Run it

Needs a Unity Catalog workspace with serverless pipelines and an existing catalog.

```bash
scripts/bootstrap.sh <catalog>          # first time only
scripts/drop_files.sh <catalog> batch_2
databricks bundle run -t dev job_load_ads --var catalog=<catalog>   # ads is scheduled; run it by hand to see it now
```

The first deployment needs the bootstrap script because a table-update trigger
can only be created once the tables it watches exist: it deploys, loads
`batch_1`, builds gold once, and deploys again to add the gold jobs. From then
on a plain `databricks bundle deploy` is enough.

After dropping `batch_2`, watch the jobs start by themselves: `job_load_erp`
and `job_load_crm` (file arrival) → `job_gold_core` → `job_gold_sales` →
`job_gold_marketing` (table updates). The batch shows updates, deduplication
and the schema-drift warning (ads spend gains a `Currency` column).

The sample files are dirty on purpose:

| In the file | What happens |
|---|---|
| customer 1002 twice | newest `UPDATED_TS` wins in silver |
| customer without `CUST_ID` | dropped (`customer_id_is_present`) |
| `31.02.2024` as created date | NULL + warning `created_date_has_valid_type` |
| country `AUT` | kept + warning `country_code_has_two_letters` |
| order status `ON_HOLD` | kept + warning `order_status_is_allowed_value` |
| quantity `abc` | NULL + warning `quantity_has_valid_type` |
| `"  Ana Kovac "`, `ANA.KOVAC@Example.com`, `p-100` | trimmed / lower-cased / upper-cased |

## Add things

- **A source**: write `contracts/<source>.odcs.yaml`, copy `resources/load_erp.yml`
  and replace `erp`, add its three entries to `resources/schemas.yml`. No Python.
- **A gold table**: add `src/gold/<domain>/<name>.sql`; if it reads a new
  upstream table, add that table to the job's trigger list.
- **A gold domain**: copy `resources/gold_sales.yml`, add the schema, add a folder of SQL.

## Tests

```bash
uv run pytest
```

Checks every contract against the official ODCS v3.2.0 JSON schema, runs the
silver cleaning on the sample files with local Spark, and checks naming and
gold triggers.

## Known limits of this POC

- The dev target is not in bundle `development` mode (that would pause the
  triggers), so two people deploying `dev` to one workspace share the resources.
- Without `sequenceBy`, rows with the same key inside one file have no defined winner.
- Dropped rows are counted, not quarantined.
- A file-arrival trigger only sees files that land after its first check, about
  a minute after the job is created. Files dropped right after the very first
  deploy may need one manual run.
- When a load touches several domains, a gold job can run twice: once for its
  own silver tables and again when a gold table it reads has been refreshed.
- In `ops.quality_log`, silver rules are reported under `<table>_cleaned`, the
  view where they are applied.
- A table-update trigger accepts a limited number of tables; a very wide domain
  would need to trigger on fewer, representative tables.
