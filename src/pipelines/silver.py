"""Transformation pipeline: bronze_<source>.<table> -> silver_<source>.<table>

For every table in the source's data contract:

    bronze table --clean--> <table>_cleaned (view) --AUTO CDC--> silver table
                            rename, trim, cast            newest row per
                            + contract expectations       primary key wins

No business rules here - those live in the gold SQL files.
"""

from pyspark import pipelines as dp
from pyspark.sql import SparkSession

from lakehouse import contract, quality, silver
from lakehouse.logger import Logger

spark = SparkSession.getActiveSession()

source = contract.load(spark.conf.get("lakehouse.source"), spark.conf.get("lakehouse.contracts_path"))
log = Logger("silver", source=source.source, contract_version=source.version)


def define_silver_table(table: contract.Table):
    expectations = quality.from_contract(table)
    cleaned_view = f"{table.name}_cleaned"

    # 1. Clean: rename, trim, cast. Rows breaking a `drop` expectation stop here.
    @dp.temporary_view(name=cleaned_view)
    @dp.expect_all_or_drop(expectations.drop)
    @dp.expect_all(expectations.warn)
    def cleaned():
        bronze_rows = spark.readStream.table(f"{source.bronze_schema}.{table.name}")
        return silver.clean(bronze_rows, table)

    # 2. Deduplicate: keep the newest row per primary key (SCD type 1 upsert).
    dp.create_streaming_table(
        name=table.name,
        comment=f"{table.description} Contract {source.id} v{source.version}.",
        schema=silver.schema_ddl(table),
        table_properties={"contract.id": source.id, "contract.version": source.version},
    )
    dp.create_auto_cdc_flow(
        target=table.name,
        source=cleaned_view,
        keys=table.primary_keys,
        sequence_by=table.sequence_by,
        stored_as_scd_type=1,
        except_column_list=["_cast_errors"],
    )

    log.info(
        "silver table defined",
        table=f"{source.silver_schema}.{table.name}",
        keys=table.primary_keys,
        sequence_by=table.sequence_by,
        drop_rules=list(expectations.drop),
        warn_rules=list(expectations.warn),
    )


for table in source.tables:
    define_silver_table(table)
