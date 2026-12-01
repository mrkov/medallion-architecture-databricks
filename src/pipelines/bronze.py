"""Ingestion pipeline: landing files -> bronze_<source>.<table>

One append-only streaming table per table in the source's data contract.
The same file serves every source; the pipeline's `lakehouse.source` setting
(see resources/load_<source>.yml) picks the contract.
"""

from pyspark import pipelines as dp
from pyspark.sql import SparkSession

from lakehouse import bronze, contract
from lakehouse.logger import Logger

spark = SparkSession.getActiveSession()

catalog = spark.conf.get("lakehouse.catalog")
source = contract.load(spark.conf.get("lakehouse.source"), spark.conf.get("lakehouse.contracts_path"))
log = Logger("bronze", source=source.source, contract_version=source.version)


def define_bronze_table(table: contract.Table):
    path = bronze.landing_path(catalog, source, table)

    @dp.table(
        name=table.name,
        comment=f"Raw {source.source} {table.name} files as landed. Contract {source.id} v{source.version}.",
        table_properties={"contract.id": source.id, "contract.version": source.version},
    )
    @dp.expect_all(bronze.EXPECTATIONS)
    def bronze_table():
        return bronze.read_landing(spark, table, path)

    log.info("bronze table defined", table=f"{source.bronze_schema}.{table.name}", landing_path=path)


for table in source.tables:
    define_bronze_table(table)
