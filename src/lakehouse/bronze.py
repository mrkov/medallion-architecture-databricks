"""Bronze: land source files exactly as they arrive.

Every column is read as STRING (no parsing can fail), three lineage columns
are added, and anything the contract does not know about ends up in
`_rescued_data` instead of being lost.
"""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from lakehouse.contract import Contract, Table

# Warn-only: a non-null _rescued_data means the file had columns the contract
# does not declare (schema drift). The row is still kept.
EXPECTATIONS = {"no_columns_outside_contract": "_rescued_data IS NULL"}


def landing_path(catalog: str, contract: Contract, table: Table) -> str:
    """/Volumes/<catalog>/landing/<source>/<table folder>/"""
    return f"/Volumes/{catalog}/landing/{contract.source}/{table.landing_path}/"


def read_landing(spark: SparkSession, table: Table, path: str) -> DataFrame:
    """Incrementally read new files with Auto Loader."""
    source_columns = ", ".join(f"`{c.source_name}` STRING" for c in table.columns)

    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", table.landing_format)
        .options(**table.landing_options)
        .option("rescuedDataColumn", "_rescued_data")
        .schema(source_columns)
        .load(path)
        .select(
            "*",
            F.col("_metadata.file_path").alias("_source_file"),
            F.col("_metadata.file_modification_time").alias("_source_file_modified_at"),
            F.current_timestamp().alias("_ingested_at"),
        )
    )
