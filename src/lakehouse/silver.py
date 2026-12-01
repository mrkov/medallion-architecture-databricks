"""Silver: technical cleaning only - rename, trim, cast. No business rules.

For every column in the contract:
    1. take the source column (or the contract's `transformLogic` SQL)
    2. trim it; blank strings become NULL
    3. cast it to the contract's `physicalType` (a value that cannot be cast
       becomes NULL and is recorded in `_cast_errors` instead of failing the load)

Deduplication (newest row per primary key) is done by the pipeline with
AUTO CDC - see src/pipelines/silver.py.
"""

from pyspark.sql import Column as SparkColumn
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from lakehouse.contract import Column, Table

LINEAGE_COLUMNS = {"_source_file": "string", "_ingested_at": "timestamp"}


def clean(bronze_df: DataFrame, table: Table) -> DataFrame:
    """Bronze rows in, contract-shaped rows out (plus lineage and `_cast_errors`)."""
    cleaned, cast_errors = [], []

    for column in table.columns:
        raw = _raw_value(column)
        typed = _cast(raw, column)
        cleaned.append(typed.alias(column.name))
        cast_errors.append(F.when(raw.isNotNull() & typed.isNull(), F.lit(column.name)))

    return bronze_df.select(
        *cleaned,
        *LINEAGE_COLUMNS,
        F.array_compact(F.array(*cast_errors)).alias("_cast_errors"),
    )


def _raw_value(column: Column) -> SparkColumn:
    source = F.expr(column.transform_logic) if column.transform_logic else F.col(f"`{column.source_name}`")
    return F.nullif(F.trim(source.cast("string")), F.lit(""))


def _cast(raw: SparkColumn, column: Column) -> SparkColumn:
    if column.source_format:  # dates/timestamps with an explicit pattern, e.g. dd.MM.yyyy
        return F.try_to_timestamp(raw, F.lit(column.source_format)).cast(column.data_type)
    return raw.try_cast(column.data_type)


def schema_ddl(table: Table) -> str:
    """Silver table schema with column comments taken from the contract."""
    columns = [f"`{c.name}` {c.data_type} COMMENT '{_escape(c.description)}'" for c in table.columns]
    columns += [f"`{name}` {data_type}" for name, data_type in LINEAGE_COLUMNS.items()]
    return ", ".join(columns)


def _escape(text: str) -> str:
    return text.replace("\\", "\\\\").replace("'", "\\'")
