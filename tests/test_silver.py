"""Silver cleaning on the sample files, run on a local Spark session."""

from conftest import CONTRACTS, ROOT
from pyspark.sql import functions as F

from lakehouse import contract, quality, silver


def clean_sample(spark, source, table_name, file):
    """Read a sample file the way bronze stores it (all strings + lineage), then clean it."""
    table = {t.name: t for t in contract.load(source, CONTRACTS).tables}[table_name]
    reader = spark.read.format(table.landing_format).options(**table.landing_options)
    bronze = (
        reader.schema(", ".join(f"`{c.source_name}` STRING" for c in table.columns))
        .load(str(ROOT / "sample_data" / file))
        .withColumn("_source_file", F.lit(file))
        .withColumn("_ingested_at", F.current_timestamp())
    )
    return table, silver.clean(bronze, table)


def test_customers_are_renamed_trimmed_and_typed(spark):
    _table, cleaned = clean_sample(spark, "erp", "customers", "batch_1/erp/customers/customers_20261001.csv")
    assert dict(cleaned.dtypes)["customer_id"] == "bigint"
    assert dict(cleaned.dtypes)["created_date"] == "date"
    assert dict(cleaned.dtypes)["updated_at"] == "timestamp"

    ana = cleaned.where("customer_id = 1001").first()
    assert ana["customer_name"] == "Ana Kovac"             # trimmed
    assert ana["email"] == "ana.kovac@example.com"         # transformLogic: lower(trim(EMAIL))
    assert ana["country_code"] == "RS"                     # transformLogic: upper(trim(COUNTRY_CD))
    assert str(ana["created_date"]) == "2024-01-15"        # parsed with dd.MM.yyyy
    assert cleaned.where("customer_id = 1004").first()["email"] is None   # blank -> NULL


def test_uncastable_value_becomes_null_and_is_recorded(spark):
    _, cleaned = clean_sample(spark, "erp", "customers", "batch_1/erp/customers/customers_20261001.csv")
    greta = cleaned.where("customer_id = 1003").first()    # created 31.02.2024 does not exist
    assert greta["created_date"] is None
    assert greta["_cast_errors"] == ["created_date"]
    assert cleaned.where("customer_id = 1001").first()["_cast_errors"] == []


def test_expectations_drop_and_warn_as_the_contract_says(spark):
    table, cleaned = clean_sample(spark, "erp", "customers", "batch_1/erp/customers/customers_20261001.csv")
    expectations = quality.from_contract(table)

    # every expectation is valid SQL against the cleaned rows
    for condition in [*expectations.drop.values(), *expectations.warn.values()]:
        cleaned.where(condition).count()

    assert cleaned.count() == 7
    kept = cleaned.where(" AND ".join(f"({c})" for c in expectations.drop.values()))
    assert kept.count() == 6                                # the row without CUST_ID is dropped
    bad_country = cleaned.where(f"NOT ({expectations.warn['country_code_has_two_letters']})")
    assert [r["customer_id"] for r in bad_country.collect()] == [1005]   # 'AUT' is warned, not dropped


def test_enum_and_cast_rules_on_orders(spark):
    table, cleaned = clean_sample(spark, "erp", "orders", "batch_1/erp/orders/orders_20261001.csv")
    warn = quality.from_contract(table).warn
    not_allowed = cleaned.where(f"NOT ({warn['order_status_is_allowed_value']})")
    assert [r["order_status"] for r in not_allowed.collect()] == ["ON_HOLD"]
    assert cleaned.where("order_id = 5001").first()["order_status"] == "PAID"   # 'paid' upper-cased

    table, lines = clean_sample(spark, "erp", "order_lines", "batch_1/erp/order_lines/order_lines_20261001.csv")
    warn = quality.from_contract(table).warn
    assert lines.where(f"NOT ({warn['quantity_has_valid_type']})").count() == 1   # QTY 'abc'


def test_json_source_and_boolean_cast(spark):
    _, cleaned = clean_sample(spark, "crm", "contacts", "batch_1/crm/contacts/contacts_20261001.json")
    consent = {r["contact_id"]: r["has_marketing_consent"] for r in cleaned.collect()}
    assert consent["C-1"] is True and consent["C-2"] is False                   # 'yes' / 'no'
    assert dict(cleaned.dtypes)["customer_id"] == "bigint"


def test_schema_ddl_is_valid_and_matches_cleaned_columns(spark):
    table, cleaned = clean_sample(spark, "erp", "products", "batch_1/erp/products/products_20261001.csv")
    from pyspark.sql.types import StructType

    declared = StructType.fromDDL(silver.schema_ddl(table))
    silver_rows = cleaned.drop("_cast_errors")
    assert [(f.name, f.dataType) for f in declared] == [(f.name, f.dataType) for f in silver_rows.schema]
    assert declared["list_price"].metadata["comment"] == "List price in EUR."
