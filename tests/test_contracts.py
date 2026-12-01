"""Every contract is valid ODCS v3.2.0 and usable by the pipelines."""

import json

import pytest
import yaml
from conftest import CONTRACTS, SOURCES
from jsonschema import Draft201909Validator

from lakehouse import contract

ODCS_SCHEMA = json.loads((CONTRACTS / "schema" / "odcs-json-schema-v3.2.0.json").read_text())


@pytest.mark.parametrize("source", SOURCES)
def test_contract_is_valid_odcs(source):
    doc = yaml.safe_load((CONTRACTS / f"{source}.odcs.yaml").read_text())
    errors = [f"{'/'.join(map(str, e.path))}: {e.message}" for e in Draft201909Validator(ODCS_SCHEMA).iter_errors(doc)]
    assert not errors, "\n".join(errors)


@pytest.mark.parametrize("source", SOURCES)
def test_contract_loads(source):
    loaded = contract.load(source, CONTRACTS)
    assert loaded.bronze_schema == f"bronze_{source}"
    assert loaded.silver_schema == f"silver_{source}"
    for table in loaded.tables:
        column_names = [c.name for c in table.columns]
        assert len(column_names) == len(set(column_names)), f"{table.name}: duplicate column names"
        assert table.sequence_by in [*column_names, "_ingested_at"], f"{table.name}: unknown sequenceBy"


def test_erp_order_lines_details():
    order_lines = {t.name: t for t in contract.load("erp", CONTRACTS).tables}["order_lines"]
    assert order_lines.primary_keys == ["order_id", "line_number"]
    assert order_lines.landing_format == "csv"
    assert order_lines.landing_options == {"header": "true", "sep": ";"}
    quantity = {c.name: c for c in order_lines.columns}["quantity"]
    assert quantity.source_name == "QTY" and quantity.data_type == "int"
