"""Generated landing files must survive the real contract-defined Silver transforms."""

import csv
import importlib
from datetime import datetime

import pytest
import yaml

from medallion_poc.execution import accepted_silver, evaluate_silver


@pytest.fixture
def generator(repository_root, monkeypatch):
    monkeypatch.syspath_prepend(str(repository_root / "scripts"))
    return importlib.import_module("generate_data")


def test_generated_sources_join_and_pass_silver(generator, repository_root, tmp_path, contracts, spark):
    generated = {}
    for source in ("erp", "crm", "ads"):
        paths = generator.generate(repository_root / f"contracts/source/{source}.odcs.yaml", tmp_path, 3, "test")
        for path in paths:
            with path.open() as handle:
                reader = csv.DictReader(handle)
                interface = contracts.sources[path.parent.name]
                assert reader.fieldnames == list(interface.columns)
                records = list(reader)
            assert len(records) == 3
            generated[interface.object_name] = records
            data = [(*r.values(), datetime(2026, 10, 1), str(path), source, "test") for r in records]
            schema = interface.spark_schema + (
                ", _ingested_at TIMESTAMP, _source_file STRING, _source_system STRING, _batch_id STRING"
            )
            spark.createDataFrame(data, schema).createOrReplaceTempView("generated_raw")
            obj = contracts.objects[f"silver.{interface.object_name}"]
            clean = accepted_silver(evaluate_silver(spark, obj, lambda _: "generated_raw"), obj)
            assert clean.count() == 3, interface.object_name
    for index in range(3):
        rows = {name: records[index] for name, records in generated.items()}
        assert rows['erp_customers']['customer_id'] == rows['crm_contacts']['erp_customer_id']
        assert rows['erp_orders']['customer_id'] == rows['erp_customers']['customer_id']
        assert rows['erp_order_lines']['order_id'] == rows['erp_orders']['order_id']
        assert rows['erp_order_lines']['product_id'] == rows['erp_products']['product_id']
        assert rows['erp_orders']['campaign_code'] == rows['ads_campaigns']['campaign_code']
        assert rows['ads_spend']['campaign_code'] == rows['ads_campaigns']['campaign_code']


def test_selection_overwrite_and_new_batches(generator, repository_root, tmp_path):
    contract = repository_root / "contracts/source/erp.odcs.yaml"
    paths = generator.generate(contract, tmp_path, batch="one", table="erp_orders")
    assert len(paths) == 1
    original = paths[0].read_bytes()
    with pytest.raises(FileExistsError):
        generator.generate(contract, tmp_path, batch="one", table="erp_orders")
    assert paths[0].read_bytes() == original
    other = generator.generate(contract, tmp_path, batch="two", table="erp_orders")
    assert other[0].read_bytes() != original


@pytest.mark.parametrize('kwargs', [{'rows': 0}, {'batch': '../bad'}, {'table': 'missing'}])
def test_invalid_options_write_nothing(generator, repository_root, tmp_path, kwargs):
    with pytest.raises(ValueError):
        generator.generate(repository_root / "contracts/source/erp.odcs.yaml", tmp_path, **kwargs)
    assert not list(tmp_path.iterdir())


def test_contract_controls_values_and_missing_templates_fail(generator, repository_root, tmp_path):
    contract = yaml.safe_load((repository_root / "contracts/source/crm.odcs.yaml").read_text())
    config = contract['schema'][0]['customProperties'][0]['value']
    config['synthetic_row']['acquisition_channel'] = 'Contract chosen value'
    path = tmp_path / 'contract.yaml'
    path.write_text(yaml.safe_dump(contract))
    files = generator.generate(path, tmp_path / 'output', rows=1)
    assert 'Contract chosen value' in files[0].read_text()
    del config['synthetic_row']['email']
    path.write_text(yaml.safe_dump(contract))
    with pytest.raises(ValueError, match='exactly the contracted columns'):
        generator.generate(path, tmp_path / 'invalid')
    assert not (tmp_path / 'invalid').exists()
