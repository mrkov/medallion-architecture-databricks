"""The bundle follows the naming convention and gold triggers match the SQL."""

import re

import pytest
import yaml
from conftest import ROOT

RESOURCES = {}
for file in sorted((ROOT / "resources").glob("*.yml")):
    for kind, items in yaml.safe_load(file.read_text())["resources"].items():
        RESOURCES.setdefault(kind, {}).update(items)

GOLD_DOMAINS = sorted(p.name for p in (ROOT / "src" / "gold").iterdir() if p.is_dir())
PIPELINE_NAME = re.compile(r"^(ingest_bronze_[a-z0-9]+|pl_silver_[a-z0-9]+|pl_gold_[a-z0-9]+)$")
JOB_NAME = re.compile(r"^(job_load_[a-z0-9]+|job_gold_[a-z0-9]+)$")


def test_pipeline_and_job_names_follow_the_convention():
    for kind, pattern in [("pipelines", PIPELINE_NAME), ("jobs", JOB_NAME)]:
        for key, resource in RESOURCES[kind].items():
            assert pattern.match(key), f"{kind}.{key} breaks the naming convention"
            assert resource["name"] == f"[${{bundle.target}}] {key}"


def test_every_pipeline_publishes_its_event_log_to_ops():
    for key, pipeline in RESOURCES["pipelines"].items():
        assert pipeline["event_log"]["name"] == f"event_log_{key}"


def upstream_tables(domain: str) -> set[str]:
    """Tables the domain's SQL reads from other schemas (silver_* or another gold_*)."""
    sql = "\n".join(re.sub(r"--.*", "", f.read_text()) for f in (ROOT / "src" / "gold" / domain).glob("*.sql"))
    references = set(re.findall(r"\b((?:silver|gold)_\w+\.\w+)\b", sql))
    return {r for r in references if not r.startswith(f"gold_{domain}.")}


@pytest.mark.parametrize("domain", GOLD_DOMAINS)
def test_gold_job_is_triggered_by_exactly_the_tables_its_sql_reads(domain):
    trigger = RESOURCES["jobs"][f"job_gold_{domain}"]["trigger"]["table_update"]
    triggered_by = {name.removeprefix("${var.catalog}.") for name in trigger["table_names"]}
    assert triggered_by == upstream_tables(domain)


@pytest.mark.parametrize("domain", GOLD_DOMAINS)
def test_gold_sql_file_name_matches_the_object_it_creates(domain):
    for file in (ROOT / "src" / "gold" / domain).glob("*.sql"):
        created = re.search(r"CREATE (?:OR REFRESH )?(?:MATERIALIZED VIEW|STREAMING TABLE|VIEW) (\w+)", file.read_text())
        assert created and created.group(1) == file.stem, f"{file.name} must create `{file.stem}`"
