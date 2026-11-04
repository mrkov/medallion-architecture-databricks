"""The setup entry point owns safe deployment ordering; no Databricks credentials needed here."""

import importlib
import shutil
import subprocess
from types import SimpleNamespace

import pytest
import yaml


@pytest.fixture
def setup_module(repository_root, tmp_path, monkeypatch):
    monkeypatch.syspath_prepend(str(repository_root / "scripts"))
    module = importlib.import_module("setup_poc")
    generator = importlib.import_module("generate_bundle_resources")
    for directory in ("contracts", "demo"):
        shutil.copytree(repository_root / directory, tmp_path / directory)
    (tmp_path / "resources").mkdir()
    monkeypatch.setattr(module, "ROOT", tmp_path)
    monkeypatch.setattr(generator, "ROOT", tmp_path)
    return module


class FakeDatabricks:
    def __init__(self, root, fail_run=False):
        self.root = root
        self.fail_run = fail_run
        self.commands = []
        self.deployments = []

    def call(self, *command, capture=False):
        self.commands.append(command)
        if command[:2] == ("bundle", "summary"):
            # A fresh bundle has no deployed identifiers yet.
            return {"resources": {"jobs": {}, "pipelines": {}}}
        if command[:2] == ("bundle", "deploy"):
            self.deployments.append(yaml.safe_load((self.root / "resources/medallion_poc.yml").read_text()))
        if command[:2] == ("bundle", "run") and self.fail_run:
            raise subprocess.CalledProcessError(1, command)
        return {}


@pytest.mark.parametrize("demos", [False, True])
def test_setup_initializes_without_watchers_before_enabling_refresh(setup_module, demos):
    client = FakeDatabricks(setup_module.ROOT)
    setup_module.setup(SimpleNamespace(demos=demos, upgrade=False), client)
    first, final = [d["resources"] for d in client.deployments]
    assert all("trigger" not in job for job in first["jobs"].values())
    assert "trigger" in final["jobs"]["refresh_gold"]
    assert "trigger" in final["jobs"]["refresh_platinum_marketing"]
    assert first["pipelines"] == final["pipelines"]
    assert ("key_handling_demo" in final["jobs"]) == demos
    assert ("bundle", "run", "setup_poc") in client.commands
    assert len(final["jobs"]) == (11 if demos else 6)


def test_failed_initialization_leaves_bootstrap_configuration_and_never_enables_triggers(setup_module):
    client = FakeDatabricks(setup_module.ROOT, fail_run=True)
    with pytest.raises(subprocess.CalledProcessError):
        setup_module.setup(SimpleNamespace(demos=False, upgrade=False), client)
    assert len(client.deployments) == 1
    retained = yaml.safe_load((setup_module.ROOT / "resources/medallion_poc.yml").read_text())
    assert all("trigger" not in job for job in retained["resources"]["jobs"].values())
    assert not any("gold_trigger_status=UNPAUSED" in cmd for cmd in client.commands)


def test_upgrade_is_explicit_and_never_full_refreshes_sources(setup_module):
    client = FakeDatabricks(setup_module.ROOT)
    setup_module.setup(SimpleNamespace(demos=False, upgrade=True), client)
    jobs = client.deployments[0]["resources"]["jobs"]
    assert ("bundle", "run", "upgrade_poc") in client.commands
    for task in jobs["upgrade_poc"]["tasks"]:
        if "pipeline_task" in task:
            pipeline = task["pipeline_task"]
            assert bool(pipeline.get("full_refresh")) == ("_source_pipeline" not in pipeline["pipeline_id"])
    assert "upgrade_poc" not in client.deployments[1]["resources"]["jobs"]


@pytest.mark.parametrize("job_array", [False, True])
@pytest.mark.parametrize("pipeline_array", [False, True])
def test_setup_waits_for_active_jobs_and_direct_pipeline_updates(setup_module, monkeypatch, job_array, pipeline_array):
    class ActiveClient:
        rounds = 0

        def call(self, *command, capture=False):
            if command[0] == "jobs":
                runs = [{"run_id": 10}] if self.rounds == 0 else []
                return runs if job_array else {"runs": runs}
            self.rounds += 1
            updates = [{"state": "RUNNING" if self.rounds == 1 else "COMPLETED"}]
            return updates if pipeline_array else {"updates": updates}

    sleeps = []
    monkeypatch.setattr(setup_module.time, "sleep", sleeps.append)
    summary = {"resources": {"jobs": {"ingest_erp": {"id": "1"}}, "pipelines": {"erp": {"id": "2"}}}}
    setup_module.wait_until_idle(ActiveClient(), summary)
    assert sleeps == [15]


@pytest.mark.parametrize("response", [None, "invalid", {"runs": None}, ["invalid"]])
def test_invalid_list_responses_fail_instead_of_treating_runs_as_idle(setup_module, response):
    with pytest.raises(ValueError, match="cannot safely determine"):
        setup_module.listed_records(response, "runs")


def test_cli_arguments_use_the_same_profile_target_and_catalog(setup_module, monkeypatch):
    commands = []

    def run(command, **kwargs):
        commands.append(command)
        assert kwargs["check"]
        return SimpleNamespace(stdout='{"resources": {}}')

    monkeypatch.setattr(setup_module.subprocess, "run", run)
    client = setup_module.Databricks(
        SimpleNamespace(
            profile="chosen-profile",
            target="dev",
            catalog="isolated",
            volume_name="landing",
            informational_keys="false",
        )
    )
    client.call("bundle", "summary", "--output", "json", capture=True)
    client.call("current-user", "me", "--output", "json", capture=True)
    assert "catalog=isolated" in commands[0]
    assert "informational_keys=false" in commands[0]
    assert commands[0][-1] == "informational_keys=false"
    assert commands[1] == ["databricks", "current-user", "me", "--output", "json", "--profile", "chosen-profile"]
