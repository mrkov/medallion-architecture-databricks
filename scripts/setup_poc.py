"""One setup command: check authentication, initialize without watchers, then enable refresh.

Run from the checkout: uv run python scripts/setup_poc.py
This invokes the existing Databricks bundle and keeps its resource identities.
"""

import argparse
import json
import shutil
import subprocess
import sys
import time

from generate_bundle_resources import ROOT, write_resources

from medallion_poc.contracts import load_contract_catalog


class Databricks:
    def __init__(self, args):
        self.profile = ["--profile", args.profile]
        self.bundle_flags = [
            *self.profile,
            "-t",
            args.target,
            "--var",
            "catalog=" + args.catalog,
            "--var",
            "volume_name=" + args.volume_name,
            "--var",
            "informational_keys=" + args.informational_keys,
        ]

    def call(self, *command, capture=False):
        flags = self.bundle_flags if command[0] == "bundle" else self.profile
        result = subprocess.run(
            ["databricks", *command, *flags],
            cwd=ROOT,
            text=True,
            stdout=subprocess.PIPE if capture else None,
            check=True,
        )
        return json.loads(result.stdout) if capture else None


def listed_records(response, field):
    """CLI list commands may flatten an API response into a JSON array."""
    records = response.get(field, []) if isinstance(response, dict) else response
    if not isinstance(records, list) or any(not isinstance(row, dict) for row in records):
        raise ValueError(f"Unexpected CLI response for {field}; cannot safely determine whether runs are active")
    return records


def wait_until_idle(client, summary, timeout=1800):
    """Avoid initialization or removal of helper jobs while an existing run is active."""
    deadline = time.monotonic() + timeout
    resources = summary.get("resources", {})
    while True:
        active = []
        for name, job in resources.get("jobs", {}).items():
            if job.get("id"):
                response = client.call(
                    "jobs", "list-runs", "--job-id", str(job["id"]), "--active-only", "--output", "json", capture=True
                )
                if listed_records(response, "runs"):
                    active.append(name)
        for name, pipeline in resources.get("pipelines", {}).items():
            if pipeline.get("id"):
                response = client.call(
                    "pipelines",
                    "list-updates",
                    str(pipeline["id"]),
                    "--max-results",
                    "1",
                    "--output",
                    "json",
                    capture=True,
                )
                updates = listed_records(response, "updates")
                if updates and updates[0].get("state") not in {"COMPLETED", "FAILED", "CANCELED"}:
                    active.append(name)
        if not active:
            return
        if time.monotonic() >= deadline:
            raise RuntimeError("Existing runs did not finish: " + ", ".join(active))
        print("Waiting for existing runs: " + ", ".join(active), flush=True)
        time.sleep(15)


def setup(args, client):
    contracts = load_contract_catalog(ROOT / "contracts")
    print("1/4 Checking authentication and existing runs", flush=True)
    client.call("current-user", "me", "--output", "json", capture=True)
    # Include legacy helpers for discovery so an in-flight demo is also noticed.
    # Only the chosen resources below are deployed; no extra resources are created here.
    write_resources(contracts, demos=True, maintenance=True)
    try:
        summary = client.call("bundle", "summary", "--force-pull", "--output", "json", capture=True)
        wait_until_idle(client, summary)
    finally:
        write_resources(contracts, bootstrap=True, demos=args.demos, maintenance=args.upgrade)

    print("2/4 Deploying with table watchers removed and schedules paused", flush=True)
    client.call("bundle", "deploy", "--var", "gold_trigger_status=PAUSED", "--var", "platinum_trigger_status=PAUSED")
    # Catch a run started just before the schedules were paused.
    summary = client.call("bundle", "summary", "--force-pull", "--output", "json", capture=True)
    wait_until_idle(client, summary)
    print("3/4 Initializing Bronze → Silver → Gold → Platinum", flush=True)
    client.call("bundle", "run", "upgrade_poc" if args.upgrade else "setup_poc")
    # Never reach this step when initialization fails. Bootstrap YAML remains in
    # place so even a subsequent manual deploy cannot attach premature watchers.
    print("4/4 Enabling automatic downstream refresh", flush=True)
    write_resources(contracts, demos=args.demos)
    client.call(
        "bundle", "deploy", "--var", "gold_trigger_status=UNPAUSED", "--var", "platinum_trigger_status=UNPAUSED"
    )
    print("Ready. Run ingest_erp, ingest_crm or ingest_ads after new files arrive.")
    print("Gold and Marketing refresh automatically. Ordinary Platinum views read Gold directly.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--profile", default="medallion-poc")
    parser.add_argument("--target", default="dev")
    parser.add_argument("--catalog", default="main")
    parser.add_argument("--volume-name", default="landing")
    parser.add_argument("--informational-keys", choices=["true", "false"], default="true")
    parser.add_argument("--demos", action="store_true", help="Also deploy optional demonstration jobs")
    parser.add_argument(
        "--upgrade",
        action="store_true",
        help="For pre-binary-key deployments: rebuild only derived Gold/Platinum outputs",
    )
    args = parser.parse_args()
    if not shutil.which("databricks"):
        parser.error("Install the Databricks CLI first: https://docs.databricks.com/dev-tools/cli/install")
    try:
        setup(args, Databricks(args))
    except (subprocess.CalledProcessError, RuntimeError, ValueError) as exc:
        print(f"Setup stopped: {exc}\nResolve the reported error and rerun this same command.", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
