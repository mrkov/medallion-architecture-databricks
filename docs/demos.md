# Optional demos

Normal use needs only the five operational jobs. Add the examples to the **same bundle target** with:

```bash
uv run python scripts/setup_poc.py --profile medallion-poc --catalog main --demos
```

This preserves pipeline ownership and adds jobs tagged `poc_role=demo`; it does not create duplicate pipelines.
Use a separate catalog if you need to repeat a fixture demonstration from scratch.

| Job key | Demonstration | Prerequisite |
|---|---|---|
| `medallion_poc_demo` | ERP → CRM → Ads progressive enrichment | Initially empty source data; automatic refresh enabled |
| `key_handling_demo` | Missing IDs use UNKNOWN; present IDs match dimensions that arrive later | Its `O_KEY_*` sample IDs unused; automatic refresh enabled |
| `scd2_demo` | A customer moves country, then an older change arrives late | Its `C_SCD2` sample ID unused; automatic refresh enabled |
| `daily_gate_demo` | Wait for source completion, including loads with zero new rows | Pause automatic Gold refresh first |
| `refresh_gold_daily_commerce` | Completion check followed by the regular Gold refresh job | Successful receipts for each required source, date and load group |

Run one example:

```bash
databricks bundle run key_handling_demo --profile medallion-poc -t dev --var catalog=main
```

Replace the job key with the chosen example. The first three demos write immutable fixture files and
observe independent refresh. They preserve existing raw data and reject a complete replay of used sample IDs.
Use **Repair run** after a failed task. Fixtures remain in source ODCS; observations live in `demo/*.yaml`.

For the daily gate, after setup with `--demos`:

```bash
databricks bundle deploy --profile medallion-poc -t dev --var catalog=main --var gold_trigger_status=PAUSED
```

Let active Gold runs finish, then:

```bash
databricks bundle run daily_gate_demo --profile medallion-poc -t dev --var catalog=main
databricks bundle deploy --profile medallion-poc -t dev --var catalog=main --var gold_trigger_status=UNPAUSED
```

The gate demo verifies that missing Ads completion blocks refresh, then runs Ads and refreshes Gold.
It uses a separate load group and creates no new fixture files. This is a completion barrier, not a frozen
snapshot of Silver versions. See [the daily policy and limits](guide-alignment.md#daily-completion).

To remove the optional jobs, rerun setup without `--demos`. Only job definitions are removed; sample data,
tables and pipeline checkpoints are retained. For a contract edit, rerunning setup also republishes ordinary
Platinum views; three separate publication jobs are no longer needed in the default deployment.

Legacy upgrade/publication jobs can still be generated with `scripts/generate_bundle_resources.py --maintenance`
for targeted repairs. Routine setup uses `setup_poc`; `--upgrade` on the setup command temporarily includes
the old derived-schema migration job. Neither option creates new pipeline identities.
