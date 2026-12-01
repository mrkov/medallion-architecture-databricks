"""Last task of every job: copy what the pipelines just did into the ops schema.

Each pipeline writes an event log table (ops.event_log_<pipeline>). This task
reads the latest update of each pipeline the job ran and appends

    ops.run_log      one row per table:        status, rows written, rows dropped, duration
    ops.quality_log  one row per expectation:  rows passed, rows failed

so one query answers "what ran, did it work, how many rows, which rules failed".
The same facts are printed as JSON log lines in the task output.

It runs even when a pipeline task failed (run_if: ALL_DONE), so failures are logged too.
"""

import argparse
import sys

from pyspark.sql import SparkSession

RUN_LOG_DDL = """
CREATE TABLE IF NOT EXISTS {ops}.run_log (
  logged_at TIMESTAMP, job_name STRING, job_run_id STRING, pipeline_name STRING, update_id STRING,
  table_name STRING, status STRING, rows_written BIGINT, rows_dropped BIGINT,
  started_at TIMESTAMP, ended_at TIMESTAMP, duration_seconds BIGINT, error_message STRING
) COMMENT 'One row per table per pipeline update. Written by src/jobs/log_run.py.'
"""

QUALITY_LOG_DDL = """
CREATE TABLE IF NOT EXISTS {ops}.quality_log (
  logged_at TIMESTAMP, job_name STRING, job_run_id STRING, pipeline_name STRING, update_id STRING,
  table_name STRING, expectation STRING, rows_passed BIGINT, rows_failed BIGINT
) COMMENT 'One row per expectation per pipeline update. Written by src/jobs/log_run.py.'
"""

# The newest update in a pipeline's event log.
LATEST_UPDATE = """
SELECT origin.update_id AS update_id FROM {event_log}
WHERE event_type = 'create_update' ORDER BY timestamp DESC LIMIT 1
"""

# One row per table (flow): final status, row counts, timing, first error message.
TABLE_RUNS = """
SELECT
  origin.flow_name                                                              AS table_name,
  max_by(details:flow_progress.status::string, timestamp)                       AS status,
  -- appends report num_output_rows, AUTO CDC upserts report num_upserted_rows
  sum(coalesce(details:flow_progress.metrics.num_output_rows::bigint,
               details:flow_progress.metrics.num_upserted_rows::bigint, 0))     AS rows_written,
  sum(coalesce(details:flow_progress.data_quality.dropped_records::bigint, 0))  AS rows_dropped,
  min(timestamp)                                                                AS started_at,
  max(timestamp)                                                                AS ended_at,
  min_by(message, timestamp) FILTER (WHERE level = 'ERROR')                     AS error_message
FROM {event_log}
WHERE event_type = 'flow_progress' AND origin.update_id = '{update_id}'
  AND details:flow_progress.status IS NOT NULL   -- skip resource-metric events
GROUP BY origin.flow_name
"""

# One row per expectation: how many rows passed and failed.
EXPECTATION_RESULTS = """
SELECT
  expectation.dataset                  AS table_name,
  expectation.name                     AS expectation,
  sum(expectation.passed_records)      AS rows_passed,
  sum(expectation.failed_records)      AS rows_failed
FROM (
  SELECT explode(from_json(
    details:flow_progress.data_quality.expectations,
    'array<struct<name:string, dataset:string, passed_records:bigint, failed_records:bigint>>'
  )) AS expectation
  FROM {event_log}
  WHERE event_type = 'flow_progress' AND origin.update_id = '{update_id}'
)
GROUP BY expectation.dataset, expectation.name
"""


def main():
    args = parse_args()
    sys.path.insert(0, args.src_path)  # make `lakehouse` importable in the job task
    from lakehouse.logger import Logger

    spark = SparkSession.builder.getOrCreate()
    log = Logger("ops", job=args.job_name, job_run_id=args.job_run_id)
    ops = f"{args.catalog}.ops"

    spark.sql(RUN_LOG_DDL.format(ops=ops))
    spark.sql(QUALITY_LOG_DDL.format(ops=ops))

    for pipeline in args.pipelines:
        event_log = f"{ops}.event_log_{pipeline}"
        if not spark.catalog.tableExists(event_log):
            log.warning("pipeline has not run yet, nothing to log", pipeline=pipeline)
            continue

        update_id = spark.sql(LATEST_UPDATE.format(event_log=event_log)).first()["update_id"]
        run_columns = [
            "current_timestamp() AS logged_at",
            f"'{args.job_name}' AS job_name",
            f"'{args.job_run_id}' AS job_run_id",
            f"'{pipeline}' AS pipeline_name",
            f"'{update_id}' AS update_id",
        ]

        table_runs = spark.sql(TABLE_RUNS.format(event_log=event_log, update_id=update_id))
        table_runs.selectExpr(
            *run_columns,
            "table_name", "status", "rows_written", "rows_dropped", "started_at", "ended_at",
            "timestampdiff(SECOND, started_at, ended_at) AS duration_seconds", "error_message",
        ).write.mode("append").saveAsTable(f"{ops}.run_log")

        expectation_results = spark.sql(EXPECTATION_RESULTS.format(event_log=event_log, update_id=update_id))
        expectation_results.selectExpr(
            *run_columns,
            "table_name", "expectation", "rows_passed", "rows_failed",
        ).write.mode("append").saveAsTable(f"{ops}.quality_log")

        for row in table_runs.collect():
            emit = log.error if row["status"] == "FAILED" else log.info
            emit("table run", pipeline=pipeline, update_id=update_id, **row.asDict())
        for row in expectation_results.collect():
            emit = log.warning if row["rows_failed"] else log.info
            emit("expectation result", pipeline=pipeline, update_id=update_id, **row.asDict())


def parse_args():
    parser = argparse.ArgumentParser()
    parser.add_argument("--src-path", required=True, help="Workspace path of the bundle's src folder")
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--job-name", required=True)
    parser.add_argument("--job-run-id", required=True)
    parser.add_argument("--pipelines", nargs="+", required=True, help="Pipeline names, e.g. ingest_bronze_erp")
    return parser.parse_args()


if __name__ == "__main__":
    main()
