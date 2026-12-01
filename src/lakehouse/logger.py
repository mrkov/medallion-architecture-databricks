"""One logger for every layer: a JSON object per line, easy to search.

    log = Logger("silver", source="erp", contract_version="1.0.0")
    log.info("table defined", table="customers", keys=["customer_id"])

    {"ts": "...", "level": "INFO", "layer": "silver", "source": "erp",
     "contract_version": "1.0.0", "message": "table defined",
     "table": "customers", "keys": ["customer_id"]}

Where the lines go: job task output and pipeline driver logs. Row counts and
data quality results are not logged by hand - Lakeflow records them in the
pipeline event log, and src/jobs/log_run.py copies them into the ops schema.
"""

import json
import logging
import sys
from datetime import UTC, datetime


class Logger:
    def __init__(self, layer: str, **context):
        self.layer = layer
        self.context = context
        self._logger = logging.getLogger(f"lakehouse.{layer}")
        if not self._logger.handlers:
            handler = logging.StreamHandler(sys.stdout)
            handler.setFormatter(logging.Formatter("%(message)s"))
            self._logger.addHandler(handler)
            self._logger.setLevel(logging.INFO)
            self._logger.propagate = False

    def info(self, message: str, **fields):
        self._log(logging.INFO, message, fields)

    def warning(self, message: str, **fields):
        self._log(logging.WARNING, message, fields)

    def error(self, message: str, **fields):
        self._log(logging.ERROR, message, fields)

    def _log(self, level: int, message: str, fields: dict):
        record = {
            "ts": datetime.now(UTC).isoformat(timespec="seconds"),
            "level": logging.getLevelName(level),
            "layer": self.layer,
            **self.context,
            "message": message,
            **fields,
        }
        self._logger.log(level, json.dumps(record, default=str))
