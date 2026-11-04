"""ERP: read Bronze, clean/cast fields, quarantine invalid rows, deduplicate.

Read the actual expressions in contracts/silver/erp.odcs.yaml:
transformLogic defines each field; primaryKey/order_by define the latest valid row.
"""
# ruff: noqa: E402

from __future__ import annotations

# Lakeflow can evaluate source without __file__. The bundle supplies the deployed root.
import sys
from pathlib import Path

from pyspark.sql import SparkSession

active_spark = SparkSession.getActiveSession()
if active_spark is None:
    raise RuntimeError("An active Spark session is required")
bundle_root = active_spark.conf.get("poc.bundle_root", "")
if not bundle_root or not Path(bundle_root).is_absolute():
    raise RuntimeError("Redeploy the bundle to configure poc.bundle_root as an absolute workspace path")
for directory in ("src", "src/pipelines"):
    import_path = str(Path(bundle_root) / directory)
    if import_path not in sys.path:
        sys.path.insert(0, import_path)

from pipeline_common import register_silver

register_silver("erp")
