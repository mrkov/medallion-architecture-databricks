"""CRM: append arriving CSV files to Bronze, preserving raw strings.

Columns and file interfaces: contracts/source/crm.odcs.yaml.
The shared reader uses Auto Loader and adds ingestion timestamp/file metadata.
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

from pipeline_common import register_bronze

register_bronze("crm")
