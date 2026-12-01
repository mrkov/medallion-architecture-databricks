"""Read an ODCS v3.2.0 data contract into three small dataclasses.

    Contract  -> one source system  (contracts/<source>.odcs.yaml)
    Table     -> one entry of the contract's `schema` list
    Column    -> one entry of a table's `properties` list

Only the fields the pipelines actually use are picked out; everything else in
the YAML (servers, descriptions of purpose, ...) is documentation.
"""

from dataclasses import dataclass, field
from pathlib import Path

import yaml

SUPPORTED_API_VERSION = "v3.2.0"


@dataclass(frozen=True)
class Column:
    name: str                    # silver column name          (ODCS: name)
    source_name: str             # column name in the file     (ODCS: transformSourceObjects[0])
    data_type: str               # silver Spark SQL type       (ODCS: physicalType)
    description: str = ""
    required: bool = False       # NULL -> row is dropped      (ODCS: required)
    primary_key_position: int | None = None                  # (ODCS: primaryKey / primaryKeyPosition)
    source_format: str | None = None      # date/timestamp parse pattern  (ODCS: logicalTypeOptions.format)
    transform_logic: str | None = None    # SQL over source columns       (ODCS: transformLogic)
    allowed_values: tuple[str, ...] = ()  #                               (ODCS: enum)
    quality: tuple[dict, ...] = ()        # raw ODCS quality rules, interpreted in quality.py


@dataclass(frozen=True)
class Table:
    name: str
    description: str
    columns: tuple[Column, ...]
    landing_path: str            # folder below the source's landing volume
    landing_format: str          # csv | json | parquet | ...
    landing_options: dict = field(default_factory=dict)
    sequence_by: str = "_ingested_at"   # newest row per primary key wins

    @property
    def primary_keys(self) -> list[str]:
        keyed = [c for c in self.columns if c.primary_key_position is not None]
        return [c.name for c in sorted(keyed, key=lambda c: c.primary_key_position)]


@dataclass(frozen=True)
class Contract:
    id: str
    source: str                  # erp | crm | ads ...  (ODCS: name)
    version: str
    tables: tuple[Table, ...]

    @property
    def bronze_schema(self) -> str:
        return f"bronze_{self.source}"

    @property
    def silver_schema(self) -> str:
        return f"silver_{self.source}"


def load(source: str, contracts_path: str) -> Contract:
    """Load contracts/<source>.odcs.yaml."""
    path = Path(contracts_path) / f"{source}.odcs.yaml"
    doc = yaml.safe_load(path.read_text())

    if doc.get("apiVersion") != SUPPORTED_API_VERSION:
        raise ValueError(f"{path.name}: expected apiVersion {SUPPORTED_API_VERSION}, got {doc.get('apiVersion')}")
    if doc.get("name") != source:
        raise ValueError(f"{path.name}: contract name '{doc.get('name')}' must equal the file's source '{source}'")

    return Contract(
        id=doc["id"],
        source=source,
        version=doc["version"],
        tables=tuple(_table(t, path.name) for t in doc["schema"]),
    )


def _table(doc: dict, file_name: str) -> Table:
    custom = _custom_properties(doc)
    if "landing" not in custom:
        raise ValueError(f"{file_name}: table '{doc['name']}' needs a 'landing' customProperty (path + format)")
    landing = custom["landing"]

    table = Table(
        name=doc["name"],
        description=doc.get("description", ""),
        columns=tuple(_column(c) for c in doc["properties"]),
        landing_path=landing["path"],
        landing_format=landing["format"],
        landing_options=landing.get("options", {}),
        sequence_by=custom.get("sequenceBy", "_ingested_at"),
    )
    if not table.primary_keys:
        raise ValueError(f"{file_name}: table '{table.name}' needs at least one primaryKey column (used for dedup)")
    return table


def _column(doc: dict) -> Column:
    position = None
    if doc.get("primaryKey"):
        position = doc.get("primaryKeyPosition", 1)

    return Column(
        name=doc["name"],
        source_name=(doc.get("transformSourceObjects") or [doc["name"]])[0],
        data_type=doc.get("physicalType", "string"),
        description=doc.get("description", ""),
        required=doc.get("required", False) or position is not None,
        primary_key_position=position,
        source_format=(doc.get("logicalTypeOptions") or {}).get("format"),
        transform_logic=doc.get("transformLogic"),
        allowed_values=tuple(str(e["value"]) for e in doc.get("enum", [])),
        quality=tuple(doc.get("quality", [])),
    )


def _custom_properties(doc: dict) -> dict:
    """ODCS stores extensions as a list of {property, value}; turn it into a dict."""
    return {p["property"]: p["value"] for p in doc.get("customProperties", [])}
