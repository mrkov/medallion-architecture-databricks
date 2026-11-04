"""Generate local landing CSVs from source ODCS synthetic_row templates."""

import argparse
import csv
import re
import sys
from pathlib import Path
from string import Formatter
from uuid import uuid4

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from open_data_contract_standard.model import OpenDataContractStandard  # noqa: E402

from medallion_poc.contracts import source_interfaces  # noqa: E402
from medallion_poc.execution import settings  # noqa: E402


def generate(contract_path, output, rows=10, batch=None, table=None):
    """Return created paths; never upload files or overwrite an existing batch."""
    if rows < 1:
        raise ValueError("rows must be positive")
    batch = batch or uuid4().hex[:12]
    if not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", batch):
        raise ValueError("batch must contain 1–64 letters, digits, underscores or hyphens")
    # IDs are normalized to upper case in Silver; normalize here too.
    batch = batch.upper()
    model = OpenDataContractStandard.from_file(str(contract_path))
    contract = model.model_dump(by_alias=True, exclude_unset=True)
    interfaces = source_interfaces(contract)
    selected = [source for source in interfaces if table is None or source.object_name == table]
    if not selected:
        raise ValueError(f"No source table matches {table!r}")
    objects = {obj["name"]: obj for obj in contract["schema"]}
    plans = []
    for source in selected:
        obj = objects[source.object_name]
        template = settings(obj).get("synthetic_row")
        if not isinstance(template, dict) or set(template) != set(source.columns):
            raise ValueError(f"{source.object_name}: poc.synthetic_row must define exactly the contracted columns")
        for value in template.values():
            if not isinstance(value, str):
                raise ValueError("synthetic_row values must be quoted strings")
            for _, field, spec, conversion in Formatter().parse(value):
                if field is not None and (field not in {"batch", "row"} or spec or conversion):
                    raise ValueError("Only {batch} and {row} placeholders are supported")
        primary = [prop["name"] for prop in obj["properties"] if prop.get("primaryKey")]
        if not primary or not any("{row}" in template[key] for key in primary):
            raise ValueError(f"{source.object_name}: a primary key template must include {{row}}")
        for prop in obj["properties"]:
            if prop.get("required") and not template[prop["name"]].strip():
                raise ValueError(f"{source.object_name}.{prop['name']}: required value is empty")
        path = Path(output) / source.source_system / source.object_name / f"{batch}.csv"
        if path.exists():
            raise FileExistsError(f"Refusing to overwrite {path}; choose a new --batch")
        plans.append((path, source.columns, template))
    # Validate every selected object before creating any files.
    for path, columns, template in plans:
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("x", newline="", encoding="utf-8") as handle:
            writer = csv.DictWriter(handle, fieldnames=columns, lineterminator="\n")
            writer.writeheader()
            for row in range(1, rows + 1):
                writer.writerow({column: template[column].format(batch=batch, row=row) for column in columns})
    return [path for path, _, _ in plans]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("contract", type=Path, help="Source ODCS YAML path")
    parser.add_argument("--rows", type=int, default=10, help="Rows per table (default: 10)")
    parser.add_argument("--batch", help="Use the same batch and row count across sources for matching IDs")
    parser.add_argument("--table", help="Generate only this table; by default generate every table in the contract")
    parser.add_argument("--output", type=Path, default=Path("generated"))
    args = parser.parse_args()
    try:
        paths = generate(args.contract, args.output, args.rows, args.batch, args.table)
    except (ValueError, OSError) as error:
        parser.exit(1, f"Error: {error}\n")
    for path in paths:
        print(f"{path} ({args.rows} rows)")
    print("Local files only. Upload each CSV to its table's landing folder, then run that source's ingestion job.")


if __name__ == "__main__":
    main()
