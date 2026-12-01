"""Turn the contract's quality statements into pipeline expectations.

An expectation is a name plus a row-level SQL condition. Two outcomes:

    drop - rows that fail are removed from silver (and counted)
    warn - rows that fail are kept (and counted)

What in the contract produces what:

    required: true / primaryKey           -> drop   <column> IS NOT NULL
    physicalType other than string        -> warn   value could be cast to the type
    enum: [...]                           -> warn   value is one of the allowed values
    quality rule, type custom,            -> drop   if severity is `error`
      engine lakeflow                     -> warn   otherwise

Other ODCS quality rule types (text, sql, library) are documentation here.
All counts end up in the pipeline event log and in ops.quality_log.
"""

from dataclasses import dataclass, field

from lakehouse.contract import Table

ENGINE = "lakeflow"


@dataclass
class Expectations:
    drop: dict[str, str] = field(default_factory=dict)
    warn: dict[str, str] = field(default_factory=dict)


def from_contract(table: Table) -> Expectations:
    expectations = Expectations()

    for column in table.columns:
        if column.required:
            expectations.drop[f"{column.name}_is_present"] = f"`{column.name}` IS NOT NULL"

        if column.data_type.lower() != "string":
            expectations.warn[f"{column.name}_has_valid_type"] = (
                f"NOT array_contains(_cast_errors, '{column.name}')"
            )

        if column.allowed_values:
            values = ", ".join("'" + v.replace("'", "\\'") + "'" for v in column.allowed_values)
            expectations.warn[f"{column.name}_is_allowed_value"] = (
                f"`{column.name}` IS NULL OR `{column.name}` IN ({values})"
            )

        for rule in column.quality:
            if rule.get("type") == "custom" and rule.get("engine") == ENGINE:
                target = expectations.drop if rule.get("severity") == "error" else expectations.warn
                target[rule["name"]] = rule["implementation"]

    return expectations
