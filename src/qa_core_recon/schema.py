"""Compare source and target column schemas, including columns not in the spec.

The comparison uses the file or table schema, before amount columns are recast
to ``decimal(38, scale)``. A column only on one side is a mismatch. A type or
nullability change is a mismatch, except when one side is a string and the
other is a type this tool already parses (a raw CSV column against a typed
Parquet or Iceberg column). Those pairs are listed as aligned and do not fail
the check. Named columns that are missing entirely are still a
``unmapped-column`` refusal, before any check runs.
"""

from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql import DataFrame

# Spark simpleString names that a string column can be parsed into, matching
# qa_core_recon.alignment._parsable.
_PARSABLE_TYPES = frozenset(
    {
        "tinyint",
        "smallint",
        "int",
        "bigint",
        "date",
        "timestamp",
        "timestamp_ntz",
        "boolean",
        "float",
        "double",
    }
)


@dataclass(frozen=True)
class ColumnSchema:
    """One column in a file or table schema."""

    name: str
    type: str
    nullable: bool


def describe_schema(frame: DataFrame) -> tuple[ColumnSchema, ...]:
    """Return the frame's fields, first occurrence of each name."""
    fields: list[ColumnSchema] = []
    seen: set[str] = set()
    for field in frame.schema.fields:
        if field.name in seen:
            continue
        seen.add(field.name)
        fields.append(
            ColumnSchema(
                name=field.name,
                type=field.dataType.simpleString(),
                nullable=field.nullable,
            )
        )
    return tuple(fields)


def is_parsable_type(type_name: str) -> bool:
    """True when a string column can be parsed into this Spark type name."""
    return type_name in _PARSABLE_TYPES or type_name.startswith("decimal(")


def is_aligned_pair(source_type: str, target_type: str) -> bool:
    """True when one side is string and the other is a parsable typed column."""
    if source_type == "string" and is_parsable_type(target_type):
        return True
    if target_type == "string" and is_parsable_type(source_type):
        return True
    return False


def _column_ref(column: ColumnSchema) -> dict:
    return {"column": column.name, "nullable": column.nullable, "type": column.type}


def _type_pair(source: ColumnSchema, target: ColumnSchema) -> dict:
    return {
        "column": source.name,
        "source_nullable": source.nullable,
        "source_type": source.type,
        "target_nullable": target.nullable,
        "target_type": target.type,
    }


def compare_schemas(source: tuple[ColumnSchema, ...], target: tuple[ColumnSchema, ...]) -> dict:
    """Return the schema check object: name, status, and details."""
    source_by_name = {column.name: column for column in source}
    target_by_name = {column.name: column for column in target}
    source_only = [
        _column_ref(source_by_name[name])
        for name in sorted(source_by_name.keys() - target_by_name.keys())
    ]
    target_only = [
        _column_ref(target_by_name[name])
        for name in sorted(target_by_name.keys() - source_by_name.keys())
    ]
    type_changes: list[dict] = []
    aligned: list[dict] = []
    for name in sorted(source_by_name.keys() & target_by_name.keys()):
        left = source_by_name[name]
        right = target_by_name[name]
        if left.type == right.type and left.nullable == right.nullable:
            continue
        record = _type_pair(left, right)
        if left.type != right.type and is_aligned_pair(left.type, right.type):
            aligned.append(record)
        else:
            type_changes.append(record)
    mismatch = bool(source_only or target_only or type_changes)
    return {
        "name": "schema",
        "status": "mismatch" if mismatch else "match",
        "details": {
            "aligned": aligned,
            "source_columns": [column.name for column in source],
            "source_only": source_only,
            "target_columns": [column.name for column in target],
            "target_only": target_only,
            "type_changes": type_changes,
        },
    }
