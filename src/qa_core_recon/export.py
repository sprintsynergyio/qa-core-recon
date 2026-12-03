"""Write every mismatch to files beside the report.

``report.json`` keeps at most ``example_limit`` examples per list. When a spec
sets ``export``, ``run`` also writes three files with every row:

- ``missing.<ext>``: one row per key present in the source and absent from
  the target. The columns are the spec keys, with the source values.
- ``extra.<ext>``: one row per key present in the target and absent from the
  source. The columns are the spec keys, with the target values.
- ``changed.<ext>``: one row per changed key and column. The columns are the
  spec keys (source values), then ``column``, ``source_value``, and
  ``target_value``.

Rows follow the same rules as the key diff: null keys are excluded and a
duplicated key is compared once, through its smallest row hash. Rows are
sorted by key with nulls first (source key for missing and changed rows,
target key for extra rows), then by column name in ``changed``.

Values are written by Spark. Timestamps are the same UTC text as the report
examples. ``source_value`` and ``target_value`` are Spark's string form of the
compared value, so a float or a binary value can be spelled differently than
in ``report.json``. In CSV a null is an empty field and an empty string is
``""``. CSV is UTF-8 with a header row, LF line ends, and double quotes
escaped by doubling them.

The files are written by Spark into a staging directory and then moved under
``<out>/mismatches/`` when the report is published. A key column named
``column``, ``source_value``, or ``target_value`` makes the fixed names gain a
leading underscore until they are unique.
"""

import shutil
import tempfile
from dataclasses import dataclass
from pathlib import Path

from pyspark.sql import Column, DataFrame
from pyspark.sql.functions import col, lit

EXPORT_DIRECTORY = "mismatches"
EXPORT_KINDS = ("missing", "extra", "changed")
_EXTENSIONS = {"csv": "csv", "parquet": "parquet"}


@dataclass(frozen=True)
class ExportedFile:
    name: str
    rows: int


def file_names(fmt: str) -> tuple[str, ...]:
    """Return the three export file names for ``fmt``."""
    ext = _EXTENSIONS[fmt]
    return tuple(f"{kind}.{ext}" for kind in EXPORT_KINDS)


def all_known_names() -> tuple[str, ...]:
    """Every file name this module can write, for any format."""
    return tuple(name for fmt in sorted(_EXTENSIONS) for name in file_names(fmt))


def new_staging_dir() -> Path:
    return Path(tempfile.mkdtemp(prefix="qa-core-recon-export-"))


def fixed_names(keys: list[str]) -> tuple[str, str, str]:
    """Return the names of the column, source_value, and target_value fields."""
    taken = set(keys)
    names = []
    for base in ("column", "source_value", "target_value"):
        name = base
        while name in taken:
            name = "_" + name
        taken.add(name)
        names.append(name)
    return names[0], names[1], names[2]


def write_frame(
    frame: DataFrame,
    order: list[Column],
    fmt: str,
    staging: Path,
    kind: str,
    *,
    keep: list[str],
) -> None:
    """Write ``frame`` sorted by ``order`` as one ``<kind>.<ext>`` file in ``staging``.

    Only the ``keep`` columns are written, in that order. The sort columns are
    dropped after the sort.
    """
    ext = _EXTENSIONS[fmt]
    spark_dir = staging / f".{kind}.spark"
    ordered = frame.orderBy(*order).select(*[col(_quote(name)) for name in keep]).coalesce(1)
    writer = ordered.write.mode("error")
    if fmt == "csv":
        writer = (
            writer.option("header", "true")
            .option("quote", '"')
            .option("escape", '"')
            .option("encoding", "UTF-8")
            .option("lineSep", "\n")
            .option("timestampFormat", "yyyy-MM-dd'T'HH:mm:ss.SSSSSSXXX")
            .csv(str(spark_dir))
        )
    else:
        writer.parquet(str(spark_dir))
    parts = sorted(
        child for child in spark_dir.iterdir() if child.name.startswith("part-") and child.is_file()
    )
    final = staging / f"{kind}.{ext}"
    if len(parts) == 1:
        shutil.move(str(parts[0]), str(final))
    elif not parts and fmt == "csv":
        # An empty frame can write no part file. The header still exists.
        final.write_text(_csv_header(keep), encoding="utf-8")
    else:
        raise RuntimeError(f"expected one {kind} export file, found {len(parts)}")
    shutil.rmtree(spark_dir, ignore_errors=True)


def _csv_header(names: list[str]) -> str:
    import csv
    import io

    buffer = io.StringIO()
    csv.writer(buffer, lineterminator="\n").writerow(names)
    return buffer.getvalue()


def key_select(names: tuple[str, ...], keys: list[str]) -> list[Column]:
    return [col(_quote(name)).alias(key) for name, key in zip(names, keys, strict=True)]


def as_text(name: str) -> Column:
    return col(_quote(name)).cast("string")


def literal(value: str) -> Column:
    return lit(value)


def move_into(staging: Path, out: Path, fmt: str) -> Path:
    """Move the staged files to ``<out>/mismatches`` and return that directory."""
    target = out / EXPORT_DIRECTORY
    target.mkdir(exist_ok=True)
    remove_known(target)
    for name in file_names(fmt):
        shutil.move(str(staging / name), str(target / name))
    shutil.rmtree(staging, ignore_errors=True)
    return target


def remove_known(directory: Path) -> None:
    """Remove export files this tool wrote. Other files stay."""
    if not directory.is_dir() or directory.is_symlink():
        return
    for name in all_known_names():
        path = directory / name
        if path.is_symlink() or not path.is_file():
            continue
        path.unlink(missing_ok=True)


def remove_previous(out: Path) -> None:
    """Remove a previous export and its directory when nothing else is in it."""
    directory = out / EXPORT_DIRECTORY
    remove_known(directory)
    if directory.is_dir() and not directory.is_symlink():
        try:
            directory.rmdir()
        except OSError:
            pass


def _quote(name: str) -> str:
    return "`" + name.replace("`", "``") + "`"
