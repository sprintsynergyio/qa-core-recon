"""Align source and target columns before the key diff joins or hashes them.

Spark's own join casts a string key ``01`` to the long ``1``. That is a false
match. This module gives every key a string join key, and every compared
column a canonical token, using the rules below. Schemas are read on the
driver. Values stay in Spark.

* Integer and decimal columns compare by numeric value. Both tokens use the
  decimal payload, so ``1`` and ``1.00`` match.
* A string paired with a typed column is parsed with ``try_cast``. A non-null
  string that does not parse becomes an ``invalid:`` token, not null, so the
  row is changed. Decimal strings that would have to be rounded do not parse.
  Date strings must already be ``YYYY-MM-DD``.
* Key columns use a lossless parse. The raw string, with no trim, must equal
  one canonical rendering of the typed value. An integer renders as its
  digits (``1``, not ``01`` or `` 1``). A decimal renders at the column
  scale with :func:`qa_core_recon.hashing.plain_decimal_text` (``1.00`` for
  ``decimal(10,2)``, ``0.0000000000`` for scale 10), never an exponent.
  A boolean key is exactly ``true`` or ``false``. A timestamp key is the
  UTC text used by the row hash. A timestamp without a time zone uses that
  text without the trailing ``Z``. A float or double key is not aligned
  with a string. Anything else stays unmatched.
* Compared columns keep a tolerant parse: surrounding spaces and equivalent
  spellings may match, and a non-null string that does not parse is changed.
* Any other pair, including float against double, is not given a new refusal
  code. The column is listed in ``type_mismatches`` and both sides are hashed
  as their string rendering.
* ``TimestampType`` is formatted with ``date_format`` under the UTC session
  before any Python code sees it. ``TimestampNTZType`` uses the same pattern
  on the stored wall time and is not shifted into the session zone.
"""

from dataclasses import dataclass
from decimal import Decimal

from pyspark.sql.column import Column
from pyspark.sql.functions import (
    col,
    concat,
    date_format,
    encode,
    expr,
    length,
    lit,
    trim,
    udf,
    when,
)
from pyspark.sql.types import (
    BinaryType,
    BooleanType,
    ByteType,
    DataType,
    DateType,
    DecimalType,
    DoubleType,
    FloatType,
    IntegerType,
    LongType,
    NullType,
    ShortType,
    StringType,
    TimestampNTZType,
    TimestampType,
)
from pyspark.sql.types import StringType as _StringType

from qa_core_recon.decimals import _AMOUNT_TEXT
from qa_core_recon.hashing import encode_value, plain_decimal_text, strict_decimal_payload

_INTEGER_TYPES = (ByteType, ShortType, IntegerType, LongType)
_TIMESTAMP_PATTERN = "yyyy-MM-dd'T'HH:mm:ss.SSSSSS'Z'"
# TimestampNTZ has no zone, so the key text omits the trailing Z.
_TIMESTAMP_NTZ_PATTERN = "yyyy-MM-dd'T'HH:mm:ss.SSSSSS"
# Fixed width of the zoned pattern. Every character is ASCII.
_TIMESTAMP_WIDTH = 27

# Wrapped in lambdas: PySpark 4 warns when a UDF function carries type hints
# that are not pandas types.
_ENCODE = udf(lambda value: encode_value(value), _StringType())


def _strict_decimal_udf(text, precision, scale):
    if text is None or precision is None or scale is None:
        return None
    return strict_decimal_payload(str(text), int(precision), int(scale))


def _amount_text_ok(text) -> bool:
    if text is None:
        return False
    return _AMOUNT_TEXT.fullmatch(str(text)) is not None


def _plain_decimal_udf(value, scale):
    if value is None or scale is None:
        return None
    number = value if isinstance(value, Decimal) else Decimal(str(value))
    return plain_decimal_text(number, int(scale))


_DECIMAL_PAYLOAD = udf(_strict_decimal_udf, _StringType())
_PLAIN_DECIMAL = udf(_plain_decimal_udf, _StringType())
_ASCII_AMOUNT = udf(lambda text: _amount_text_ok(text), BooleanType())


@dataclass(frozen=True)
class FieldPlan:
    """How one named field is aligned. Built from schemas only."""

    name: str
    role: str
    kind: str
    source_type: DataType
    target_type: DataType
    string_side: str | None = None

    @property
    def mismatch(self) -> dict | None:
        if self.kind != "render":
            return None
        return {
            "column": self.name,
            "role": self.role,
            "source_type": self.source_type.simpleString(),
            "target_type": self.target_type.simpleString(),
        }


def plan_fields(
    source_fields: dict[str, DataType], target_fields: dict[str, DataType], names, role: str
):
    """Return one plan per name, in the given order."""
    plans = []
    for name in names:
        plans.append(_plan(name, role, source_fields[name], target_fields[name]))
    return tuple(plans)


def type_mismatches(plans: tuple[FieldPlan, ...]) -> list[dict]:
    """Return the unalignable columns, sorted by role then name."""
    found = [plan.mismatch for plan in plans if plan.mismatch is not None]
    found.sort(key=lambda item: (item["role"], item["column"]))
    return found


def join_key(plan: FieldPlan, side: str) -> Column:
    """Return the string used to group and join this key. Null stays null."""
    dtype = _dtype(plan, side)
    column = _column(plan.name)
    if plan.kind == "parse" and plan.string_side == side:
        return _parsed_string(plan.name, _other_type(plan, side), lossless=True, for_join=True)
    if plan.kind == "render":
        return _rendered_token(column)
    if plan.kind == "numeric":
        return _numeric_token(column, dtype)
    return _direct_token(column, dtype)


def value_token(plan: FieldPlan, side: str) -> Column:
    """Return the canonical token hashed for this compared column."""
    dtype = _dtype(plan, side)
    column = _column(plan.name)
    if plan.kind == "parse" and plan.string_side == side:
        return _parsed_string(plan.name, _other_type(plan, side), lossless=False, for_join=False)
    if plan.kind == "render":
        return _rendered_token(column)
    if plan.kind == "numeric":
        return _numeric_token(column, dtype)
    return _direct_token(column, dtype)


def example_key(plan: FieldPlan, side: str) -> Column:
    """Return the key text stored in an example.

    ``TimestampType`` is formatted in Spark under the UTC session, so the
    driver never turns it into a naive local datetime. ``TimestampNTZType``
    keeps the stored wall time and the microseconds, with no trailing ``Z``.
    """
    return format_example_value(_column(plan.name), _dtype(plan, side))


def group_value(plan: FieldPlan, side: str) -> tuple[Column, Column | None]:
    """Return the group column for one side, and a parse flag or None.

    A ``group_by`` column that is a string on this side and a parsable type on
    the other side is parsed into the other side's type, with the same rules
    as a compared column: surrounding spaces are allowed and a decimal must be
    exact at the other side's scale. The flag is true when the parse succeeded.
    When it is false the caller keeps the raw string, so a value that does not
    parse stays its own group and the row count reports it. Every other column
    is returned as it is, with timestamps formatted under the UTC session.
    """
    if plan.kind == "parse" and plan.string_side == side:
        typed = _other_type(plan, side)
        column = _column(plan.name)
        if isinstance(typed, DecimalType):
            payload = _DECIMAL_PAYLOAD(trim(column), lit(typed.precision), lit(typed.scale))
            parsed = when(payload.isNotNull(), payload).cast(
                DecimalType(typed.precision, typed.scale)
            )
            ok = column.isNotNull() & payload.isNotNull()
        else:
            parsed, ok = _parse(plan.name, typed, lossless=False)
            ok = column.isNotNull() & ok
        return format_example_value(parsed, typed), ok
    return format_example_value(_column(plan.name), _dtype(plan, side)), None


def format_example_value(column: Column, dtype: DataType) -> Column:
    """Format a timestamp for an example. Other types stay as they are."""
    if isinstance(dtype, TimestampNTZType):
        return date_format(column, _TIMESTAMP_NTZ_PATTERN)
    if isinstance(dtype, TimestampType):
        return date_format(column, _TIMESTAMP_PATTERN)
    return column


def value_display(plan: FieldPlan, side: str) -> Column:
    """Return the value shown in an example.

    Timestamps are the UTC text, so the driver never converts them in the
    machine time zone. ``TimestampNTZType`` keeps the stored wall time and
    does not gain a trailing ``Z``. Other direct values keep their Spark type
    for :func:`qa_core_recon.compare.render_value`.
    """
    dtype = _dtype(plan, side)
    column = _column(plan.name)
    if isinstance(dtype, TimestampNTZType):
        return date_format(column, _TIMESTAMP_NTZ_PATTERN)
    if isinstance(dtype, TimestampType):
        return date_format(column, _TIMESTAMP_PATTERN)
    if plan.kind == "render":
        return when(column.isNull(), lit(None).cast("string")).otherwise(column.cast("string"))
    if plan.kind == "parse" and plan.string_side == side:
        return _parsed_display(plan.name, _other_type(plan, side))
    return column


def _plan(name: str, role: str, source: DataType, target: DataType) -> FieldPlan:
    # A float key has no single canonical spelling, so a string is not parsed.
    if role == "key" and _string_vs_float(source, target):
        kind, string_side = "render", None
    else:
        kind, string_side = _kind(source, target)
    return FieldPlan(
        name=name,
        role=role,
        kind=kind,
        source_type=source,
        target_type=target,
        string_side=string_side,
    )


def _kind(source: DataType, target: DataType) -> tuple[str, str | None]:
    if isinstance(source, NullType) or isinstance(target, NullType):
        return "direct", None
    if _same_family(source, target):
        return "direct", None
    if _is_int(source) and isinstance(target, DecimalType):
        return "numeric", None
    if _is_int(target) and isinstance(source, DecimalType):
        return "numeric", None
    if isinstance(source, StringType) and _parsable(target):
        return "parse", "source"
    if isinstance(target, StringType) and _parsable(source):
        return "parse", "target"
    return "render", None


def _string_vs_float(source: DataType, target: DataType) -> bool:
    pair = (source, target)
    return any(isinstance(item, StringType) for item in pair) and any(
        isinstance(item, (FloatType, DoubleType)) for item in pair
    )


def _same_family(source: DataType, target: DataType) -> bool:
    if isinstance(source, DecimalType) and isinstance(target, DecimalType):
        return True
    if _is_int(source) and _is_int(target):
        return True
    return type(source) is type(target)


def _parsable(dtype: DataType) -> bool:
    return _is_int(dtype) or isinstance(
        dtype,
        (
            DecimalType,
            DateType,
            TimestampType,
            TimestampNTZType,
            BooleanType,
            FloatType,
            DoubleType,
        ),
    )


def _direct_token(column: Column, dtype: DataType) -> Column:
    if isinstance(dtype, TimestampNTZType):
        # Stored wall time. date_format does not apply the session zone.
        return _timestamp_token(column)
    if isinstance(dtype, TimestampType):
        # Session zone is UTC, so this text is the instant.
        return _timestamp_token(column)
    return _cell_token(column)


def _timestamp_token(column: Column) -> Column:
    payload = date_format(column, _TIMESTAMP_PATTERN)
    return when(column.isNull(), lit("n")).otherwise(
        concat(lit(f"timestamp:{_TIMESTAMP_WIDTH}:"), payload)
    )


def _numeric_token(column: Column, dtype: DataType) -> Column:
    if _is_int(dtype):
        return _cell_token(column.cast(DecimalType(38, 0)))
    return _cell_token(column)


def _rendered_token(column: Column) -> Column:
    return _cell_token(column.cast("string"))


def _cell_token(column: Column) -> Column:
    """Encode one non-timestamp value with the Python canonical token."""
    return when(column.isNull(), lit("n")).otherwise(_ENCODE(column))


def _parsed_string(name: str, typed: DataType, *, lossless: bool, for_join: bool) -> Column:
    column = _column(name)
    if isinstance(typed, DecimalType):
        return _decimal_string_token(
            name, typed.precision, typed.scale, lossless=lossless, for_join=for_join
        )
    parsed, ok = _parse(name, typed, lossless=lossless)
    aligned = _direct_token(parsed, typed)
    # A failed key keeps its own token, so two equal bad strings still join
    # and a bad string does not join a typed value. A failed compared value
    # uses an invalid token, which is not null and does not match the typed side.
    fallback = _cell_token(column) if for_join else _invalid_token(column)
    return when(column.isNull(), lit("n")).when(ok, aligned).otherwise(fallback)


def _decimal_string_token(
    name: str, precision: int, scale: int, *, lossless: bool, for_join: bool
) -> Column:
    column = _column(name)
    fallback = _cell_token(column) if for_join else _invalid_token(column)
    if lossless:
        # Spark's own cast uses an exponent from scale 7. The plain text does not.
        parsed = _try_name(name, f"decimal({precision},{scale})")
        rendered = _PLAIN_DECIMAL(parsed, lit(scale))
        ok = (
            parsed.isNotNull() & _ASCII_AMOUNT(column) & rendered.isNotNull() & (column == rendered)
        )
        aligned = _cell_token(parsed)
        return when(column.isNull(), lit("n")).when(ok, aligned).otherwise(fallback)
    payload = _DECIMAL_PAYLOAD(trim(column), lit(precision), lit(scale))
    size = length(encode(payload, "UTF-8")).cast("string")
    token = concat(lit("decimal:"), size, lit(":"), payload)
    return when(column.isNull(), lit("n")).when(payload.isNull(), fallback).otherwise(token)


def _parsed_display(name: str, typed: DataType) -> Column:
    column = _column(name)
    if isinstance(typed, DecimalType):
        payload = _DECIMAL_PAYLOAD(trim(column), lit(typed.precision), lit(typed.scale))
        return (
            when(column.isNull(), lit(None).cast("string"))
            .when(payload.isNull(), column.cast("string"))
            .otherwise(payload)
        )
    parsed, ok = _parse(name, typed, lossless=False)
    if isinstance(typed, TimestampNTZType):
        shown = date_format(parsed, _TIMESTAMP_NTZ_PATTERN)
    elif isinstance(typed, TimestampType):
        shown = date_format(parsed, _TIMESTAMP_PATTERN)
    elif isinstance(typed, DateType):
        shown = date_format(parsed, "yyyy-MM-dd")
    else:
        shown = parsed.cast("string")
    return (
        when(column.isNull(), lit(None).cast("string"))
        .when(ok, shown)
        .otherwise(column.cast("string"))
    )


def _parse(name: str, typed: DataType, *, lossless: bool) -> tuple[Column, Column]:
    column = _column(name)
    if _is_int(typed):
        parsed = _try_name(name, "bigint")
        # ASCII amount text, so 1_000 and non-ASCII digits are not integers.
        text_ok = _ASCII_AMOUNT(column)
        if lossless:
            # Digits only. " 1" and "01" are not "1".
            ok = parsed.isNotNull() & text_ok & (column == parsed.cast("string"))
        else:
            ok = parsed.isNotNull() & text_ok
        return parsed, ok
    if isinstance(typed, DateType):
        parsed = _try_name(name, "date")
        canon = date_format(parsed, "yyyy-MM-dd")
        # Values may have surrounding spaces. Keys must already be canonical.
        compared = column if lossless else trim(column)
        ok = parsed.isNotNull() & _ascii_only(column) & (compared == canon)
        return parsed, ok
    if isinstance(typed, TimestampNTZType):
        parsed = _try_name(name, "timestamp_ntz")
        text_ok = _ascii_only(column)
        if lossless:
            canon = date_format(parsed, _TIMESTAMP_NTZ_PATTERN)
            ok = parsed.isNotNull() & text_ok & (column == canon)
        else:
            ok = parsed.isNotNull() & text_ok
        return parsed, ok
    if isinstance(typed, TimestampType):
        parsed = _try_name(name, "timestamp")
        text_ok = _ascii_only(column)
        if lossless:
            canon = date_format(parsed, _TIMESTAMP_PATTERN)
            ok = parsed.isNotNull() & text_ok & (column == canon)
        else:
            ok = parsed.isNotNull() & text_ok
        return parsed, ok
    if isinstance(typed, BooleanType):
        parsed = _try_name(name, "boolean")
        text_ok = _ascii_only(column)
        if lossless:
            exact = (column == lit("true")) | (column == lit("false"))
            ok = parsed.isNotNull() & text_ok & exact
        else:
            ok = parsed.isNotNull() & text_ok
        return parsed, ok
    if isinstance(typed, FloatType):
        parsed = _try_name(name, "float")
        return parsed, parsed.isNotNull() & _ASCII_AMOUNT(column)
    if isinstance(typed, DoubleType):
        parsed = _try_name(name, "double")
        return parsed, parsed.isNotNull() & _ASCII_AMOUNT(column)
    if isinstance(typed, BinaryType):
        return column, lit(False)
    return column, lit(False)


def _ascii_only(column: Column) -> Column:
    """True for printable ASCII, plus the space and tab a value parse may trim.

    Other ASCII controls (``\\x00``-``\\x1f`` and ``\\x7f``) are rejected.
    ``\\z`` is the end of the text. Java's ``$`` also matches before a final
    line break, so ``true\\n`` and a timestamp ending in ``\\r\\n`` would pass
    and Spark's cast would trim them into a match.
    """
    return column.rlike(r"^[\t\x20-\x7e]*\z")


def _quote_ident(name: str) -> str:
    """Return a Spark identifier. Backticks inside the name are doubled."""
    return "`" + name.replace("`", "``") + "`"


def _try_name(name: str, sql_type: str) -> Column:
    # try_cast returns null for a value that does not fit, including when ANSI
    # mode is on. The name is quoted so a hyphen or a dot stays one identifier.
    return expr(f"try_cast({_quote_ident(name)} as {sql_type})")


def _invalid_token(column: Column) -> Column:
    payload = column.cast("string")
    size = length(encode(payload, "UTF-8")).cast("string")
    return concat(lit("invalid:string:"), size, lit(":"), payload)


def _dtype(plan: FieldPlan, side: str) -> DataType:
    return plan.source_type if side == "source" else plan.target_type


def _other_type(plan: FieldPlan, side: str) -> DataType:
    return plan.target_type if side == "source" else plan.source_type


def _is_int(dtype: DataType) -> bool:
    return isinstance(dtype, _INTEGER_TYPES)


def _is_timestamp(dtype: DataType) -> bool:
    return isinstance(dtype, (TimestampType, TimestampNTZType))


def _column(name: str) -> Column:
    return col("`" + name.replace("`", "``") + "`")
