"""Read source and target datasets for a recon spec.

CSV, Parquet, and Iceberg on local disk and on S3. Every path is checked with
the spec allowlist before it is opened. The check uses the path text and does
not resolve symlinks. An ``s3://`` path is read as ``s3a://``.

CSV is read with an explicit string schema and ``inferSchema`` off. Amount
columns are then parsed by :func:`qa_core_recon.decimals.to_decimal`. Parquet
and Iceberg keep the file schema. ``mergeSchema`` is off for Parquet. Iceberg
is read through a Hadoop catalog on the warehouse in ``path``. The current
snapshot is read, or ``snapshot_id`` when the spec sets one.

``check_data`` refuses, in this order:

1. ``sample-only`` when ``sampled`` is true, before either dataset is opened.
2. ``unmapped-column`` when a key, amount, ``group_by``, or hash column is
   missing. Source is checked before target. On one side the roles are keys,
   amounts, ``group_by``, then hash columns, in spec order. A repeated name
   is checked once, at its first role.
3. ``float-amount`` when a Parquet or Iceberg amount column is float or double
   and that amount has no cast rule. Source, then target, then spec order.
4. ``inexact-amount`` when a value is not an exact decimal at the spec scale,
   or the column type is not a number type. The reported cell is the
   lexicographically smallest offending text in that column. The scan runs
   inside Spark and only that one value is returned to the driver.

``path-not-allowed`` is re-checked before those reads. A missing S3 bucket or
key, access denied, and an endpoint that cannot be reached are read errors.
The message names the side and the spec path and does not include the
underlying exception text.
"""

import csv
import os
import re
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import coalesce, col, lit, lower, regexp_replace, udf, upper, when
from pyspark.sql.functions import min as spark_min
from pyspark.sql.types import (
    ByteType,
    DataType,
    DecimalType,
    DoubleType,
    FloatType,
    IntegerType,
    LongType,
    NullType,
    ShortType,
    StringType,
    StructField,
    StructType,
)

from qa_core_recon.decimals import DECIMAL_PRECISION, InexactAmount, to_decimal
from qa_core_recon.refusals import Refusal, RefusalCode, RefusalError
from qa_core_recon.report import _resolve_checked
from qa_core_recon.spark import (
    ACTIVE_LINE,
    DELTA_VERSION,
    apply_s3_config,
    hadoop_catalog,
    ivy_cache_dir,
    missing_s3_runtime_message,
    scrub_s3_credentials,
)
from qa_core_recon.spec import Amount, CsvOptions, Dataset, Spec, _path_allowed, is_s3_path, to_s3a

_MISSING_TABLE_MARKERS = (
    "NoSuchTableException",
    "Table does not exist",
    "TABLE_OR_VIEW_NOT_FOUND",
    "Table or view not found",
)

_DEFAULT_CSV = CsvOptions()

_INTEGER_TYPES = (ByteType, ShortType, IntegerType, LongType)


class ReadError(ValueError):
    """The dataset could not be opened. This is not a comparison result."""


def check_before_session(spec: Spec) -> None:
    """Raise sample-only, or path-not-allowed, before a dataset is opened.

    ``sample-only`` is raised before a JVM is required. An allowlisted
    ``s3://`` path is not an error here. The read uses Spark.
    """
    if spec.sampled:
        raise RefusalError(
            Refusal(
                RefusalCode.SAMPLE_ONLY,
                "the spec declares sampling, so a full recon cannot be claimed",
            )
        )
    _reject_unlisted(spec)


def check_data(spark: SparkSession, spec: Spec) -> None:
    """Open both datasets and raise the first data-level refusal."""
    _prepare(spark, spec)


def read_datasets(spark: SparkSession, spec: Spec) -> tuple[DataFrame, DataFrame]:
    """Return source and target with amount columns typed as decimals.

    Runs the same refusals as :func:`check_data`. The frames are not compared.
    """
    source, target, _source_schema, _target_schema = read_for_compare(spark, spec)
    return source, target


def read_for_compare(spark: SparkSession, spec: Spec) -> tuple[DataFrame, DataFrame, tuple, tuple]:
    """Return typed frames and the file or table schemas from before the recast.

    Amount columns are recast to ``decimal(38, scale)`` on the frames. The
    schemas are captured first, so a schema check can still see the original
    amount types.
    """
    from qa_core_recon.schema import describe_schema

    source, target = _prepare(spark, spec)
    source_schema = describe_schema(source)
    target_schema = describe_schema(target)
    return (
        _apply_amounts(source, spec),
        _apply_amounts(target, spec),
        source_schema,
        target_schema,
    )


def _prepare(spark: SparkSession, spec: Spec) -> tuple[DataFrame, DataFrame]:
    check_before_session(spec)
    source = _open(spark, spec.source, "source")
    target = _apply_rename(_open(spark, spec.target, "target"), spec)
    _refuse_unmapped(source, "source", spec)
    _refuse_unmapped(target, "target", spec)
    source = _apply_normalize(source, "source", spec)
    target = _apply_normalize(target, "target", spec)
    source = _apply_where(source, spec)
    target = _apply_where(target, spec)
    _refuse_float(source, "source", spec)
    _refuse_float(target, "target", spec)
    _refuse_inexact(source, "source", spec)
    _refuse_inexact(target, "target", spec)
    return source, target


def _reject_unlisted(spec: Spec) -> None:
    for side, dataset in (("source", spec.source), ("target", spec.target)):
        if dataset.format == "glue":
            # Checked after the Glue table is resolved to its location.
            continue
        if not _path_allowed(dataset.path, spec.allowlist):
            raise RefusalError(
                Refusal(
                    RefusalCode.PATH_NOT_ALLOWED,
                    f"{side} path {dataset.path!r} is outside the allowlist",
                )
            )
        for part in dataset.parts:
            if not _path_allowed(part.location, spec.allowlist):
                raise RefusalError(
                    Refusal(
                        RefusalCode.PATH_NOT_ALLOWED,
                        f"{side} partition path {part.location!r} is outside the allowlist",
                    )
                )


def _apply_rename(df: DataFrame, spec: Spec) -> DataFrame:
    """Rename target columns to their source names, all in one projection.

    A mapped target column that is missing, or a rename onto a name the
    target already has, is ``unmapped-column``. Swaps work, because every
    name is chosen from the original columns at once.
    """
    if not spec.rename:
        return df
    present = list(df.columns)
    names = set(present)
    back = {target: source for source, target in spec.rename}
    for source, target in spec.rename:
        if target not in names:
            raise RefusalError(
                Refusal(
                    RefusalCode.UNMAPPED_COLUMN,
                    f"target is missing column {target!r}, which rename maps to {source!r}",
                )
            )
        if source in names and source not in back:
            raise RefusalError(
                Refusal(
                    RefusalCode.UNMAPPED_COLUMN,
                    (
                        f"target already has column {source!r}, so renaming {target!r} "
                        f"to {source!r} would duplicate it"
                    ),
                )
            )
    return df.select(*[_column(name).alias(back.get(name, name)) for name in present])


def _apply_normalize(df: DataFrame, side: str, spec: Spec) -> DataFrame:
    """Apply each column's ``normalize`` steps on both sides.

    Runs after the rename and before ``where``, so filters, keys, groups, and
    the row hash all see the normalized text. Steps run in the fixed order
    trim, collapse_spaces, lower or upper, empty_as_null. Whitespace is ASCII
    whitespace (space, tab, line breaks, vertical tab, form feed). A null stays
    null. A column that is not a string on this side is a read error.
    """
    fields = _field_map(df)
    for rule in spec.columns:
        if not rule.normalize:
            continue
        dtype = fields[rule.column]
        if isinstance(dtype, NullType):
            continue
        if not isinstance(dtype, StringType):
            raise ReadError(
                f"{side} column {rule.column!r} is {dtype.simpleString()}; "
                "normalize applies to string columns only"
            )
        value = _column(rule.column)
        for step in rule.normalize:
            if step == "trim":
                value = regexp_replace(value, r"^\s+|\s+$", "")
            elif step == "collapse_spaces":
                value = regexp_replace(value, r"\s+", " ")
            elif step == "lower":
                value = lower(value)
            elif step == "upper":
                value = upper(value)
            else:
                value = when(value == lit(""), lit(None).cast(StringType())).otherwise(value)
        df = df.withColumn(rule.column, value)
    return df


def _apply_where(df: DataFrame, spec: Spec) -> DataFrame:
    """Keep the rows that pass every ``where`` condition.

    Comparison is Spark's, against a literal, so a string value is cast to
    the column type. A null cell fails every condition except ``is_null``
    and is kept by none of them otherwise.
    """
    if not spec.where:
        return df
    condition = None
    for item in spec.where:
        column = _column(item.column)
        if item.op == "is_null":
            part = column.isNull()
        elif item.op == "not_null":
            part = column.isNotNull()
        elif item.op == "in":
            part = column.isin(*[lit(value) for value in item.value])
        elif item.op == "not_in":
            part = ~column.isin(*[lit(value) for value in item.value])
        elif item.op == "=":
            part = column == lit(item.value)
        elif item.op == "!=":
            part = column != lit(item.value)
        elif item.op == "<":
            part = column < lit(item.value)
        elif item.op == "<=":
            part = column <= lit(item.value)
        elif item.op == ">":
            part = column > lit(item.value)
        else:
            part = column >= lit(item.value)
        # A null comparison is null, which filter treats as false.
        part = coalesce(part, lit(False))
        condition = part if condition is None else condition & part
    return df.filter(condition)


def _refuse_unmapped(df: DataFrame, side: str, spec: Spec) -> None:
    present = set(df.columns)
    for name in _named_columns(spec):
        if name not in present:
            raise RefusalError(
                Refusal(
                    RefusalCode.UNMAPPED_COLUMN,
                    f"{side} is missing column {name!r}",
                )
            )


def _refuse_float(df: DataFrame, side: str, spec: Spec) -> None:
    fields = _field_map(df)
    for amount in spec.amounts:
        dtype = fields.get(amount.column)
        if dtype is None or amount.cast is not None:
            continue
        if isinstance(dtype, (FloatType, DoubleType)):
            raise RefusalError(
                Refusal(
                    RefusalCode.FLOAT_AMOUNT,
                    (
                        f"{side} amount column {amount.column!r} is {dtype.simpleString()} "
                        "and the spec has no cast rule"
                    ),
                )
            )


def _refuse_inexact(df: DataFrame, side: str, spec: Spec) -> None:
    fields = _field_map(df)
    for amount in spec.amounts:
        dtype = fields.get(amount.column)
        if dtype is None:
            continue
        kind = _amount_kind(dtype)
        if kind == "other":
            raise RefusalError(
                Refusal(
                    RefusalCode.INEXACT_AMOUNT,
                    (
                        f"{side} amount column {amount.column!r} has type "
                        f"{dtype.simpleString()}, which is not a number type"
                    ),
                )
            )
        if kind == "null":
            continue
        display = _first_inexact(df, amount, kind, side, spec)
        if display is not None:
            raise RefusalError(
                Refusal(
                    RefusalCode.INEXACT_AMOUNT,
                    (
                        f"{side} amount column {amount.column!r} value {display!r} "
                        f"is not an exact decimal at scale {amount.scale}"
                    ),
                )
            )


def _bad_text(scale: int, cast: str | None):
    """Return the clipped text of a bad cell, or null when the cell is exact."""

    def parse(value: object) -> str | None:
        try:
            to_decimal(value, scale, cast)
        except InexactAmount as exc:
            return exc.display
        return None

    return udf(lambda value: parse(value), StringType())


def _first_inexact(df: DataFrame, amount: Amount, kind: str, side: str, spec: Spec) -> str | None:
    use_cast = amount.cast if kind == "float" else None
    marker = _bad_text(amount.scale, use_cast)(_column(amount.column))
    dataset = spec.source if side == "source" else spec.target
    try:
        # min ignores nulls, so only the smallest bad text reaches the driver.
        return df.select(marker.alias("bad")).agg(spark_min("bad")).first()[0]
    except Exception as exc:
        if is_s3_path(dataset.path):
            message = _classify_s3_error(exc, side, dataset.path, missing_key=True)
            if message is not None:
                raise ReadError(message) from None
        raise ReadError(f"cannot read {side} as {dataset.format}") from None


def _apply_amounts(df: DataFrame, spec: Spec) -> DataFrame:
    fields = _field_map(df)
    for amount in spec.amounts:
        dtype = fields[amount.column]
        kind = _amount_kind(dtype)
        if kind == "null":
            typed = col(_quote(amount.column)).cast(DecimalType(DECIMAL_PRECISION, amount.scale))
            df = df.withColumn(amount.column, typed)
            continue
        use_cast = amount.cast if kind == "float" else None
        parser = _parser(amount.scale, use_cast)
        df = df.withColumn(amount.column, parser(_column(amount.column)))
    return df


def _parser(scale: int, cast: str | None):
    def parse(value: object):
        return to_decimal(value, scale, cast)

    return udf(lambda value: parse(value), DecimalType(DECIMAL_PRECISION, scale))


def _named_columns(spec: Spec) -> tuple[str, ...]:
    ordered: list[str] = []
    seen: set[str] = set()
    names = (
        *spec.keys,
        *(amount.column for amount in spec.amounts),
        *spec.group_by,
        *spec.hash_columns,
        *(condition.column for condition in spec.where),
    )
    for name in names:
        if name in seen:
            continue
        seen.add(name)
        ordered.append(name)
    return tuple(ordered)


def _field_map(df: DataFrame) -> dict[str, DataType]:
    fields: dict[str, DataType] = {}
    for field in df.schema.fields:
        if field.name not in fields:
            fields[field.name] = field.dataType
    return fields


def _amount_kind(dtype: DataType) -> str:
    if isinstance(dtype, (FloatType, DoubleType)):
        return "float"
    if isinstance(dtype, StringType):
        return "string"
    if isinstance(dtype, (DecimalType, *_INTEGER_TYPES)):
        return "exact"
    if isinstance(dtype, NullType):
        return "null"
    return "other"


def _open(spark: SparkSession, dataset: Dataset, side: str) -> DataFrame:
    if dataset.parts:
        return _open_partitions(spark, dataset, side)
    if dataset.format == "jdbc":
        return _read_jdbc(spark, dataset, side)
    if dataset.format == "athena":
        return _read_athena(spark, dataset, side)
    if dataset.format == "snowflake":
        return _read_snowflake(spark, dataset, side)
    if dataset.format == "iceberg":
        return _read_iceberg(spark, dataset, side)
    if dataset.format == "delta":
        return _read_delta(spark, dataset, side)
    if is_s3_path(dataset.path):
        return _open_s3(spark, dataset, side)
    location = _require_local(dataset.path, side)
    try:
        if dataset.format == "csv":
            frame = _read_csv(spark, location, side, dataset.csv)
            _parse_all_csv_rows(frame, side)
        elif dataset.format == "parquet":
            frame = spark.read.option("mergeSchema", "false").parquet(dataset.path)
        else:
            raise ReadError(f"cannot read {side} as {dataset.format}")
        # Touch the schema so a corrupt file fails here, with a stable message.
        if not isinstance(frame.schema, StructType):
            raise ReadError(f"cannot read {side} as {dataset.format}")
    except ReadError:
        raise
    except Exception:
        raise ReadError(f"cannot read {side} as {dataset.format}") from None
    return frame


def _open_partitions(spark: SparkSession, dataset: Dataset, side: str) -> DataFrame:
    """Read each Glue partition location and add the partition key columns.

    Partitions are read in sorted key order and joined with ``unionByName``.
    A key value of ``__HIVE_DEFAULT_PARTITION__`` is null. A data file that
    already holds a partition key column, or partitions whose columns differ,
    is a read error.
    """
    from qa_core_recon.glue import HIVE_DEFAULT_PARTITION

    frames = []
    names = [name for name, _type in dataset.partition_keys]
    for part in dataset.parts:
        plain = Dataset(path=part.location, format=dataset.format, csv=dataset.csv)
        frame = _open(spark, plain, side)
        for name in names:
            if name in frame.columns:
                raise ReadError(
                    f"{side} partition {part.location!r} already has a column named {name!r}"
                )
        anchor = frame[frame.columns[0]]
        for (name, spark_type), value in zip(dataset.partition_keys, part.values, strict=True):
            # when() without otherwise() keeps the column nullable, as a Hive
            # partition column is. The condition reads a data column and is
            # always true: when(lit(True), ...) is folded away by PySpark 4,
            # which then reports the column as not nullable.
            keep = anchor.isNull() | anchor.isNotNull()
            literal = lit(None) if value == HIVE_DEFAULT_PARTITION else when(keep, lit(value))
            frame = frame.withColumn(name, literal.cast(spark_type))
        frames.append(frame)
    combined = frames[0]
    for frame in frames[1:]:
        if frame.columns != combined.columns:
            raise ReadError(f"{side} glue partitions do not have the same columns")
        combined = combined.unionByName(frame)
    return combined


def jdbc_properties(dataset: Dataset, side: str) -> dict[str, str]:
    """Return the user and password from the environment variables the spec names."""
    found: dict[str, str] = {}
    for key, env in (("user", dataset.user_env), ("password", dataset.password_env)):
        if env is None:
            continue
        value = os.environ.get(env)
        if value is None:
            raise ReadError(f"{side} jdbc {key} variable {env} is not set")
        found[key] = value
    return found


def _read_jdbc(spark: SparkSession, dataset: Dataset, side: str) -> DataFrame:
    """Read one table over JDBC. Spark issues only SELECT statements for it."""
    secrets = jdbc_properties(dataset, side)
    reader = (
        spark.read.format("jdbc")
        .option("url", dataset.path)
        .option("dbtable", dataset.table)
        .option("driver", dataset.driver)
    )
    for key, value in secrets.items():
        reader = reader.option(key, value)
    try:
        frame = reader.load()
        if not isinstance(frame.schema, StructType):
            raise ReadError(f"cannot read {side} jdbc table {dataset.table!r}")
    except ReadError:
        raise
    except Exception as exc:
        # The exception text can echo connection properties, so it is not shown.
        text = _exception_text(exc)
        if "ClassNotFoundException" in text or "No suitable driver" in text:
            raise ReadError(
                f"{side} jdbc driver {dataset.driver} was not found; set driver_jar"
            ) from None
        raise ReadError(
            f"cannot read {side} jdbc table {dataset.table!r} from {dataset.path}"
        ) from None
    return frame


def _read_athena(spark: SparkSession, dataset: Dataset, side: str) -> DataFrame:
    from pyspark.sql.types import StringType, StructField

    from qa_core_recon.athena import AthenaError, run_query, spark_type

    try:
        _query_id, columns, rows = run_query(dataset, side)
    except AthenaError as exc:
        raise ReadError(str(exc)) from None
    casts = []
    for name, athena_type in columns:
        target = spark_type(athena_type)
        if target is None:
            raise ReadError(
                f"{side} athena column {name!r} has type {athena_type!r}, which is not supported"
            )
        casts.append(_column(name).cast(target).alias(name))
    schema = StructType([StructField(name, StringType(), True) for name, _type in columns])
    return spark.createDataFrame(rows, schema).select(*casts)


def _read_snowflake(spark: SparkSession, dataset: Dataset, side: str) -> DataFrame:
    from pyspark.sql.types import StringType, StructField

    from qa_core_recon.snowflake_reader import SnowflakeError, run_query

    try:
        columns, rows = run_query(dataset, side)
    except SnowflakeError as exc:
        raise ReadError(str(exc)) from None
    casts = [_column(name).cast(target).alias(name) for name, target in columns]
    schema = StructType([StructField(name, StringType(), True) for name, _type in columns])
    return spark.createDataFrame(rows, schema).select(*casts)


def _open_s3(spark: SparkSession, dataset: Dataset, side: str) -> DataFrame:
    apply_s3_config(spark)
    location = to_s3a(dataset.path)
    try:
        if dataset.format == "csv":
            frame = _read_csv_s3(spark, location, side, dataset.csv)
            _parse_all_csv_rows(frame, side)
        elif dataset.format == "parquet":
            frame = spark.read.option("mergeSchema", "false").parquet(location)
        else:
            raise ReadError(f"cannot read {side} as {dataset.format}")
        if not isinstance(frame.schema, StructType):
            raise ReadError(f"cannot read {side} as {dataset.format}")
    except ReadError:
        raise
    except Exception as exc:
        message = _classify_s3_error(exc, side, dataset.path, missing_key=True)
        if message is not None:
            raise ReadError(message) from None
        raise ReadError(f"cannot read {side} as {dataset.format}") from None
    else:
        return frame
    finally:
        scrub_s3_credentials(spark)


def _classify_s3_error(
    exc: BaseException, side: str, path: str, *, missing_key: bool
) -> str | None:
    """Return a read-error line for an S3 failure, or None when it is not one.

    The line names the side and the spec path. It does not include the
    exception text, so a signed request or a credential cannot leak.
    """
    lowered = _exception_text(exc).lower()
    if ("classnotfoundexception" in lowered or "noclassdeffounderror" in lowered) and (
        "s3afilesystem" in lowered or "com.amazonaws" in lowered or "hadoop.fs.s3a" in lowered
    ):
        return missing_s3_runtime_message(ivy_cache_dir())
    # Hadoop wraps a missing chain as AccessDeniedException caused by
    # NoAuthWithAWSException. The credential check has to win, or the wrapper
    # is reported as access denied.
    if (
        "noauthwithawsexception" in lowered
        or "noauthwithaws" in lowered
        or "no aws credentials" in lowered
        or "unable to load aws credentials" in lowered
    ):
        return f"no AWS credentials found for {side} path {path}"
    if (
        "accessdenied" in lowered
        or "access denied" in lowered
        or "status code: 403" in lowered
        or "allaccessdisabled" in lowered
    ):
        return f"access denied reading {side} path {path}"
    if "nosuchbucket" in lowered or "specified bucket does not exist" in lowered:
        return f"{side} bucket not found: {path}"
    if (
        "connection refused" in lowered
        or "connectexception" in lowered
        or "unknownhostexception" in lowered
        or "connect timed out" in lowered
        or "unable to execute http request" in lowered
    ):
        return f"cannot reach S3 for {side} path {path}"
    if missing_key and (
        "filenotfoundexception" in lowered
        or "nosuchkey" in lowered
        or "no such file" in lowered
        or "status code: 404" in lowered
        or "404 not found" in lowered
        or "path does not exist" in lowered
        or "path_not_found" in lowered
    ):
        return f"{side} path not found: {path}"
    return None


def _read_iceberg(spark: SparkSession, dataset: Dataset, side: str) -> DataFrame:
    if is_s3_path(dataset.path):
        apply_s3_config(spark)
        warehouse = to_s3a(dataset.path)
    else:
        _require_warehouse(dataset.path, side)
        warehouse = dataset.path
    if not dataset.table and not dataset.metadata_location:
        raise ReadError(f"cannot read {side} as iceberg")
    try:
        reader = spark.read.format("iceberg")
        if dataset.snapshot_id is not None:
            reader = reader.option(ACTIVE_LINE.snapshot_option, str(dataset.snapshot_id))
        if dataset.metadata_location:
            # A Glue Iceberg table: load its current metadata file directly.
            frame = reader.load(to_s3a(dataset.metadata_location))
        else:
            catalog = hadoop_catalog(spark, warehouse)
            frame = reader.load(f"{catalog}.{dataset.table}")
        # load() resolves snapshot-id on Iceberg 1.7.1, so a missing snapshot
        # fails here. Touching the schema still rejects a frame that is not a table.
        if not isinstance(frame.schema, StructType):
            raise ReadError(f"cannot read {side} as iceberg")
    except ReadError:
        raise
    except Exception as exc:
        if is_s3_path(dataset.path):
            message = _classify_s3_error(exc, side, dataset.path, missing_key=False)
            if message is not None:
                raise ReadError(message) from None
        raise _iceberg_read_error(exc, dataset, side) from None
    else:
        return frame
    finally:
        if is_s3_path(dataset.path):
            scrub_s3_credentials(spark)


def _read_delta(spark: SparkSession, dataset: Dataset, side: str) -> DataFrame:
    """Read a Delta Lake table directory, optionally at one table version."""
    s3 = is_s3_path(dataset.path)
    if s3:
        apply_s3_config(spark)
        location = to_s3a(dataset.path)
    else:
        table_dir = _require_local(dataset.path, side)
        if not table_dir.is_dir():
            raise ReadError(f"{side} delta table is not a directory: {dataset.path}")
        if not (table_dir / "_delta_log").is_dir():
            raise ReadError(f"{side} path is not a delta table (no _delta_log): {dataset.path}")
        location = dataset.path
    try:
        reader = spark.read.format("delta")
        if dataset.delta_version is not None:
            reader = reader.option("versionAsOf", str(dataset.delta_version))
        frame = reader.load(location)
        if not isinstance(frame.schema, StructType):
            raise ReadError(f"cannot read {side} as delta")
    except ReadError:
        raise
    except Exception as exc:
        raise _delta_read_error(exc, dataset, side) from None
    else:
        return frame
    finally:
        if s3:
            scrub_s3_credentials(spark)


def _delta_read_error(exc: BaseException, dataset: Dataset, side: str) -> ReadError:
    text = _exception_text(exc)
    if is_s3_path(dataset.path):
        message = _classify_s3_error(exc, side, dataset.path, missing_key=False)
        if message is not None:
            return ReadError(message)
    if dataset.delta_version is not None and (
        "DELTA_VERSION_NOT_FOUND" in text or "Cannot time travel Delta table to version" in text
    ):
        return ReadError(
            f"{side} delta version {dataset.delta_version} was not found in {dataset.path}"
        )
    if (
        "DELTA_TABLE_NOT_FOUND" in text
        or "is not a Delta table" in text
        or (
            is_s3_path(dataset.path) and ("PATH_NOT_FOUND" in text or "Path does not exist" in text)
        )
    ):
        return ReadError(f"{side} path is not a delta table: {dataset.path}")
    if "DELTA_UNSUPPORTED_FEATURES" in text or "DeltaUnsupportedTableFeature" in text:
        found = re.search(
            r"reader table feature\(s\) that are unsupported by [^:]*: ([A-Za-z0-9_, ]+)", text
        )
        named = f" ({found.group(1).strip()})" if found else ""
        return ReadError(
            f"{side} delta table needs a reader feature that Delta {DELTA_VERSION} does not support"
            f"{named}: {dataset.path}"
        )
    if "InvalidProtocolVersion" in text or "DELTA_INVALID_PROTOCOL_VERSION" in text:
        return ReadError(
            f"{side} delta table needs a newer Delta reader protocol than this Delta version "
            f"supports: {dataset.path}"
        )
    if ("ClassNotFoundException" in text or "DATA_SOURCE_NOT_FOUND" in text) and "delta" in text:
        return ReadError(f"the Delta Lake runtime is not loaded for {side} path {dataset.path}")
    return ReadError(f"cannot read {side} as delta")


def _require_warehouse(path: str, side: str) -> Path:
    location = _require_local(path, side)
    if not location.is_dir():
        raise ReadError(f"{side} iceberg warehouse is not a directory: {path}")
    return location


def _iceberg_read_error(exc: BaseException, dataset: Dataset, side: str) -> ReadError:
    text = _exception_text(exc)
    # A negative id is rewritten as a metadata table name, snapshot_id_-1, and
    # Spark then reports that name as a missing table. It is still a snapshot miss.
    snapshot_marker = f"snapshot_id_{dataset.snapshot_id}"
    if dataset.snapshot_id is not None and (
        "Cannot find snapshot" in text or snapshot_marker in text
    ):
        return ReadError(
            f"{side} iceberg snapshot {dataset.snapshot_id} was not found "
            f"for table {dataset.table!r}"
        )
    if any(marker in text for marker in _MISSING_TABLE_MARKERS):
        return ReadError(f"{side} iceberg table {dataset.table!r} was not found in {dataset.path}")
    return ReadError(f"cannot read {side} as iceberg")


def _exception_text(exc: BaseException) -> str:
    parts = [exc.__class__.__name__, str(exc)]
    java = getattr(exc, "java_exception", None)
    if java is not None:
        try:
            parts.append(str(java.getClass().getName()))
        except Exception:
            pass
        parts.append(str(java))
    return "\n".join(parts)


def _require_local(path: str, side: str) -> Path:
    location = Path(path)
    try:
        # A symlink cycle raises RuntimeError ("Symlink loop from ...").
        # exists() returns False for that path and would otherwise report it
        # as missing. Python 3.13's resolve() does not raise, so the helper
        # checks the resolved path and keeps that same message.
        _resolve_checked(location)
        exists = location.exists()
        kind = "file" if location.is_file() else "dir" if location.is_dir() else "other"
    except (OSError, RuntimeError) as exc:
        detail = getattr(exc, "strerror", None) or str(exc) or exc.__class__.__name__
        raise ReadError(f"cannot read {side} path {path!r}: {detail}") from None
    if not exists:
        raise ReadError(f"{side} path not found: {path}")
    if kind == "other":
        raise ReadError(f"{side} path is not a file or directory: {path}")
    return location


def _read_csv(
    spark: SparkSession, location: Path, side: str, options: CsvOptions = _DEFAULT_CSV
) -> DataFrame:
    files = _csv_files(location, side)
    names = _header_names(_first_line(files[0], side, options), side, options)
    for extra in files[1:]:
        other = _header_names(_first_line(extra, side, options), side, options)
        if other != names:
            raise ReadError(f"{side} csv header in {extra.name!r} does not match {files[0].name!r}")
    return _csv_frame(spark, [str(item) for item in files], names, options)


def _csv_frame(
    spark: SparkSession, paths: list[str], names: list[str], options: CsvOptions = _DEFAULT_CSV
) -> DataFrame:
    schema = StructType([StructField(name, StringType(), True) for name in names])
    return (
        spark.read.schema(schema)
        .option("header", "true")
        .option("inferSchema", "false")
        .option("encoding", options.encoding)
        .option("sep", options.delimiter)
        .option("quote", options.quote)
        .option("escape", options.escape)
        .option("mode", "FAILFAST")
        .option("multiLine", "true" if options.multiline else "false")
        .csv(paths)
    )


def _read_csv_s3(
    spark: SparkSession, location: str, side: str, options: CsvOptions = _DEFAULT_CSV
) -> DataFrame:
    files = _csv_s3_uris(spark, location, side)
    names = _header_names(_first_s3_line(spark, files[0], side, options), side, options)
    for extra in files[1:]:
        other = _header_names(_first_s3_line(spark, extra, side, options), side, options)
        if other != names:
            raise ReadError(
                f"{side} csv header in {_uri_name(extra)!r} does not match {_uri_name(files[0])!r}"
            )
    return _csv_frame(spark, files, names, options)


def _csv_s3_uris(spark: SparkSession, uri: str, side: str) -> list[str]:
    filesystem, path = _hadoop_file(spark, uri)
    status = filesystem.getFileStatus(path)
    if status.isFile():
        return [uri]
    found: list[tuple[str, str]] = []
    for item in filesystem.listStatus(path):
        name = str(item.getPath().getName())
        if item.isFile() and name and not name.startswith(".") and not name.startswith("_"):
            _reject_listed_glob(name, side)
            found.append((name, str(item.getPath().toString())))
    # Sort so the header comparison names files in a stable order. S3 listing
    # order is not part of the result.
    found.sort(key=lambda pair: pair[0])
    if not found:
        raise ReadError(f"{side} csv has no data files")
    return [item[1] for item in found]


def _reject_listed_glob(name: str, side: str) -> None:
    """Refuse an object whose name Spark would treat as a glob.

    The spec path is already free of glob characters. A listed object can
    still be named ``a[1].csv``. Passing that URI back to Spark expands it
    and the failure does not name the object.
    """
    for char in name:
        if char in "*?[]{}\\":
            raise ReadError(f"{side} csv object {name!r} contains glob character {char!r}")


def _first_s3_line(
    spark: SparkSession, uri: str, side: str, options: CsvOptions = _DEFAULT_CSV
) -> str:
    jvm = spark.sparkContext._jvm
    filesystem, path = _hadoop_file(spark, uri)
    stream = filesystem.open(path)
    decoder = (
        jvm.java.nio.charset.Charset.forName(options.encoding)
        .newDecoder()
        .onMalformedInput(jvm.java.nio.charset.CodingErrorAction.REPORT)
        .onUnmappableCharacter(jvm.java.nio.charset.CodingErrorAction.REPORT)
    )
    reader = jvm.java.io.BufferedReader(jvm.java.io.InputStreamReader(stream, decoder))
    try:
        line = reader.readLine()
    except Exception as exc:
        text = _exception_text(exc).lower()
        if "malformedinput" in text or "unmappablecharacter" in text:
            raise ReadError(f"{side} csv is not valid {options.encoding}") from None
        raise
    finally:
        reader.close()
    if line is None:
        raise ReadError(f"{side} csv is empty")
    if line.startswith("\ufeff"):
        line = line[1:]
    if line == "":
        raise ReadError(f"{side} csv is empty")
    return line


def _hadoop_file(spark: SparkSession, uri: str):
    jvm = spark.sparkContext._jvm
    conf = spark.sparkContext._jsc.hadoopConfiguration()
    filesystem = jvm.org.apache.hadoop.fs.FileSystem.get(jvm.java.net.URI(uri), conf)
    return filesystem, jvm.org.apache.hadoop.fs.Path(uri)


def _uri_name(uri: str) -> str:
    return uri.rstrip("/").rsplit("/", 1)[-1]


def _parse_all_csv_rows(df: DataFrame, side: str) -> None:
    """Parse every field so a short or broken row cannot be skipped."""
    columns = [_column(name) for name in df.columns]
    if not columns:
        return
    try:
        df.select(*columns).count()
    except Exception:
        raise ReadError(f"{side} csv has a malformed row") from None


def _csv_files(location: Path, side: str) -> list[Path]:
    if location.is_file():
        _reject_listed_glob(location.name, side)
        return [location]
    files = [
        child
        for child in location.iterdir()
        if child.is_file() and not child.name.startswith(".") and not child.name.startswith("_")
    ]
    files.sort(key=lambda child: child.name)
    if not files:
        raise ReadError(f"{side} csv has no data files")
    for child in files:
        _reject_listed_glob(child.name, side)
    return files


def _first_line(path: Path, side: str, options: CsvOptions = _DEFAULT_CSV) -> str:
    encoding = "utf-8-sig" if options.encoding == "UTF-8" else options.encoding
    try:
        with path.open("r", encoding=encoding, newline="") as handle:
            line = handle.readline()
    except UnicodeDecodeError:
        raise ReadError(f"{side} csv is not valid {options.encoding}") from None
    except OSError as exc:
        detail = exc.strerror or exc.__class__.__name__
        raise ReadError(f"cannot read {side} path {str(path)!r}: {detail}") from None
    if line == "":
        raise ReadError(f"{side} csv is empty")
    return line


def _header_names(line: str, side: str, options: CsvOptions = _DEFAULT_CSV) -> list[str]:
    try:
        row = next(
            csv.reader(
                [line],
                delimiter=options.delimiter,
                quotechar=options.quote,
                escapechar=None if options.escape == options.quote else options.escape,
                doublequote=options.escape == options.quote,
            )
        )
    except csv.Error:
        raise ReadError(f"{side} csv header is invalid") from None
    seen: set[str] = set()
    for name in row:
        if name == "":
            raise ReadError(f"{side} csv has an empty column name")
        if name in seen:
            raise ReadError(f"{side} csv has a duplicate column {name!r}")
        seen.add(name)
    if not row:
        raise ReadError(f"{side} csv is empty")
    return row


def _column(name: str):
    return col(_quote(name))


def _quote(name: str) -> str:
    return "`" + name.replace("`", "``") + "`"
