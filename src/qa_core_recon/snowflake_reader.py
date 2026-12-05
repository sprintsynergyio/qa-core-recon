"""Read a Snowflake table with one generated, read-only query.

The tool builds the only statement it runs:
``SELECT * FROM "<database>"."<schema>"."<table>"``. The names are validated
identifiers and are quoted, so they are used exactly as written (Snowflake
stores unquoted names in upper case) and the spec cannot carry free-form SQL.

Credentials come only from environment variables: ``SNOWFLAKE_USER`` plus
either ``SNOWFLAKE_PASSWORD`` or ``SNOWFLAKE_PRIVATE_KEY_FILE`` (key-pair
authentication, with ``SNOWFLAKE_PRIVATE_KEY_FILE_PWD`` when the key is
encrypted). The spec has no credential fields, and no error message repeats
the driver's text, which can echo the user name.

Rows are fetched in batches. Each value is turned into text and cast to a
Spark type by the column's Snowflake type: NUMBER to an exact decimal, FLOAT
to double, TEXT to string, BOOLEAN, DATE, and TIMESTAMP (LTZ and TZ values are
moved to UTC first). VARIANT, OBJECT, ARRAY, BINARY, TIME, GEOGRAPHY, and the
other types are a read error.

snowflake-connector-python is an optional dependency:
``pip install "qa-core-recon[snowflake]"``.
"""

from __future__ import annotations

import datetime
import os
import warnings
from decimal import Decimal

from qa_core_recon.spec import Dataset

USER_ENV = "SNOWFLAKE_USER"
PASSWORD_ENV = "SNOWFLAKE_PASSWORD"
KEY_FILE_ENV = "SNOWFLAKE_PRIVATE_KEY_FILE"
KEY_PASSWORD_ENV = "SNOWFLAKE_PRIVATE_KEY_FILE_PWD"
MAX_ROWS = 1_000_000
FETCH_ROWS = 10_000
LOGIN_TIMEOUT_SECONDS = 60

# Snowflake column type codes, as listed in snowflake.connector.constants.
_TYPE_NAMES = {
    0: "FIXED",
    1: "REAL",
    2: "TEXT",
    3: "DATE",
    4: "TIMESTAMP",
    5: "VARIANT",
    6: "TIMESTAMP_LTZ",
    7: "TIMESTAMP_TZ",
    8: "TIMESTAMP_NTZ",
    9: "OBJECT",
    10: "ARRAY",
    11: "BINARY",
    12: "TIME",
    13: "BOOLEAN",
    14: "GEOGRAPHY",
    15: "GEOMETRY",
    16: "VECTOR",
    17: "MAP",
}
_SIMPLE = {
    "REAL": "double",
    "TEXT": "string",
    "DATE": "date",
    "BOOLEAN": "boolean",
    "TIMESTAMP": "timestamp",
    "TIMESTAMP_NTZ": "timestamp",
    "TIMESTAMP_LTZ": "timestamp",
    "TIMESTAMP_TZ": "timestamp",
}
# Snowflake errno values that the messages below depend on.
_SIGN_IN_ERRNOS = frozenset({390100, 390144, 390186, 390318, 394300, 394304})
_MISSING_OBJECT_ERRNO = 2003
_NO_WAREHOUSE_ERRNO = 606
_CONNECT_ERRNO = 250001
# The connector rejected a setting, such as a private key it cannot load.
_INVALID_VALUE_ERRNO = 251007


class SnowflakeError(ValueError):
    """The Snowflake table could not be read. This is a read error."""


def table_name(dataset: Dataset) -> str:
    return f"{dataset.database}.{dataset.schema_name}.{dataset.table}"


def query_text(dataset: Dataset) -> str:
    """Return the one statement the tool runs for this dataset."""
    return f'SELECT * FROM "{dataset.database}"."{dataset.schema_name}"."{dataset.table}"'


def spark_type(type_code: object, precision: object, scale: object) -> str | None:
    """Return the Spark SQL type for a Snowflake result column, or None."""
    name = _TYPE_NAMES.get(type_code) if isinstance(type_code, int) else None
    if name == "FIXED":
        p = precision if isinstance(precision, int) and 0 < precision <= 38 else 38
        s = scale if isinstance(scale, int) and 0 <= scale <= p else 0
        return f"decimal({p},{s})"
    return _SIMPLE.get(name) if name else None


def type_label(type_code: object) -> str:
    if isinstance(type_code, int) and type_code in _TYPE_NAMES:
        return _TYPE_NAMES[type_code]
    return f"type code {type_code!r}"


def as_text(value: object) -> str | None:
    """Render one fetched value as text that Spark casts back without loss."""
    if value is None:
        return None
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, float):
        return repr(value)
    if isinstance(value, Decimal):
        return format(value, "f")
    if isinstance(value, datetime.datetime):
        if value.tzinfo is not None:
            value = value.astimezone(datetime.UTC).replace(tzinfo=None)
        return value.isoformat(sep=" ")
    if isinstance(value, datetime.date):
        return value.isoformat()
    if isinstance(value, int | str):
        return str(value)
    raise TypeError(type(value).__name__)


def _row_text(row, columns: list[tuple[str, str]], side: str) -> list[str | None]:
    values = []
    for value, (column, _type) in zip(row, columns, strict=True):
        try:
            values.append(as_text(value))
        except TypeError as exc:
            raise SnowflakeError(
                f"{side} snowflake column {column!r} returned a value of type {exc}, "
                "which is not supported"
            ) from None
    return values


def connect_kwargs(dataset: Dataset, side: str) -> dict:
    """Build the connector arguments from the dataset and the environment."""
    name = table_name(dataset)
    user = os.environ.get(USER_ENV, "")
    password = os.environ.get(PASSWORD_ENV, "")
    key_file = os.environ.get(KEY_FILE_ENV, "")
    if not user:
        raise SnowflakeError(
            f"no Snowflake credentials for {side} snowflake table {name}; set {USER_ENV} "
            f"and {PASSWORD_ENV} or {KEY_FILE_ENV}"
        )
    if bool(password) == bool(key_file):
        raise SnowflakeError(
            f"set exactly one of {PASSWORD_ENV} and {KEY_FILE_ENV} for {side} snowflake "
            f"table {name}"
        )
    kwargs: dict = {
        "account": dataset.account,
        "user": user,
        "database": dataset.database,
        "schema": dataset.schema_name,
        "login_timeout": LOGIN_TIMEOUT_SECONDS,
    }
    if password:
        kwargs["password"] = password
    else:
        kwargs["authenticator"] = "SNOWFLAKE_JWT"
        if not os.path.isfile(key_file):
            raise SnowflakeError(f"{KEY_FILE_ENV} is not a file for {side} snowflake table {name}")
        kwargs["private_key_file"] = key_file
        key_password = os.environ.get(KEY_PASSWORD_ENV, "")
        if key_password:
            kwargs["private_key_file_pwd"] = key_password
    if dataset.warehouse:
        kwargs["warehouse"] = dataset.warehouse
    if dataset.role:
        kwargs["role"] = dataset.role
    return kwargs


def _connect(**kwargs):
    try:
        import snowflake.connector
    except ImportError:
        raise SnowflakeError(
            "format snowflake needs snowflake-connector-python: "
            'pip install "qa-core-recon[snowflake]"'
        ) from None
    # Connector 5.x warns about a logout default on every connection; that
    # warning is about the driver's next release, not about this read.
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", FutureWarning)
        return snowflake.connector.connect(**kwargs)


def _fail(exc: BaseException, dataset: Dataset, side: str) -> SnowflakeError:
    if isinstance(exc, SnowflakeError):
        return exc
    name = table_name(dataset)
    errno = getattr(exc, "errno", None)
    if errno == _MISSING_OBJECT_ERRNO:
        return SnowflakeError(
            f"{side} snowflake table {name} does not exist or the role cannot read it"
        )
    if errno == _NO_WAREHOUSE_ERRNO:
        return SnowflakeError(
            f"no running warehouse for {side} snowflake table {name}; set warehouse in the spec "
            "or a default warehouse for the user"
        )
    if errno in _SIGN_IN_ERRNOS or errno == _INVALID_VALUE_ERRNO:
        return SnowflakeError(f"cannot sign in to Snowflake for {side} snowflake table {name}")
    if errno == _CONNECT_ERRNO or exc.__class__.__name__ == "OperationalError":
        return SnowflakeError(
            f"cannot reach Snowflake account {dataset.account} for {side} snowflake table {name}"
        )
    return SnowflakeError(f"cannot query {side} snowflake table {name}")


def run_query(dataset: Dataset, side: str) -> tuple[list[tuple[str, str]], list[list]]:
    """Run the query and return ([(column, spark type)], rows of text)."""
    name = table_name(dataset)
    kwargs = connect_kwargs(dataset, side)
    connection = None
    try:
        connection = _connect(**kwargs)
        cursor = connection.cursor()
        try:
            cursor.execute(query_text(dataset))
            columns = []
            for column in cursor.description or ():
                target = spark_type(column[1], column[4], column[5])
                if target is None:
                    raise SnowflakeError(
                        f"{side} snowflake column {column[0]!r} has type "
                        f"{type_label(column[1])}, which is not supported"
                    )
                columns.append((str(column[0]), target))
            if not columns:
                raise SnowflakeError(f"{side} snowflake table {name} returned no columns")
            rows: list[list] = []
            while True:
                batch = cursor.fetchmany(FETCH_ROWS)
                if not batch:
                    break
                for row in batch:
                    if len(row) != len(columns):
                        raise SnowflakeError(
                            f"{side} snowflake table {name} returned a malformed row"
                        )
                    rows.append(_row_text(row, columns, side))
                if len(rows) > MAX_ROWS:
                    raise SnowflakeError(
                        f"{side} snowflake table {name} has more than {MAX_ROWS} rows"
                    )
        finally:
            cursor.close()
    except Exception as exc:
        raise _fail(exc, dataset, side) from None
    finally:
        if connection is not None:
            try:
                connection.close()
            except Exception:
                pass
    return columns, rows
