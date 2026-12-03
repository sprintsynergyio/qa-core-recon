"""Read an Athena table through the Athena query API (read-only).

The tool builds the only query it runs: ``SELECT * FROM "<database>"."<table>"``.
The database and table names are validated identifiers, so the spec cannot
carry free-form SQL. Athena itself writes the query result to the
workgroup's result location (or ``output_location``); that is Athena's own
output, not a write to the data being checked.

Rows come back through ``GetQueryResults``, page by page. Athena returns every
value as text with a column type; each column is cast to the matching Spark
type. Complex types (array, map, row, struct, varbinary, json) are a read
error. The first row of a ``SELECT`` result is the header; it is dropped when
it repeats the column names.

boto3 is an optional dependency: ``pip install "qa-core-recon[glue]"``.
``QA_CORE_RECON_ATHENA_ENDPOINT`` points the client at another endpoint,
such as a VPC endpoint.
"""

from __future__ import annotations

import os
import re
import time

from qa_core_recon.spec import Dataset

ATHENA_ENDPOINT_ENV = "QA_CORE_RECON_ATHENA_ENDPOINT"
ATHENA_TIMEOUT_ENV = "QA_CORE_RECON_ATHENA_TIMEOUT"
DEFAULT_TIMEOUT_SECONDS = 600.0
MAX_ROWS = 1_000_000
_POLL_SECONDS = 1.0

_SIMPLE_TYPES = {
    "string": "string",
    "varchar": "string",
    "char": "string",
    "boolean": "boolean",
    "tinyint": "tinyint",
    "smallint": "smallint",
    "integer": "int",
    "int": "int",
    "bigint": "bigint",
    "double": "double",
    "float": "float",
    "real": "float",
    "date": "date",
    "timestamp": "timestamp",
}


class AthenaError(ValueError):
    """The Athena table could not be read. This is a read error."""


def spark_type(athena_type: str) -> str | None:
    """Return the Spark SQL type for an Athena column type, or None."""
    text = athena_type.strip().lower()
    match = re.fullmatch(r"decimal\((\d+),\s*(\d+)\)", text)
    if match:
        return f"decimal({match.group(1)},{match.group(2)})"
    base = re.sub(r"\(\d+\)\Z", "", text)
    return _SIMPLE_TYPES.get(base)


def query_text(dataset: Dataset) -> str:
    """Return the one query the tool runs for this dataset."""
    return f'SELECT * FROM "{dataset.database}"."{dataset.table}"'


def _client(dataset: Dataset):
    try:
        import boto3
    except ImportError:
        raise AthenaError('format athena needs boto3: pip install "qa-core-recon[glue]"') from None
    kwargs: dict = {}
    region = dataset.region or os.environ.get("AWS_REGION") or os.environ.get("AWS_DEFAULT_REGION")
    if region:
        kwargs["region_name"] = region
    endpoint = os.environ.get(ATHENA_ENDPOINT_ENV, "").strip()
    if endpoint:
        kwargs["endpoint_url"] = endpoint
    return boto3.client("athena", **kwargs)


def _timeout() -> float:
    raw = os.environ.get(ATHENA_TIMEOUT_ENV, "").strip()
    if not raw:
        return DEFAULT_TIMEOUT_SECONDS
    try:
        value = float(raw)
    except ValueError:
        raise AthenaError(f"{ATHENA_TIMEOUT_ENV} must be a number of seconds") from None
    if value <= 0:
        raise AthenaError(f"{ATHENA_TIMEOUT_ENV} must be above zero")
    return value


def _error_code(exc: BaseException) -> str:
    response = getattr(exc, "response", None)
    if isinstance(response, dict):
        return str(response.get("Error", {}).get("Code", ""))
    return ""


def _fail(exc: BaseException, side: str, name: str) -> AthenaError:
    code = _error_code(exc)
    kind = exc.__class__.__name__
    if code in {"AccessDeniedException", "UnauthorizedOperation"}:
        return AthenaError(f"access denied querying {side} athena table {name}")
    if kind in {"NoCredentialsError", "PartialCredentialsError"}:
        return AthenaError(f"no AWS credentials found for {side} athena table {name}")
    if kind == "NoRegionError":
        return AthenaError(
            f"no AWS region for {side} athena table {name}; set region or AWS_REGION"
        )
    if kind in {"EndpointConnectionError", "ConnectTimeoutError"}:
        return AthenaError(f"cannot reach Athena for {side} athena table {name}")
    return AthenaError(f"cannot query {side} athena table {name}")


def run_query(dataset: Dataset, side: str) -> tuple[str, list[tuple[str, str]], list[list]]:
    """Run the query and return (query id, [(column, athena type)], rows of text)."""
    name = f"{dataset.database}.{dataset.table}"
    client = _client(dataset)
    request: dict = {
        "QueryString": query_text(dataset),
        "QueryExecutionContext": {"Database": dataset.database},
    }
    if dataset.workgroup:
        request["WorkGroup"] = dataset.workgroup
    if dataset.output_location:
        request["ResultConfiguration"] = {"OutputLocation": dataset.output_location}
    try:
        query_id = client.start_query_execution(**request)["QueryExecutionId"]
    except Exception as exc:
        raise _fail(exc, side, name) from None
    deadline = time.monotonic() + _timeout()
    while True:
        try:
            status = client.get_query_execution(QueryExecutionId=query_id)
        except Exception as exc:
            raise _fail(exc, side, name) from None
        state = status["QueryExecution"]["Status"]["State"]
        if state == "SUCCEEDED":
            break
        if state in {"FAILED", "CANCELLED"}:
            reason = status["QueryExecution"]["Status"].get("StateChangeReason", "")
            detail = f": {' '.join(str(reason).split())}" if reason else ""
            raise AthenaError(f"{side} athena query {query_id} {state.lower()}{detail}")
        if time.monotonic() >= deadline:
            try:
                client.stop_query_execution(QueryExecutionId=query_id)
            except Exception:
                pass
            raise AthenaError(
                f"{side} athena query {query_id} did not finish in time; "
                f"raise {ATHENA_TIMEOUT_ENV} to wait longer"
            )
        time.sleep(_POLL_SECONDS)
    columns: list[tuple[str, str]] | None = None
    rows: list[list] = []
    token = None
    first = True
    while True:
        kwargs: dict = {"QueryExecutionId": query_id, "MaxResults": 1000}
        if token:
            kwargs["NextToken"] = token
        try:
            page = client.get_query_results(**kwargs)
        except Exception as exc:
            raise _fail(exc, side, name) from None
        result = page.get("ResultSet", {})
        if columns is None:
            info = result.get("ResultSetMetadata", {}).get("ColumnInfo", [])
            columns = [(str(item["Name"]), str(item["Type"])) for item in info]
        for row in result.get("Rows", []):
            values = [cell.get("VarCharValue") for cell in row.get("Data", [])]
            if first:
                first = False
                if values == [column for column, _type in columns]:
                    continue
            if len(values) != len(columns):
                raise AthenaError(f"{side} athena query {query_id} returned a malformed row")
            rows.append(values)
            if len(rows) > MAX_ROWS:
                raise AthenaError(
                    f"{side} athena table {name} has more than {MAX_ROWS} rows; "
                    "read its files with format: glue instead"
                )
        token = page.get("NextToken")
        if not token:
            break
    if not columns:
        raise AthenaError(f"{side} athena query {query_id} returned no columns")
    return query_id, columns, rows
