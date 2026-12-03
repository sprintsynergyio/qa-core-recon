"""Resolve an AWS Glue Data Catalog table to the files it points at.

A dataset with ``format: glue`` names a ``database`` and a ``table``, and
optionally a ``catalog_id`` (the AWS account that owns the catalog) and a
``region``. Before any data is read, :func:`resolve_glue` calls
``glue:GetTable`` once per Glue dataset and replaces it with a plain dataset:

- An Iceberg table (``table_type`` ``ICEBERG``) is read from its current
  ``metadata_location``. The Iceberg runtime loads that metadata file
  directly, so no Glue catalog jar is needed. The metadata file must sit
  under the table location.
- A Parquet table (a Parquet input format or SerDe) is read from its
  storage location as Parquet.
- A CSV table (``OpenCSVSerde``, or ``LazySimpleSerDe`` with a text input
  format) is read from its storage location as CSV, with the table's
  delimiter, quote, and escape. ``skip.header.line.count`` must be ``1``,
  because the CSV reader takes column names from the header row.

The storage location must be an ``s3://`` (or ``s3a://``) URI, and it goes
through the same allowlist as any other path, so a catalog entry cannot point
a run outside the allowlist. Partitioned tables, views, and other formats are
read errors for now.

Credentials stay on the AWS default chain, the same one S3 uses. The region is
the dataset ``region``, else ``AWS_REGION``, else ``AWS_DEFAULT_REGION``.
``QA_CORE_RECON_GLUE_ENDPOINT``, when set, points the Glue client at another
endpoint (the tests use moto). boto3 is an optional dependency:
``pip install "qa-core-recon[glue]"``. Error lines name the side, the
database, and the table, and never include the AWS error text.
"""

import dataclasses
import os

from qa_core_recon.spec import CsvOptions, Dataset, Spec, is_s3_path

GLUE_ENDPOINT_ENV = "QA_CORE_RECON_GLUE_ENDPOINT"
_PARQUET_MARKERS = ("parquet",)
_CSV_SERDES = (
    "org.apache.hadoop.hive.serde2.opencsvserde",
    "org.apache.hadoop.hive.serde2.lazy.lazysimpleserde",
)


class GlueError(ValueError):
    """The Glue table could not be resolved. This is a read error."""


@dataclasses.dataclass(frozen=True)
class GlueSource:
    """What a Glue dataset resolved to, for the report."""

    database: str
    table: str
    format: str
    location: str


def uses_glue(spec: Spec) -> bool:
    return spec.source.format == "glue" or spec.target.format == "glue"


def resolve_glue(spec: Spec, client_factory=None) -> tuple[Spec, dict[str, GlueSource]]:
    """Return the spec with Glue datasets replaced, and what each one resolved to."""
    resolved: dict[str, GlueSource] = {}
    replacements = {}
    for side in ("source", "target"):
        dataset = getattr(spec, side)
        if dataset.format != "glue":
            continue
        client = (client_factory or _client)(dataset)
        table = _get_table(client, dataset, side)
        plain, info = _plain_dataset(table, dataset, side)
        replacements[side] = plain
        resolved[side] = info
    if not replacements:
        return spec, resolved
    return dataclasses.replace(spec, **replacements), resolved


def _client(dataset: Dataset):
    try:
        import boto3
    except ImportError:
        raise GlueError(
            'reading a Glue table needs boto3; install it with pip install "qa-core-recon[glue]"'
        ) from None
    kwargs: dict = {}
    region = dataset.region or _env_region()
    if region:
        kwargs["region_name"] = region
    endpoint = os.environ.get(GLUE_ENDPOINT_ENV, "").strip()
    if endpoint:
        kwargs["endpoint_url"] = endpoint
        kwargs.setdefault("region_name", "us-east-1")
    return boto3.client("glue", **kwargs)


def _env_region() -> str | None:
    for name in ("AWS_REGION", "AWS_DEFAULT_REGION"):
        value = os.environ.get(name, "").strip()
        if value:
            return value
    return None


def _name(dataset: Dataset) -> str:
    return f"{dataset.database}.{dataset.table}"


def _get_table(client, dataset: Dataset, side: str) -> dict:
    kwargs = {"DatabaseName": dataset.database, "Name": dataset.table}
    if dataset.catalog_id:
        kwargs["CatalogId"] = dataset.catalog_id
    try:
        return client.get_table(**kwargs)["Table"]
    except Exception as exc:
        code = _error_code(exc)
        name = _name(dataset)
        if code == "EntityNotFoundException":
            raise GlueError(f"{side} glue table {name} was not found") from None
        if code in {"AccessDeniedException", "UnauthorizedOperation"}:
            raise GlueError(f"access denied reading {side} glue table {name}") from None
        if exc.__class__.__name__ in {"NoCredentialsError", "PartialCredentialsError"}:
            raise GlueError(f"no AWS credentials found for {side} glue table {name}") from None
        if exc.__class__.__name__ in {"NoRegionError"}:
            raise GlueError(
                f"no AWS region for {side} glue table {name}; set region or AWS_REGION"
            ) from None
        if exc.__class__.__name__ in {"EndpointConnectionError", "ConnectTimeoutError"}:
            raise GlueError(f"cannot reach Glue for {side} glue table {name}") from None
        raise GlueError(f"cannot read {side} glue table {name}") from None


def _error_code(exc: BaseException) -> str:
    response = getattr(exc, "response", None)
    if isinstance(response, dict):
        return str(response.get("Error", {}).get("Code", ""))
    return ""


def _plain_dataset(table: dict, dataset: Dataset, side: str) -> tuple[Dataset, GlueSource]:
    name = _name(dataset)
    if table.get("TableType") == "VIRTUAL_VIEW":
        raise GlueError(f"{side} glue table {name} is a view, which is not supported")
    if table.get("PartitionKeys"):
        raise GlueError(f"{side} glue table {name} is partitioned, which is not supported yet")
    storage = table.get("StorageDescriptor") or {}
    location = _s3_location(storage.get("Location"), side, name)
    parameters = {str(k).lower(): str(v) for k, v in (table.get("Parameters") or {}).items()}
    if parameters.get("table_type", "").upper() == "ICEBERG":
        metadata = parameters.get("metadata_location", "")
        metadata = _s3_location(metadata, side, name, what="metadata location")
        if not metadata.startswith(location.rstrip("/") + "/"):
            raise GlueError(
                f"{side} glue table {name} metadata location is outside its table location"
            )
        plain = Dataset(path=location, format="iceberg", metadata_location=metadata)
        return plain, GlueSource(dataset.database, dataset.table, "iceberg", location)
    serde = storage.get("SerdeInfo") or {}
    library = str(serde.get("SerializationLibrary", "")).lower()
    input_format = str(storage.get("InputFormat", "")).lower()
    if any(marker in library or marker in input_format for marker in _PARQUET_MARKERS):
        plain = Dataset(path=location, format="parquet")
        return plain, GlueSource(dataset.database, dataset.table, "parquet", location)
    if library in _CSV_SERDES and "textinputformat" in input_format:
        options = _csv_options(serde.get("Parameters") or {}, parameters, library, side, name)
        plain = Dataset(path=location, format="csv", csv=options)
        return plain, GlueSource(dataset.database, dataset.table, "csv", location)
    raise GlueError(f"{side} glue table {name} has a storage format that is not supported")


def _s3_location(value: object, side: str, name: str, what: str = "location") -> str:
    text = str(value or "").strip()
    if text.startswith("s3a://"):
        text = "s3://" + text[len("s3a://") :]
    if not is_s3_path(text):
        raise GlueError(f"{side} glue table {name} {what} is not an s3:// URI")
    return text


def _csv_options(serde: dict, table: dict, library: str, side: str, name: str) -> CsvOptions:
    params = {str(k): str(v) for k, v in serde.items()}
    header = table.get("skip.header.line.count", params.get("skip.header.line.count", "0"))
    if header.strip() != "1":
        raise GlueError(
            f"{side} glue table {name} must set skip.header.line.count to 1, "
            "because column names come from the header row"
        )
    if library.endswith("opencsvserde"):
        delimiter = params.get("separatorChar", ",")
        quote = params.get("quoteChar", '"')
        escape = params.get("escapeChar", "\\")
    else:
        delimiter = params.get("field.delim", params.get("separatorChar", ","))
        quote = '"'
        escape = params.get("escape.delim", "\\")
    for label, char in (("delimiter", delimiter), ("quote", quote), ("escape", escape)):
        if len(char) != 1:
            raise GlueError(f"{side} glue table {name} {label} must be one character")
    return CsvOptions(delimiter=delimiter, quote=quote, escape=escape)


def describe(resolved: dict[str, GlueSource]) -> dict:
    """Return the report entry for the resolved Glue datasets."""
    return {
        side: {
            "database": info.database,
            "format": info.format,
            "location": info.location,
            "table": info.table,
        }
        for side, info in sorted(resolved.items())
    }
