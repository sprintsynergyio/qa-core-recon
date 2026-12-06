"""Load and validate a recon.yaml spec.

A malformed spec raises SpecError. A spec that is well formed but must not run
raises RefusalError. Callers map both to exit code 2. Nothing in this module
decides that two datasets differ, so it never uses exit code 1.

Monetary amounts are parsed with Decimal from quoted strings. A YAML float is
rejected and is never converted.

Amount ``scale`` is an integer from 0 through 38, Spark's maximum decimal
precision. An optional per-amount ``cast`` is ``half-even`` or ``half-up``.
``sampled`` is a required boolean. A true value is stored on the spec and is
refused when datasets are opened, not while parsing.

Parsing uses PyYAML's safe loader. A duplicate key at any level is a malformed
spec: the error names the key and its line. The last value is not kept.

Allowlist checks compare normalised local path components. They do not touch
the filesystem, so they do not resolve symlinks and they do not join paths to
the current directory. An allowlist entry that normalises to an empty path,
the filesystem root, or a path that still contains ".." is malformed. s3://
URIs keep key segments as written. A "." segment, a ".." segment, an empty
segment, a query, or a fragment is malformed rather than folded. A key
segment that contains a glob character (*, [, ], {, }, or \\) is malformed,
because Spark would expand it. One trailing slash is allowed on an s3://
path or allowlist entry and is not a segment. Bucket names must follow the
S3 naming rules. A local path whose first segment contains ":" is malformed,
so a value such as file:/etc/hosts cannot be read as a URI.

``format`` is ``csv``, ``parquet``, or ``iceberg``. An Iceberg dataset adds
``table`` and an optional ``snapshot_id``. Those keys are rejected on CSV and
Parquet. ``path`` is still the location the allowlist checks: a file or
directory for CSV and Parquet, and the Hadoop catalog warehouse for Iceberg.
``table`` is exactly ``namespace.table``, two parts, not a filesystem path.
Metadata table names and time-travel selectors are rejected.

``format: delta`` reads a Delta Lake table directory, local or ``s3://``.
``path`` is the table directory (the one that holds ``_delta_log``). An
optional ``version`` (a non-negative integer) reads that table version.
"""

import re
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from pathlib import Path

import yaml

from qa_core_recon.decimals import CAST_MODE_NAMES, DECIMAL_PRECISION
from qa_core_recon.refusals import Refusal, RefusalCode, RefusalError

SUPPORTED_VERSION = 1
SUPPORTED_FORMATS = frozenset(
    {"csv", "parquet", "iceberg", "delta", "glue", "jdbc", "athena", "snowflake"}
)
# A Glue database or table name: lowercase letters, digits, and underscores
# are what Glue stores; hyphens are allowed by the console, so they are too.
_GLUE_NAME = re.compile(r"[A-Za-z0-9_][A-Za-z0-9_-]{0,254}\Z")
_GLUE_CATALOG_ID = re.compile(r"[0-9]{12}\Z")
_AWS_REGION = re.compile(r"[a-z]{2}(?:-[a-z]+)+-[0-9]\Z")
_SNAPSHOT_ID_MIN = -1 << 63
_SNAPSHOT_ID_MAX = (1 << 63) - 1
# One directory name under the warehouse. A dot or a slash would add or climb
# a directory. A leading digit is rejected so Spark can use the name unquoted.
_IDENTIFIER_PART = re.compile(r"[A-Za-z_][A-Za-z0-9_]*\Z")
# Iceberg treats these as metadata tables or the changelog view (`changes`),
# and the selector pattern below as a snapshot, branch, or tag, when they
# appear as a name part. Two-part identifiers stop a third part. Rejecting
# the names themselves covers a table or namespace such as "snapshots".
_RESERVED_TABLE_PARTS = frozenset(
    {
        "changes",
        "entries",
        "files",
        "data_files",
        "delete_files",
        "history",
        "metadata_log_entries",
        "snapshots",
        "refs",
        "manifests",
        "partitions",
        "position_deletes",
        "all_data_files",
        "all_delete_files",
        "all_files",
        "all_manifests",
        "all_entries",
    }
)
_SELECTOR_PART = re.compile(
    r"(?:snapshot_id_\d+|at_timestamp_\d+|branch_.*|tag_.*)\Z",
    re.IGNORECASE,
)
# General-purpose bucket rules: 3 to 63 characters, lowercase letters, digits,
# dots, and hyphens, starting and ending with a letter or digit. Adjacent
# dots, an IP-shaped name, the punycode prefix, and reserved suffixes are
# rejected in _require_bucket_name.
_BUCKET_NAME = re.compile(r"[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]\Z")
_BUCKET_IP = re.compile(r"(?:\d{1,3}\.){3}\d{1,3}\Z")
_BUCKET_FORBIDDEN_PREFIXES = ("xn--", "sthree-", "amzn-s3-demo-")
_BUCKET_FORBIDDEN_SUFFIXES = (
    "-s3alias",
    "--ol-s3",
    ".mrap",
    "--x-s3",
    "--table-s3",
)
# Spark globs these characters when it opens a Parquet or CSV path.
_GLOB_CHARS = frozenset("*?[]{}\\")

_TOP_LEVEL = (
    "version",
    "source",
    "target",
    "keys",
    "amounts",
    "group_by",
    "hash_columns",
    "tolerance",
    "sampled",
    "allowlist",
    "example_limit",
    "export",
    "rename",
    "where",
    "columns",
)
# Optional top-level keys. Every other key in _TOP_LEVEL is required.
_OPTIONAL = frozenset({"keys", "example_limit", "export", "rename", "where", "columns"})
# Normalize steps, applied in this order whatever order the spec lists them.
NORMALIZE_STEPS = ("trim", "collapse_spaces", "lower", "upper", "empty_as_null")
WHERE_OPS = ("=", "!=", "<", "<=", ">", ">=", "in", "not_in", "is_null", "not_null")
_WHERE_NO_VALUE = frozenset({"is_null", "not_null"})
_WHERE_LIST = frozenset({"in", "not_in"})
MAX_WHERE_VALUES = 1000
_REQUIRED = tuple(key for key in _TOP_LEVEL if key not in _OPTIONAL)
DEFAULT_EXAMPLE_LIMIT = 20
MAX_EXAMPLE_LIMIT = 10_000
EXPORT_FORMATS = frozenset({"csv", "parquet"})
_S3_SCHEME = "s3://"
_JDBC_SCHEME = "jdbc:"
_ATHENA_SCHEME = "athena://"
_SNOWFLAKE_SCHEME = "snowflake://"
# An account identifier: orgname-account, or a locator with region and cloud.
_SNOWFLAKE_ACCOUNT = re.compile(r"[A-Za-z0-9](?:[A-Za-z0-9_.-]{0,253}[A-Za-z0-9])?\Z")
# An unquoted-style Snowflake identifier. It is quoted in the query, so it is
# used exactly as written.
_SNOWFLAKE_NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_$]{0,254}\Z")
# Keys that would put a credential in the spec, and so in report.json.
_SNOWFLAKE_SECRET_KEYS = frozenset(
    {"user", "username", "password", "private_key", "private_key_file", "token", "authenticator"}
)
_JDBC_URL = re.compile(r"jdbc:[a-z0-9]+:[^\s]+\Z")
# A credential in the URL would end up in report.json and in logs.
_JDBC_SECRET = re.compile(r"(?:password|passwd|pwd|user|username|secret|token)\s*=", re.I)
_JDBC_TABLE = re.compile(r"[A-Za-z_][A-Za-z0-9_$]*(?:\.[A-Za-z_][A-Za-z0-9_$]*)?\Z")
_JAVA_CLASS = re.compile(r"[A-Za-z_$][A-Za-z0-9_$]*(?:\.[A-Za-z_$][A-Za-z0-9_$]*)+\Z")
_ENV_NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_]*\Z")
_ATHENA_WORKGROUP = re.compile(r"[A-Za-z0-9._-]{1,128}\Z")


class SpecError(ValueError):
    """The spec is malformed. Refusals were not evaluated."""


CSV_ENCODINGS = ("UTF-8", "ISO-8859-1", "windows-1252", "US-ASCII")
_CSV_ENCODING_NAMES = {name.casefold(): name for name in CSV_ENCODINGS}
_CSV_ENCODING_NAMES.update({"utf8": "UTF-8", "latin1": "ISO-8859-1", "cp1252": "windows-1252"})


@dataclass(frozen=True)
class CsvOptions:
    """How a CSV dataset is split into fields. The defaults are the 0.1 behaviour."""

    delimiter: str = ","
    quote: str = '"'
    escape: str = "\\"
    encoding: str = "UTF-8"
    # When true, a quoted field may hold line breaks. The header stays one line.
    multiline: bool = False


@dataclass(frozen=True)
class Dataset:
    path: str
    format: str
    table: str | None = None
    snapshot_id: int | None = None
    csv: CsvOptions = CsvOptions()
    # format delta only: the table version to read (Delta time travel).
    delta_version: int | None = None
    # format glue only. ``table`` holds the Glue table name.
    database: str | None = None
    catalog_id: str | None = None
    region: str | None = None
    # Set when a Glue Iceberg table is resolved: read this metadata file.
    metadata_location: str | None = None
    # format jdbc only. ``path`` holds the URL and ``table`` the table name.
    driver: str | None = None
    driver_jar: str | None = None
    user_env: str | None = None
    password_env: str | None = None
    # format athena only. ``database`` and ``table`` name the table; ``path``
    # is ``athena://<database>/<table>`` so the allowlist can cover it.
    workgroup: str | None = None
    output_location: str | None = None
    # format snowflake only. ``database`` and ``table`` are reused; ``path``
    # is ``snowflake://<account>/<database>/<schema>/<table>``.
    account: str | None = None
    schema_name: str | None = None
    warehouse: str | None = None
    role: str | None = None
    # format glue only: partition key to allowed values. Only matching
    # partitions are listed and read.
    partition_filter: tuple[tuple[str, tuple[str, ...]], ...] = ()
    # Set when a partitioned Glue table is resolved: one entry per partition.
    parts: tuple["PartitionPart", ...] = ()
    # Partition key names and Glue types, in table order.
    partition_keys: tuple[tuple[str, str], ...] = ()


@dataclass(frozen=True)
class PartitionPart:
    """One Glue partition: its storage location and its key values."""

    location: str
    values: tuple[str, ...]


@dataclass(frozen=True)
class Amount:
    column: str
    scale: int
    cast: str | None = None


@dataclass(frozen=True)
class Tolerance:
    value: Decimal
    reason: str


@dataclass(frozen=True)
class ColumnTolerance:
    """Numeric tolerance for one compared column.

    A pair passes when ``|s - t| <= absolute`` or
    ``|s - t| <= relative * max(|s|, |t|)``. A side that is not set does not
    pass anything.
    """

    absolute: Decimal | None
    relative: Decimal | None
    reason: str


@dataclass(frozen=True)
class ColumnRule:
    """Per-column rules from the ``columns`` spec key."""

    column: str
    normalize: tuple[str, ...] = ()
    tolerance: ColumnTolerance | None = None


@dataclass(frozen=True)
class Export:
    """Write every missing, extra, and changed key to files beside the report."""

    format: str


@dataclass(frozen=True)
class Condition:
    """One row filter condition. Values are strings, integers, or booleans."""

    column: str
    op: str
    value: object = None


@dataclass(frozen=True)
class Spec:
    version: int
    source: Dataset
    target: Dataset
    keys: tuple[str, ...]
    amounts: tuple[Amount, ...]
    group_by: tuple[str, ...]
    hash_columns: tuple[str, ...]
    tolerance: Tolerance
    sampled: bool
    allowlist: tuple[str, ...]
    example_limit: int = DEFAULT_EXAMPLE_LIMIT
    export: Export | None = None
    # Source column name to target column name. Every other spec field uses
    # source names. The target is renamed right after it is opened.
    rename: tuple[tuple[str, str], ...] = ()
    # Conditions joined with AND, applied to both sides after the rename.
    where: tuple[Condition, ...] = ()
    # Per-column normalize steps and numeric tolerances, sorted by column.
    columns: tuple[ColumnRule, ...] = ()

    def rule_for(self, column: str) -> ColumnRule | None:
        for rule in self.columns:
            if rule.column == column:
                return rule
        return None


@dataclass(frozen=True)
class _LocalPath:
    absolute: bool
    parts: tuple[str, ...]


@dataclass(frozen=True)
class _S3Path:
    bucket: str
    parts: tuple[str, ...]


@dataclass(frozen=True)
class _JdbcPath:
    url: str


@dataclass(frozen=True)
class _AthenaPath:
    parts: tuple[str, ...]


@dataclass(frozen=True)
class _SnowflakePath:
    parts: tuple[str, ...]


class _SafeUniqueKeyLoader(yaml.SafeLoader):
    """Safe loader that rejects a repeated key instead of keeping the last one."""


def _construct_unique_mapping(loader: yaml.SafeLoader, node: yaml.Node, deep: bool = False) -> dict:
    if not isinstance(node, yaml.MappingNode):
        raise yaml.constructor.ConstructorError(
            None,
            None,
            f"expected a mapping node, but found {node.id}",
            node.start_mark,
        )
    seen: set[object] = set()
    for key_node, _value_node in node.value:
        key = loader.construct_object(key_node, deep=deep)
        try:
            repeated = key in seen
        except TypeError:
            continue
        if repeated:
            line = key_node.start_mark.line + 1
            raise SpecError(f"duplicate key {key!r} at line {line}")
        seen.add(key)
    return yaml.constructor.SafeConstructor.construct_mapping(loader, node, deep)


_SafeUniqueKeyLoader.add_constructor(
    yaml.resolver.BaseResolver.DEFAULT_MAPPING_TAG,
    _construct_unique_mapping,
)


def load_spec(path: Path | str) -> Spec:
    """Read a spec file and return it, or raise SpecError or RefusalError."""
    spec = load_spec_shape(path)
    enforce_spec_refusals(spec)
    return spec


def parse_spec(text: str) -> Spec:
    """Parse spec text. Shape is checked before any refusal."""
    spec = parse_spec_shape(text)
    enforce_spec_refusals(spec)
    return spec


def parse_spec_shape(text: str) -> Spec:
    """Parse spec text into a spec. Refusals are not applied yet.

    A missing or empty key list is stored as an empty key tuple. Call
    :func:`enforce_spec_refusals` before using the spec to run.
    """
    data = _load_mapping(text)
    _reject_unknown(data, _TOP_LEVEL, "spec")
    for key in _REQUIRED:
        if key not in data:
            raise SpecError(f"missing {key}")

    version = _require_int(data["version"], "version")
    if version != SUPPORTED_VERSION:
        raise SpecError(
            f"unsupported spec version {version}; only version {SUPPORTED_VERSION} is supported"
        )

    source = _dataset(data["source"], "source")
    target = _dataset(data["target"], "target")
    keys = _keys(data)
    amounts = _amounts(data["amounts"])
    group_by = _name_list(data["group_by"], "group_by")
    hash_columns = _name_list(data["hash_columns"], "hash_columns")
    tolerance = _tolerance(data["tolerance"])
    sampled = _sampled(data["sampled"])
    allowlist = _name_list(data["allowlist"], "allowlist")
    example_limit = _example_limit(data)
    export = _export(data)
    rename = _rename(data)
    where = _where(data)
    columns = _columns(data, keys or (), amounts, group_by, hash_columns, where)

    if source.format != "glue":
        _require_location(source.path, "source.path")
    if target.format != "glue":
        _require_location(target.path, "target.path")
    for index, entry in enumerate(allowlist):
        _require_allowlist_entry(entry, f"allowlist[{index}]")

    return Spec(
        version=version,
        source=source,
        target=target,
        keys=keys if keys is not None else (),
        amounts=amounts,
        group_by=group_by,
        hash_columns=hash_columns,
        tolerance=tolerance,
        sampled=sampled,
        allowlist=allowlist,
        example_limit=example_limit,
        export=export,
        rename=rename,
        where=where,
        columns=columns,
    )


def enforce_spec_refusals(spec: Spec) -> None:
    """Raise the first spec-level refusal. Shape errors are not checked here."""
    if not spec.keys:
        raise RefusalError(Refusal(RefusalCode.MISSING_KEY, "the spec has no business key"))
    if spec.tolerance.value > 0 and spec.tolerance.reason.strip() == "":
        raise RefusalError(
            Refusal(
                RefusalCode.TOLERANCE_WITHOUT_REASON,
                "tolerance is above zero and reason is empty",
            )
        )
    for rule in spec.columns:
        tolerance = rule.tolerance
        if tolerance is None or tolerance.reason.strip():
            continue
        values = (tolerance.absolute, tolerance.relative)
        if any(value is not None and value > 0 for value in values):
            raise RefusalError(
                Refusal(
                    RefusalCode.TOLERANCE_WITHOUT_REASON,
                    f"columns.{rule.column}.tolerance is above zero and reason is empty",
                )
            )
    for label, dataset in (("source", spec.source), ("target", spec.target)):
        # A Glue table has no path until it is resolved. Its storage location
        # is checked against the allowlist then, before any read.
        if dataset.format == "glue":
            continue
        if not _path_allowed(dataset.path, spec.allowlist):
            raise RefusalError(
                Refusal(
                    RefusalCode.PATH_NOT_ALLOWED,
                    f"{label} path {dataset.path!r} is outside the allowlist",
                )
            )


def load_spec_shape(path: Path | str) -> Spec:
    """Read a spec file and return its shape, or raise SpecError.

    Spec-level refusals are left for :func:`enforce_spec_refusals`, so the
    caller can see the dataset paths even when the spec must not run.
    """
    spec_path = Path(path)
    try:
        text = spec_path.read_text(encoding="utf-8")
    except FileNotFoundError:
        raise SpecError(f"spec file not found: {spec_path}") from None
    except IsADirectoryError:
        raise SpecError(f"spec path is a directory: {spec_path}") from None
    except PermissionError:
        raise SpecError(f"permission denied reading spec file: {spec_path}") from None
    except UnicodeDecodeError:
        raise SpecError(f"spec file is not valid UTF-8: {spec_path}") from None
    except OSError as exc:
        detail = exc.strerror or str(exc)
        raise SpecError(f"cannot read spec file {spec_path}: {detail}") from None
    return parse_spec_shape(text)


def _load_mapping(text: str) -> dict:
    try:
        # SafeLoader subclass: Python object tags stay rejected, duplicate keys do not.
        loaded = yaml.load(text, Loader=_SafeUniqueKeyLoader)
    except RecursionError:
        raise SpecError("YAML is nested too deeply") from None
    except yaml.YAMLError as exc:
        detail = " ".join(str(exc).split())
        raise SpecError(f"invalid YAML: {detail}") from None
    if not isinstance(loaded, dict):
        raise SpecError("spec must be a mapping")
    return loaded


def _dataset(value: object, label: str) -> Dataset:
    mapping = _require_mapping(value, label)
    # table and snapshot_id exist only on Iceberg. Any other format, including
    # a missing or invalid one, treats them as unknown keys.
    if mapping.get("format") == "iceberg":
        allowed = ("path", "format", "table", "snapshot_id")
    elif mapping.get("format") == "csv":
        allowed = ("path", "format", "csv")
    elif mapping.get("format") == "delta":
        allowed = ("path", "format", "version")
    elif mapping.get("format") == "glue":
        return _glue_dataset(mapping, label)
    elif mapping.get("format") == "jdbc":
        return _jdbc_dataset(mapping, label)
    elif mapping.get("format") == "athena":
        return _athena_dataset(mapping, label)
    elif mapping.get("format") == "snowflake":
        return _snowflake_dataset(mapping, label)
    else:
        allowed = ("path", "format")
    _reject_unknown(mapping, allowed, label)
    if "path" not in mapping:
        raise SpecError(f"missing {label}.path")
    if "format" not in mapping:
        raise SpecError(f"missing {label}.format")
    path = _require_text(mapping["path"], f"{label}.path")
    fmt = _require_str(mapping["format"], f"{label}.format")
    if fmt not in SUPPORTED_FORMATS:
        raise SpecError(
            f"unsupported {label} format {fmt!r}; "
            "use csv, parquet, iceberg, delta, glue, jdbc, athena, or snowflake"
        )
    table = None
    snapshot_id = None
    if fmt == "iceberg":
        if "table" not in mapping:
            raise SpecError(f"missing {label}.table")
        table = _require_table_identifier(mapping["table"], f"{label}.table")
        snapshot_id = _optional_snapshot(mapping, label)
    delta_version = None
    if fmt == "delta" and "version" in mapping:
        delta_version = _require_int(mapping["version"], f"{label}.version")
        if delta_version < 0 or delta_version > _SNAPSHOT_ID_MAX:
            raise SpecError(f"{label}.version must be a non-negative integer")
    csv_options = _csv_options(mapping.get("csv"), f"{label}.csv")
    return Dataset(
        path=path,
        format=fmt,
        table=table,
        snapshot_id=snapshot_id,
        csv=csv_options,
        delta_version=delta_version,
    )


def _glue_dataset(mapping: dict, label: str) -> Dataset:
    _reject_unknown(
        mapping, ("format", "database", "table", "catalog_id", "region", "partitions"), label
    )
    for key in ("database", "table"):
        if key not in mapping:
            raise SpecError(f"missing {label}.{key}")
    names = {}
    for key in ("database", "table"):
        text = _require_text(mapping[key], f"{label}.{key}")
        if _GLUE_NAME.fullmatch(text) is None:
            raise SpecError(
                f"{label}.{key} must be letters, digits, underscores, or hyphens, "
                "up to 255 characters"
            )
        names[key] = text
    catalog_id = None
    if "catalog_id" in mapping:
        catalog_id = _require_str(mapping["catalog_id"], f"{label}.catalog_id")
        if _GLUE_CATALOG_ID.fullmatch(catalog_id) is None:
            raise SpecError(f"{label}.catalog_id must be a 12-digit AWS account id in quotes")
    region = None
    if "region" in mapping:
        region = _require_str(mapping["region"], f"{label}.region")
        if _AWS_REGION.fullmatch(region) is None:
            raise SpecError(f"{label}.region must be an AWS region such as 'us-east-1'")
    partition_filter = _partition_filter(mapping, label) if "partitions" in mapping else ()
    return Dataset(
        path="",
        format="glue",
        table=names["table"],
        database=names["database"],
        catalog_id=catalog_id,
        region=region,
        partition_filter=partition_filter,
    )


MAX_PARTITION_VALUES = 1000


def _partition_filter(mapping: dict, label: str) -> tuple[tuple[str, tuple[str, ...]], ...]:
    label = f"{label}.partitions"
    raw = _require_mapping(mapping["partitions"], label)
    if not raw:
        raise SpecError(f"{label} must not be empty")
    found = []
    for key, value in raw.items():
        name = _require_text(key, f"{label} key")
        if _GLUE_NAME.fullmatch(name) is None:
            raise SpecError(f"{label} key {name!r} must be a Glue column name")
        item = f"{label}.{name}"
        values = value if isinstance(value, list) else [value]
        if not values or len(values) > MAX_PARTITION_VALUES:
            raise SpecError(f"{item} must be a string or a list of 1 to 1000 strings")
        texts = []
        for index, entry in enumerate(values):
            if not isinstance(entry, str):
                raise SpecError(f"{item} values must be quoted strings (value {index} is not)")
            if "\n" in entry or "\r" in entry:
                raise SpecError(f"{item} values must be single-line strings")
            texts.append(entry)
        if len(set(texts)) != len(texts):
            raise SpecError(f"{item} lists a value twice")
        found.append((name, tuple(sorted(texts))))
    found.sort()
    return tuple(found)


def _jdbc_dataset(mapping: dict, label: str) -> Dataset:
    _reject_unknown(
        mapping,
        ("format", "url", "table", "driver", "driver_jar", "user_env", "password_env"),
        label,
    )
    for key in ("url", "table", "driver"):
        if key not in mapping:
            raise SpecError(f"missing {label}.{key}")
    url = _require_text(mapping["url"], f"{label}.url")
    if _JDBC_URL.fullmatch(url) is None:
        raise SpecError(f"{label}.url must be a jdbc: URL such as 'jdbc:postgresql://host/db'")
    if _JDBC_SECRET.search(url) is not None or _jdbc_userinfo(url):
        raise SpecError(
            f"{label}.url must not hold a user or password; use {label}.user_env and "
            f"{label}.password_env"
        )
    table = _require_text(mapping["table"], f"{label}.table")
    if _JDBC_TABLE.fullmatch(table) is None:
        raise SpecError(
            f"{label}.table must be a table name or schema.table, letters, digits, '_' or '$'"
        )
    driver = _require_text(mapping["driver"], f"{label}.driver")
    if _JAVA_CLASS.fullmatch(driver) is None:
        raise SpecError(f"{label}.driver must be a Java class name such as 'org.postgresql.Driver'")
    driver_jar = None
    if "driver_jar" in mapping:
        driver_jar = _require_text(mapping["driver_jar"], f"{label}.driver_jar")
        if not driver_jar.endswith(".jar") or "://" in driver_jar or "," in driver_jar:
            raise SpecError(f"{label}.driver_jar must be a local path to a .jar file")
    envs: dict[str, str | None] = {}
    for key in ("user_env", "password_env"):
        envs[key] = None
        if key in mapping:
            name = _require_text(mapping[key], f"{label}.{key}")
            if _ENV_NAME.fullmatch(name) is None:
                raise SpecError(f"{label}.{key} must be an environment variable name")
            envs[key] = name
    return Dataset(
        path=url,
        format="jdbc",
        table=table,
        driver=driver,
        driver_jar=driver_jar,
        user_env=envs["user_env"],
        password_env=envs["password_env"],
    )


def _jdbc_userinfo(url: str) -> bool:
    """True when the URL has ``user:password@host`` or ``user@host`` after ``//``."""
    _scheme, separator, rest = url.partition("//")
    if not separator:
        return False
    authority = re.split(r"[/?;]", rest, maxsplit=1)[0]
    return "@" in authority


def _athena_dataset(mapping: dict, label: str) -> Dataset:
    _reject_unknown(
        mapping,
        ("format", "database", "table", "workgroup", "region", "output_location"),
        label,
    )
    names = {}
    for key in ("database", "table"):
        if key not in mapping:
            raise SpecError(f"missing {label}.{key}")
        text = _require_text(mapping[key], f"{label}.{key}")
        if _IDENTIFIER_PART.fullmatch(text) is None:
            raise SpecError(
                f"{label}.{key} must be letters, digits, and underscores, "
                "starting with a letter or underscore"
            )
        names[key] = text
    workgroup = None
    if "workgroup" in mapping:
        workgroup = _require_text(mapping["workgroup"], f"{label}.workgroup")
        if _ATHENA_WORKGROUP.fullmatch(workgroup) is None:
            raise SpecError(f"{label}.workgroup must be an Athena workgroup name")
    region = None
    if "region" in mapping:
        region = _require_str(mapping["region"], f"{label}.region")
        if _AWS_REGION.fullmatch(region) is None:
            raise SpecError(f"{label}.region must be an AWS region such as 'us-east-1'")
    output_location = None
    if "output_location" in mapping:
        output_location = _require_text(mapping["output_location"], f"{label}.output_location")
        if not is_s3_path(output_location):
            raise SpecError(f"{label}.output_location must be an s3:// URI")
        _parse_s3(output_location, f"{label}.output_location")
    return Dataset(
        path=f"{_ATHENA_SCHEME}{names['database']}/{names['table']}",
        format="athena",
        table=names["table"],
        database=names["database"],
        region=region,
        workgroup=workgroup,
        output_location=output_location,
    )


def _snowflake_dataset(mapping: dict, label: str) -> Dataset:
    secrets = sorted(str(key) for key in mapping if key in _SNOWFLAKE_SECRET_KEYS)
    if secrets:
        raise SpecError(
            f"{label} must not hold credentials ({', '.join(secrets)}); set SNOWFLAKE_USER and "
            "SNOWFLAKE_PASSWORD or SNOWFLAKE_PRIVATE_KEY_FILE in the environment"
        )
    _reject_unknown(
        mapping,
        ("format", "account", "database", "schema", "table", "warehouse", "role"),
        label,
    )
    if "account" not in mapping:
        raise SpecError(f"missing {label}.account")
    account = _require_text(mapping["account"], f"{label}.account")
    if _SNOWFLAKE_ACCOUNT.fullmatch(account) is None:
        raise SpecError(
            f"{label}.account must be a Snowflake account identifier such as 'myorg-myaccount'"
        )
    names: dict[str, str | None] = {}
    for key in ("database", "schema", "table", "warehouse", "role"):
        names[key] = None
        if key not in mapping:
            if key in ("database", "schema", "table"):
                raise SpecError(f"missing {label}.{key}")
            continue
        text = _require_text(mapping[key], f"{label}.{key}")
        if _SNOWFLAKE_NAME.fullmatch(text) is None:
            raise SpecError(
                f"{label}.{key} must be letters, digits, underscores, and $, "
                "starting with a letter or underscore"
            )
        names[key] = text
    return Dataset(
        path=f"{_SNOWFLAKE_SCHEME}{account}/{names['database']}/{names['schema']}/{names['table']}",
        format="snowflake",
        table=names["table"],
        database=names["database"],
        account=account,
        schema_name=names["schema"],
        warehouse=names["warehouse"],
        role=names["role"],
    )


def _csv_options(value: object, label: str) -> CsvOptions:
    if value is None:
        return CsvOptions()
    mapping = _require_mapping(value, label)
    _reject_unknown(mapping, ("delimiter", "quote", "escape", "encoding", "multiline"), label)
    defaults = CsvOptions()
    chars = {}
    for name in ("delimiter", "quote", "escape"):
        if name not in mapping:
            chars[name] = getattr(defaults, name)
            continue
        text = _require_str(mapping[name], f"{label}.{name}")
        if len(text) != 1:
            raise SpecError(f"{label}.{name} must be exactly one character")
        if text in "\r\n":
            raise SpecError(f"{label}.{name} must not be a line break")
        chars[name] = text
    if chars["delimiter"] == chars["quote"]:
        raise SpecError(f"{label}.delimiter and {label}.quote must differ")
    if chars["delimiter"] == chars["escape"]:
        raise SpecError(f"{label}.delimiter and {label}.escape must differ")
    encoding = defaults.encoding
    if "encoding" in mapping:
        raw = _require_str(mapping["encoding"], f"{label}.encoding")
        encoding = _CSV_ENCODING_NAMES.get(raw.casefold().replace("_", "-"))
        if encoding is None:
            encoding = _CSV_ENCODING_NAMES.get(raw.casefold())
        if encoding is None:
            allowed = ", ".join(CSV_ENCODINGS)
            raise SpecError(f"unsupported {label}.encoding {raw!r}; use one of {allowed}")
    multiline = False
    if "multiline" in mapping:
        multiline = mapping["multiline"]
        if not isinstance(multiline, bool):
            raise SpecError(f"{label}.multiline must be a boolean")
    return CsvOptions(
        delimiter=chars["delimiter"],
        quote=chars["quote"],
        escape=chars["escape"],
        encoding=encoding,
        multiline=multiline,
    )


def _require_table_identifier(value: object, label: str) -> str:
    text = _require_text(value, label)
    parts = text.split(".")
    # Exactly namespace.table. A third part is how Iceberg names metadata
    # tables and time-travel selectors (table.snapshots, table.snapshot_id_1).
    if len(parts) != 2 or any(part == "" for part in parts):
        raise SpecError(f"{label} must be a namespace.table identifier, such as 'payments.txn'")
    for part in parts:
        if _IDENTIFIER_PART.fullmatch(part) is None:
            raise SpecError(
                f"{label} part {part!r} must start with a letter or underscore "
                "and contain only letters, digits, and underscores"
            )
        if part.casefold() in _RESERVED_TABLE_PARTS or _SELECTOR_PART.fullmatch(part):
            raise SpecError(
                f"{label} part {part!r} is a reserved Iceberg name; "
                "use snapshot_id to pick a snapshot"
            )
    return text


def _optional_snapshot(mapping: dict, label: str) -> int | None:
    if "snapshot_id" not in mapping:
        return None
    value = _require_int(mapping["snapshot_id"], f"{label}.snapshot_id")
    if value < _SNAPSHOT_ID_MIN or value > _SNAPSHOT_ID_MAX:
        raise SpecError(f"{label}.snapshot_id must fit in a 64-bit signed integer")
    return value


def _keys(data: dict) -> tuple[str, ...] | None:
    """Return the business keys, or None when they are absent, null, or empty."""
    if "keys" not in data or data["keys"] is None:
        return None
    value = data["keys"]
    if not isinstance(value, list):
        raise SpecError("keys must be a list")
    if len(value) == 0:
        return None
    return tuple(_require_text(item, f"keys[{index}]") for index, item in enumerate(value))


def _example_limit(data: dict) -> int:
    if "example_limit" not in data:
        return DEFAULT_EXAMPLE_LIMIT
    value = _require_int(data["example_limit"], "example_limit")
    if value < 1 or value > MAX_EXAMPLE_LIMIT:
        raise SpecError(f"example_limit must be from 1 to {MAX_EXAMPLE_LIMIT}")
    return value


def _export(data: dict) -> Export | None:
    if "export" not in data or data["export"] is None:
        return None
    mapping = _require_mapping(data["export"], "export")
    _reject_unknown(mapping, ("format",), "export")
    if "format" not in mapping:
        raise SpecError("missing export.format")
    fmt = _require_str(mapping["format"], "export.format")
    if fmt not in EXPORT_FORMATS:
        raise SpecError(f"unsupported export.format {fmt!r}; use csv or parquet")
    return Export(format=fmt)


def _rename(data: dict) -> tuple[tuple[str, str], ...]:
    """Return (source name, target name) pairs, sorted by source name."""
    if "rename" not in data or data["rename"] is None:
        return ()
    mapping = _require_mapping(data["rename"], "rename")
    pairs: list[tuple[str, str]] = []
    seen_targets: dict[str, str] = {}
    for key, value in mapping.items():
        if not isinstance(key, str):
            raise SpecError("rename keys must be strings")
        source = _require_text(key, "rename key")
        target = _require_text(value, f"rename[{source!r}]")
        if source == target:
            raise SpecError(f"rename[{source!r}] maps a column to its own name")
        if target in seen_targets:
            raise SpecError(
                f"rename maps both {seen_targets[target]!r} and {source!r} to {target!r}"
            )
        seen_targets[target] = source
        pairs.append((source, target))
    pairs.sort()
    return tuple(pairs)


def _where_value(value: object, label: str) -> object:
    # A float is not exact, and a null needs is_null, so both are rejected.
    if isinstance(value, bool) or isinstance(value, int):
        return value
    if isinstance(value, str):
        if "\n" in value or "\r" in value:
            raise SpecError(f"{label} must be a single line")
        return value
    raise SpecError(f"{label} must be a string, an integer, or a boolean")


def _where(data: dict) -> tuple[Condition, ...]:
    if "where" not in data or data["where"] is None:
        return ()
    value = data["where"]
    if not isinstance(value, list):
        raise SpecError("where must be a list")
    conditions: list[Condition] = []
    for index, item in enumerate(value):
        label = f"where[{index}]"
        mapping = _require_mapping(item, label)
        _reject_unknown(mapping, ("column", "op", "value"), label)
        if "column" not in mapping:
            raise SpecError(f"missing {label}.column")
        if "op" not in mapping:
            raise SpecError(f"missing {label}.op")
        column = _require_text(mapping["column"], f"{label}.column")
        op = _require_str(mapping["op"], f"{label}.op")
        if op not in WHERE_OPS:
            raise SpecError(f"unsupported {label}.op {op!r}; use {', '.join(WHERE_OPS)}")
        if op in _WHERE_NO_VALUE:
            if "value" in mapping:
                raise SpecError(f"{label}.value is not used with {op}")
            conditions.append(Condition(column=column, op=op))
            continue
        if "value" not in mapping:
            raise SpecError(f"missing {label}.value")
        raw = mapping["value"]
        if op in _WHERE_LIST:
            if not isinstance(raw, list) or not raw:
                raise SpecError(f"{label}.value must be a non-empty list for {op}")
            if len(raw) > MAX_WHERE_VALUES:
                raise SpecError(f"{label}.value has more than {MAX_WHERE_VALUES} items")
            items = tuple(
                _where_value(entry, f"{label}.value[{position}]")
                for position, entry in enumerate(raw)
            )
            conditions.append(Condition(column=column, op=op, value=items))
            continue
        conditions.append(
            Condition(column=column, op=op, value=_where_value(raw, f"{label}.value"))
        )
    return tuple(conditions)


def _columns(
    data: dict,
    keys: tuple[str, ...],
    amounts: tuple[Amount, ...],
    group_by: tuple[str, ...],
    hash_columns: tuple[str, ...],
    where: tuple[Condition, ...],
) -> tuple[ColumnRule, ...]:
    if "columns" not in data:
        return ()
    mapping = _require_mapping(data["columns"], "columns")
    if not mapping:
        raise SpecError("columns must not be empty")
    amount_names = {amount.column for amount in amounts}
    used = {*keys, *group_by, *hash_columns, *(item.column for item in where)}
    rules: list[ColumnRule] = []
    for name, value in mapping.items():
        column = _require_text(name, "columns key")
        label = f"columns.{column}"
        rule = _require_mapping(value, label)
        _reject_unknown(rule, ("normalize", "tolerance"), label)
        if not rule:
            raise SpecError(f"{label} must set normalize or tolerance")
        if column in amount_names:
            raise SpecError(
                f"{label} names an amount column; amounts are exact decimals and take no rules"
            )
        normalize = _normalize(rule, label) if "normalize" in rule else ()
        tolerance = _column_tolerance(rule["tolerance"], label) if "tolerance" in rule else None
        if normalize and column not in used:
            raise SpecError(
                f"{label}.normalize names a column that is not a key, group_by, "
                "hash_columns, or where column"
            )
        if tolerance is not None:
            if column not in hash_columns:
                raise SpecError(f"{label}.tolerance needs {column!r} in hash_columns")
            if column in keys or column in group_by:
                raise SpecError(
                    f"{label}.tolerance cannot apply to a key or group_by column; "
                    "those are matched exactly"
                )
        rules.append(ColumnRule(column=column, normalize=normalize, tolerance=tolerance))
    rules.sort(key=lambda item: item.column)
    return tuple(rules)


def _normalize(rule: dict, label: str) -> tuple[str, ...]:
    raw = rule["normalize"]
    if not isinstance(raw, list) or not raw:
        raise SpecError(f"{label}.normalize must be a non-empty list")
    steps: set[str] = set()
    for index, item in enumerate(raw):
        step = _require_str(item, f"{label}.normalize[{index}]")
        if step not in NORMALIZE_STEPS:
            allowed = ", ".join(NORMALIZE_STEPS)
            raise SpecError(f"{label}.normalize[{index}] must be one of {allowed}")
        if step in steps:
            raise SpecError(f"{label}.normalize lists {step!r} twice")
        steps.add(step)
    if {"lower", "upper"} <= steps:
        raise SpecError(f"{label}.normalize cannot use both lower and upper")
    return tuple(step for step in NORMALIZE_STEPS if step in steps)


def _column_tolerance(value: object, label: str) -> ColumnTolerance:
    label = f"{label}.tolerance"
    mapping = _require_mapping(value, label)
    _reject_unknown(mapping, ("absolute", "relative", "reason"), label)
    if "absolute" not in mapping and "relative" not in mapping:
        raise SpecError(f"{label} must set absolute, relative, or both")
    if "reason" not in mapping:
        raise SpecError(f"missing {label}.reason")
    absolute = _tolerance_number(mapping, "absolute", label)
    relative = _tolerance_number(mapping, "relative", label)
    if relative is not None and relative >= 1:
        raise SpecError(f"{label}.relative must be below 1")
    reason = _require_str(mapping["reason"], f"{label}.reason")
    return ColumnTolerance(absolute=absolute, relative=relative, reason=reason)


def _tolerance_number(mapping: dict, key: str, label: str) -> Decimal | None:
    if key not in mapping:
        return None
    raw = mapping[key]
    if isinstance(raw, float):
        raise SpecError(
            f"{label}.{key} must be a quoted decimal string; a YAML float is not accepted"
        )
    if not isinstance(raw, str):
        raise SpecError(f"{label}.{key} must be a quoted decimal string")
    try:
        number = Decimal(raw.strip())
    except InvalidOperation:
        raise SpecError(f"{label}.{key} is not a decimal string") from None
    if not number.is_finite() or number < 0:
        raise SpecError(f"{label}.{key} must be a finite decimal of zero or greater")
    return number


def _amounts(value: object) -> tuple[Amount, ...]:
    if not isinstance(value, list):
        raise SpecError("amounts must be a list")
    amounts: list[Amount] = []
    for index, item in enumerate(value):
        label = f"amounts[{index}]"
        mapping = _require_mapping(item, label)
        _reject_unknown(mapping, ("column", "scale", "cast"), label)
        if "column" not in mapping:
            raise SpecError(f"missing {label}.column")
        if "scale" not in mapping:
            raise SpecError(f"missing {label}.scale")
        column = _require_text(mapping["column"], f"{label}.column")
        scale = _require_int(mapping["scale"], f"{label}.scale")
        if scale < 0:
            raise SpecError(f"{label}.scale must be zero or greater")
        if scale > DECIMAL_PRECISION:
            raise SpecError(f"{label}.scale must be at most {DECIMAL_PRECISION}")
        cast = _optional_cast(mapping, label)
        amounts.append(Amount(column=column, scale=scale, cast=cast))
    return tuple(amounts)


def _optional_cast(mapping: dict, label: str) -> str | None:
    if "cast" not in mapping:
        return None
    cast = _require_str(mapping["cast"], f"{label}.cast")
    if cast not in CAST_MODE_NAMES:
        allowed = ", ".join(repr(mode) for mode in CAST_MODE_NAMES)
        raise SpecError(f"{label}.cast must be one of {allowed}")
    return cast


def _sampled(value: object) -> bool:
    # A YAML boolean only. A string such as "false" must not count as false,
    # or an omitted decision could be smuggled in as text.
    if not isinstance(value, bool):
        raise SpecError("sampled must be a boolean")
    return value


def _tolerance(value: object) -> Tolerance:
    mapping = _require_mapping(value, "tolerance")
    _reject_unknown(mapping, ("value", "reason"), "tolerance")
    if "value" not in mapping:
        raise SpecError("missing tolerance.value")
    if "reason" not in mapping:
        raise SpecError("missing tolerance.reason")
    raw = mapping["value"]
    if isinstance(raw, float):
        raise SpecError(
            "tolerance.value must be a quoted decimal string; a YAML float is not accepted"
        )
    if not isinstance(raw, str):
        raise SpecError("tolerance.value must be a quoted decimal string")
    try:
        number = Decimal(raw.strip())
    except InvalidOperation:
        raise SpecError("tolerance.value is not a decimal string") from None
    if not number.is_finite() or number < 0:
        raise SpecError("tolerance.value must be a finite decimal of zero or greater")
    reason = _require_str(mapping["reason"], "tolerance.reason")
    return Tolerance(value=number, reason=reason)


def _name_list(value: object, label: str) -> tuple[str, ...]:
    if not isinstance(value, list):
        raise SpecError(f"{label} must be a list")
    return tuple(_require_text(item, f"{label}[{index}]") for index, item in enumerate(value))


def _require_mapping(value: object, label: str) -> dict:
    if not isinstance(value, dict):
        raise SpecError(f"{label} must be a mapping")
    return value


def _require_str(value: object, label: str) -> str:
    if not isinstance(value, str):
        raise SpecError(f"{label} must be a string")
    return value


def _require_text(value: object, label: str) -> str:
    text = _require_str(value, label)
    if text.strip() == "":
        raise SpecError(f"{label} must be a non-empty string")
    if "\n" in text or "\r" in text:
        raise SpecError(f"{label} must be a single line")
    return text


def _require_int(value: object, label: str) -> int:
    # bool is a subclass of int; a YAML boolean is not a scale or a version.
    if isinstance(value, bool) or not isinstance(value, int):
        raise SpecError(f"{label} must be an integer")
    return value


def _reject_unknown(mapping: dict, allowed: tuple[str, ...], label: str) -> None:
    unknown = sorted(str(key) for key in mapping if key not in allowed)
    if not unknown:
        return
    rendered = ", ".join(repr(key) for key in unknown)
    if label == "spec":
        noun = "key" if len(unknown) == 1 else "keys"
        raise SpecError(f"unknown {noun}: {rendered}")
    noun = "key" if len(unknown) == 1 else "keys"
    raise SpecError(f"{label} has unknown {noun}: {rendered}")


def _require_location(
    path: str, label: str
) -> _LocalPath | _S3Path | _JdbcPath | _AthenaPath | _SnowflakePath:
    if path.startswith(_S3_SCHEME):
        return _parse_s3(path, label)
    if path.startswith(_JDBC_SCHEME):
        if _JDBC_URL.fullmatch(path) is None:
            raise SpecError(f"{label} is not a valid jdbc: URL")
        return _JdbcPath(url=path)
    if path.startswith(_ATHENA_SCHEME):
        parts = tuple(path[len(_ATHENA_SCHEME) :].rstrip("/").split("/"))
        if not 1 <= len(parts) <= 2 or any(
            _IDENTIFIER_PART.fullmatch(part) is None for part in parts
        ):
            raise SpecError(f"{label} must be athena://<database> or athena://<database>/<table>")
        return _AthenaPath(parts=parts)
    if path.startswith(_SNOWFLAKE_SCHEME):
        parts = tuple(path[len(_SNOWFLAKE_SCHEME) :].rstrip("/").split("/"))
        if not (
            2 <= len(parts) <= 4
            and _SNOWFLAKE_ACCOUNT.fullmatch(parts[0]) is not None
            and all(_SNOWFLAKE_NAME.fullmatch(part) is not None for part in parts[1:])
        ):
            raise SpecError(
                f"{label} must be snowflake://<account>/<database>[/<schema>[/<table>]]"
            )
        return _SnowflakePath(parts=parts)
    scheme_at = path.find("://")
    slash_at = path.find("/")
    if scheme_at != -1 and (slash_at == -1 or scheme_at < slash_at):
        scheme = path[:scheme_at]
        raise SpecError(f"{label} uses unsupported scheme {scheme!r}; use a local path or s3://")
    if path.startswith("s3:"):
        raise SpecError(f"{label} is not a valid s3:// URI")
    location = _parse_local(path)
    _reject_local_colon(path, location, label)
    _reject_local_globs(path, location, label)
    return location


def _raw_local_segments(path: str) -> list[str]:
    """Return path pieces before ".." is folded.

    Empty pieces and "." are skipped. ".." is kept, so a scheme hiding behind
    it is still visible. Slashes and backslashes are both separators.
    """
    return [piece for piece in re.split(r"[/\\]", path) if piece not in ("", ".")]


def _reject_local_colon(path: str, location: _LocalPath, label: str) -> None:
    # file:/etc/hosts has no "://", so it is not caught as a scheme. Spark still
    # treats a colon in the first segment as a URI. Folding ".." first would
    # hide file:/../tmp/x.csv behind the relative path tmp/x.csv.
    raw = _raw_local_segments(path)
    if (raw and ":" in raw[0]) or (location.parts and ":" in location.parts[0]):
        raise SpecError(f"{label} must not contain a colon in the first path segment")


def _reject_local_globs(path: str, location: _LocalPath, label: str) -> None:
    for piece in (*_raw_local_segments(path), *location.parts):
        _reject_glob_segment(piece, label, "path segment")


def _reject_glob_segment(piece: str, label: str, noun: str) -> None:
    for char in piece:
        if char in _GLOB_CHARS:
            raise SpecError(f"{label} {noun} {piece!r} contains glob character {char!r}")


def _parse_local(path: str) -> _LocalPath:
    absolute = path.startswith("/")
    parts: list[str] = []
    for piece in path.split("/"):
        if piece in ("", "."):
            continue
        if piece == "..":
            if absolute:
                if parts:
                    parts.pop()
            elif parts and parts[-1] != "..":
                parts.pop()
            else:
                parts.append("..")
            continue
        parts.append(piece)
    return _LocalPath(absolute=absolute, parts=tuple(parts))


def _require_allowlist_entry(path: str, label: str) -> None:
    location = _require_location(path, label)
    if not isinstance(location, _LocalPath):
        return
    if location.absolute and not location.parts:
        raise SpecError(f"{label} must not be the filesystem root")
    if not location.parts:
        raise SpecError(f"{label} must not be an empty path")
    if ".." in location.parts:
        raise SpecError(f"{label} must not contain '..'")


def _parse_s3(path: str, label: str) -> _S3Path:
    # Key segments are literal. "." , ".." , and empty segments are not folded,
    # and a query or fragment is not part of the key. One trailing slash is
    # allowed, because a Glue location often ends with one. It is not a segment.
    if "?" in path or "#" in path:
        raise SpecError(f"{label} must not include a query or fragment")
    rest = path[len(_S3_SCHEME) :]
    if rest.endswith("/") and not rest.endswith("//"):
        rest = rest[:-1]
    bucket, separator, key = rest.partition("/")
    if bucket == "" or bucket in {".", ".."}:
        raise SpecError(f"{label} is missing an s3 bucket")
    _require_bucket_name(bucket, label)
    if not separator:
        return _S3Path(bucket=bucket, parts=())
    parts: list[str] = []
    for piece in key.split("/"):
        if piece == "":
            raise SpecError(f"{label} has an empty key segment")
        if piece in {".", ".."}:
            raise SpecError(f"{label} has a {piece!r} key segment")
        _reject_glob_segment(piece, label, "key segment")
        parts.append(piece)
    return _S3Path(bucket=bucket, parts=tuple(parts))


def _require_bucket_name(bucket: str, label: str) -> None:
    if (
        _BUCKET_NAME.fullmatch(bucket) is None
        or ".." in bucket
        or any(bucket.startswith(prefix) for prefix in _BUCKET_FORBIDDEN_PREFIXES)
        or _BUCKET_IP.fullmatch(bucket) is not None
        or any(bucket.endswith(suffix) for suffix in _BUCKET_FORBIDDEN_SUFFIXES)
    ):
        raise SpecError(f"{label} bucket {bucket!r} is not a valid S3 bucket name")


def is_s3_path(path: str) -> bool:
    """Return True when ``path`` uses the s3:// scheme."""
    return path.startswith(_S3_SCHEME)


def uses_delta(spec: Spec) -> bool:
    """Return True when the source or the target is a Delta Lake table."""
    return spec.source.format == "delta" or spec.target.format == "delta"


def uses_s3(spec: Spec) -> bool:
    """Return True when the source or the target is an s3:// path."""
    return is_s3_path(spec.source.path) or is_s3_path(spec.target.path)


def to_s3a(path: str) -> str:
    """Map an s3:// spec path to the s3a:// URI Spark reads.

    One trailing slash is removed so a Glue location and the same path
    without the slash read the same object. The spec text itself is unchanged.
    """
    if not is_s3_path(path):
        raise ValueError(f"not an s3 path: {path}")
    body = path[len(_S3_SCHEME) :]
    if body.endswith("/") and not body.endswith("//"):
        body = body[:-1]
    return "s3a://" + body


def _path_allowed(path: str, allowlist: tuple[str, ...]) -> bool:
    location = _require_location(path, "path")
    for entry in allowlist:
        if _covers(_require_location(entry, "allowlist"), location):
            return True
    return False


def _covers(prefix: object, path: object) -> bool:
    if isinstance(prefix, _JdbcPath) and isinstance(path, _JdbcPath):
        # The entry is the URL itself or a prefix that ends at a separator, so
        # jdbc:postgresql://db1 does not cover jdbc:postgresql://db10.
        if path.url == prefix.url:
            return True
        return path.url.startswith(prefix.url) and (
            prefix.url[-1] in "/?;:" or path.url[len(prefix.url)] in "/?;:"
        )
    if isinstance(prefix, _AthenaPath) and isinstance(path, _AthenaPath):
        return path.parts[: len(prefix.parts)] == prefix.parts
    if isinstance(prefix, _SnowflakePath) and isinstance(path, _SnowflakePath):
        return path.parts[: len(prefix.parts)] == prefix.parts
    if isinstance(prefix, _S3Path) and isinstance(path, _S3Path):
        if prefix.bucket != path.bucket:
            return False
        return _parts_cover(prefix.parts, path.parts)
    if isinstance(prefix, _LocalPath) and isinstance(path, _LocalPath):
        if prefix.absolute != path.absolute:
            return False
        return _parts_cover(prefix.parts, path.parts)
    return False


def _parts_cover(prefix: tuple[str, ...], path: tuple[str, ...]) -> bool:
    """True when every prefix component equals the same whole path component.

    String prefixes are not used, so "data" does not cover "database". A path
    that still contains ".." after the prefix has climbed out of it: an empty
    prefix would otherwise accept "../secret", and a normalised escape would
    match a shorter entry.
    """
    if len(path) < len(prefix):
        return False
    if path[: len(prefix)] != prefix:
        return False
    return ".." not in path[len(prefix) :]
