"""Deterministic local Spark session.

The session runs in local mode on one thread (``local[1]``) unless a master
is configured with ``--master`` or ``QA_CORE_RECON_SPARK_MASTER`` (see
:func:`resolve_master`). Shuffle partitions are fixed at 1. The report does
not depend on the master: examples, groups, and exports are sorted before
they are written. The session time zone is UTC. The UI is off. With a
``local`` master the driver binds to 127.0.0.1, so it does not advertise an
external address. Another master keeps Spark's own driver address, because
executors on other hosts must reach the driver. Arrow conversion is off, so decimal
values stay on the Python parser in :mod:`qa_core_recon.decimals`.

The session catalog is in memory. Hive is not started. Warehouse, derby, and
scratch directories are created under a temporary directory, so a run does not
leave ``metastore_db``, ``derby.log``, or ``spark-warehouse`` in the working
directory or the repo root.

The Iceberg Spark runtime is loaded only when the caller asks for it, because
Spark cannot add jars after the session exists. The jars follow the installed
PySpark line (see :data:`SPARK_LINES`). On PySpark 3.5 the Iceberg jar is
``org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.7.1``, the Iceberg
version AWS Glue 5.0 ships for Spark 3.5 and Scala 2.12. On PySpark 4.1 it is
``iceberg-spark-runtime-4.1_2.13:1.11.0``, as in AWS Glue 6.0. This module downloads
that jar from Maven Central into an Ivy cache at
``~/.cache/qa-core-recon/ivy``, or ``QA_CORE_RECON_IVY`` when that variable
is set, when the file is not already there. The download is a private temp
file. It is moved into place only when its SHA-256 matches the pin. A mismatch
or a failed download raises :class:`SessionStartError`, and Spark is not
started. The verified path is passed through ``spark.jars``. The cache is not
inside the
session temp directory, so stopping the session does not delete it. A Hadoop
catalog for one warehouse is registered later, and only when a spec reads
Iceberg.

Delta Lake reads use that same cache. On PySpark 3.5 the jars are
``io.delta:delta-spark_2.12:3.3.2`` and ``io.delta:delta-storage:3.3.2`` (the
last Delta line for Spark 3.5). On PySpark 4.1 they are
``io.delta:delta-spark_4.1_2.13:4.4.1`` and ``io.delta:delta-storage:4.4.1``.
They are added only when a spec reads ``format: delta``, together with the
Delta SQL extension and catalog.

S3 reads use that same cache and Maven Central. On PySpark 3.5 the jars are
``org.apache.hadoop:hadoop-aws:3.3.4`` and
``com.amazonaws:aws-java-sdk-bundle:1.12.262``. PySpark 3.5 ships Hadoop
3.3.4, and hadoop-aws 3.3.4 is built against that SDK bundle. On PySpark 4.1
they are ``hadoop-aws:3.4.2`` and ``software.amazon.awssdk:bundle:2.29.52``
(Hadoop 3.4.2 and the AWS SDK for Java v2). They are checked
the same way and added only when the caller asks for S3, so a local spec does
not download them. Credentials stay on the AWS default chain. They are not
copied into the Spark configuration. ``QA_CORE_RECON_S3_ENDPOINT``, when set,
points s3a at that endpoint and turns on path-style access.

Spark prints a startup banner on the process stderr before Python can change
its log level, and that banner contains a timestamp. Startup lines are
captured and dropped so the CLI's output stays limited to refusals, errors,
and the result line.

The first call creates the session. Later calls in the same process return
that session. Spark allows one context per JVM, so a stopped session is not
replaced here. Stopping the session deletes its temporary directory.
"""

import atexit
import errno
import hashlib
import os
import re
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request
from dataclasses import dataclass
from pathlib import Path

from pyspark.sql import SparkSession

os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")

# A hung JavaSparkContext on Windows has sat for ten minutes and then dropped
# the Py4J connection. A refused Py4J port (WinError 10061) is the same class
# of flake. Bound the wait and retry a transient failure once.
SESSION_START_TIMEOUT = 60
SESSION_START_ATTEMPTS = 2
SESSION_START_RETRY_WAIT = 2.0
SESSION_STOP_TIMEOUT = 30
_JVM_MARKER = "qa.core.recon.session"

S3_ENDPOINT_ENV = "QA_CORE_RECON_S3_ENDPOINT"
_DEFAULT_S3_REGION = "us-east-1"
MAVEN_CENTRAL = "https://repo1.maven.org/maven2"
# A hung TCP handshake or silent response headers fail after this many seconds.
JAR_DOWNLOAD_CONNECT_TIMEOUT_SECONDS = 10
# Fail when the body sends no bytes for this long. A slow but steady link
# can still finish a large jar. There is no short cap on the total time.
JAR_DOWNLOAD_STALL_TIMEOUT_SECONDS = 30
# Small enough that a drip is noticed between reads, not after a full megabyte.
JAR_DOWNLOAD_CHUNK_BYTES = 64 * 1024
# Fail when a 60 second stretch of the body delivers less than 64 KiB.
# That is about 1.1 KB/s. A 0.5 MB/s link stays above it.
JAR_DOWNLOAD_MIN_SPEED_BYTES = 64 * 1024
JAR_DOWNLOAD_MIN_SPEED_WINDOW_SECONDS = 60
# Maven Central answers HTTP 429 when a shared runner IP sends too many
# requests, and a CDN edge can answer 5xx for a moment. Those answers are
# retried. Any other HTTP status, a timeout, and a hash mismatch are not.
JAR_DOWNLOAD_RETRY_STATUSES = frozenset({429, 500, 502, 503, 504})
# Five attempts in all. The waits between them are 2, 4, 8 and 16 seconds,
# or the server's Retry-After when it sends one, capped at 60 seconds.
JAR_DOWNLOAD_ATTEMPTS = 5
JAR_DOWNLOAD_BACKOFF_SECONDS = 2.0
JAR_DOWNLOAD_MAX_WAIT_SECONDS = 60.0

# SHA-256 of the jar bytes on Maven Central. Each value was checked against
# Central's published .sha1 file. The Iceberg runtime also has a published
# .sha256 file, and that file matches this pin. See "Update A Jar Pin" in the
# README before changing a version or a hash.


@dataclass(frozen=True)
class PinnedJar:
    """One Maven jar, named by coordinate and pinned by SHA-256."""

    group: str
    artifact: str
    version: str
    sha256: str

    @property
    def filename(self) -> str:
        return f"{self.artifact}-{self.version}.jar"

    @property
    def coordinate(self) -> str:
        return f"{self.group}:{self.artifact}:{self.version}"

    def maven_url(self) -> str:
        group_path = self.group.replace(".", "/")
        return f"{MAVEN_CENTRAL}/{group_path}/{self.artifact}/{self.version}/{self.filename}"


@dataclass(frozen=True)
class SparkLine:
    """The jar pins for one supported PySpark minor line."""

    spark: str
    glue: str
    iceberg: PinnedJar
    hadoop_aws: PinnedJar
    aws_sdk: PinnedJar
    # The S3A credential provider class for that Hadoop and AWS SDK.
    credentials_provider: str
    # The Iceberg read option that selects a snapshot. Iceberg 1.11 on Spark 4
    # rejects ``snapshot-id`` and takes Spark's ``versionAsOf``.
    snapshot_option: str
    # Delta Lake: delta-spark and the delta-storage jar it depends on.
    delta: tuple[PinnedJar, ...] = ()


# Glue 5.0: Spark 3.5.4, Scala 2.12, Iceberg 1.7.1 (AWS Glue versions page).
# PySpark 3.5.0 through 3.5.x set hadoop.version to 3.3.4. The hadoop-aws
# 3.3.4 POM depends on aws-java-sdk-bundle 1.12.262 (AWS SDK for Java v1).
SPARK_35 = SparkLine(
    spark="3.5",
    glue="5.0",
    iceberg=PinnedJar(
        group="org.apache.iceberg",
        artifact="iceberg-spark-runtime-3.5_2.12",
        version="1.7.1",
        sha256="cdf7357865d8d91764e0f147a2d76bc3e1e2b8792ddc0d3be329b3d34aaf218c",
    ),
    hadoop_aws=PinnedJar(
        group="org.apache.hadoop",
        artifact="hadoop-aws",
        version="3.3.4",
        sha256="53f9ae03c681a30a50aa17524bd9790ab596b28481858e54efd989a826ed3a4a",
    ),
    aws_sdk=PinnedJar(
        group="com.amazonaws",
        artifact="aws-java-sdk-bundle",
        version="1.12.262",
        sha256="873fe7cf495126619997bec21c44de5d992544aea7e632fdc77adb1a0915bae5",
    ),
    credentials_provider="com.amazonaws.auth.DefaultAWSCredentialsProviderChain",
    snapshot_option="snapshot-id",
    # Delta 3.3 is the last Delta line built for Spark 3.5 (Delta 4.x needs Spark 4).
    delta=(
        PinnedJar(
            group="io.delta",
            artifact="delta-spark_2.12",
            version="3.3.2",
            sha256="4e92085d5d794cf949c50bb665b91384857cad58680c2d0bfc9c7ad353e98e85",
        ),
        PinnedJar(
            group="io.delta",
            artifact="delta-storage",
            version="3.3.2",
            sha256="c096975a2ca97ccc9b4005aa5cce16c9ac3903139d340da6665b66ace67d7c36",
        ),
    ),
)
# Glue 6.0: Spark 4.1.1, Scala 2.13, Iceberg 1.11.0 (AWS Glue versions page).
# PySpark 4.1.x ships hadoop-client 3.4.2. The hadoop-aws 3.4.2 build uses the
# AWS SDK for Java v2 bundle 2.29.52 (hadoop-project 3.4.2 POM). The bundle
# is about 640 MB.
SPARK_41 = SparkLine(
    spark="4.1",
    glue="6.0",
    iceberg=PinnedJar(
        group="org.apache.iceberg",
        artifact="iceberg-spark-runtime-4.1_2.13",
        version="1.11.0",
        sha256="d6ea6c5d099288daeb7d5a92061bd3d7d8f296492632b42378e5f2f0e3066242",
    ),
    hadoop_aws=PinnedJar(
        group="org.apache.hadoop",
        artifact="hadoop-aws",
        version="3.4.2",
        sha256="d2d24e6b715b5656b9d238bf13b6682a07e2004dd36aad74a73aeb854319f4d9",
    ),
    aws_sdk=PinnedJar(
        group="software.amazon.awssdk",
        artifact="bundle",
        version="2.29.52",
        sha256="62638f33045690c6bc5e496b54b0b2e89a9ad38cbedacdf6e017fea6bc85f55c",
    ),
    credentials_provider="software.amazon.awssdk.auth.credentials.DefaultCredentialsProvider",
    snapshot_option="versionAsOf",
    # Delta 4.1.0 does not run on Spark 4.1.2 and later. The Spark 4.1 build of
    # Delta 4.4.1 does; CI runs the Delta tests on the PySpark 4.1 it installs.
    delta=(
        PinnedJar(
            group="io.delta",
            artifact="delta-spark_4.1_2.13",
            version="4.4.1",
            sha256="ef0e152d6f43a22a4fed7b65a1b7508cee1e20a70f7d301fb53c6a9225e1b979",
        ),
        PinnedJar(
            group="io.delta",
            artifact="delta-storage",
            version="4.4.1",
            sha256="f585818d646cb3625b305270ec24f3e6f0b6ea63ed9bac1ae8f340f8faaeae8f",
        ),
    ),
)
SPARK_LINES = {line.spark: line for line in (SPARK_35, SPARK_41)}


def pyspark_version() -> str:
    """Return the installed PySpark version."""
    import pyspark

    return pyspark.__version__


def spark_line_for(version: str) -> SparkLine | None:
    """Return the pins for a PySpark version, or None when the line is not supported."""
    match = re.match(r"(\d+)\.(\d+)", version)
    if match is None:
        return None
    return SPARK_LINES.get(f"{match.group(1)}.{match.group(2)}")


def unsupported_pyspark_message(version: str) -> str:
    lines = " or ".join(f"{line.spark}.x" for line in SPARK_LINES.values())
    return f"PySpark {version} is not supported; install PySpark {lines}"


PYSPARK_VERSION = pyspark_version()
# The pins for the installed PySpark. An unsupported version keeps the 3.5
# pins here so the module imports; starting a session then fails clearly.
ACTIVE_LINE = spark_line_for(PYSPARK_VERSION) or SPARK_35
ICEBERG_RUNTIME_JAR = ACTIVE_LINE.iceberg
HADOOP_AWS_JAR = ACTIVE_LINE.hadoop_aws
AWS_SDK_BUNDLE_JAR = ACTIVE_LINE.aws_sdk
ICEBERG_VERSION = ICEBERG_RUNTIME_JAR.version
ICEBERG_SPARK_PACKAGE = ICEBERG_RUNTIME_JAR.coordinate
HADOOP_VERSION = HADOOP_AWS_JAR.version
AWS_SDK_BUNDLE_VERSION = AWS_SDK_BUNDLE_JAR.version
HADOOP_AWS_PACKAGE = HADOOP_AWS_JAR.coordinate
AWS_SDK_BUNDLE_PACKAGE = AWS_SDK_BUNDLE_JAR.coordinate
DELTA_JARS = ACTIVE_LINE.delta
DELTA_VERSION = DELTA_JARS[0].version
DELTA_EXTENSION = "io.delta.sql.DeltaSparkSessionExtension"
DELTA_CATALOG = "org.apache.spark.sql.delta.catalog.DeltaCatalog"

_session: SparkSession | None = None
_warehouse: Path | None = None
_iceberg_ready: bool = False
_s3_ready: bool = False
_delta_ready: bool = False
_extra_jars: tuple[str, ...] = ()
_RUNTIME_JAR_SUFFIX = ICEBERG_RUNTIME_JAR.filename
_HADOOP_AWS_JAR_SUFFIX = HADOOP_AWS_JAR.filename
_AWS_SDK_JAR_SUFFIX = AWS_SDK_BUNDLE_JAR.filename


DEFAULT_MASTER = "local[1]"
MASTER_ENV = "QA_CORE_RECON_SPARK_MASTER"
# local, local[N], local[*], local[N,F], local[*,F], spark://host:port[,host:port],
# yarn, k8s://https://host:port, mesos://host:port.
_MASTER_PATTERN = re.compile(
    r"(?:local(?:\[(?:[1-9][0-9]{0,3}|\*)(?:,[1-9][0-9]{0,2})?\])?"
    r"|spark://[A-Za-z0-9.\-]+:[0-9]{1,5}(?:,[A-Za-z0-9.\-]+:[0-9]{1,5})*"
    r"|yarn"
    r"|k8s://https?://[A-Za-z0-9.\-]+(?::[0-9]{1,5})?"
    r"|mesos://[A-Za-z0-9.\-]+:[0-9]{1,5})\Z"
)
_configured_master: str | None = None


class MasterError(ValueError):
    """The Spark master value is not one this tool accepts."""


def validate_master(value: str) -> str:
    """Return ``value`` when it is an accepted Spark master, else raise MasterError."""
    text = value.strip()
    if _MASTER_PATTERN.fullmatch(text) is None:
        raise MasterError(
            f"unsupported Spark master {value!r}; use local, local[N], local[*], "
            "spark://host:port, yarn, or k8s://https://host:port"
        )
    return text


def configure_master(value: str | None) -> None:
    """Set the master for the next session start. None clears the setting."""
    global _configured_master
    _configured_master = validate_master(value) if value is not None else None


def resolve_master() -> str:
    """Return the configured master, else ``QA_CORE_RECON_SPARK_MASTER``, else local[1]."""
    if _configured_master is not None:
        return _configured_master
    env = os.environ.get(MASTER_ENV, "").strip()
    if env:
        return validate_master(env)
    return DEFAULT_MASTER


def is_local_master(master: str) -> bool:
    return master == "local" or master.startswith("local[")


class SessionStartError(Exception):
    """The local Spark session did not start. This is a read error."""


class IcebergRuntimeError(SessionStartError):
    """The Iceberg Spark runtime jar is not available. This is a read error."""


class S3RuntimeError(SessionStartError):
    """The Hadoop AWS jars are not available. This is a read error."""


def local_session_active() -> bool:
    """Return True when this process already has a session."""
    return _session is not None


def ivy_cache_dir() -> Path:
    """Return the Ivy cache that holds the Iceberg runtime jar."""
    override = os.environ.get("QA_CORE_RECON_IVY", "").strip()
    if override:
        return Path(override)
    return Path.home() / ".cache" / "qa-core-recon" / "ivy"


def catalog_name_for(warehouse: str) -> str:
    """Return the Spark catalog name for one warehouse path string.

    The name is derived from the path text. The same text always maps to the
    same catalog, and a different warehouse does not reuse it.
    """
    digest = hashlib.sha256(warehouse.encode("utf-8")).hexdigest()[:16]
    return f"iceberg_{digest}"


def hadoop_catalog(spark: SparkSession, warehouse: str) -> str:
    """Register a Hadoop catalog for ``warehouse`` and return its name.

    The session catalog stays in memory. This catalog is separate, local, and
    uncached, so a later read sees the current snapshot.
    """
    name = catalog_name_for(warehouse)
    prefix = f"spark.sql.catalog.{name}"
    spark.conf.set(prefix, "org.apache.iceberg.spark.SparkCatalog")
    spark.conf.set(f"{prefix}.type", "hadoop")
    spark.conf.set(f"{prefix}.warehouse", warehouse)
    spark.conf.set(f"{prefix}.io-impl", "org.apache.iceberg.hadoop.HadoopFileIO")
    spark.conf.set(f"{prefix}.cache-enabled", "false")
    return name


def missing_runtime_message(cache: Path) -> str:
    """Return the read error used when the Iceberg jar cannot be resolved."""
    return (
        f"the Iceberg runtime {ICEBERG_SPARK_PACKAGE} could not be fetched "
        f"from Maven Central or found in the Ivy cache at {cache}"
    )


def _jar_named(cache: Path, suffix: str) -> bool:
    if not cache.is_dir():
        return False
    return any(path.is_file() and path.name.endswith(suffix) for path in cache.rglob("*.jar"))


def runtime_jar_cached(cache: Path) -> bool:
    """Return True when the pinned Iceberg runtime jar is already in ``cache``."""
    return _jar_named(cache, _RUNTIME_JAR_SUFFIX)


def s3_jars_cached(cache: Path) -> bool:
    """Return True when both pinned S3 jars are already in ``cache``."""
    return _jar_named(cache, _HADOOP_AWS_JAR_SUFFIX) and _jar_named(cache, _AWS_SDK_JAR_SUFFIX)


def jars_packages(*, iceberg: bool = False, s3: bool = False, delta: bool = False) -> str:
    """Return the Maven coordinates for the jars a session would load."""
    pins = required_jars(iceberg=iceberg, s3=s3, delta=delta)
    return ",".join(pin.coordinate for pin in pins)


def required_jars(
    *, iceberg: bool = False, s3: bool = False, delta: bool = False
) -> tuple[PinnedJar, ...]:
    """Return the pinned jars for this session, in classpath order."""
    pins: list[PinnedJar] = []
    if iceberg:
        pins.append(ICEBERG_RUNTIME_JAR)
    if delta:
        pins.extend(DELTA_JARS)
    if s3:
        pins.append(HADOOP_AWS_JAR)
        pins.append(AWS_SDK_BUNDLE_JAR)
    return tuple(pins)


def _file_sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _hash_cached_jar(path: Path) -> str:
    """Hash a published jar, retrying a brief Windows sharing violation.

    Another thread or process can hold the file during ``os.replace``. On
    Windows that shows up as ``PermissionError`` (Errno 13) from a reader
    that would succeed a moment later.
    """
    last: OSError | None = None
    for attempt in range(5):
        try:
            return _file_sha256(path)
        except OSError as exc:
            last = exc
            if exc.errno not in (errno.EACCES, errno.EPERM, errno.EAGAIN) or attempt == 4:
                raise
            time.sleep(0.05 * (attempt + 1))
    assert last is not None
    raise last


def _one_line(exc: BaseException) -> str:
    text = " ".join(str(exc).split())
    return text or exc.__class__.__name__


def _cached_mismatch(cache: Path, path: Path, expected: str, actual: str) -> SessionStartError:
    return SessionStartError(
        f"jar {path.name} in the cache at {cache} failed verification: "
        f"expected sha256 {expected}, actual sha256 {actual}. "
        f"Remove {path}, then run again."
    )


def _download_mismatch(cache: Path, pin: PinnedJar, actual: str) -> SessionStartError:
    return SessionStartError(
        f"jar {pin.filename} downloaded for the cache at {cache} failed verification: "
        f"expected sha256 {pin.sha256}, actual sha256 {actual}. "
        f"The file was not saved."
    )


def _could_not_download(cache: Path, pin: PinnedJar, exc: BaseException) -> SessionStartError:
    return SessionStartError(
        f"could not download {pin.filename} from {pin.maven_url()} "
        f"into the cache at {cache}: {_one_line(exc)}. "
        f"Check the network and the cache directory, then run again."
    )


def _cache_not_writable(cache: Path, exc: BaseException) -> SessionStartError:
    return SessionStartError(
        f"the jar cache at {cache} is not writable: {_one_line(exc)}. "
        f"Choose a writable directory or set QA_CORE_RECON_IVY, then run again."
    )


def _unreadable_jar(path: Path, cache: Path, exc: BaseException) -> SessionStartError:
    return SessionStartError(
        f"cannot read jar {path} in the cache at {cache}: {_one_line(exc)}. "
        f"Check the file permissions, then run again."
    )


def _jar_path_is_directory(path: Path, cache: Path) -> SessionStartError:
    return SessionStartError(
        f"jar path {path} in the cache at {cache} is a directory, not a file. "
        f"Remove that directory, then run again."
    )


def _cached_jar(cache: Path, filename: str) -> Path | None:
    """Return the cached jar to verify, or None when the cache has no copy.

    The path this module downloads is ``<cache>/jars/<filename>``. A cache
    filled by an older Spark Ivy run uses that same filename, or
    ``<group>_<filename>`` under the Ivy home. A warm cache of either shape
    is reused. The first match is the file that will be hashed.
    """
    preferred = cache / "jars" / filename
    if preferred.is_file():
        return preferred
    if not cache.is_dir():
        return None
    exact: list[Path] = []
    prefixed: list[Path] = []
    marker = "_" + filename
    for path in cache.rglob("*.jar"):
        if not path.is_file() or path == preferred:
            continue
        if path.name == filename:
            exact.append(path)
        elif path.name.endswith(marker):
            prefixed.append(path)
    exact.sort()
    prefixed.sort()
    if exact:
        return exact[0]
    if prefixed:
        return prefixed[0]
    return None


def _path_is_dir(path: Path, cache: Path) -> bool:
    try:
        return path.is_dir()
    except OSError as exc:
        raise _unreadable_jar(path, cache, exc) from None


def _set_read_timeout(response: object, seconds: float) -> None:
    """Set the body socket timeout to the stall limit."""
    fp = getattr(response, "fp", None)
    raw = getattr(fp, "raw", None)
    sock = getattr(raw, "_sock", None)
    if sock is None:
        return
    try:
        sock.settimeout(seconds)
    except OSError:
        return


def _stall_timeout() -> TimeoutError:
    return TimeoutError(f"no bytes received for {JAR_DOWNLOAD_STALL_TIMEOUT_SECONDS} seconds")


def _too_slow() -> TimeoutError:
    return TimeoutError(
        f"fewer than {JAR_DOWNLOAD_MIN_SPEED_BYTES} bytes arrived "
        f"in {JAR_DOWNLOAD_MIN_SPEED_WINDOW_SECONDS} seconds"
    )


def _touch_download(path: Path) -> None:
    """Refresh ``path`` so a sweep does not treat a live download as stale."""
    try:
        os.utime(path, None)
    except OSError:
        return


def _is_download_temp(filename: str, name: str) -> bool:
    """True for this jar's private temp file, not for another jar's temp file."""
    prefix = f".{filename}."
    suffix = ".download"
    if not name.startswith(prefix) or not name.endswith(suffix):
        return False
    middle = name[len(prefix) : -len(suffix)]
    return bool(middle) and "." not in middle


def _sweep_stale_downloads(jar_dir: Path, filename: str) -> None:
    """Delete this jar's temp files that have not been touched within the stall timeout.

    A live download touches its temp file as bytes arrive, so its mtime stays
    newer than the stall timeout. A file left by a killed run is older than
    that and is removed. A temp file for a different jar is left alone.
    """
    if not jar_dir.is_dir():
        return
    cutoff = time.time() - JAR_DOWNLOAD_STALL_TIMEOUT_SECONDS
    for path in jar_dir.iterdir():
        if not path.is_file() or not _is_download_temp(filename, path.name):
            continue
        try:
            if path.stat().st_mtime > cutoff:
                continue
            path.unlink()
        except OSError:
            continue


def _copy_download(url: str, handle, temp_path: Path) -> None:
    """Write ``url`` to ``handle`` and keep ``temp_path`` marked as live.

    The TCP handshake and response headers use
    ``JAR_DOWNLOAD_CONNECT_TIMEOUT_SECONDS``. After that, each read is at
    most ``JAR_DOWNLOAD_CHUNK_BYTES`` and returns as soon as some bytes are
    available. The download fails when no bytes arrive for
    ``JAR_DOWNLOAD_STALL_TIMEOUT_SECONDS``, or when a stretch of
    ``JAR_DOWNLOAD_MIN_SPEED_WINDOW_SECONDS`` delivers fewer than
    ``JAR_DOWNLOAD_MIN_SPEED_BYTES``. A transfer that finishes before that
    window ends is not failed for speed. There is no short cap on the total
    time.
    """
    request = urllib.request.Request(url, headers={"User-Agent": "qa-core-recon"})
    try:
        response = urllib.request.urlopen(request, timeout=JAR_DOWNLOAD_CONNECT_TIMEOUT_SECONDS)
    except urllib.error.HTTPError as exc:
        exc.close()
        raise
    try:
        _set_read_timeout(response, JAR_DOWNLOAD_STALL_TIMEOUT_SECONDS)
        last_byte = time.monotonic()
        window_started = last_byte
        window_bytes = 0
        while True:
            if time.monotonic() - last_byte > JAR_DOWNLOAD_STALL_TIMEOUT_SECONDS:
                raise _stall_timeout()
            _touch_download(temp_path)
            try:
                chunk = response.read1(JAR_DOWNLOAD_CHUNK_BYTES)
            except TimeoutError as exc:
                raise _stall_timeout() from exc
            if not chunk:
                return
            handle.write(chunk)
            now = time.monotonic()
            last_byte = now
            window_bytes += len(chunk)
            if now - window_started >= JAR_DOWNLOAD_MIN_SPEED_WINDOW_SECONDS:
                if window_bytes < JAR_DOWNLOAD_MIN_SPEED_BYTES:
                    raise _too_slow()
                window_started = now
                window_bytes = 0
    finally:
        response.close()


def _retry_wait(exc: BaseException, attempt: int) -> float | None:
    """Seconds to wait before attempt ``attempt + 1``, or None to stop.

    Only an HTTP status in ``JAR_DOWNLOAD_RETRY_STATUSES`` is retried. A
    numeric ``Retry-After`` header is used when present. Otherwise the wait
    doubles from ``JAR_DOWNLOAD_BACKOFF_SECONDS``. Both are capped at
    ``JAR_DOWNLOAD_MAX_WAIT_SECONDS``.
    """
    if not isinstance(exc, urllib.error.HTTPError):
        return None
    if exc.code not in JAR_DOWNLOAD_RETRY_STATUSES or attempt >= JAR_DOWNLOAD_ATTEMPTS:
        return None
    wait = JAR_DOWNLOAD_BACKOFF_SECONDS * (2 ** (attempt - 1))
    header = exc.headers.get("Retry-After") if exc.headers is not None else None
    if header is not None:
        try:
            wait = max(0.0, float(header.strip()))
        except ValueError:
            pass
    return min(wait, JAR_DOWNLOAD_MAX_WAIT_SECONDS)


def _sleep(seconds: float) -> None:
    time.sleep(seconds)


def _wait_touching(temp_path: Path, seconds: float) -> None:
    """Wait ``seconds`` and keep ``temp_path`` newer than the stall timeout.

    A wait can be longer than the stall timeout, and another run sweeps a
    temp file that has not been touched for that long. The file is touched
    at least every 5 seconds while this run waits.
    """
    remaining = seconds
    while remaining > 0:
        _touch_download(temp_path)
        step = min(remaining, 5.0)
        _sleep(step)
        remaining -= step
    _touch_download(temp_path)


def _download_with_retry(url: str, handle, temp_path: Path) -> None:
    """Run :func:`_copy_download`, retrying HTTP 429 and 5xx with backoff.

    The temp file is emptied before each new attempt, so the bytes that are
    hashed always come from one complete response.
    """
    attempt = 1
    while True:
        try:
            _copy_download(url, handle, temp_path)
            return
        except urllib.error.HTTPError as exc:
            wait = _retry_wait(exc, attempt)
            if wait is None:
                raise
        handle.seek(0)
        handle.truncate()
        _wait_touching(temp_path, wait)
        attempt += 1


def _download_and_publish(cache: Path, pin: PinnedJar, destination: Path) -> None:
    """Download ``pin`` to a private temp file and publish it only if it matches.

    The temp file is created with ``tempfile.mkstemp`` in the jars directory,
    fsynced, and hashed before ``os.replace``. A mismatch or a network error
    deletes that temp file and does not delete ``destination``. Another run
    can publish the same final name at the same time. This run leaves that
    file alone.
    """
    jar_dir = destination.parent
    try:
        jar_dir.mkdir(parents=True, exist_ok=True)
    except OSError as exc:
        raise _cache_not_writable(cache, exc) from None
    _sweep_stale_downloads(jar_dir, destination.name)
    try:
        fd, name = tempfile.mkstemp(
            prefix=f".{destination.name}.",
            suffix=".download",
            dir=jar_dir,
        )
    except OSError as exc:
        raise _cache_not_writable(cache, exc) from None
    temp_path = Path(name)
    try:
        with os.fdopen(fd, "wb") as handle:
            try:
                _download_with_retry(pin.maven_url(), handle, temp_path)
            except (urllib.error.URLError, TimeoutError, OSError) as exc:
                raise _could_not_download(cache, pin, exc) from None
            handle.flush()
            os.fsync(handle.fileno())
        try:
            actual = _file_sha256(temp_path)
        except OSError as exc:
            raise _unreadable_jar(temp_path, cache, exc) from None
        if actual != pin.sha256:
            raise _download_mismatch(cache, pin, actual)
        try:
            os.replace(temp_path, destination)
        except OSError as exc:
            if _path_is_dir(destination, cache):
                raise _jar_path_is_directory(destination, cache) from None
            raise _cache_not_writable(cache, exc) from None
    finally:
        temp_path.unlink(missing_ok=True)


def _ready_jar(cache: Path, pin: PinnedJar) -> Path | None:
    """Return the cached jar when it matches ``pin``.

    A missing jar returns None. A directory, an unreadable file, or a hash
    mismatch raises :class:`SessionStartError` and does not delete the path.
    """
    preferred = cache / "jars" / pin.filename
    if preferred.exists() and _path_is_dir(preferred, cache):
        raise _jar_path_is_directory(preferred, cache)
    cached = _cached_jar(cache, pin.filename)
    if cached is None:
        return None
    if _path_is_dir(cached, cache):
        raise _jar_path_is_directory(cached, cache)
    try:
        actual = _hash_cached_jar(cached)
    except OSError as exc:
        raise _unreadable_jar(cached, cache, exc) from None
    if actual != pin.sha256:
        raise _cached_mismatch(cache, cached, pin.sha256, actual)
    return cached


def _resolve_one(cache: Path, pin: PinnedJar) -> Path:
    """Return a cached jar whose SHA-256 matches ``pin``.

    A file already in the cache is hashed and kept when it matches. A mismatch
    stops the run. The bad file is left in place, and it is not replaced by a
    new download. A missing file is downloaded to a private temp file, hashed,
    and moved into place only when the hash matches. If another run publishes
    a     valid file while this download is in progress, that file is used.
    A warm cache still drops this jar's stale temp files. A temp file for
    another jar is left alone.
    """
    _sweep_stale_downloads(cache / "jars", pin.filename)
    ready = _ready_jar(cache, pin)
    if ready is not None:
        return ready
    destination = cache / "jars" / pin.filename
    try:
        _download_and_publish(cache, pin, destination)
    except SessionStartError:
        raced = _ready_jar(cache, pin)
        if raced is not None:
            return raced
        raise
    ready = _ready_jar(cache, pin)
    if ready is None:
        raise SessionStartError(
            f"jar {pin.filename} is missing from the cache at {cache} after download. Run again."
        )
    return ready


def resolve_verified_jars(
    cache: Path,
    *,
    iceberg: bool = False,
    s3: bool = False,
    delta: bool = False,
    line: SparkLine | None = None,
) -> tuple[Path, ...]:
    """Download any missing pinned jar, hash every jar, and return local paths.

    Nothing is returned for a jar that fails the pin. The caller must not
    start Spark with a path this function did not return. ``line`` picks
    another PySpark line's pins (used to warm a shared cache); the default is
    the installed line.
    """
    cache.mkdir(parents=True, exist_ok=True)
    if line is None:
        pins = required_jars(iceberg=iceberg, s3=s3, delta=delta)
    else:
        pins = (line.iceberg,) * iceberg + line.delta * delta + (line.hadoop_aws, line.aws_sdk) * s3
    return tuple(_resolve_one(cache, pin) for pin in pins)


def resolve_s3_region() -> str | None:
    """Return ``AWS_REGION``, else ``AWS_DEFAULT_REGION``, else None."""
    for name in ("AWS_REGION", "AWS_DEFAULT_REGION"):
        value = os.environ.get(name, "").strip()
        if value:
            return value
    return None


def s3_hadoop_settings() -> dict[str, str]:
    """Return Hadoop s3a settings for this process.

    Credentials are not included. The default AWS chain reads them from the
    environment, a profile, or an instance role when a request is sent.
    ``fs.s3.impl`` is the S3A filesystem, so an Iceberg file path of ``s3://``
    uses the same client as ``s3a://``.
    ``QA_CORE_RECON_S3_ENDPOINT`` switches on path-style access. An ``http://``
    endpoint also turns TLS off, and retries are limited to one attempt after
    200ms so a dead endpoint fails quickly. With that override and no region
    variable, the client uses ``us-east-1``. With no override, ``AWS_REGION``
    or ``AWS_DEFAULT_REGION`` is copied to ``fs.s3a.endpoint.region`` when
    set. When neither is set the property is left empty. Hadoop 3.3.4's
    DefaultS3ClientFactory then uses ``us-east-1`` and global bucket access.
    It does not consult the AWS SDK region chain.
    """
    settings = {
        # Glue, EMR, and Athena store Iceberg file paths as s3://. Without this
        # mapping Hadoop has no filesystem for that scheme.
        "fs.s3.impl": "org.apache.hadoop.fs.s3a.S3AFileSystem",
        "fs.s3a.impl": "org.apache.hadoop.fs.s3a.S3AFileSystem",
        "fs.s3a.aws.credentials.provider": ACTIVE_LINE.credentials_provider,
    }
    endpoint = os.environ.get(S3_ENDPOINT_ENV, "").strip()
    if endpoint:
        settings["fs.s3a.endpoint"] = endpoint
        settings["fs.s3a.path.style.access"] = "true"
        settings["fs.s3a.connection.ssl.enabled"] = (
            "false" if endpoint.lower().startswith("http://") else "true"
        )
        # Moto and some compatible stores do not return stable object etags.
        settings["fs.s3a.change.detection.mode"] = "none"
        settings["fs.s3a.change.detection.version.required"] = "false"
        settings["fs.s3a.connection.establish.timeout"] = "5000"
        settings["fs.s3a.connection.timeout"] = "10000"
        settings["fs.s3a.attempts.maximum"] = "2"
        settings["fs.s3a.retry.limit"] = "1"
        settings["fs.s3a.retry.interval"] = "200ms"
        settings["fs.s3a.multiobjectdelete.enable"] = "false"
    region = resolve_s3_region()
    if region is None and endpoint:
        region = _DEFAULT_S3_REGION
    if region:
        settings["fs.s3a.endpoint.region"] = region
    return settings


def apply_s3_config(spark: SparkSession) -> None:
    """Apply :func:`s3_hadoop_settings` to the live Hadoop configuration."""
    conf = spark.sparkContext._jsc.hadoopConfiguration()
    for key, value in s3_hadoop_settings().items():
        conf.set(key, value)
    scrub_s3_credentials(spark)


_CREDENTIAL_ENV = (
    "AWS_ACCESS_KEY_ID",
    "AWS_SECRET_ACCESS_KEY",
    "AWS_SESSION_TOKEN",
    "AWS_SECURITY_TOKEN",
)
# Old s3n keys and the s3a keys. The provider class name is not in this list.
_CREDENTIAL_KEY_MARKERS = (
    "access.key",
    "secret.key",
    "session.token",
    "awsaccesskeyid",
    "awssecretaccesskey",
    "awssessiontoken",
)


def _credential_values() -> tuple[str, ...]:
    values = []
    for name in _CREDENTIAL_ENV:
        value = os.environ.get(name, "").strip()
        if len(value) >= 8:
            values.append(value)
    return tuple(values)


def _holds_credential(key: str, text: str, secrets: tuple[str, ...]) -> bool:
    lowered = key.lower()
    if any(marker in lowered for marker in _CREDENTIAL_KEY_MARKERS):
        return True
    return any(secret in text for secret in secrets)


def scrub_s3_credentials(spark: SparkSession) -> None:
    """Drop credentials Hadoop copied into its configuration.

    The AWS chain still supplies them on the next request. They are not left
    where a later log line or config dump could print them. This covers
    ``fs.s3.*`` keys, ``fs.s3a.*`` keys, and the older s3n keys Hadoop fills
    from the environment.
    """
    secrets = _credential_values()
    conf = spark.sparkContext._jsc.hadoopConfiguration()
    names: list[str] = []
    iterator = conf.iterator()
    while iterator.hasNext():
        entry = iterator.next()
        key = str(entry.getKey())
        value = entry.getValue()
        text = "" if value is None else str(value)
        if _holds_credential(key, text, secrets):
            names.append(key)
    for name in names:
        conf.unset(name)
    for key, value in spark.sparkContext.getConf().getAll():
        if _holds_credential(key, value, secrets):
            try:
                spark.conf.unset(key)
            except Exception:
                continue


def missing_s3_runtime_message(cache: Path) -> str:
    """Return the read error used when the S3 jars cannot be resolved."""
    return (
        f"the S3 runtime {HADOOP_AWS_PACKAGE} and {AWS_SDK_BUNDLE_PACKAGE} "
        f"could not be fetched from Maven Central or found in the Ivy cache at {cache}"
    )


def _dependency_resolution_failure(exc: BaseException) -> bool:
    """True when Spark's output says Ivy could not resolve a package.

    Ivy writes ``:: UNRESOLVED DEPENDENCIES ::`` to the process stderr, not
    into the exception text. ``_start_quietly`` keeps that text on
    ``startup_log`` so it can be classified without being shown to the user.
    """
    parts = [str(exc)]
    log = getattr(exc, "startup_log", None)
    if isinstance(log, str) and log:
        parts.append(log)
    text = "\n".join(parts).lower()
    return "unresolved dependency" in text or "ivy" in text


def _generic_start_error(exc: BaseException) -> SessionStartError:
    detail = " ".join(str(exc).split()) or exc.__class__.__name__
    if detail.startswith("cannot start the local Spark session"):
        return SessionStartError(detail)
    return SessionStartError(f"cannot start the local Spark session: {detail}")


def session_start_failure(
    exc: BaseException, *, iceberg: bool, ivy: Path | None, s3: bool = False
) -> BaseException:
    """Map a failed session start to a read error.

    A runtime is named only when the output points at dependency resolution
    and the pinned jar is not in the Ivy cache. S3 is checked first, then
    Iceberg. Every other start failure is a generic ``SessionStartError``
    so the CLI can print it as a read error.
    """
    if ivy is not None and _dependency_resolution_failure(exc):
        if s3 and not s3_jars_cached(ivy):
            return S3RuntimeError(missing_s3_runtime_message(ivy))
        if iceberg and not runtime_jar_cached(ivy):
            return IcebergRuntimeError(missing_runtime_message(ivy))
    return _generic_start_error(exc)


def local_session(
    warehouse: Path | None = None,
    *,
    iceberg: bool = False,
    s3: bool = False,
    delta: bool = False,
    extra_jars: tuple[str, ...] = (),
) -> SparkSession:
    """Return the process-wide local session, creating it on the first call.

    ``iceberg`` loads the Iceberg runtime. ``s3`` loads the Hadoop AWS client
    and the AWS SDK bundle. ``delta`` loads the Delta Lake jars and turns on
    the Delta SQL extension and catalog. Each required jar is hashed against its pin
    before the session starts. Spark accepts jars only while the session is
    created, so a session that was started without one of them cannot gain
    it later. ``extra_jars`` are local jar files the spec names, such as a
    JDBC driver. They are not pinned; the spec author chose them.
    """
    global _session, _warehouse, _iceberg_ready, _s3_ready, _delta_ready, _extra_jars
    if _session is not None:
        missing = [jar for jar in extra_jars if jar not in _extra_jars]
        if missing:
            raise RuntimeError(
                f"the local Spark session is already running without {', '.join(missing)}"
            )
        if iceberg and not _iceberg_ready:
            raise RuntimeError(
                "the local Spark session is already running without the Iceberg runtime"
            )
        if s3 and not _s3_ready:
            raise RuntimeError("the local Spark session is already running without the S3 runtime")
        if delta and not _delta_ready:
            raise RuntimeError(
                "the local Spark session is already running without the Delta Lake runtime"
            )
        return _session

    root = warehouse if warehouse is not None else Path(tempfile.mkdtemp(prefix="qa-core-recon-"))
    root.mkdir(parents=True, exist_ok=True)
    derby = root / "derby"
    scratch = root / "local"
    tmp = root / "tmp"
    meta = root / "warehouse"
    for path in (derby, scratch, tmp, meta):
        path.mkdir(parents=True, exist_ok=True)

    os.environ["SPARK_LOCAL_IP"] = "127.0.0.1"
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

    if spark_line_for(PYSPARK_VERSION) is None:
        shutil.rmtree(root, ignore_errors=True)
        raise SessionStartError(unsupported_pyspark_message(PYSPARK_VERSION))
    try:
        master = resolve_master()
    except MasterError as exc:
        shutil.rmtree(root, ignore_errors=True)
        raise SessionStartError(str(exc)) from None
    java_options = (
        f"-Dderby.system.home={_as_java_path(derby)} "
        f"-Djava.io.tmpdir={_as_java_path(tmp)} "
        f"-Djava.net.preferIPv4Stack=true "
        f"-D{_JVM_MARKER}=1"
    )
    builder = (
        SparkSession.builder.master(master)
        .appName("qa-core-recon")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.catalogImplementation", "in-memory")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.port.maxRetries", "50")
        .config("spark.sql.warehouse.dir", _as_java_path(meta))
        .config("spark.local.dir", _as_java_path(scratch))
        .config("spark.sql.caseSensitive", "true")
        # Spark 4 turns ANSI mode on by default. The checks rely on the 3.5
        # behaviour (a failed cast is null), so both lines run with it off.
        .config("spark.sql.ansi.enabled", "false")
        .config("spark.sql.execution.arrow.pyspark.enabled", "false")
        .config("spark.sql.csv.parser.columnPruning.enabled", "false")
        .config("spark.driver.extraJavaOptions", java_options)
        .config("spark.executor.extraJavaOptions", java_options)
        .config("spark.pyspark.python", sys.executable)
        .config("spark.pyspark.driver.python", sys.executable)
    )
    if is_local_master(master):
        builder = builder.config("spark.driver.host", "127.0.0.1").config(
            "spark.driver.bindAddress", "127.0.0.1"
        )
    else:
        os.environ.pop("SPARK_LOCAL_IP", None)
    ivy: Path | None = None
    if os.name == "nt":
        atexit.register(_remove_tree_when_unlocked, root)
    if iceberg or s3 or delta:
        ivy = ivy_cache_dir()
        try:
            ivy.mkdir(parents=True, exist_ok=True)
            jar_paths = resolve_verified_jars(ivy, iceberg=iceberg, s3=s3, delta=delta)
        except OSError as exc:
            shutil.rmtree(root, ignore_errors=True)
            raise _cache_not_writable(ivy, exc) from None
        except SessionStartError:
            shutil.rmtree(root, ignore_errors=True)
            raise
        builder = builder.config("spark.jars.ivy", str(ivy))
    else:
        jar_paths = []
    all_jars = [str(path) for path in jar_paths] + list(extra_jars)
    if all_jars:
        builder = builder.config("spark.jars", ",".join(all_jars))
    if s3:
        for key, value in s3_hadoop_settings().items():
            builder = builder.config(f"spark.hadoop.{key}", value)
    if delta:
        builder = builder.config("spark.sql.extensions", DELTA_EXTENSION).config(
            "spark.sql.catalog.spark_catalog", DELTA_CATALOG
        )
    try:
        session = _start_session(builder)
        session.sparkContext.setLogLevel("ERROR")
        if s3:
            apply_s3_config(session)
            _quiet_s3_logs(session)
    except Exception as exc:
        shutil.rmtree(root, ignore_errors=True)
        failure = session_start_failure(exc, iceberg=iceberg, ivy=ivy, s3=s3)
        if isinstance(failure, SessionStartError):
            raise failure from None
        raise
    _session = session
    _warehouse = root
    _iceberg_ready = iceberg
    _s3_ready = s3
    _delta_ready = delta
    _extra_jars = tuple(extra_jars)
    return session


def _quiet_s3_logs(session: SparkSession) -> None:
    """Keep the S3 client from writing request lines to the process stderr."""
    try:
        configurator = session._jvm.org.apache.logging.log4j.core.config.Configurator
        level = session._jvm.org.apache.logging.log4j.Level.ERROR
        for name in (
            "org.apache.hadoop.fs.s3a",
            "com.amazonaws",
            "com.amazonaws.auth",
            "software.amazon.awssdk",
        ):
            configurator.setLevel(name, level)
    except Exception:
        return


def _remove_startup_log(path: Path) -> None:
    """Delete the startup capture file, or delete it at exit if it is still open.

    On Windows the JVM inherits the redirected descriptor and keeps the file
    open, so deleting it now fails with a sharing violation. That must not
    turn a started session into an error.
    """
    try:
        path.unlink(missing_ok=True)
    except OSError:
        atexit.register(_unlink_quietly, path)


def _unlink_quietly(path: Path) -> None:
    try:
        path.unlink(missing_ok=True)
    except OSError:
        pass


def _remove_tree_when_unlocked(root: Path) -> None:
    """Delete a temporary directory at exit, retrying while Windows holds files.

    The JVM keeps the session's jars and scratch files open until it is
    killed, and Windows will not delete an open file. PySpark's own exit hook
    kills the JVM, and this hook is registered before it starts, so it runs
    after. Most runs find nothing left and return at once.
    """
    for _ in range(20):
        shutil.rmtree(root, ignore_errors=True)
        if not root.exists():
            return
        time.sleep(0.5)


def _silence_output_at_exit() -> None:
    """Point descriptors 1 and 2 at the null device after flushing our output."""
    for stream in (sys.stdout, sys.stderr):
        try:
            stream.flush()
        except Exception:
            pass
    try:
        null = os.open(os.devnull, os.O_WRONLY)
        os.dup2(null, 1)
        os.dup2(null, 2)
        os.close(null)
    except OSError:
        pass


def _as_java_path(path: Path | str) -> str:
    """Return a path Spark and the JVM can put on a command line.

    Forward slashes work on Windows and avoid a ``\t`` or ``\tmp``
    segment being read as an escape if the value is re-parsed.
    """
    return str(path).replace("\\", "/")


def _timeout_start_error(timeout: float) -> RuntimeError:
    return RuntimeError(f"cannot start the local Spark session: timed out after {int(timeout)}s")


def _transient_start_failure(exc: BaseException) -> bool:
    """Return True when a failed start is worth retrying."""
    text = " ".join(str(exc).split()).lower()
    log = getattr(exc, "startup_log", None)
    if isinstance(log, str) and log:
        text = f"{text}\n{log.lower()}"
    markers = (
        "javasparkcontext",
        "timed out after",
        "forcibly closed",
        "connectionreset",
        "winerror 10054",
        "winerror 10061",
        "actively refused",
        "connection refused",
        "py4jnetworkerror",
        "error while sending or receiving",
        "address already in use",
        "bindexception",
    )
    return any(marker in text for marker in markers)


def _marked_java_pids() -> set[int]:
    """Return PIDs of Java processes tagged with ``-Dqa.core.recon.session=1``."""
    marker = _JVM_MARKER
    pids: set[int] = set()
    try:
        if os.name == "nt":
            script = (
                "Get-CimInstance Win32_Process -Filter \"Name='java.exe'\" | "
                f"Where-Object {{ $_.CommandLine -like '*{marker}*' }} | "
                "ForEach-Object { $_.ProcessId }"
            )
            done = subprocess.run(
                ["powershell", "-NoProfile", "-Command", script],
                timeout=30,
                capture_output=True,
                text=True,
                check=False,
            )
            for line in done.stdout.splitlines():
                line = line.strip()
                if line.isdigit():
                    pids.add(int(line))
        else:
            done = subprocess.run(
                ["pgrep", "-f", marker],
                timeout=10,
                capture_output=True,
                text=True,
                check=False,
            )
            for line in done.stdout.splitlines():
                line = line.strip()
                if line.isdigit():
                    pids.add(int(line))
    except (OSError, subprocess.SubprocessError):
        return pids
    return pids


def _kill_pids(pids: set[int]) -> None:
    """Kill only the given process IDs."""
    for pid in pids:
        try:
            if os.name == "nt":
                subprocess.run(
                    ["taskkill", "/F", "/T", "/PID", str(pid)],
                    timeout=30,
                    capture_output=True,
                    check=False,
                )
            else:
                os.kill(pid, 9)
        except (OSError, subprocess.SubprocessError):
            continue


def _start_quietly_timed(builder: SparkSession.Builder, timeout: float) -> SparkSession:
    """Start Spark, and kill only the JVM this start launched if it exceeds ``timeout``.

    Pre-existing session JVMs (for example the pytest fixture, while a CLI
    child starts) are left alone.
    """
    timed_out = threading.Event()
    finished = threading.Event()
    before = _marked_java_pids()

    def watch() -> None:
        if not finished.wait(timeout):
            timed_out.set()
            _kill_pids(_marked_java_pids() - before)

    watcher = threading.Thread(target=watch, name="qa-core-recon-spark-start-watch", daemon=True)
    watcher.start()
    try:
        session = _start_quietly(builder)
    except Exception:
        if timed_out.is_set():
            raise _timeout_start_error(timeout) from None
        raise
    finally:
        finished.set()
        watcher.join(timeout=5)
    if timed_out.is_set():
        try:
            session.stop()
        except Exception:
            pass
        _kill_pids(_marked_java_pids() - before)
        raise _timeout_start_error(timeout)
    return session


def _start_session(builder: SparkSession.Builder) -> SparkSession:
    """Start the session, retrying a transient JVM failure once.

    The start timeout and a PID-scoped kill are Windows-only: that is where
    ``JavaSparkContext`` has been seen to hang. A retry of a transient error
    still runs on every OS, without killing any JVM that was already running.
    """
    attempts = max(1, int(SESSION_START_ATTEMPTS))
    timeout = float(SESSION_START_TIMEOUT)
    pause = float(SESSION_START_RETRY_WAIT)
    last: BaseException | None = None
    for attempt in range(attempts):
        before = _marked_java_pids()
        try:
            if os.name == "nt":
                return _start_quietly_timed(builder, timeout)
            return _start_quietly(builder)
        except Exception as exc:
            last = exc
            _kill_pids(_marked_java_pids() - before)
            if attempt == attempts - 1 or not _transient_start_failure(exc):
                raise
            time.sleep(pause)
    assert last is not None
    raise last


def _stop_with_timeout(session: SparkSession, timeout: float) -> None:
    """Stop the session, and kill only its JVM if ``stop`` exceeds ``timeout``."""
    timed_out = threading.Event()
    finished = threading.Event()
    existing = _marked_java_pids()

    def watch() -> None:
        if not finished.wait(timeout):
            timed_out.set()
            _kill_pids(existing)

    watcher = threading.Thread(target=watch, name="qa-core-recon-spark-stop-watch", daemon=True)
    watcher.start()
    try:
        session.stop()
    except Exception:
        pass
    finally:
        finished.set()
        watcher.join(timeout=5)
    if timed_out.is_set():
        _kill_pids(existing)


_windows_exit_silence_registered = False


def _register_windows_exit_silence() -> None:
    """Hide PySpark's taskkill lines at exit, including after a failed start.

    Must be called after ``getOrCreate`` (or after it raises), so this hook is
    registered after PySpark's and therefore runs first.
    """
    global _windows_exit_silence_registered
    if os.name != "nt" or _windows_exit_silence_registered:
        return
    atexit.register(_silence_output_at_exit)
    _windows_exit_silence_registered = True


def _start_quietly(builder: SparkSession.Builder) -> SparkSession:
    """Create the session and drop Spark startup lines.

    The JVM writes its banner to file descriptor 2. Redirecting Python's
    ``sys`` streams does not catch that, so both descriptors are pointed at a
    temporary file for the duration of startup and then restored. On failure
    the captured text is kept on the raised error for classification. It is
    not part of the message.
    """
    captured = tempfile.NamedTemporaryFile(prefix="qa-core-recon-spark-log-", delete=False)
    saved_out = os.dup(1)
    saved_err = os.dup(2)
    try:
        os.dup2(captured.fileno(), 1)
        os.dup2(captured.fileno(), 2)
        try:
            session = builder.getOrCreate()
            # atexit is last in, first out. PySpark registers a taskkill hook
            # inside getOrCreate, so this must be registered after it: the
            # silence hook then runs first and hides "SUCCESS: The process
            # with PID ..." (and "process not found" after a failed start).
            _register_windows_exit_silence()
            return session
        except Exception as exc:
            _register_windows_exit_silence()
            os.dup2(saved_out, 1)
            os.dup2(saved_err, 2)
            captured.flush()
            try:
                startup_log = Path(captured.name).read_text(encoding="utf-8", errors="replace")
            except OSError:
                startup_log = ""
            detail = " ".join(str(exc).split()) or exc.__class__.__name__
            error = RuntimeError(f"cannot start the local Spark session: {detail}")
            error.startup_log = startup_log
            raise error from None
    finally:
        os.dup2(saved_out, 1)
        os.dup2(saved_err, 2)
        os.close(saved_out)
        os.close(saved_err)
        captured.close()
        _remove_startup_log(Path(captured.name))


def stop_local_session() -> None:
    """Stop the session and delete its temporary directory."""
    global _session, _warehouse, _iceberg_ready, _s3_ready, _delta_ready, _extra_jars
    session = _session
    root = _warehouse
    _session = None
    _warehouse = None
    _iceberg_ready = False
    _s3_ready = False
    _delta_ready = False
    _extra_jars = ()
    if session is not None:
        if os.name == "nt":
            _stop_with_timeout(session, SESSION_STOP_TIMEOUT)
        else:
            session.stop()
    if root is not None:
        shutil.rmtree(root, ignore_errors=True)
