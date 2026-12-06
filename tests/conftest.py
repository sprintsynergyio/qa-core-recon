"""One Spark session for the whole test run.

Spark allows a single context in a JVM. Starting it once keeps the suite
fast, and stopping it here is the only stop in this process. The Iceberg
runtime and the S3 jars are loaded here because this process cannot add jars
later, and the Iceberg and S3 tests share the session. The CLI loads each
runtime only when a spec needs it.

Moto listens on 127.0.0.1 at a random port. Fake credentials are set only in
this process, before the JVM starts, so the AWS chain can see them. They are
not written into a spec.
"""

import logging
import os
import tempfile
from pathlib import Path

import pytest

logging.getLogger("py4j").setLevel(logging.ERROR)
logging.getLogger("pyspark").setLevel(logging.ERROR)

# QA_CORE_RECON_TEST_NO_JARS=1 starts the session without the Iceberg and S3
# jars and skips the tests that need them, to list those tests on a system
# without network access to Maven Central.
NO_JARS = os.environ.get("QA_CORE_RECON_TEST_NO_JARS") == "1"
NEEDS_JARS_REASON = "needs the Iceberg or S3 jars (QA_CORE_RECON_TEST_NO_JARS=1)"

_S3_ENV = (
    "AWS_ACCESS_KEY_ID",
    "AWS_SECRET_ACCESS_KEY",
    "AWS_SESSION_TOKEN",
    "AWS_SECURITY_TOKEN",
    "AWS_REGION",
    "AWS_DEFAULT_REGION",
    "QA_CORE_RECON_S3_ENDPOINT",
    "QA_CORE_RECON_GLUE_ENDPOINT",
)


def _push_s3_env(endpoint: str) -> dict[str, str | None]:
    saved = {key: os.environ.get(key) for key in _S3_ENV}
    os.environ["AWS_ACCESS_KEY_ID"] = "qa-core-recon-test-access-key"
    os.environ["AWS_SECRET_ACCESS_KEY"] = "qa-core-recon-test-secret-key"
    os.environ.pop("AWS_SESSION_TOKEN", None)
    os.environ.pop("AWS_SECURITY_TOKEN", None)
    os.environ["AWS_REGION"] = "us-east-1"
    os.environ.pop("AWS_DEFAULT_REGION", None)
    os.environ["QA_CORE_RECON_S3_ENDPOINT"] = endpoint
    os.environ["QA_CORE_RECON_GLUE_ENDPOINT"] = endpoint
    return saved


def _pop_s3_env(saved: dict[str, str | None]) -> None:
    for key, value in saved.items():
        if value is None:
            os.environ.pop(key, None)
        else:
            os.environ[key] = value


def pytest_configure(config):
    # Test temp folders go under the repository when specs use relative paths,
    # so a relative path can reach them (see tests/support.py).
    from tests.support import RELATIVE_PATHS

    if os.name == "nt":
        home = os.environ.get("HADOOP_HOME", "")
        if not (Path(home) / "bin" / "winutils.exe").is_file():
            pytest.exit(
                "Windows needs Hadoop's winutils.exe and hadoop.dll: run "
                "python scripts\\install_winutils.py and set HADOOP_HOME (see "
                "docs/reference.md, Windows)",
                returncode=2,
            )

    if RELATIVE_PATHS and config.option.basetemp is None:
        config.option.basetemp = Path(__file__).resolve().parent.parent / ".pytest-tmp"


@pytest.fixture(scope="session", autouse=True)
def spark():
    from moto.server import ThreadedMotoServer

    from qa_core_recon.spark import local_session, stop_local_session

    server = ThreadedMotoServer(ip_address="127.0.0.1", port=0, verbose=False)
    server.start()
    host, port = server.get_host_and_port()
    saved = _push_s3_env(f"http://{host}:{port}")
    warehouse = Path(tempfile.mkdtemp(prefix="qa-core-recon-test-"))
    try:
        session = local_session(warehouse, iceberg=not NO_JARS, s3=not NO_JARS, delta=not NO_JARS)
    except Exception:
        server.stop()
        _pop_s3_env(saved)
        raise
    try:
        yield session
    finally:
        stop_local_session()
        server.stop()
        _pop_s3_env(saved)
        # On Windows the JVM still holds its jars open here, so the folder goes
        # when the process exits (spark._remove_tree_when_unlocked).
        if os.name != "nt" and warehouse.exists():
            raise AssertionError(f"spark temp dir was not removed: {warehouse}")


# Modules, and single tests, skipped on Windows or without the jars. The lists
# are tests/needs_jars.txt and tests/windows_skip.txt.
WINDOWS = os.name == "nt"
WINDOWS_REASON = (
    "skipped on Windows: the test compares an absolute path, relies on symlinks, "
    "or POSIX behaviour (see tests/windows_skip.txt)"
)


def _listed(name: str) -> set[str]:
    path = Path(__file__).with_name(name)
    lines = path.read_text(encoding="utf-8").splitlines()
    return {line.strip() for line in lines if line.strip() and not line.startswith("#")}


def pytest_collection_modifyitems(config, items):
    rules = []
    if NO_JARS:
        rules.append((_listed("needs_jars.txt"), pytest.mark.skip(reason=NEEDS_JARS_REASON)))
    if WINDOWS:
        rules.append((_listed("windows_skip.txt"), pytest.mark.skip(reason=WINDOWS_REASON)))
    for item in items:
        module = item.nodeid.split("::")[0].replace("\\", "/")
        base = item.nodeid.split("[")[0].replace("\\", "/")
        for listed, mark in rules:
            if module in listed or base in listed:
                item.add_marker(mark)
