"""JDBC sources, read from an embedded Derby database (Derby ships with PySpark)."""

import json
import os
import shutil
import subprocess
import sys
import uuid
from pathlib import Path

import pytest

from qa_core_recon.cli import main
from qa_core_recon.exit_codes import ExitCode
from qa_core_recon.spec import SpecError, _path_allowed
from tests.support import parse_data, spec_path, write_csv, write_spec_file

DERBY = "org.apache.derby.jdbc.EmbeddedDriver"
ROWS = [("1", "10.50", "2024-01-01", "a"), ("2", "20.00", "2024-01-02", "b")]
BODY = "1,10.50,2024-01-01,a\n2,20.00,2024-01-02,b\n"


def _derby(spark, tmp_path: Path, rows=ROWS, table="txn") -> str:
    from pyspark.sql.types import StringType, StructField, StructType

    url = f"jdbc:derby:{tmp_path / ('db' + uuid.uuid4().hex[:6])}"
    schema = StructType(
        [StructField(name, StringType(), True) for name in ("txn_id", "amount", "day", "note")]
    )
    (
        spark.createDataFrame(rows, schema)
        .write.format("jdbc")
        .option("url", url + ";create=true")
        .option("dbtable", table)
        .option("driver", DERBY)
        .option("createTableColumnTypes", "txn_id VARCHAR(10), amount VARCHAR(20), "
                "day VARCHAR(10), note VARCHAR(20)")
        .mode("overwrite")
        .save()
    )  # fmt: skip
    return url


def _shutdown(spark, url: str) -> None:
    try:
        spark._jvm.java.sql.DriverManager.getConnection(url + ";shutdown=true")
    except Exception:
        pass  # Derby reports a clean shutdown as an SQLException.


def _data(tmp_path: Path, url: str, source: Path, **jdbc) -> dict:
    return {
        "version": 1,
        "source": {"path": spec_path(source), "format": "csv"},
        "target": {"format": "jdbc", "url": url, "table": "txn", "driver": DERBY, **jdbc},
        "keys": ["txn_id"],
        "amounts": [{"column": "amount", "scale": 2}],
        "group_by": ["day"],
        "hash_columns": ["note"],
        "tolerance": {"value": "0", "reason": ""},
        "sampled": False,
        "allowlist": [spec_path(tmp_path), url],
    }


def _run(tmp_path: Path, data: dict) -> tuple[int, dict | None]:
    spec = write_spec_file(tmp_path, data)
    out = tmp_path / "out"
    code = main(["run", "--spec", str(spec), "--out", str(out), "--force"])
    report = out / "report.json"
    return code, json.loads(report.read_text()) if report.is_file() else None


def test_jdbc_table_matches_csv(spark, tmp_path):
    url = _derby(spark, tmp_path)
    write_csv(tmp_path / "src" / "a.csv", BODY)
    code, report = _run(tmp_path, _data(tmp_path, url, tmp_path / "src"))
    assert code == ExitCode.MATCH, report
    assert report["status"] == "match"


def test_jdbc_changed_row_is_a_mismatch(spark, tmp_path):
    url = _derby(spark, tmp_path, rows=[ROWS[0], ("2", "20.00", "2024-01-02", "CHANGED")])
    write_csv(tmp_path / "src" / "a.csv", BODY)
    code, report = _run(tmp_path, _data(tmp_path, url, tmp_path / "src"))
    assert code == ExitCode.MISMATCH
    assert report["status"] == "mismatch"


def test_jdbc_check_data_prints_data_ok(spark, tmp_path, capsys):
    url = _derby(spark, tmp_path)
    write_csv(tmp_path / "src" / "a.csv", BODY)
    spec = write_spec_file(tmp_path, _data(tmp_path, url, tmp_path / "src"))
    assert main(["validate", "--spec", str(spec), "--check-data"]) == ExitCode.MATCH
    assert capsys.readouterr().out.strip().endswith("data ok")


def test_jdbc_url_outside_the_allowlist_is_refused(spark, tmp_path):
    url = _derby(spark, tmp_path)
    write_csv(tmp_path / "src" / "a.csv", BODY)
    data = _data(tmp_path, url, tmp_path / "src")
    data["allowlist"] = [spec_path(tmp_path), "jdbc:derby:/somewhere/else"]
    code, report = _run(tmp_path, data)
    assert code == ExitCode.REFUSED
    [refusal] = report["refusals"]
    assert refusal["code"] == "path-not-allowed"
    assert f"target path {url!r} is outside the allowlist" in refusal["message"]


def test_jdbc_user_and_password_come_from_the_environment(spark, tmp_path, monkeypatch):
    url = _derby(spark, tmp_path)
    write_csv(tmp_path / "src" / "a.csv", BODY)
    data = _data(tmp_path, url, tmp_path / "src", user_env="RECON_DB_USER")
    data["target"]["password_env"] = "RECON_DB_PASSWORD"
    data["target"]["table"] = "APP.txn"
    monkeypatch.setenv("RECON_DB_USER", "reader")
    monkeypatch.setenv("RECON_DB_PASSWORD", "not-a-real-secret")
    code, report = _run(tmp_path, data)
    assert code == ExitCode.MATCH, report
    assert "not-a-real-secret" not in json.dumps(report)
    assert "not-a-real-secret" not in (tmp_path / "out" / "report.md").read_text()


def test_jdbc_missing_password_variable_is_a_read_error(spark, tmp_path, capsys, monkeypatch):
    url = _derby(spark, tmp_path)
    write_csv(tmp_path / "src" / "a.csv", BODY)
    monkeypatch.delenv("RECON_DB_PASSWORD", raising=False)
    data = _data(tmp_path, url, tmp_path / "src", password_env="RECON_DB_PASSWORD")
    spec = write_spec_file(tmp_path, data)
    assert main(["validate", "--spec", str(spec), "--check-data"]) == ExitCode.REFUSED
    assert "target jdbc password variable RECON_DB_PASSWORD is not set" in capsys.readouterr().err


def test_jdbc_unknown_driver_class_is_a_read_error(spark, tmp_path, capsys):
    url = _derby(spark, tmp_path)
    write_csv(tmp_path / "src" / "a.csv", BODY)
    data = _data(tmp_path, url, tmp_path / "src")
    data["target"]["driver"] = "com.example.NoSuchDriver"
    spec = write_spec_file(tmp_path, data)
    assert main(["validate", "--spec", str(spec), "--check-data"]) == ExitCode.REFUSED
    assert "target jdbc driver com.example.NoSuchDriver was not found" in capsys.readouterr().err


def test_jdbc_missing_table_is_a_read_error(spark, tmp_path, capsys):
    url = _derby(spark, tmp_path)
    write_csv(tmp_path / "src" / "a.csv", BODY)
    data = _data(tmp_path, url, tmp_path / "src")
    data["target"]["table"] = "nope"
    spec = write_spec_file(tmp_path, data)
    assert main(["validate", "--spec", str(spec), "--check-data"]) == ExitCode.REFUSED
    assert f"cannot read target jdbc table 'nope' from {url}" in capsys.readouterr().err


def test_jdbc_driver_jar_that_is_not_a_file_is_a_read_error(tmp_path, capsys):
    data = _data(tmp_path, "jdbc:derby:/tmp/x", tmp_path, driver_jar=spec_path(tmp_path / "no.jar"))
    spec = write_spec_file(tmp_path, data)
    assert main(["validate", "--spec", str(spec), "--check-data"]) == ExitCode.REFUSED
    assert "target jdbc driver_jar" in capsys.readouterr().err


def test_driver_jar_is_loaded_into_a_new_session(spark, tmp_path):
    """A fresh process: the driver jar goes on spark.jars and the read works."""
    import pyspark

    url = _derby(spark, tmp_path)
    _shutdown(spark, url)
    write_csv(tmp_path / "src" / "a.csv", BODY)
    # Copy onto tmp_path: spec_path cannot relativize a jar on another drive
    # (PySpark's install is on C: on the Windows runner; the repo is on D:).
    installed = sorted((Path(pyspark.__file__).parent / "jars").glob("derby-*.jar"))[0]
    jar = tmp_path / installed.name
    shutil.copy2(installed, jar)
    data = _data(tmp_path, url, tmp_path / "src", driver_jar=spec_path(jar))
    spec = write_spec_file(tmp_path, data)
    env = dict(os.environ)
    env["PYTHONPATH"] = os.pathsep.join(
        [str(Path(__file__).resolve().parents[1] / "src"), env.get("PYTHONPATH", "")]
    )
    done = subprocess.run(
        [sys.executable, "-m", "qa_core_recon", "run", "--spec", str(spec),
         "--out", str(tmp_path / "out")],
        capture_output=True, text=True, env=env, check=False, timeout=600,
    )  # fmt: skip
    assert done.returncode == 0, done.stderr
    assert done.stdout.strip() == "match"


def test_running_session_without_the_driver_jar_is_an_error(spark):
    from qa_core_recon.spark import local_session

    with pytest.raises(RuntimeError, match="already running without /x/driver.jar"):
        local_session(iceberg=True, s3=True, extra_jars=("/x/driver.jar",))


@pytest.mark.parametrize(
    ("change", "message"),
    [
        ({"url": "postgresql://h/db"}, "must be a jdbc: URL"),
        ({"url": "jdbc:postgresql://h/db?password=x"}, "must not hold a user or password"),
        ({"url": "jdbc:postgresql://h/db?user=x"}, "must not hold a user or password"),
        ({"url": "jdbc:postgresql://u:p@h/db"}, "must not hold a user or password"),
        ({"url": "jdbc:sqlserver://h;Password=x"}, "must not hold a user or password"),
        ({"table": "a.b.c"}, "must be a table name or schema.table"),
        ({"table": "t; drop table t"}, "must be a table name or schema.table"),
        ({"table": "(select 1)"}, "must be a table name or schema.table"),
        ({"driver": "Driver"}, "must be a Java class name"),
        ({"driver_jar": "https://x/d.jar"}, "must be a local path to a .jar"),
        ({"driver_jar": "/x/d.zip"}, "must be a local path to a .jar"),
        ({"user_env": "BAD-NAME"}, "must be an environment variable name"),
        ({"query": "select 1"}, "query"),
    ],
)
def test_jdbc_spec_errors(tmp_path, change, message):
    data = _data(tmp_path, "jdbc:postgresql://db.example:5432/app", tmp_path)
    data["target"].update(change)
    with pytest.raises(SpecError, match=message):
        parse_data(data)


@pytest.mark.parametrize("key", ["url", "table", "driver"])
def test_jdbc_required_keys(tmp_path, key):
    data = _data(tmp_path, "jdbc:postgresql://db.example/app", tmp_path)
    del data["target"][key]
    with pytest.raises(SpecError, match=f"missing target.{key}"):
        parse_data(data)


@pytest.mark.parametrize(
    ("entry", "url", "allowed"),
    [
        ("jdbc:postgresql://db1:5432/app", "jdbc:postgresql://db1:5432/app", True),
        ("jdbc:postgresql://db1:5432/", "jdbc:postgresql://db1:5432/app", True),
        ("jdbc:postgresql://db1", "jdbc:postgresql://db1:5432/app", True),
        ("jdbc:postgresql://db1", "jdbc:postgresql://db10:5432/app", False),
        ("jdbc:postgresql://db1:5432/app", "jdbc:postgresql://db1:5432/app2", False),
        ("s3://bucket", "jdbc:postgresql://db1/app", False),
    ],
)
def test_jdbc_allowlist_matches_at_a_separator(entry, url, allowed):
    assert _path_allowed(url, (entry,)) is allowed
