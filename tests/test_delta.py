"""Delta Lake reads (format: delta). Tables are written in the test; no binary is committed."""

import json
from decimal import Decimal
from pathlib import Path

import pytest
from pyspark.sql.types import DecimalType, StringType, StructField, StructType

from qa_core_recon.cli import main
from qa_core_recon.exit_codes import ExitCode
from qa_core_recon.readers import ReadError, check_data
from qa_core_recon.spec import SpecError, uses_delta
from tests.support import parse_data, spec_data, spec_path, write_csv, write_spec_file

SCHEMA = StructType(
    [
        StructField("txn_id", StringType(), True),
        StructField("amount", DecimalType(10, 2), True),
        StructField("day", StringType(), True),
        StructField("note", StringType(), True),
    ]
)
ROWS = [
    ("1", Decimal("10.50"), "2024-01-01", "a"),
    ("2", Decimal("20.00"), "2024-01-01", "b"),
]
CSV = "1,10.50,2024-01-01,a\n2,20.00,2024-01-01,b\n"


def _write(spark, path, rows, *, mode="overwrite", properties=None) -> None:
    writer = spark.createDataFrame(rows, SCHEMA).write.format("delta").mode(mode)
    for key, value in (properties or {}).items():
        writer = writer.option(key, value)
    writer.save(str(path))


def _spec(tmp_path: Path, table: Path, *, version=None) -> dict:
    source = tmp_path / "source.csv"
    write_csv(source, CSV)
    data = spec_data(tmp_path, source, table, target_format="delta")
    if version is not None:
        data["target"]["version"] = version
    return data


def _run(tmp_path, data) -> tuple[ExitCode, dict]:
    out = tmp_path / "out"
    spec = write_spec_file(tmp_path, data)
    code = main(["run", "--spec", str(spec), "--out", str(out), "--force"])
    return code, json.loads((out / "report.json").read_text(encoding="utf-8"))


def test_delta_target_matches_csv_source(spark, tmp_path, capsys):
    table = tmp_path / "delta"
    _write(spark, table, ROWS)
    code, report = _run(tmp_path, _spec(tmp_path, table))
    assert code is ExitCode.MATCH
    assert report["status"] == "match"
    assert report["row_counts"] == {"source": 2, "target": 2}
    assert capsys.readouterr().out == "match\n"


def test_version_reads_an_earlier_table_version(spark, tmp_path):
    table = tmp_path / "delta"
    _write(spark, table, ROWS)
    _write(spark, table, [("3", Decimal("1.00"), "2024-01-02", "c")], mode="append")
    code, report = _run(tmp_path, _spec(tmp_path, table, version=0))
    assert code is ExitCode.MATCH
    assert report["row_counts"]["target"] == 2
    code, report = _run(tmp_path, _spec(tmp_path, table))
    assert code is ExitCode.MISMATCH
    assert report["row_counts"]["target"] == 3


def test_missing_version_is_a_read_error(spark, tmp_path):
    table = tmp_path / "delta"
    _write(spark, table, ROWS)
    with pytest.raises(ReadError) as caught:
        check_data(spark, parse_data(_spec(tmp_path, table, version=7)))
    assert str(caught.value) == f"target delta version 7 was not found in {spec_path(table)}"


def test_directory_without_a_delta_log_is_a_read_error(spark, tmp_path):
    table = tmp_path / "plain"
    table.mkdir()
    with pytest.raises(ReadError) as caught:
        check_data(spark, parse_data(_spec(tmp_path, table)))
    assert str(caught.value) == (
        f"target path is not a delta table (no _delta_log): {spec_path(table)}"
    )


def test_a_file_is_not_a_delta_table(spark, tmp_path):
    table = tmp_path / "file.txt"
    table.write_text("x", encoding="utf-8")
    with pytest.raises(ReadError) as caught:
        check_data(spark, parse_data(_spec(tmp_path, table)))
    assert str(caught.value) == f"target delta table is not a directory: {spec_path(table)}"


def test_missing_delta_path_is_a_read_error(spark, tmp_path, capsys):
    data = _spec(tmp_path, tmp_path / "missing")
    code = main(["validate", "--spec", str(write_spec_file(tmp_path, data)), "--check-data"])
    assert code is ExitCode.REFUSED
    assert "target" in capsys.readouterr().err


def test_deletion_vectors_are_applied(spark, tmp_path):
    table = tmp_path / "delta"
    rows = [*ROWS, ("9", Decimal("9.99"), "2024-01-01", "z")]
    _write(spark, table, rows, properties={"delta.enableDeletionVectors": "true"})
    spark.sql(f"DELETE FROM delta.`{table.as_posix()}` WHERE txn_id = '9'")
    log = sorted((table / "_delta_log").glob("*.json"))
    assert any("deletionVector" in path.read_text(encoding="utf-8") for path in log)
    code, report = _run(tmp_path, _spec(tmp_path, table))
    assert code is ExitCode.MATCH
    assert report["row_counts"]["target"] == 2


def test_a_checkpointed_table_is_read(spark, tmp_path):
    table = tmp_path / "delta"
    _write(spark, table, ROWS[:1])
    path = table.as_posix()
    spark.sql(f"ALTER TABLE delta.`{path}` SET TBLPROPERTIES ('delta.checkpointInterval' = '2')")
    _write(spark, table, ROWS[1:], mode="append")
    _write(spark, table, [], mode="append")
    assert list((table / "_delta_log").glob("*.checkpoint*.parquet"))
    code, _report = _run(tmp_path, _spec(tmp_path, table))
    assert code is ExitCode.MATCH


def test_an_unknown_reader_feature_is_a_read_error_naming_it(spark, tmp_path):
    table = tmp_path / "delta"
    _write(spark, table, ROWS)
    protocol = {
        "protocol": {
            "minReaderVersion": 3,
            "minWriterVersion": 7,
            "readerFeatures": ["qaFutureFeature"],
            "writerFeatures": ["qaFutureFeature"],
        }
    }
    (table / "_delta_log" / "00000000000000000001.json").write_text(
        json.dumps(protocol) + "\n", encoding="utf-8"
    )
    with pytest.raises(ReadError) as caught:
        check_data(spark, parse_data(_spec(tmp_path, table)))
    message = str(caught.value)
    assert message.startswith("target delta table needs a reader feature that Delta ")
    assert "qaFutureFeature" in message
    assert message.endswith(f": {spec_path(table)}")


def test_delta_on_s3(spark, tmp_path, capsys):
    from qa_core_recon.spark import apply_s3_config, scrub_s3_credentials
    from tests.test_s3 import _bucket

    bucket = _bucket("delta")
    apply_s3_config(spark)
    try:
        _write(spark, f"s3a://{bucket}/tables/payments", ROWS)
    finally:
        scrub_s3_credentials(spark)
    source = tmp_path / "source.csv"
    write_csv(source, CSV)
    data = spec_data(tmp_path, source, tmp_path / "unused", target_format="delta")
    data["target"]["path"] = f"s3://{bucket}/tables/payments"
    data["allowlist"] = [spec_path(tmp_path), f"s3://{bucket}/tables"]
    path = write_spec_file(tmp_path, data)
    assert main(["validate", "--spec", str(path), "--check-data"]) is ExitCode.MATCH
    assert capsys.readouterr().out == "data ok\n"
    out = tmp_path / "out"
    assert main(["run", "--spec", str(path), "--out", str(out)]) is ExitCode.MATCH


def test_missing_s3_delta_table_is_a_read_error(spark, tmp_path):
    from tests.test_s3 import _bucket

    bucket = _bucket("nodelta")
    source = tmp_path / "source.csv"
    write_csv(source, CSV)
    data = spec_data(tmp_path, source, tmp_path / "unused", target_format="delta")
    data["target"]["path"] = f"s3://{bucket}/nothing"
    data["allowlist"] = [spec_path(tmp_path), f"s3://{bucket}"]
    with pytest.raises(ReadError) as caught:
        check_data(spark, parse_data(data))
    assert str(caught.value) == f"target path is not a delta table: s3://{bucket}/nothing"


def test_outside_allowlist_delta_path_is_refused(spark, tmp_path, capsys):
    table = tmp_path / "elsewhere" / "delta"
    data = _spec(tmp_path, table)
    data["allowlist"] = [spec_path(tmp_path / "source.csv")]
    code = main(["validate", "--spec", str(write_spec_file(tmp_path, data))])
    assert code is ExitCode.REFUSED
    assert "path-not-allowed" in capsys.readouterr().err


@pytest.mark.parametrize(
    ("version", "message"),
    [
        (-1, "target.version must be a non-negative integer"),
        (True, "target.version"),
        ("1", "target.version"),
    ],
)
def test_bad_versions_are_spec_errors(tmp_path, version, message):
    with pytest.raises(SpecError, match=message):
        parse_data(_spec(tmp_path, tmp_path / "delta", version=version))


def test_version_is_only_a_delta_key(tmp_path):
    data = _spec(tmp_path, tmp_path / "delta")
    data["target"]["format"] = "parquet"
    data["target"]["version"] = 1
    with pytest.raises(SpecError, match="version"):
        parse_data(data)


def test_uses_delta(tmp_path):
    assert uses_delta(parse_data(_spec(tmp_path, tmp_path / "delta")))
    data = _spec(tmp_path, tmp_path / "delta")
    data["target"]["format"] = "parquet"
    assert not uses_delta(parse_data(data))


def test_delta_jars_follow_the_installed_line():
    from qa_core_recon.spark import ACTIVE_LINE, DELTA_JARS, required_jars

    assert DELTA_JARS == ACTIVE_LINE.delta
    assert required_jars(delta=True) == DELTA_JARS
    assert required_jars() == ()
