"""example_limit and the export of every mismatch."""

import json

import pytest

from qa_core_recon.cli import main
from qa_core_recon.exit_codes import ExitCode
from qa_core_recon.spec import DEFAULT_EXAMPLE_LIMIT, MAX_EXAMPLE_LIMIT, SpecError
from tests.support import parse_data, spec_data, write_csv, write_spec_file

HEADER = "txn_id,amount,day,note\n"


def _pair(tmp_path, source_body, target_body, **changes):
    source = tmp_path / "source.csv"
    target = tmp_path / "target.csv"
    write_csv(source, source_body, HEADER)
    write_csv(target, target_body, HEADER)
    data = spec_data(tmp_path, source, target, target_format="csv")
    data.update(changes)
    return write_spec_file(tmp_path, data)


def _rows(keys, amount="1.00", note="a"):
    return "".join(f"{key},{amount},2024-01-01,{note}\n" for key in keys)


def _run(spec, out, force=False):
    argv = ["run", "--spec", str(spec), "--out", str(out)]
    if force:
        argv.append("--force")
    return main(argv)


def _report(out):
    return json.loads((out / "report.json").read_text(encoding="utf-8"))


def _check(report, name):
    return next(check for check in report["checks"] if check["name"] == name)


# Spec shape


def _spec(tmp_path, **changes):
    data = spec_data(tmp_path, tmp_path / "s.csv", tmp_path / "t.csv")
    data.update(changes)
    return data


def test_example_limit_defaults_to_20(tmp_path):
    spec = parse_data(_spec(tmp_path))
    assert spec.example_limit == DEFAULT_EXAMPLE_LIMIT == 20
    assert spec.export is None


@pytest.mark.parametrize("value", [1, 500, MAX_EXAMPLE_LIMIT])
def test_example_limit_accepts_the_range(tmp_path, value):
    assert parse_data(_spec(tmp_path, example_limit=value)).example_limit == value


@pytest.mark.parametrize(
    ("value", "message"),
    [
        (0, f"example_limit must be from 1 to {MAX_EXAMPLE_LIMIT}"),
        (MAX_EXAMPLE_LIMIT + 1, f"example_limit must be from 1 to {MAX_EXAMPLE_LIMIT}"),
        (True, "example_limit must be an integer"),
        ("20", "example_limit must be an integer"),
        (2.5, "example_limit must be an integer"),
    ],
)
def test_example_limit_rejects_bad_values(tmp_path, value, message):
    with pytest.raises(SpecError) as caught:
        parse_data(_spec(tmp_path, example_limit=value))
    assert str(caught.value) == message


@pytest.mark.parametrize("fmt", ["csv", "parquet"])
def test_export_formats(tmp_path, fmt):
    assert parse_data(_spec(tmp_path, export={"format": fmt})).export.format == fmt


@pytest.mark.parametrize(
    ("value", "message"),
    [
        ({"format": "json"}, "unsupported export.format 'json'; use csv or parquet"),
        ({}, "missing export.format"),
        ({"format": "csv", "path": "/tmp/x"}, "export has unknown key: 'path'"),
        ("csv", "export must be a mapping"),
    ],
)
def test_export_rejects_bad_values(tmp_path, value, message):
    with pytest.raises(SpecError) as caught:
        parse_data(_spec(tmp_path, export=value))
    assert str(caught.value) == message


def test_null_export_is_off(tmp_path):
    assert parse_data(_spec(tmp_path, export=None)).export is None


# example_limit in a run


def test_example_limit_applies_to_every_example_list(tmp_path):
    keys = [f"K{index:03d}" for index in range(30)]
    source = _rows(keys) + _rows(["D1", "D2", "D3", "D4"]) * 2
    target = _rows(keys, amount="2.00") + _rows(["X1", "X2", "X3", "X4", "X5"])
    spec = _pair(tmp_path, source, target, example_limit=3)
    out = tmp_path / "out"
    assert _run(spec, out) is ExitCode.MISMATCH
    report = _report(out)
    duplicates = _check(report, "duplicate_keys")["details"]
    assert duplicates["example_limit"] == 3
    assert duplicates["source"] == {"count": 4, "examples": [["D1"], ["D2"], ["D3"]]}
    key_diff = _check(report, "key_diff")["details"]
    assert key_diff["example_limit"] == 3
    assert key_diff["missing"] == {"count": 4, "examples": [["D1"], ["D2"], ["D3"]]}
    assert key_diff["extra"] == {"count": 5, "examples": [["X1"], ["X2"], ["X3"]]}
    assert key_diff["changed"]["count"] == 30
    assert key_diff["changed"]["examples"] == [["K000"], ["K001"], ["K002"]]
    assert "export" not in key_diff
    changed = _check(report, "changed_columns")["details"]
    assert changed["example_limit"] == 3
    assert [len(item["examples"]) for item in changed["columns"]] == [3]
    assert not (out / "mismatches").exists()
    markdown = (out / "report.md").read_text(encoding="utf-8")
    assert "Example limit: 3." in markdown
    assert "The first 3 of 30 are listed in sorted order." in markdown


def test_a_high_example_limit_lists_every_key(tmp_path):
    keys = [f"K{index:03d}" for index in range(45)]
    spec = _pair(tmp_path, _rows(keys), _rows(keys[:5]), example_limit=100)
    out = tmp_path / "out"
    assert _run(spec, out) is ExitCode.MISMATCH
    missing = _check(_report(out), "key_diff")["details"]["missing"]
    assert missing["count"] == 40
    assert missing["examples"] == [[key] for key in keys[5:]]


# export


def test_csv_export_holds_every_mismatch_in_key_order(tmp_path):
    keys = [f"K{index:03d}" for index in range(60)]
    source = _rows(reversed(keys[:50]))
    target = _rows(keys[10:50], amount="2.00") + _rows(["Z2", "Z1"])
    spec = _pair(tmp_path, source, target, export={"format": "csv"})
    out = tmp_path / "out"
    assert _run(spec, out) is ExitCode.MISMATCH
    folder = out / "mismatches"
    assert sorted(path.name for path in folder.iterdir()) == [
        "changed.csv",
        "extra.csv",
        "missing.csv",
    ]
    missing = (folder / "missing.csv").read_text(encoding="utf-8")
    assert missing == "txn_id\n" + "".join(f"{key}\n" for key in keys[:10])
    assert (folder / "extra.csv").read_text(encoding="utf-8") == "txn_id\nZ1\nZ2\n"
    changed = (folder / "changed.csv").read_text(encoding="utf-8").splitlines()
    assert changed[0] == "txn_id,column,source_value,target_value"
    assert changed[1:] == [f"{key},amount,1.00,2.00" for key in keys[10:50]]
    export = _check(_report(out), "key_diff")["details"]["export"]
    assert export == {
        "directory": "mismatches",
        "files": [
            {"kind": "missing", "name": "missing.csv", "rows": 10},
            {"kind": "extra", "name": "extra.csv", "rows": 2},
            {"kind": "changed", "name": "changed.csv", "rows": 40},
        ],
        "format": "csv",
    }
    markdown = (out / "report.md").read_text(encoding="utf-8")
    assert "- mismatches/changed.csv: 40 rows" in markdown


def test_csv_export_quotes_commas_quotes_and_nulls(tmp_path):
    header = "txn_id,amount,day,note\n"
    source = '"a,1",1.00,2024-01-01,say "hi"\nb,1.00,2024-01-01,x\nc,1.00,2024-01-01,\n'
    target = '"a,1",1.00,2024-01-01,plain\nb,1.00,2024-01-01,""\nc,1.00,2024-01-01,y\n'
    write_csv(tmp_path / "source.csv", source, header)
    write_csv(tmp_path / "target.csv", target, header)
    data = spec_data(
        tmp_path, tmp_path / "source.csv", tmp_path / "target.csv", target_format="csv"
    )
    data["export"] = {"format": "csv"}
    spec = write_spec_file(tmp_path, data)
    out = tmp_path / "out"
    assert _run(spec, out) is ExitCode.MISMATCH
    changed = (out / "mismatches" / "changed.csv").read_text(encoding="utf-8")
    assert changed == (
        "txn_id,column,source_value,target_value\n"
        '"a,1",note,"say ""hi""",plain\n'
        "b,note,x,\n"
        "c,note,,y\n"
    )


def test_export_is_byte_identical_across_runs(tmp_path):
    keys = [f"K{index:03d}" for index in range(25)]
    spec = _pair(tmp_path, _rows(keys), _rows(keys[3:], note="b"), export={"format": "csv"})
    first = tmp_path / "one"
    second = tmp_path / "two"
    assert _run(spec, first) is ExitCode.MISMATCH
    assert _run(spec, second) is ExitCode.MISMATCH
    for name in ("missing.csv", "extra.csv", "changed.csv"):
        assert (first / "mismatches" / name).read_bytes() == (
            second / "mismatches" / name
        ).read_bytes()
    assert (first / "report.json").read_bytes() == (second / "report.json").read_bytes()


def test_a_match_still_writes_header_only_files(tmp_path):
    spec = _pair(tmp_path, _rows(["a", "b"]), _rows(["a", "b"]), export={"format": "csv"})
    out = tmp_path / "out"
    assert _run(spec, out) is ExitCode.MATCH
    folder = out / "mismatches"
    assert (folder / "missing.csv").read_text(encoding="utf-8") == "txn_id\n"
    assert (folder / "extra.csv").read_text(encoding="utf-8") == "txn_id\n"
    assert (folder / "changed.csv").read_text(encoding="utf-8") == (
        "txn_id,column,source_value,target_value\n"
    )


def test_parquet_export_reads_back(spark, tmp_path):
    keys = [f"K{index:03d}" for index in range(30)]
    spec = _pair(
        tmp_path, _rows(keys), _rows(keys[2:], amount="3.00"), export={"format": "parquet"}
    )
    out = tmp_path / "out"
    assert _run(spec, out) is ExitCode.MISMATCH
    folder = out / "mismatches"
    missing = spark.read.parquet(str(folder / "missing.parquet")).collect()
    assert [row["txn_id"] for row in missing] == keys[:2]
    changed = spark.read.parquet(str(folder / "changed.parquet"))
    assert changed.columns == ["txn_id", "column", "source_value", "target_value"]
    rows = changed.collect()
    assert len(rows) == 28
    assert rows[0].asDict() == {
        "txn_id": "K002",
        "column": "amount",
        "source_value": "1.00",
        "target_value": "3.00",
    }
    assert spark.read.parquet(str(folder / "extra.parquet")).count() == 0


def test_a_key_named_column_renames_the_fixed_fields(tmp_path):
    header = "column,amount,day,note\n"
    write_csv(tmp_path / "source.csv", "a,1.00,2024-01-01,x\n", header)
    write_csv(tmp_path / "target.csv", "a,1.00,2024-01-01,y\n", header)
    data = spec_data(
        tmp_path, tmp_path / "source.csv", tmp_path / "target.csv", target_format="csv"
    )
    data["keys"] = ["column"]
    data["export"] = {"format": "csv"}
    spec = write_spec_file(tmp_path, data)
    out = tmp_path / "out"
    assert _run(spec, out) is ExitCode.MISMATCH
    changed = (out / "mismatches" / "changed.csv").read_text(encoding="utf-8")
    assert changed == "column,_column,source_value,target_value\na,note,x,y\n"


def test_force_replaces_a_previous_export_and_keeps_other_files(tmp_path):
    keys = ["a", "b", "c"]
    spec = _pair(tmp_path, _rows(keys), _rows(keys[:1]), export={"format": "csv"})
    out = tmp_path / "out"
    assert _run(spec, out) is ExitCode.MISMATCH
    (out / "mismatches" / "notes.txt").write_text("keep", encoding="utf-8")
    (out / "mismatches" / "missing.parquet").write_text("old", encoding="utf-8")
    assert _run(spec, out, force=True) is ExitCode.MISMATCH
    names = sorted(path.name for path in (out / "mismatches").iterdir())
    assert names == ["changed.csv", "extra.csv", "missing.csv", "notes.txt"]
    assert (out / "mismatches" / "missing.csv").read_text(encoding="utf-8") == "txn_id\nb\nc\n"


def test_a_refused_run_writes_no_export(tmp_path):
    spec = _pair(tmp_path, _rows(["a"]), _rows(["a"]), export={"format": "csv"}, sampled=True)
    out = tmp_path / "out"
    assert _run(spec, out) is ExitCode.REFUSED
    assert _report(out)["status"] == "refused"
    assert not (out / "mismatches").exists()


def test_a_run_without_export_removes_an_old_export(tmp_path):
    keys = ["a", "b"]
    spec = _pair(tmp_path, _rows(keys), _rows(keys[:1]), export={"format": "csv"})
    out = tmp_path / "out"
    assert _run(spec, out) is ExitCode.MISMATCH
    plain = _pair(tmp_path, _rows(keys), _rows(keys[:1]))
    assert _run(plain, out, force=True) is ExitCode.MISMATCH
    assert not (out / "mismatches").exists()
