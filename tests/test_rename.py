"""Column rename map: target columns renamed to source names."""

import json

import pytest

from qa_core_recon.cli import main
from qa_core_recon.exit_codes import ExitCode
from qa_core_recon.spec import SpecError
from tests.support import parse_data, spec_data, write_csv, write_spec_file

SOURCE_HEADER = "txn_id,amount,day,note\n"


def _spec(tmp_path, **changes):
    data = spec_data(tmp_path, tmp_path / "s.csv", tmp_path / "t.csv")
    data.update(changes)
    return data


def _run(spec, out):
    return main(["run", "--spec", str(spec), "--out", str(out)])


def _report(out):
    return json.loads((out / "report.json").read_text(encoding="utf-8"))


def _check(report, name):
    return next(check for check in report["checks"] if check["name"] == name)


def test_rename_is_sorted_pairs(tmp_path):
    spec = parse_data(_spec(tmp_path, rename={"note": "comment", "amount": "amt"}))
    assert spec.rename == (("amount", "amt"), ("note", "comment"))


def test_rename_defaults_to_empty(tmp_path):
    assert parse_data(_spec(tmp_path)).rename == ()
    assert parse_data(_spec(tmp_path, rename=None)).rename == ()


@pytest.mark.parametrize(
    ("value", "message"),
    [
        ("x", "rename must be a mapping"),
        ({"a": ""}, "rename['a'] must be a non-empty string"),
        ({"a": 1}, "rename['a'] must be a string"),
        ({"a": "a"}, "rename['a'] maps a column to its own name"),
        ({"a": "z", "b": "z"}, "rename maps both 'a' and 'b' to 'z'"),
        ({1: "z"}, "rename keys must be strings"),
    ],
)
def test_rename_rejects_bad_maps(tmp_path, value, message):
    with pytest.raises(SpecError) as caught:
        parse_data(_spec(tmp_path, rename=value))
    assert str(caught.value) == message


def _pair(tmp_path, target_header, target_body, source_body=None, **changes):
    source = tmp_path / "source.csv"
    target = tmp_path / "target.csv"
    write_csv(source, source_body or "1,10.50,2024-01-01,a\n2,3.00,2024-01-02,b\n", SOURCE_HEADER)
    write_csv(target, target_body, target_header)
    data = spec_data(tmp_path, source, target, target_format="csv")
    data.update(changes)
    return write_spec_file(tmp_path, data)


def test_renamed_keys_amounts_groups_and_hash_columns_match(tmp_path):
    spec = _pair(
        tmp_path,
        "id,amt,business_day,comment\n",
        "1,10.50,2024-01-01,a\n2,3.00,2024-01-02,b\n",
        rename={"txn_id": "id", "amount": "amt", "day": "business_day", "note": "comment"},
    )
    out = tmp_path / "out"
    assert _run(spec, out) is ExitCode.MATCH
    schema = _check(_report(out), "schema")["details"]
    assert schema["renamed"] == [
        {"source": "amount", "target": "amt"},
        {"source": "day", "target": "business_day"},
        {"source": "note", "target": "comment"},
        {"source": "txn_id", "target": "id"},
    ]
    assert schema["target_columns"] == ["txn_id", "amount", "day", "note"]
    markdown = (out / "report.md").read_text(encoding="utf-8")
    assert "Target columns renamed before every check:" in markdown
    assert "- `amt` as `amount`" in markdown


def test_renamed_columns_still_find_differences(tmp_path):
    spec = _pair(
        tmp_path,
        "id,amount,day,comment\n",
        "1,10.50,2024-01-01,changed\n3,3.00,2024-01-02,b\n",
        rename={"txn_id": "id", "note": "comment"},
    )
    out = tmp_path / "out"
    assert _run(spec, out) is ExitCode.MISMATCH
    report = _report(out)
    key_diff = _check(report, "key_diff")["details"]
    assert key_diff["missing"]["examples"] == [["2"]]
    assert key_diff["extra"]["examples"] == [["3"]]
    changed = _check(report, "changed_columns")["details"]["columns"]
    assert [item["column"] for item in changed] == ["note"]


def test_swapped_names_are_renamed_at_once(tmp_path):
    spec = _pair(
        tmp_path,
        "txn_id,amount,note,day\n",
        "1,10.50,2024-01-01,a\n2,3.00,2024-01-02,b\n",
        rename={"day": "note", "note": "day"},
    )
    out = tmp_path / "out"
    assert _run(spec, out) is ExitCode.MATCH


def test_a_missing_mapped_column_is_unmapped(tmp_path, capsys):
    spec = _pair(tmp_path, SOURCE_HEADER, "1,10.50,2024-01-01,a\n", rename={"note": "comment"})
    out = tmp_path / "out"
    assert _run(spec, out) is ExitCode.REFUSED
    report = _report(out)
    assert report["refusals"] == [
        {
            "code": "unmapped-column",
            "message": "target is missing column 'comment', which rename maps to 'note'",
        }
    ]


def test_a_rename_onto_an_existing_column_is_unmapped(tmp_path):
    spec = _pair(
        tmp_path,
        "txn_id,amount,day,note,comment\n",
        "1,10.50,2024-01-01,a,x\n",
        rename={"note": "comment"},
    )
    out = tmp_path / "out"
    assert _run(spec, out) is ExitCode.REFUSED
    message = _report(out)["refusals"][0]["message"]
    assert message == (
        "target already has column 'note', so renaming 'comment' to 'note' would duplicate it"
    )


def test_rename_between_csv_and_parquet(spark, tmp_path):
    source = tmp_path / "source.csv"
    write_csv(source, "1,10.50,2024-01-01,a\n", SOURCE_HEADER)
    target = tmp_path / "target.parquet"
    from pyspark.sql.types import StringType, StructField, StructType

    schema = StructType(
        [
            StructField("ID", StringType()),
            StructField("AMOUNT", StringType()),
            StructField("DAY", StringType()),
            StructField("NOTE", StringType()),
        ]
    )
    spark.createDataFrame([("1", "10.50", "2024-01-01", "a")], schema).write.parquet(str(target))
    data = spec_data(tmp_path, source, target)
    data["rename"] = {"txn_id": "ID", "amount": "AMOUNT", "day": "DAY", "note": "NOTE"}
    spec = write_spec_file(tmp_path, data)
    assert _run(spec, tmp_path / "out") is ExitCode.MATCH


def test_validate_check_data_applies_the_rename(tmp_path, capsys):
    spec = _pair(
        tmp_path, "id,amount,day,note\n", "1,10.50,2024-01-01,a\n", rename={"txn_id": "id"}
    )
    assert main(["validate", "--spec", str(spec), "--check-data"]) is ExitCode.MATCH
    assert capsys.readouterr().out == "data ok\n"
