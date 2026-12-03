"""Row filter (where) applied to both sides."""

import json

import pytest

from qa_core_recon.cli import main
from qa_core_recon.exit_codes import ExitCode
from qa_core_recon.spec import Condition, SpecError
from tests.support import parse_data, spec_data, write_csv, write_spec_file

HEADER = "txn_id,amount,day,note\n"


def _spec(tmp_path, where):
    data = spec_data(tmp_path, tmp_path / "s.csv", tmp_path / "t.csv")
    data["where"] = where
    return data


def test_where_parses(tmp_path):
    spec = parse_data(
        _spec(
            tmp_path,
            [
                {"column": "day", "op": ">=", "value": "2024-01-02"},
                {"column": "note", "op": "in", "value": ["a", "b"]},
                {"column": "txn_id", "op": "not_null"},
            ],
        )
    )
    assert spec.where == (
        Condition("day", ">=", "2024-01-02"),
        Condition("note", "in", ("a", "b")),
        Condition("txn_id", "not_null"),
    )


def test_where_defaults_to_empty(tmp_path):
    assert parse_data(_spec(tmp_path, None)).where == ()


@pytest.mark.parametrize(
    ("where", "message"),
    [
        ("day > 1", "where must be a list"),
        ([{"column": "day", "op": "like", "value": "x"}], "unsupported where[0].op 'like'"),
        ([{"column": "day", "op": "="}], "missing where[0].value"),
        ([{"op": "=", "value": 1}], "missing where[0].column"),
        ([{"column": "day", "value": 1}], "missing where[0].op"),
        ([{"column": "day", "op": "=", "value": 1.5}], "where[0].value must be a string"),
        ([{"column": "day", "op": "=", "value": None}], "where[0].value must be a string"),
        ([{"column": "day", "op": "in", "value": []}], "where[0].value must be a non-empty list"),
        ([{"column": "day", "op": "in", "value": "a"}], "where[0].value must be a non-empty list"),
        ([{"column": "day", "op": "is_null", "value": 1}], "where[0].value is not used"),
        ([{"column": "day", "op": "=", "value": 1, "sql": "x"}], "where[0] has unknown key"),
    ],
)
def test_bad_where(tmp_path, where, message):
    with pytest.raises(SpecError) as caught:
        parse_data(_spec(tmp_path, where))
    assert str(caught.value).startswith(message)


def _run(tmp_path, source_body, target_body, where, **changes):
    source = tmp_path / "source.csv"
    target = tmp_path / "target.csv"
    write_csv(source, source_body, HEADER)
    write_csv(target, target_body, HEADER)
    data = spec_data(tmp_path, source, target, target_format="csv")
    data["where"] = where
    data.update(changes)
    spec = write_spec_file(tmp_path, data)
    out = tmp_path / "out"
    return main(["run", "--spec", str(spec), "--out", str(out)]), out


def _report(out):
    return json.loads((out / "report.json").read_text(encoding="utf-8"))


SOURCE = "1,1.00,2024-01-01,a\n2,2.00,2024-01-02,b\n3,3.00,2024-01-03,c\n4,4.00,2024-01-03,\n"


def test_a_partition_filter_ignores_other_days(tmp_path):
    target = "2,2.00,2024-01-02,b\n3,3.00,2024-01-03,c\n4,4.00,2024-01-03,\n"
    where = [{"column": "day", "op": ">=", "value": "2024-01-02"}]
    code, out = _run(tmp_path, SOURCE, target, where)
    assert code is ExitCode.MATCH
    report = _report(out)
    row_count = next(c for c in report["checks"] if c["name"] == "row_count")["details"]
    assert row_count["source"] == 3
    assert row_count["where"] == where
    markdown = (out / "report.md").read_text(encoding="utf-8")
    assert "Both sides were filtered to rows where `day` >= `2024-01-02`." in markdown


def test_without_the_filter_the_same_data_mismatches(tmp_path):
    target = "2,2.00,2024-01-02,b\n3,3.00,2024-01-03,c\n4,4.00,2024-01-03,\n"
    code, _out = _run(tmp_path, SOURCE, target, None)
    assert code is ExitCode.MISMATCH


def test_filter_still_finds_differences_inside_the_range(tmp_path):
    target = "2,2.00,2024-01-02,b\n3,3.50,2024-01-03,c\n"
    where = [{"column": "day", "op": ">=", "value": "2024-01-02"}]
    code, out = _run(tmp_path, SOURCE, target, where)
    assert code is ExitCode.MISMATCH
    key_diff = next(c for c in _report(out)["checks"] if c["name"] == "key_diff")["details"]
    assert key_diff["missing"]["examples"] == [["4"]]
    assert key_diff["changed"]["examples"] == [["3"]]


def test_conditions_are_joined_with_and(tmp_path):
    where = [
        {"column": "day", "op": "=", "value": "2024-01-03"},
        {"column": "note", "op": "not_null"},
    ]
    code, out = _run(tmp_path, SOURCE, "3,3.00,2024-01-03,c\n", where)
    assert code is ExitCode.MATCH


@pytest.mark.parametrize(
    ("where", "kept"),
    [
        (
            [{"column": "note", "op": "in", "value": ["a", "c"]}],
            "1,1.00,2024-01-01,a\n3,3.00,2024-01-03,c\n",
        ),
        ([{"column": "note", "op": "not_in", "value": ["a", "b"]}], "3,3.00,2024-01-03,c\n"),
        ([{"column": "note", "op": "is_null"}], "4,4.00,2024-01-03,\n"),
        ([{"column": "txn_id", "op": "!=", "value": "1"}], SOURCE[SOURCE.index("2,") :]),
        (
            [{"column": "txn_id", "op": "<", "value": 3}],
            "1,1.00,2024-01-01,a\n2,2.00,2024-01-02,b\n",
        ),
        ([{"column": "txn_id", "op": ">", "value": 3}], "4,4.00,2024-01-03,\n"),
        ([{"column": "txn_id", "op": "<=", "value": 1}], "1,1.00,2024-01-01,a\n"),
    ],
)
def test_each_operator(tmp_path, where, kept):
    code, out = _run(tmp_path, SOURCE, kept, where)
    assert code is ExitCode.MATCH, (out / "report.md").read_text(encoding="utf-8")


def test_a_missing_filter_column_is_unmapped(tmp_path):
    where = [{"column": "region", "op": "=", "value": "eu"}]
    code, out = _run(tmp_path, SOURCE, SOURCE, where)
    assert code is ExitCode.REFUSED
    assert _report(out)["refusals"] == [
        {"code": "unmapped-column", "message": "source is missing column 'region'"}
    ]


def test_filter_uses_source_names_after_a_rename(tmp_path):
    source = tmp_path / "source.csv"
    target = tmp_path / "target.csv"
    write_csv(source, SOURCE, HEADER)
    write_csv(
        target, "3,3.00,2024-01-03,c\n4,4.00,2024-01-03,\n", "txn_id,amount,business_day,note\n"
    )
    data = spec_data(tmp_path, source, target, target_format="csv")
    data["rename"] = {"day": "business_day"}
    data["where"] = [{"column": "day", "op": "=", "value": "2024-01-03"}]
    spec = write_spec_file(tmp_path, data)
    assert main(["run", "--spec", str(spec), "--out", str(tmp_path / "out")]) is ExitCode.MATCH
