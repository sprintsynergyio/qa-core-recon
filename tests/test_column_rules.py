"""Per-column normalize steps and numeric tolerances (the ``columns`` key)."""

import json
from decimal import Decimal

import pytest
import yaml
from pyspark.sql.types import DecimalType, DoubleType, StringType, StructField, StructType

from qa_core_recon.cli import main
from qa_core_recon.exit_codes import ExitCode
from qa_core_recon.refusals import RefusalCode, RefusalError
from qa_core_recon.spec import ColumnRule, ColumnTolerance, SpecError, parse_spec_shape
from tests.support import parse_data, spec_data, write_csv, write_spec_file

HEADER = "txn_id,amount,day,note,rate\n"


def _data(tmp_path, columns, *, hash_columns=("note", "rate")):
    data = spec_data(tmp_path, tmp_path / "s.csv", tmp_path / "t.csv", target_format="csv")
    data["hash_columns"] = list(hash_columns)
    if columns is not None:
        data["columns"] = columns
    return data


def test_rules_parse_and_sort(tmp_path):
    spec = parse_data(
        _data(
            tmp_path,
            {
                "rate": {"tolerance": {"absolute": "0.01", "relative": "0.001", "reason": "fx"}},
                "note": {"normalize": ["lower", "trim"]},
            },
        )
    )
    assert spec.columns == (
        ColumnRule(column="note", normalize=("trim", "lower")),
        ColumnRule(
            column="rate",
            tolerance=ColumnTolerance(
                absolute=Decimal("0.01"), relative=Decimal("0.001"), reason="fx"
            ),
        ),
    )


def test_columns_default_to_empty(tmp_path):
    assert parse_data(_data(tmp_path, None)).columns == ()


@pytest.mark.parametrize(
    ("columns", "message"),
    [
        ("x", "columns must be a mapping"),
        ({}, "columns must not be empty"),
        ({"note": {}}, "columns.note must set normalize or tolerance"),
        ({"note": {"strip": True}}, "columns.note has unknown key"),
        ({"note": {"normalize": []}}, "columns.note.normalize must be a non-empty list"),
        ({"note": {"normalize": ["title"]}}, "columns.note.normalize[0] must be one of"),
        ({"note": {"normalize": ["trim", "trim"]}}, "columns.note.normalize lists 'trim' twice"),
        ({"note": {"normalize": ["lower", "upper"]}}, "columns.note.normalize cannot use both"),
        ({"other": {"normalize": ["trim"]}}, "columns.other.normalize names a column that is not"),
        ({"amount": {"normalize": ["trim"]}}, "columns.amount names an amount column"),
        ({"rate": {"tolerance": {"reason": ""}}}, "columns.rate.tolerance must set absolute"),
        ({"rate": {"tolerance": {"absolute": "1"}}}, "missing columns.rate.tolerance.reason"),
        (
            {"rate": {"tolerance": {"absolute": 0.1, "reason": "x"}}},
            "columns.rate.tolerance.absolute must be a quoted decimal string; a YAML float",
        ),
        (
            {"rate": {"tolerance": {"absolute": "-1", "reason": "x"}}},
            "columns.rate.tolerance.absolute must be a finite decimal of zero or greater",
        ),
        (
            {"rate": {"tolerance": {"relative": "abc", "reason": "x"}}},
            "columns.rate.tolerance.relative is not a decimal string",
        ),
        (
            {"rate": {"tolerance": {"relative": "1", "reason": "x"}}},
            "columns.rate.tolerance.relative must be below 1",
        ),
        (
            {"day": {"tolerance": {"absolute": "1", "reason": "x"}}},
            "columns.day.tolerance needs 'day' in hash_columns",
        ),
    ],
)
def test_bad_rules(tmp_path, columns, message):
    with pytest.raises(SpecError) as caught:
        parse_data(_data(tmp_path, columns))
    assert str(caught.value).startswith(message)


def test_tolerance_on_a_group_column_is_rejected(tmp_path):
    data = _data(tmp_path, {"day": {"tolerance": {"absolute": "1", "reason": "x"}}})
    data["hash_columns"] = ["note", "day"]
    with pytest.raises(SpecError, match="cannot apply to a key or group_by column"):
        parse_data(data)


def test_non_zero_tolerance_needs_a_reason(tmp_path):
    data = _data(tmp_path, {"rate": {"tolerance": {"absolute": "0.5", "reason": " "}}})
    parse_spec_shape(yaml.safe_dump(data))
    with pytest.raises(RefusalError) as caught:
        parse_data(data)
    assert caught.value.refusal.code is RefusalCode.TOLERANCE_WITHOUT_REASON


def test_zero_tolerance_needs_no_reason(tmp_path):
    data = _data(tmp_path, {"rate": {"tolerance": {"absolute": "0", "reason": ""}}})
    assert parse_data(data).columns[0].tolerance.absolute == Decimal("0")


def _run(tmp_path, source_body, target_body, columns, *, export=False):
    source = tmp_path / "source.csv"
    target = tmp_path / "target.csv"
    write_csv(source, source_body, HEADER)
    write_csv(target, target_body, HEADER)
    data = spec_data(tmp_path, source, target, target_format="csv")
    data["hash_columns"] = ["note", "rate"]
    if columns is not None:
        data["columns"] = columns
    if export:
        data["export"] = {"format": "csv"}
    out = tmp_path / "out"
    code = main(
        ["run", "--spec", str(write_spec_file(tmp_path, data)), "--out", str(out), "--force"]
    )
    return code, out


def _check(out, name):
    report = json.loads((out / "report.json").read_text(encoding="utf-8"))
    return next(c for c in report["checks"] if c["name"] == name)


SOURCE = "1,1.00,2024-01-01,Alpha,1.0000\n2,2.00,2024-01-01,beta,2.5\n"


def test_normalize_makes_case_and_spacing_differences_match(tmp_path):
    target = "1,1.00,2024-01-01,  alpha ,1.0000\n2,2.00,2024-01-01,BETA,2.5\n"
    code, _out = _run(tmp_path, SOURCE, target, None)
    assert code is ExitCode.MISMATCH
    code, out = _run(tmp_path, SOURCE, target, {"note": {"normalize": ["trim", "lower"]}})
    assert code is ExitCode.MATCH
    details = _check(out, "changed_columns")["details"]
    assert details["column_rules"] == [
        {"column": "note", "normalize": ["trim", "lower"], "tolerance": None}
    ]
    markdown = (out / "report.md").read_text(encoding="utf-8")
    assert "- Column `note`: normalized with trim, lower." in markdown


def test_collapse_spaces_and_empty_as_null(tmp_path):
    source = "1,1.00,2024-01-01,a  b,1\n2,2.00,2024-01-01,,1\n"
    target = "1,1.00,2024-01-01,a b,1\n2,2.00,2024-01-01,   ,1\n"
    code, _out = _run(
        tmp_path,
        source,
        target,
        {"note": {"normalize": ["trim", "collapse_spaces", "empty_as_null"]}},
    )
    assert code is ExitCode.MATCH


def test_normalize_applies_to_keys(tmp_path):
    data = spec_data(tmp_path, tmp_path / "s.csv", tmp_path / "t.csv", target_format="csv")
    write_csv(tmp_path / "s.csv", "A1,1.00,2024-01-01,x\n", "txn_id,amount,day,note\n")
    write_csv(tmp_path / "t.csv", " a1 ,1.00,2024-01-01,x\n", "txn_id,amount,day,note\n")
    data["columns"] = {"txn_id": {"normalize": ["trim", "upper"]}}
    out = tmp_path / "out"
    spec = write_spec_file(tmp_path, data)
    assert main(["run", "--spec", str(spec), "--out", str(out)]) is ExitCode.MATCH


def test_tolerance_absolute_passes_inside_and_fails_outside(tmp_path):
    rules = {"rate": {"tolerance": {"absolute": "0.01", "reason": "rounding in the job"}}}
    inside = "1,1.00,2024-01-01,Alpha,1.005\n2,2.00,2024-01-01,beta,2.5\n"
    code, out = _run(tmp_path, SOURCE, inside, rules)
    assert code is ExitCode.MATCH
    details = _check(out, "changed_columns")["details"]
    assert details["column_rules"][0]["tolerance"] == {
        "absolute": "0.01",
        "compared_as": "double",
        "reason": "rounding in the job",
        "relative": None,
    }
    outside = "1,1.00,2024-01-01,Alpha,1.02\n2,2.00,2024-01-01,beta,2.5\n"
    code, out = _run(tmp_path, SOURCE, outside, rules, export=True)
    assert code is ExitCode.MISMATCH
    changed = _check(out, "changed_columns")["details"]["columns"]
    assert [(c["column"], c["count"]) for c in changed] == [("rate", 1)]
    assert changed[0]["examples"][0]["key"] == ["1"]
    assert changed[0]["examples"][0]["target"] == "1.02"
    key_diff = _check(out, "key_diff")["details"]
    assert key_diff["changed"]["count"] == 1
    exported = (out / "mismatches" / "changed.csv").read_text(encoding="utf-8")
    assert "rate" in exported and "1.02" in exported


def test_tolerance_relative(tmp_path):
    rules = {"rate": {"tolerance": {"relative": "0.01", "reason": "fx"}}}
    source = "1,1.00,2024-01-01,a,1000\n"
    assert _run(tmp_path, source, "1,1.00,2024-01-01,a,1009\n", rules)[0] is ExitCode.MATCH
    assert _run(tmp_path, source, "1,1.00,2024-01-01,a,1011\n", rules)[0] is ExitCode.MISMATCH


def test_tolerance_does_not_hide_other_columns(tmp_path):
    rules = {"rate": {"tolerance": {"absolute": "1", "reason": "fx"}}}
    target = "1,1.00,2024-01-01,Other,1.5\n2,2.00,2024-01-01,beta,2.5\n"
    code, out = _run(tmp_path, SOURCE, target, rules)
    assert code is ExitCode.MISMATCH
    changed = _check(out, "changed_columns")["details"]["columns"]
    assert [c["column"] for c in changed] == ["note"]


@pytest.mark.parametrize(
    ("source_rate", "target_rate", "matches"),
    [
        ("", "", True),
        ("", "1", False),
        ("abc", "abc", True),
        ("abc", "abd", False),
        ("NaN", "NaN", True),
        ("NaN", "1", False),
        ("1", "Infinity", False),
    ],
)
def test_tolerance_edge_values(tmp_path, source_rate, target_rate, matches):
    rules = {"rate": {"tolerance": {"absolute": "1000", "reason": "wide"}}}
    code, _out = _run(
        tmp_path,
        f"1,1.00,2024-01-01,a,{source_rate}\n",
        f"1,1.00,2024-01-01,a,{target_rate}\n",
        rules,
    )
    assert code is (ExitCode.MATCH if matches else ExitCode.MISMATCH)


def test_zero_tolerance_compares_numbers_not_spelling(tmp_path):
    rules = {"rate": {"tolerance": {"absolute": "0", "reason": ""}}}
    code, _out = _run(
        tmp_path, SOURCE, "1,1.00,2024-01-01,Alpha,1\n2,2.00,2024-01-01,beta,2.50\n", rules
    )
    assert code is ExitCode.MATCH


def _write_parquet(spark, path, rows, rate_type):
    schema = StructType(
        [
            StructField("txn_id", StringType()),
            StructField("amount", StringType()),
            StructField("day", StringType()),
            StructField("note", StringType()),
            StructField("rate", rate_type),
        ]
    )
    spark.createDataFrame(rows, schema).coalesce(1).write.mode("overwrite").parquet(str(path))


def test_double_target_against_decimal_source_within_tolerance(spark, tmp_path):
    source = tmp_path / "source.parquet"
    target = tmp_path / "target.parquet"
    _write_parquet(
        spark, source, [("1", "1.00", "2024-01-01", "a", Decimal("0.1"))], DecimalType(10, 4)
    )
    _write_parquet(spark, target, [("1", "1.00", "2024-01-01", "a", 0.1 + 0.2 - 0.2)], DoubleType())
    data = spec_data(tmp_path, source, target, source_format="parquet")
    data["hash_columns"] = ["note", "rate"]
    out = tmp_path / "out"
    assert main(["run", "--spec", str(write_spec_file(tmp_path, data)), "--out", str(out)]) is (
        ExitCode.MISMATCH
    )
    assert _check(out, "key_diff")["details"]["type_mismatches"]
    data["columns"] = {"rate": {"tolerance": {"absolute": "0.000001", "reason": "float"}}}
    out = tmp_path / "out2"
    code = main(["run", "--spec", str(write_spec_file(tmp_path, data)), "--out", str(out)])
    # The values now agree, but the schema check still reports the type change.
    assert code is ExitCode.MISMATCH
    assert _check(out, "key_diff")["status"] == "match"
    assert _check(out, "key_diff")["details"]["type_mismatches"] == []
    assert _check(out, "changed_columns")["status"] == "match"
    assert _check(out, "schema")["status"] == "mismatch"


def test_normalize_on_a_number_column_is_a_read_error(spark, tmp_path, capsys):
    source = tmp_path / "source.parquet"
    _write_parquet(spark, source, [("1", "1.00", "2024-01-01", "a", 1.0)], DoubleType())
    data = spec_data(tmp_path, source, source, source_format="parquet")
    data["hash_columns"] = ["note", "rate"]
    data["columns"] = {"rate": {"normalize": ["trim"]}}
    out = tmp_path / "out"
    code = main(
        ["run", "--spec", str(write_spec_file(tmp_path, data)), "--out", str(out), "--force"]
    )
    assert code is ExitCode.REFUSED
    assert "normalize applies to string columns only" in capsys.readouterr().err
