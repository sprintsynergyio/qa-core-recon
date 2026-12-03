"""CSV delimiter, quote, escape, and encoding options."""

import json

import pytest

from qa_core_recon.cli import main
from qa_core_recon.exit_codes import ExitCode
from qa_core_recon.spec import CsvOptions, SpecError
from tests.support import parse_data, spec_data, write_csv, write_spec_file

HEADER = "txn_id,amount,day,note\n"
BODY = "1,10.50,2024-01-01,a\n2,3.00,2024-01-02,b\n"


def _spec(tmp_path, source_csv=None, target_format="csv"):
    data = spec_data(tmp_path, tmp_path / "s.csv", tmp_path / "t.csv", target_format=target_format)
    if source_csv is not None:
        data["source"]["csv"] = source_csv
    return data


def test_defaults_match_the_old_reader(tmp_path):
    spec = parse_data(_spec(tmp_path))
    assert spec.source.csv == CsvOptions(delimiter=",", quote='"', escape="\\", encoding="UTF-8")


def test_options_parse(tmp_path):
    spec = parse_data(
        _spec(tmp_path, {"delimiter": ";", "quote": "'", "escape": "'", "encoding": "latin1"})
    )
    assert spec.source.csv == CsvOptions(
        delimiter=";", quote="'", escape="'", encoding="ISO-8859-1"
    )


@pytest.mark.parametrize(
    ("value", "message"),
    [
        ({"delimiter": ";;"}, "source.csv.delimiter must be exactly one character"),
        ({"delimiter": ""}, "source.csv.delimiter must be exactly one character"),
        ({"delimiter": "\n"}, "source.csv.delimiter must not be a line break"),
        ({"delimiter": '"'}, "source.csv.delimiter and source.csv.quote must differ"),
        ({"delimiter": "\\"}, "source.csv.delimiter and source.csv.escape must differ"),
        ({"quote": 1}, "source.csv.quote must be a string"),
        (
            {"encoding": "UTF-16"},
            "unsupported source.csv.encoding 'UTF-16'; "
            "use one of UTF-8, ISO-8859-1, windows-1252, US-ASCII",
        ),
        ({"header": False}, "source.csv has unknown key: 'header'"),
        ("x", "source.csv must be a mapping"),
    ],
)
def test_bad_options(tmp_path, value, message):
    with pytest.raises(SpecError) as caught:
        parse_data(_spec(tmp_path, value))
    assert str(caught.value) == message


def test_csv_options_are_rejected_on_parquet(tmp_path):
    data = _spec(tmp_path, target_format="parquet")
    data["target"]["csv"] = {"delimiter": ";"}
    with pytest.raises(SpecError) as caught:
        parse_data(data)
    assert str(caught.value) == "target has unknown key: 'csv'"


def _run_pair(tmp_path, source_text, source_csv, *, encoding="utf-8", target_body=BODY):
    source = tmp_path / "source.csv"
    target = tmp_path / "target.csv"
    source.write_bytes(source_text.encode(encoding))
    write_csv(target, target_body, HEADER)
    data = spec_data(tmp_path, source, target, target_format="csv")
    data["source"]["csv"] = source_csv
    spec = write_spec_file(tmp_path, data)
    out = tmp_path / "out"
    return main(["run", "--spec", str(spec), "--out", str(out)]), out


def test_semicolon_delimiter_matches_a_comma_file(tmp_path):
    text = "txn_id;amount;day;note\n1;10.50;2024-01-01;a\n2;3.00;2024-01-02;b\n"
    code, _out = _run_pair(tmp_path, text, {"delimiter": ";"})
    assert code is ExitCode.MATCH


def test_tab_delimiter(tmp_path):
    text = "txn_id\tamount\tday\tnote\n1\t10.50\t2024-01-01\ta\n2\t3.00\t2024-01-02\tb\n"
    code, _out = _run_pair(tmp_path, text, {"delimiter": "\t"})
    assert code is ExitCode.MATCH


def test_single_quote_with_doubled_quote_escape(tmp_path):
    text = "txn_id,amount,day,note\n1,10.50,2024-01-01,'it''s, here'\n2,3.00,2024-01-02,b\n"
    target = '1,10.50,2024-01-01,"it\'s, here"\n2,3.00,2024-01-02,b\n'
    code, out = _run_pair(tmp_path, text, {"quote": "'", "escape": "'"}, target_body=target)
    assert code is ExitCode.MATCH, (out / "report.md").read_text(encoding="utf-8")


def test_rfc_double_quote_escape_reads_doubled_quotes(tmp_path):
    text = 'txn_id,amount,day,note\n1,10.50,2024-01-01,"say ""hi"""\n2,3.00,2024-01-02,b\n'
    code, out = _run_pair(tmp_path, text, {"escape": '"'}, target_body=BODY)
    assert code is ExitCode.MISMATCH
    report = json.loads((out / "report.json").read_text(encoding="utf-8"))
    changed = next(c for c in report["checks"] if c["name"] == "changed_columns")
    assert changed["details"]["columns"][0]["examples"][0]["source"] == 'say "hi"'


def test_latin1_source(tmp_path):
    text = "txn_id,amount,day,note\n1,10.50,2024-01-01,caf\u00e9\n2,3.00,2024-01-02,b\n"
    target = "1,10.50,2024-01-01,caf\u00e9\n2,3.00,2024-01-02,b\n"
    code, _out = _run_pair(
        tmp_path, text, {"encoding": "ISO-8859-1"}, encoding="latin-1", target_body=target
    )
    assert code is ExitCode.MATCH


def test_latin1_file_read_as_utf8_is_a_read_error(tmp_path, capsys):
    text = "txn_id,amount,day,caf\u00e9\n1,10.50,2024-01-01,a\n"
    code, _out = _run_pair(tmp_path, text, {}, encoding="latin-1")
    assert code is ExitCode.REFUSED
    assert "source csv is not valid UTF-8" in capsys.readouterr().err


def test_header_uses_the_delimiter(tmp_path, capsys):
    text = "txn_id;amount;day;note\n1;10.50;2024-01-01;a\n"
    code, _out = _run_pair(tmp_path, text, {})
    assert code is ExitCode.REFUSED
    assert "source is missing column" in capsys.readouterr().err


def test_multiline_parses_and_defaults_to_false(tmp_path):
    assert parse_data(_spec(tmp_path)).source.csv.multiline is False
    assert parse_data(_spec(tmp_path, {"multiline": True})).source.csv.multiline is True


@pytest.mark.parametrize("value", ["true", 1, None])
def test_multiline_must_be_a_boolean(tmp_path, value):
    with pytest.raises(SpecError) as caught:
        parse_data(_spec(tmp_path, {"multiline": value}))
    assert str(caught.value) == "source.csv.multiline must be a boolean"


MULTILINE = (
    'txn_id,amount,day,note\n1,10.50,2024-01-01,"line one\nline two"\n'
    '2,3.00,2024-01-02,"crlf\r\nbreak"\n'
)


def test_multiline_quoted_fields_are_one_value(tmp_path):
    target = '1,10.50,2024-01-01,"line one\nline two"\n2,3.00,2024-01-02,"crlf\r\nbreak"\n'
    source = tmp_path / "source.csv"
    target_path = tmp_path / "target.csv"
    source.write_bytes(MULTILINE.encode("utf-8"))
    target_path.write_bytes((HEADER + target).encode("utf-8"))
    data = spec_data(tmp_path, source, target_path, target_format="csv")
    data["source"]["csv"] = {"multiline": True}
    data["target"]["csv"] = {"multiline": True}
    out = tmp_path / "out"
    code = main(["run", "--spec", str(write_spec_file(tmp_path, data)), "--out", str(out)])
    assert code is ExitCode.MATCH
    report = json.loads((out / "report.json").read_text(encoding="utf-8"))
    rows = next(c for c in report["checks"] if c["name"] == "row_count")["details"]
    assert rows["source"] == 2


def test_multiline_value_change_is_found(tmp_path):
    target = '1,10.50,2024-01-01,"line one\nline 2"\n2,3.00,2024-01-02,"crlf\r\nbreak"\n'
    source = tmp_path / "source.csv"
    target_path = tmp_path / "target.csv"
    source.write_bytes(MULTILINE.encode("utf-8"))
    target_path.write_bytes((HEADER + target).encode("utf-8"))
    data = spec_data(tmp_path, source, target_path, target_format="csv")
    data["source"]["csv"] = {"multiline": True}
    data["target"]["csv"] = {"multiline": True}
    out = tmp_path / "out"
    code = main(["run", "--spec", str(write_spec_file(tmp_path, data)), "--out", str(out)])
    assert code is ExitCode.MISMATCH
    report = json.loads((out / "report.json").read_text(encoding="utf-8"))
    changed = next(c for c in report["checks"] if c["name"] == "changed_columns")["details"]
    assert changed["columns"][0]["examples"][0]["target"] == "line one\nline 2"


def test_multiline_with_latin1_and_semicolons(tmp_path):
    text = 'txn_id;amount;day;note\n1;10.50;2024-01-01;"caf\u00e9\nbar"\n2;3.00;2024-01-02;b\n'
    target = '1,10.50,2024-01-01,"caf\u00e9\nbar"\n2,3.00,2024-01-02,b\n'
    source = tmp_path / "source.csv"
    target_path = tmp_path / "target.csv"
    source.write_bytes(text.encode("latin-1"))
    target_path.write_bytes((HEADER + target).encode("utf-8"))
    data = spec_data(tmp_path, source, target_path, target_format="csv")
    data["source"]["csv"] = {"multiline": True, "delimiter": ";", "encoding": "latin1"}
    data["target"]["csv"] = {"multiline": True}
    out = tmp_path / "out"
    code = main(["run", "--spec", str(write_spec_file(tmp_path, data)), "--out", str(out)])
    assert code is ExitCode.MATCH, (out / "report.md").read_text(encoding="utf-8")


def test_without_multiline_a_quoted_break_is_still_a_read_error(tmp_path, capsys):
    code, _out = _run_pair(tmp_path, MULTILINE, {})
    assert code is ExitCode.REFUSED
    assert "source csv has a malformed row" in capsys.readouterr().err
