"""Athena sources with a stubbed Athena client. No AWS account is used.

The moto release in use does not speak the rest-json Athena protocol that
current botocore sends, and moto does not run SQL anyway, so the tests stand
in for the Athena client: they record the request and return the pages
Athena would return.
"""

import json

import pytest

from qa_core_recon import athena
from qa_core_recon.cli import main
from qa_core_recon.exit_codes import ExitCode
from qa_core_recon.spec import Dataset, SpecError, _path_allowed
from tests.support import parse_data, spec_path, write_csv, write_spec_file

BODY = "1,10.50,2024-01-01,a\n2,20.00,2024-01-02,b\n"
NAMES = ("txn_id", "amount", "day", "note")


def _row(*values):
    return {"Data": [{} if value is None else {"VarCharValue": value} for value in values]}


def _pages(rows, types=("varchar",) * 4, names=NAMES, header=True):
    info = [{"Name": name, "Type": kind} for name, kind in zip(names, types, strict=True)]
    body = [_row(*names)] if header else []
    body.extend(_row(*row) for row in rows)
    return [{"ResultSet": {"ResultSetMetadata": {"ColumnInfo": info}, "Rows": body}}]


@pytest.fixture
def queue(monkeypatch):
    """Answer the next query with these rows, as Athena would."""

    def answer(rows, **kwargs):
        client = _FakeClient(["SUCCEEDED"], pages=_pages(rows, **kwargs))
        monkeypatch.setattr(athena, "_client", lambda dataset: client)
        return client

    return answer


def _data(tmp_path, source, **athena_keys):
    return {
        "version": 1,
        "source": {"path": spec_path(source), "format": "csv"},
        "target": {"format": "athena", "database": "sales", "table": "txn", **athena_keys},
        "keys": ["txn_id"],
        "amounts": [{"column": "amount", "scale": 2}],
        "group_by": ["day"],
        "hash_columns": ["note"],
        "tolerance": {"value": "0", "reason": ""},
        "sampled": False,
        "allowlist": [spec_path(tmp_path), "athena://sales"],
    }


def _run(tmp_path, data):
    spec = write_spec_file(tmp_path, data)
    out = tmp_path / "out"
    code = main(["run", "--spec", str(spec), "--out", str(out), "--force"])
    report = out / "report.json"
    return code, json.loads(report.read_text()) if report.is_file() else None


def test_athena_table_matches_csv(spark, tmp_path, queue):
    client = queue([("1", "10.50", "2024-01-01", "a"), ("2", "20.00", "2024-01-02", "b")])
    write_csv(tmp_path / "src" / "a.csv", BODY)
    code, report = _run(tmp_path, _data(tmp_path, tmp_path / "src", workgroup="primary"))
    assert code == ExitCode.MATCH, report
    assert report["status"] == "match"
    assert client.requests[0]["QueryString"] == 'SELECT * FROM "sales"."txn"'
    assert client.requests[0]["WorkGroup"] == "primary"


def test_athena_changed_row_is_a_mismatch(spark, tmp_path, queue):
    queue([("1", "10.50", "2024-01-01", "a"), ("2", "20.00", "2024-01-02", "CHANGED")])
    write_csv(tmp_path / "src" / "a.csv", BODY)
    code, report = _run(tmp_path, _data(tmp_path, tmp_path / "src"))
    assert code == ExitCode.MISMATCH
    assert report["status"] == "mismatch"


def test_athena_view_as_source_uses_the_same_select(spark, tmp_path, queue):
    """A view is a name. The tool still sends only the generated SELECT *."""
    client = queue([("1", "10.50", "2024-01-01", "a"), ("2", "20.00", "2024-01-02", "b")])
    write_csv(tmp_path / "tgt" / "a.csv", BODY)
    data = _data(tmp_path, tmp_path / "tgt")
    data["source"] = {"format": "athena", "database": "sales", "table": "payments_v"}
    data["target"] = {"path": spec_path(tmp_path / "tgt"), "format": "csv"}
    code, report = _run(tmp_path, data)
    assert code == ExitCode.MATCH, report
    assert client.requests[0]["QueryString"] == 'SELECT * FROM "sales"."payments_v"'
    assert "ViewOriginalText" not in json.dumps(client.requests)


def test_athena_views_on_both_sides(spark, tmp_path, monkeypatch):
    pages = {
        'SELECT * FROM "sales"."src_v"': _pages(
            [("1", "10.50", "2024-01-01", "a"), ("2", "20.00", "2024-01-02", "b")]
        ),
        'SELECT * FROM "sales"."tgt_v"': _pages(
            [("1", "10.50", "2024-01-01", "a"), ("2", "99.00", "2024-01-02", "b")]
        ),
    }

    class _ByQuery(_FakeClient):
        def start_query_execution(self, **kwargs):
            self.requests.append(kwargs)
            self.pages = pages[kwargs["QueryString"]]
            return {"QueryExecutionId": "q-1"}

    client = _ByQuery(["SUCCEEDED"])
    monkeypatch.setattr(athena, "_client", lambda _dataset: client)
    data = {
        "version": 1,
        "source": {"format": "athena", "database": "sales", "table": "src_v"},
        "target": {"format": "athena", "database": "sales", "table": "tgt_v"},
        "keys": ["txn_id"],
        "amounts": [{"column": "amount", "scale": 2}],
        "group_by": ["day"],
        "hash_columns": ["note"],
        "tolerance": {"value": "0", "reason": ""},
        "sampled": False,
        "allowlist": ["athena://sales"],
    }
    code, report = _run(tmp_path, data)
    assert code == ExitCode.MISMATCH
    assert report["status"] == "mismatch"
    assert [request["QueryString"] for request in client.requests] == [
        'SELECT * FROM "sales"."src_v"',
        'SELECT * FROM "sales"."tgt_v"',
    ]


def test_athena_table_outside_the_allowlist_is_refused_before_a_query(spark, tmp_path, monkeypatch):
    def no_query(*_args):
        raise AssertionError("queried")

    monkeypatch.setattr(athena, "run_query", no_query)
    write_csv(tmp_path / "src" / "a.csv", BODY)
    data = _data(tmp_path, tmp_path / "src")
    data["allowlist"] = [spec_path(tmp_path), "athena://sales/other"]
    code, report = _run(tmp_path, data)
    assert code == ExitCode.REFUSED
    [refusal] = report["refusals"]
    assert refusal["code"] == "path-not-allowed"
    assert "target path 'athena://sales/txn' is outside the allowlist" in refusal["message"]


def test_athena_types_are_cast_and_nulls_kept(spark, queue):
    from qa_core_recon.readers import _read_athena

    queue(
        [("1", "10.50", "2024-01-01", "true", "7"), ("2", None, "2024-01-02", "false", "")],
        types=("varchar", "decimal(10,2)", "date", "boolean", "bigint"),
        names=("txn_id", "amount", "day", "flag", "n"),
    )
    dataset = Dataset(path="athena://sales/txn", format="athena", database="sales", table="txn")
    frame = _read_athena(spark, dataset, "target")
    assert [(f.name, f.dataType.simpleString()) for f in frame.schema.fields] == [
        ("txn_id", "string"),
        ("amount", "decimal(10,2)"),
        ("day", "date"),
        ("flag", "boolean"),
        ("n", "bigint"),
    ]
    rows = [tuple(str(value) for value in row) for row in frame.orderBy("txn_id").collect()]
    assert rows == [
        ("1", "10.50", "2024-01-01", "True", "7"),
        ("2", "None", "2024-01-02", "False", "None"),
    ]


def test_athena_complex_type_is_a_read_error(spark, tmp_path, capsys, queue):
    queue(
        [("1", "10.50", "2024-01-01", "[1, 2]")], types=("varchar", "varchar", "varchar", "array")
    )
    write_csv(tmp_path / "src" / "a.csv", BODY)
    spec = write_spec_file(tmp_path, _data(tmp_path, tmp_path / "src"))
    assert main(["validate", "--spec", str(spec), "--check-data"]) == ExitCode.REFUSED
    assert "target athena column 'note' has type 'array', which is not supported" in (
        capsys.readouterr().err
    )


class _FakeClient:
    def __init__(self, states, pages=None, fail=None):
        self.states = list(states)
        self.pages = pages or []
        self.fail = fail
        self.requests = []
        self.stopped = False

    def start_query_execution(self, **kwargs):
        if self.fail is not None:
            raise self.fail
        self.requests.append(kwargs)
        return {"QueryExecutionId": "q-1"}

    def get_query_execution(self, QueryExecutionId):
        state = self.states.pop(0) if len(self.states) > 1 else self.states[0]
        status = {"State": state}
        if state == "FAILED":
            status["StateChangeReason"] = (
                "TABLE_NOT_FOUND: line 1:15:\n Table sales.txn does not exist"
            )
        return {"QueryExecution": {"Status": status}}

    def stop_query_execution(self, QueryExecutionId):
        self.stopped = True

    def get_query_results(self, **kwargs):
        index = int(kwargs.get("NextToken", "0"))
        return self.pages[index]


def _page(rows, token=None, header=False):
    info = [{"Name": "a", "Type": "varchar"}, {"Name": "b", "Type": "integer"}]
    body = ([_row("a", "b")] if header else []) + [_row(*row) for row in rows]
    page = {"ResultSet": {"ResultSetMetadata": {"ColumnInfo": info}, "Rows": body}}
    if token:
        page["NextToken"] = token
    return page


DATASET = Dataset(
    path="athena://sales/txn",
    format="athena",
    database="sales",
    table="txn",
    workgroup="analysts",
    output_location="s3://results-bucket/athena/",
)


def test_query_is_built_from_names_only_and_pages_are_followed(monkeypatch):
    client = _FakeClient(
        ["QUEUED", "RUNNING", "SUCCEEDED"],
        pages=[_page([("x", "1")], token="1", header=True), _page([("y", "2")])],
    )
    monkeypatch.setattr(athena, "_client", lambda dataset: client)
    monkeypatch.setattr(athena, "_POLL_SECONDS", 0)
    query_id, columns, rows = athena.run_query(DATASET, "target")
    assert query_id == "q-1"
    assert client.requests == [
        {
            "QueryString": 'SELECT * FROM "sales"."txn"',
            "QueryExecutionContext": {"Database": "sales"},
            "WorkGroup": "analysts",
            "ResultConfiguration": {"OutputLocation": "s3://results-bucket/athena/"},
        }
    ]
    assert columns == [("a", "varchar"), ("b", "integer")]
    assert rows == [["x", "1"], ["y", "2"]]


def test_failed_query_is_a_read_error_with_the_reason(monkeypatch):
    monkeypatch.setattr(athena, "_client", lambda dataset: _FakeClient(["FAILED"]))
    with pytest.raises(athena.AthenaError, match="target athena query q-1 failed: TABLE_NOT_FOUND"):
        athena.run_query(DATASET, "target")


def test_slow_query_is_stopped_after_the_timeout(monkeypatch):
    client = _FakeClient(["RUNNING"])
    monkeypatch.setattr(athena, "_client", lambda dataset: client)
    monkeypatch.setattr(athena, "_POLL_SECONDS", 0)
    monkeypatch.setenv(athena.ATHENA_TIMEOUT_ENV, "0.01")
    with pytest.raises(athena.AthenaError, match="did not finish in time"):
        athena.run_query(DATASET, "target")
    assert client.stopped


def test_too_many_rows_is_a_read_error(monkeypatch):
    client = _FakeClient(["SUCCEEDED"], pages=[_page([("x", "1"), ("y", "2"), ("z", "3")])])
    monkeypatch.setattr(athena, "_client", lambda dataset: client)
    monkeypatch.setattr(athena, "MAX_ROWS", 2)
    with pytest.raises(athena.AthenaError, match="has more than 2 rows"):
        athena.run_query(DATASET, "target")


def test_access_denied_is_a_read_error(monkeypatch):
    from botocore.exceptions import ClientError

    denied = ClientError({"Error": {"Code": "AccessDeniedException"}}, "StartQueryExecution")
    monkeypatch.setattr(athena, "_client", lambda dataset: _FakeClient([], fail=denied))
    with pytest.raises(
        athena.AthenaError, match="access denied querying target athena table sales.txn"
    ):
        athena.run_query(DATASET, "target")


@pytest.mark.parametrize(
    ("athena_type", "spark_type"),
    [
        ("varchar", "string"),
        ("varchar(20)", "string"),
        ("char(3)", "string"),
        ("integer", "int"),
        ("bigint", "bigint"),
        ("decimal(18, 2)", "decimal(18,2)"),
        ("double", "double"),
        ("real", "float"),
        ("timestamp", "timestamp"),
        ("array", None),
        ("map", None),
        ("row", None),
        ("varbinary", None),
        ("json", None),
    ],
)
def test_spark_type(athena_type, spark_type):
    assert athena.spark_type(athena_type) == spark_type


@pytest.mark.parametrize(
    ("change", "message"),
    [
        ({"database": "sa-les"}, "letters, digits, and underscores"),
        ({"table": 'txn" --'}, "letters, digits, and underscores"),
        ({"workgroup": "bad name"}, "must be an Athena workgroup name"),
        ({"region": "mars"}, "must be an AWS region"),
        ({"output_location": "/tmp/results"}, "must be an s3:// URI"),
        ({"query": "select 1"}, "query"),
    ],
)
def test_athena_spec_errors(tmp_path, change, message):
    data = _data(tmp_path, tmp_path)
    data["target"].update(change)
    with pytest.raises(SpecError, match=message):
        parse_data(data)


@pytest.mark.parametrize(
    ("entry", "allowed"),
    [("athena://sales", True), ("athena://sales/txn", True), ("athena://sales/other", False),
     ("athena://sale", False), ("s3://sales", False)],
)  # fmt: skip
def test_athena_allowlist(entry, allowed):
    assert _path_allowed("athena://sales/txn", (entry,)) is allowed


def test_requests_pass_botocore_validation(monkeypatch):
    """The real boto3 Athena client, stubbed: every request must fit the API model."""
    import boto3
    from botocore.stub import Stubber

    client = boto3.client(
        "athena",
        region_name="us-east-1",
        aws_access_key_id="test",
        aws_secret_access_key="test",
    )
    stub = Stubber(client)
    stub.add_response(
        "start_query_execution",
        {"QueryExecutionId": "q-9"},
        {
            "QueryString": 'SELECT * FROM "sales"."txn"',
            "QueryExecutionContext": {"Database": "sales"},
            "WorkGroup": "analysts",
            "ResultConfiguration": {"OutputLocation": "s3://results-bucket/athena/"},
        },
    )
    stub.add_response(
        "get_query_execution",
        {"QueryExecution": {"Status": {"State": "SUCCEEDED"}}},
        {"QueryExecutionId": "q-9"},
    )
    stub.add_response(
        "get_query_results",
        _page([("x", "1")], header=True),
        {"QueryExecutionId": "q-9", "MaxResults": 1000},
    )
    monkeypatch.setattr(athena, "_client", lambda dataset: client)
    with stub:
        assert athena.run_query(DATASET, "target") == (
            "q-9",
            [("a", "varchar"), ("b", "integer")],
            [["x", "1"]],
        )
    stub.assert_no_pending_responses()
