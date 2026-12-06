"""Snowflake sources with a fake connection. No Snowflake account is used.

The fake records the connector arguments and the statement, and returns the
column metadata and rows the connector would return.
"""

import datetime
import json
from decimal import Decimal

import pytest

from qa_core_recon import snowflake_reader
from qa_core_recon.cli import main
from qa_core_recon.exit_codes import ExitCode
from qa_core_recon.readers import ReadError, _read_snowflake
from qa_core_recon.spec import Dataset, SpecError, _path_allowed
from tests.support import parse_data, spec_path, write_csv, write_spec_file

BODY = "1,10.50,2024-01-01,a\n2,20.00,2024-01-02,b\n"
FIXED, REAL, TEXT, DATE, TS_LTZ, TS_TZ, TS_NTZ, BOOLEAN = 0, 1, 2, 3, 6, 7, 8, 13
# (name, type_code, display_size, internal_size, precision, scale, is_nullable)
COLUMNS = [
    ("txn_id", TEXT, None, None, None, None, False),
    ("amount", FIXED, None, None, 10, 2, True),
    ("day", TEXT, None, None, None, None, True),
    ("note", TEXT, None, None, None, None, True),
]
ROWS = [("1", Decimal("10.50"), "2024-01-01", "a"), ("2", Decimal("20.00"), "2024-01-02", "b")]
DATASET = Dataset(
    path="snowflake://myorg-acct/SALES/PUBLIC/TXN",
    format="snowflake",
    table="TXN",
    database="SALES",
    account="myorg-acct",
    schema_name="PUBLIC",
)


class Error(Exception):
    def __init__(self, errno, text="secret-user said no"):
        super().__init__(text)
        self.errno = errno


class OperationalError(Exception):
    pass


class _Cursor:
    def __init__(self, conn):
        self.conn = conn
        self.description = None
        self._rows = []

    def execute(self, statement):
        self.conn.statements.append(statement)
        if self.conn.execute_error is not None:
            raise self.conn.execute_error
        self.description = self.conn.columns
        self._rows = list(self.conn.rows)

    def fetchmany(self, size):
        batch, self._rows = self._rows[:size], self._rows[size:]
        return batch

    def close(self):
        self.conn.cursor_closed = True


class FakeConnection:
    def __init__(self, columns=COLUMNS, rows=ROWS, execute_error=None):
        self.columns = columns
        self.rows = rows
        self.execute_error = execute_error
        self.statements = []
        self.kwargs = None
        self.closed = False
        self.cursor_closed = False

    def cursor(self):
        return _Cursor(self)

    def close(self):
        self.closed = True


@pytest.fixture
def creds(monkeypatch):
    for name in (
        "SNOWFLAKE_PASSWORD",
        "SNOWFLAKE_PRIVATE_KEY_FILE",
        "SNOWFLAKE_PRIVATE_KEY_FILE_PWD",
    ):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("SNOWFLAKE_USER", "recon_reader")
    monkeypatch.setenv("SNOWFLAKE_PASSWORD", "not-a-real-password")
    return monkeypatch


@pytest.fixture
def fake(monkeypatch, creds):
    """Answer the next connection with this fake."""

    def answer(conn=None, connect_error=None):
        conn = conn or FakeConnection()

        def connect(**kwargs):
            conn.kwargs = kwargs
            if connect_error is not None:
                raise connect_error
            return conn

        monkeypatch.setattr(snowflake_reader, "_connect", connect)
        return conn

    return answer


def _data(tmp_path, source, **target):
    keys = {"account": "myorg-acct", "database": "SALES", "schema": "PUBLIC", "table": "TXN"}
    keys.update(target)
    return {
        "version": 1,
        "source": {"path": spec_path(source), "format": "csv"},
        "target": {"format": "snowflake", **keys},
        "keys": ["txn_id"],
        "amounts": [{"column": "amount", "scale": 2}],
        "group_by": ["day"],
        "hash_columns": ["note"],
        "tolerance": {"value": "0", "reason": ""},
        "sampled": False,
        "allowlist": [spec_path(tmp_path), "snowflake://myorg-acct/SALES"],
    }


def _run(tmp_path, data):
    spec = write_spec_file(tmp_path, data)
    out = tmp_path / "out"
    code = main(["run", "--spec", str(spec), "--out", str(out), "--force"])
    report = out / "report.json"
    return code, json.loads(report.read_text()) if report.is_file() else None


def test_snowflake_table_matches_csv(spark, tmp_path, fake):
    conn = fake()
    write_csv(tmp_path / "src" / "a.csv", BODY)
    code, report = _run(tmp_path, _data(tmp_path, tmp_path / "src", warehouse="RECON_WH"))
    assert code == ExitCode.MATCH, report
    assert report["status"] == "match"
    assert conn.statements == ['SELECT * FROM "SALES"."PUBLIC"."TXN"']
    assert conn.kwargs == {
        "account": "myorg-acct",
        "user": "recon_reader",
        "password": "not-a-real-password",
        "database": "SALES",
        "schema": "PUBLIC",
        "warehouse": "RECON_WH",
        "login_timeout": 60,
    }
    assert conn.closed and conn.cursor_closed
    assert "not-a-real-password" not in json.dumps(report)


def test_snowflake_changed_row_is_a_mismatch(spark, tmp_path, fake):
    fake(FakeConnection(rows=[ROWS[0], ("2", Decimal("20.01"), "2024-01-02", "b")]))
    write_csv(tmp_path / "src" / "a.csv", BODY)
    code, report = _run(tmp_path, _data(tmp_path, tmp_path / "src"))
    assert code == ExitCode.MISMATCH
    assert report["status"] == "mismatch"


def test_snowflake_table_outside_the_allowlist_is_refused_before_connecting(
    spark, tmp_path, monkeypatch
):
    def no_query(*_args):
        raise AssertionError("connected")

    monkeypatch.setattr(snowflake_reader, "run_query", no_query)
    write_csv(tmp_path / "src" / "a.csv", BODY)
    data = _data(tmp_path, tmp_path / "src")
    data["allowlist"] = [spec_path(tmp_path), "snowflake://myorg-acct/SALES/OTHER"]
    code, report = _run(tmp_path, data)
    assert code == ExitCode.REFUSED
    [refusal] = report["refusals"]
    assert refusal["code"] == "path-not-allowed"
    assert (
        "'snowflake://myorg-acct/SALES/PUBLIC/TXN' is outside the allowlist" in refusal["message"]
    )


def test_types_are_mapped_and_nulls_kept(spark, fake):
    utc_plus_5 = datetime.timezone(datetime.timedelta(hours=5))
    columns = [
        ("id", FIXED, None, None, 38, 0, False),
        ("amount", FIXED, None, None, 12, 4, True),
        ("ratio", REAL, None, None, None, None, True),
        ("name", TEXT, None, None, None, None, True),
        ("day", DATE, None, None, None, None, True),
        ("ntz", TS_NTZ, None, None, None, None, True),
        ("ltz", TS_LTZ, None, None, None, None, True),
        ("tz", TS_TZ, None, None, None, None, True),
        ("flag", BOOLEAN, None, None, None, None, True),
    ]
    rows = [
        (
            7,
            Decimal("1E+2"),
            0.1,
            "x",
            datetime.date(2024, 1, 2),
            datetime.datetime(2024, 1, 2, 3, 4, 5, 123456),
            datetime.datetime(2024, 1, 2, 8, 0, tzinfo=utc_plus_5),
            datetime.datetime(2024, 1, 2, 3, 0, tzinfo=datetime.UTC),
            True,
        ),
        (8, None, None, None, None, None, None, None, False),
    ]
    fake(FakeConnection(columns=columns, rows=rows))
    frame = _read_snowflake(spark, DATASET, "target")
    assert [(f.name, f.dataType.simpleString()) for f in frame.schema.fields] == [
        ("id", "decimal(38,0)"),
        ("amount", "decimal(12,4)"),
        ("ratio", "double"),
        ("name", "string"),
        ("day", "date"),
        ("ntz", "timestamp"),
        ("ltz", "timestamp"),
        ("tz", "timestamp"),
        ("flag", "boolean"),
    ]
    first, second = frame.orderBy("id").collect()
    assert first["amount"] == Decimal("100.0000")
    assert first["ratio"] == 0.1
    assert first["day"] == datetime.date(2024, 1, 2)
    text = frame.selectExpr("cast(ntz as string)", "cast(ltz as string)", "cast(tz as string)")
    assert tuple(text.orderBy("ntz").collect()[-1]) == (
        "2024-01-02 03:04:05.123456",
        "2024-01-02 03:00:00",
        "2024-01-02 03:00:00",
    )
    assert first["flag"] is True and second["flag"] is False
    assert second["amount"] is None and second["name"] is None


@pytest.mark.parametrize(
    ("type_code", "label"),
    [
        (5, "VARIANT"),
        (9, "OBJECT"),
        (10, "ARRAY"),
        (11, "BINARY"),
        (12, "TIME"),
        (99, "type code 99"),
    ],
)
def test_unsupported_types_are_read_errors(spark, fake, type_code, label):
    fake(FakeConnection(columns=[("blob", type_code, None, None, None, None, True)], rows=[]))
    with pytest.raises(ReadError) as caught:
        _read_snowflake(spark, DATASET, "target")
    assert (
        str(caught.value)
        == f"target snowflake column 'blob' has type {label}, which is not supported"
    )


def test_an_unexpected_value_type_is_a_read_error(spark, fake):
    fake(FakeConnection(columns=[COLUMNS[0]], rows=[(b"\x00",)]))
    with pytest.raises(ReadError, match="column 'txn_id' returned a value of type bytes"):
        _read_snowflake(spark, DATASET, "target")


@pytest.mark.parametrize(
    ("error", "message"),
    [
        (
            Error(2003),
            "target snowflake table SALES.PUBLIC.TXN does not exist or the role cannot read it",
        ),
        (
            Error(606),
            "no running warehouse for target snowflake table SALES.PUBLIC.TXN; set warehouse in "
            "the spec or a default warehouse for the user",
        ),
        (Error(1234), "cannot query target snowflake table SALES.PUBLIC.TXN"),
    ],
)
def test_query_errors_are_read_errors(spark, fake, error, message):
    conn = fake(FakeConnection(execute_error=error))
    with pytest.raises(ReadError) as caught:
        _read_snowflake(spark, DATASET, "target")
    assert str(caught.value) == message
    assert conn.closed


@pytest.mark.parametrize(
    ("error", "message"),
    [
        (Error(390100), "cannot sign in to Snowflake for target snowflake table SALES.PUBLIC.TXN"),
        (Error(251007), "cannot sign in to Snowflake for target snowflake table SALES.PUBLIC.TXN"),
        (
            Error(250001),
            "cannot reach Snowflake account myorg-acct for target snowflake table SALES.PUBLIC.TXN",
        ),
        (
            OperationalError("timed out"),
            "cannot reach Snowflake account myorg-acct for target snowflake table SALES.PUBLIC.TXN",
        ),
    ],
)
def test_connect_errors_do_not_echo_driver_text(spark, fake, error, message):
    fake(connect_error=error)
    with pytest.raises(ReadError) as caught:
        _read_snowflake(spark, DATASET, "target")
    assert str(caught.value) == message
    assert "secret-user" not in str(caught.value)


def test_row_limit_is_a_read_error(spark, fake, monkeypatch):
    monkeypatch.setattr(snowflake_reader, "MAX_ROWS", 2)
    monkeypatch.setattr(snowflake_reader, "FETCH_ROWS", 2)
    fake(FakeConnection(rows=[*ROWS, ("3", Decimal("1.00"), "2024-01-03", "c")]))
    with pytest.raises(ReadError) as caught:
        _read_snowflake(spark, DATASET, "target")
    assert str(caught.value) == "target snowflake table SALES.PUBLIC.TXN has more than 2 rows"


def test_no_columns_and_malformed_rows_are_read_errors(spark, fake):
    fake(FakeConnection(columns=[], rows=[]))
    with pytest.raises(ReadError, match="returned no columns"):
        _read_snowflake(spark, DATASET, "target")
    fake(FakeConnection(rows=[("1", Decimal("1.00"))]))
    with pytest.raises(ReadError, match="returned a malformed row"):
        _read_snowflake(spark, DATASET, "target")


def test_key_pair_credentials_from_the_environment(creds, tmp_path):
    key = tmp_path / "rsa_key.p8"
    key.write_text("placeholder, never parsed by the fake\n", encoding="utf-8")
    creds.delenv("SNOWFLAKE_PASSWORD")
    creds.setenv("SNOWFLAKE_PRIVATE_KEY_FILE", str(key))
    creds.setenv("SNOWFLAKE_PRIVATE_KEY_FILE_PWD", "pass")
    dataset = Dataset(**{**DATASET.__dict__, "role": "RECON_READER"})
    assert snowflake_reader.connect_kwargs(dataset, "target") == {
        "account": "myorg-acct",
        "user": "recon_reader",
        "database": "SALES",
        "schema": "PUBLIC",
        "login_timeout": 60,
        "authenticator": "SNOWFLAKE_JWT",
        "private_key_file": str(key),
        "private_key_file_pwd": "pass",
        "role": "RECON_READER",
    }


def test_missing_or_ambiguous_credentials_are_read_errors(creds):
    creds.setenv("SNOWFLAKE_PRIVATE_KEY_FILE", "k.p8")
    with pytest.raises(snowflake_reader.SnowflakeError, match="set exactly one of"):
        snowflake_reader.connect_kwargs(DATASET, "target")
    creds.delenv("SNOWFLAKE_PASSWORD")
    with pytest.raises(
        snowflake_reader.SnowflakeError, match="SNOWFLAKE_PRIVATE_KEY_FILE is not a file"
    ):
        snowflake_reader.connect_kwargs(DATASET, "target")
    creds.delenv("SNOWFLAKE_USER")
    with pytest.raises(snowflake_reader.SnowflakeError, match="no Snowflake credentials"):
        snowflake_reader.connect_kwargs(DATASET, "target")


def test_missing_connector_is_a_read_error(spark, creds, monkeypatch):
    import builtins

    real_import = builtins.__import__

    def no_snowflake(name, *args, **kwargs):
        if name.startswith("snowflake"):
            raise ImportError(name)
        return real_import(name, *args, **kwargs)

    monkeypatch.setattr(builtins, "__import__", no_snowflake)
    with pytest.raises(ReadError) as caught:
        _read_snowflake(spark, DATASET, "target")
    assert "qa-core-recon[snowflake]" in str(caught.value)


@pytest.mark.parametrize("key", ["password", "user", "private_key_file", "token"])
def test_a_credential_in_the_spec_is_a_spec_error(tmp_path, key):
    data = _data(tmp_path, tmp_path / "a.csv", **{key: "x"})
    with pytest.raises(SpecError, match=f"must not hold credentials \\({key}\\)"):
        parse_data(data)


@pytest.mark.parametrize(
    ("key", "value", "message"),
    [
        ("account", "bad account", "account must be a Snowflake account identifier"),
        ("database", 'SALES"; DROP', "database must be letters"),
        ("schema", "1PUBLIC", "schema must be letters"),
        ("table", "a.b", "table must be letters"),
        ("warehouse", "", "warehouse"),
        ("extra", "x", "unknown key"),
    ],
)
def test_bad_names_are_spec_errors(tmp_path, key, value, message):
    with pytest.raises(SpecError, match=message):
        parse_data(_data(tmp_path, tmp_path / "a.csv", **{key: value}))


@pytest.mark.parametrize("key", ["account", "database", "schema", "table"])
def test_required_keys(tmp_path, key):
    data = _data(tmp_path, tmp_path / "a.csv")
    del data["target"][key]
    with pytest.raises(SpecError, match=f"missing target.{key}"):
        parse_data(data)


def test_dataset_path_and_allowlist_matching(tmp_path):
    dataset = parse_data(_data(tmp_path, tmp_path / "a.csv")).target
    assert dataset.path == "snowflake://myorg-acct/SALES/PUBLIC/TXN"
    path = dataset.path
    assert _path_allowed(path, ("snowflake://myorg-acct/SALES",))
    assert _path_allowed(path, ("snowflake://myorg-acct/SALES/PUBLIC/TXN",))
    assert not _path_allowed(path, ("snowflake://myorg-acct/SALES/PUBLIC/TXN2",))
    assert not _path_allowed(path, ("snowflake://myorg-acct/SAL",))
    assert not _path_allowed(path, ("snowflake://other-acct/SALES",))
    assert not _path_allowed(path, ("athena://SALES",))
    with pytest.raises(SpecError, match="snowflake://<account>/<database>"):
        _path_allowed(path, ("snowflake://myorg-acct",))


def test_a_float_amount_column_is_refused(spark, tmp_path, fake):
    columns = [COLUMNS[0], ("amount", REAL, None, None, None, None, True), *COLUMNS[2:]]
    fake(FakeConnection(columns=columns, rows=[("1", 10.5, "2024-01-01", "a")]))
    write_csv(tmp_path / "src" / "a.csv", BODY)
    code, report = _run(tmp_path, _data(tmp_path, tmp_path / "src"))
    assert code == ExitCode.REFUSED
    assert [refusal["code"] for refusal in report["refusals"]] == ["float-amount"]


def test_demo_sql_loads_every_target_row():
    import csv
    import importlib.util
    from pathlib import Path

    script = Path(__file__).resolve().parent.parent / "scripts" / "snowflake_demo_sql.py"
    spec = importlib.util.spec_from_file_location("snowflake_demo_sql", script)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    sql = module.render()
    with module.DATA.open(encoding="utf-8", newline="") as handle:
        rows = list(csv.DictReader(handle))
    assert sql.startswith("CREATE OR REPLACE TABLE RECON_DEMO.PUBLIC.PAYMENTS (")
    assert sql.count("\n  ('") == len(rows) == 200
    assert f"('{rows[0]['txn_id']}', '{rows[0]['account_id']}'" in sql
    assert sql.rstrip().endswith(";")


def test_example_spec_parses(monkeypatch):
    from pathlib import Path

    from qa_core_recon.spec import load_spec

    root = Path(__file__).resolve().parent.parent
    monkeypatch.chdir(root)
    spec = load_spec(Path("examples/snowflake/match.yaml"))
    assert spec.target.path == "snowflake://myorg-myaccount/RECON_DEMO/PUBLIC/PAYMENTS"


def test_example_spec_matches_the_rows_the_demo_sql_loads(spark, tmp_path, fake, monkeypatch):
    import csv
    from pathlib import Path

    root = Path(__file__).resolve().parent.parent
    with (root / "examples/demo/data/match/target.csv").open(encoding="utf-8", newline="") as f:
        rows = [
            (
                r["txn_id"],
                r["account_id"],
                r["txn_type"],
                Decimal(r["amount"]),
                r["currency"],
                r["txn_date"],
            )
            for r in csv.DictReader(f)
        ]
    columns = [
        (
            name,
            FIXED if name == "amount" else TEXT,
            None,
            None,
            12 if name == "amount" else None,
            2 if name == "amount" else None,
            True,
        )
        for name in ("txn_id", "account_id", "txn_type", "amount", "currency", "txn_date")
    ]
    conn = fake(FakeConnection(columns=columns, rows=rows))
    monkeypatch.chdir(root)
    out = tmp_path / "out"
    code = main(["run", "--spec", "examples/snowflake/match.yaml", "--out", str(out), "--force"])
    assert code == ExitCode.MATCH
    assert conn.statements == ['SELECT * FROM "RECON_DEMO"."PUBLIC"."PAYMENTS"']
    assert conn.kwargs["role"] == "RECON_READER" and conn.kwargs["warehouse"] == "RECON_WH"
