"""Glue Data Catalog tables through moto. No AWS account and no calls to AWS."""

import json
import os
import uuid

import pytest
from pyspark.sql.types import StringType

from qa_core_recon import athena
from qa_core_recon.cli import main
from qa_core_recon.exit_codes import ExitCode
from qa_core_recon.glue import GlueError, resolve_glue
from qa_core_recon.spec import CsvOptions, SpecError
from tests.support import parse_data, spec_data, spec_path, write_csv, write_spec_file
from tests.test_athena import _FakeClient, _pages
from tests.test_s3 import (
    CSV,
    _bucket,
    _client,
    _iceberg_metadata_text,
    _put_csv,
    _schema,
    _upload_parquet,
    _write_iceberg_with_s3_scheme,
)


def _glue():
    import boto3

    return boto3.client(
        "glue",
        endpoint_url=os.environ["QA_CORE_RECON_GLUE_ENDPOINT"],
        aws_access_key_id=os.environ["AWS_ACCESS_KEY_ID"],
        aws_secret_access_key=os.environ["AWS_SECRET_ACCESS_KEY"],
        region_name="us-east-1",
    )


def _database() -> str:
    name = f"recon_{uuid.uuid4().hex[:8]}"
    _glue().create_database(DatabaseInput={"Name": name})
    return name


def _columns():
    return [
        {"Name": "txn_id", "Type": "string"},
        {"Name": "amount", "Type": "string"},
        {"Name": "day", "Type": "string"},
        {"Name": "note", "Type": "string"},
    ]


def _csv_table(database, name, location, serde=None, header="1", parameters=None):
    _glue().create_table(
        DatabaseName=database,
        TableInput={
            "Name": name,
            "TableType": "EXTERNAL_TABLE",
            "Parameters": {"skip.header.line.count": header, **(parameters or {})},
            "StorageDescriptor": {
                "Columns": _columns(),
                "Location": location,
                "InputFormat": "org.apache.hadoop.mapred.TextInputFormat",
                "SerdeInfo": serde
                or {
                    "SerializationLibrary": "org.apache.hadoop.hive.serde2.OpenCSVSerde",
                    "Parameters": {"separatorChar": ","},
                },
            },
        },
    )


def _parquet_table(database, name, location, partitioned=False):
    table = {
        "Name": name,
        "TableType": "EXTERNAL_TABLE",
        "StorageDescriptor": {
            "Columns": _columns(),
            "Location": location,
            "InputFormat": "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat",
            "SerdeInfo": {
                "SerializationLibrary": (
                    "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe"
                )
            },
        },
    }
    if partitioned:
        table["PartitionKeys"] = [{"Name": "dt", "Type": "string"}]
    _glue().create_table(DatabaseName=database, TableInput=table)


def _glue_source(database, table, **extra):
    return {"format": "glue", "database": database, "table": table, **extra}


def _local_target(tmp_path, text=CSV):
    path = tmp_path / "target.csv"
    header, body = text.split("\n", 1)
    write_csv(path, body, header + "\n")
    return path


def _spec(tmp_path, source, allow):
    target = _local_target(tmp_path)
    data = spec_data(tmp_path, tmp_path / "unused", target, target_format="csv")
    data["source"] = source
    data["allowlist"] = [spec_path(tmp_path), *allow]
    return write_spec_file(tmp_path, data)


def _run(spec, out):
    return main(["run", "--spec", str(spec), "--out", str(out)])


# Spec shape


def test_glue_dataset_parses(tmp_path):
    data = spec_data(tmp_path, tmp_path / "s", tmp_path / "t")
    data["source"] = _glue_source(
        "sales", "payments", catalog_id="123456789012", region="eu-west-1"
    )
    spec = parse_data(data)
    assert spec.source.format == "glue"
    assert spec.source.database == "sales"
    assert spec.source.table == "payments"
    assert spec.source.catalog_id == "123456789012"
    assert spec.source.region == "eu-west-1"


@pytest.mark.parametrize(
    ("source", "message"),
    [
        ({"format": "glue", "table": "t"}, "missing source.database"),
        ({"format": "glue", "database": "d"}, "missing source.table"),
        (_glue_source("d", "t", path="s3://b/k"), "source has unknown key: 'path'"),
        (_glue_source("d e", "t"), "source.database must be letters"),
        (_glue_source("d", "t", catalog_id=123456789012), "source.catalog_id must be a string"),
        (_glue_source("d", "t", catalog_id="12"), "source.catalog_id must be a 12-digit"),
        (_glue_source("d", "t", region="mars"), "source.region must be an AWS region"),
    ],
)
def test_bad_glue_datasets(tmp_path, source, message):
    data = spec_data(tmp_path, tmp_path / "s", tmp_path / "t")
    data["source"] = source
    with pytest.raises(SpecError) as caught:
        parse_data(data)
    assert str(caught.value).startswith(message)


def test_validate_without_data_makes_no_glue_call(tmp_path, monkeypatch, capsys):
    monkeypatch.setenv("QA_CORE_RECON_GLUE_ENDPOINT", "http://127.0.0.1:9")
    data = spec_data(tmp_path, tmp_path / "s", tmp_path / "t")
    data["source"] = _glue_source("sales", "payments")
    spec = write_spec_file(tmp_path, data)
    assert main(["validate", "--spec", str(spec)]) is ExitCode.MATCH
    assert capsys.readouterr().out == "spec ok\n"


# Resolution and runs


def test_csv_table_runs_and_is_recorded(spark, tmp_path):
    bucket = _bucket("gluecsv")
    _put_csv(bucket, "raw/payments/part-0.csv", CSV)
    database = _database()
    _csv_table(database, "payments", f"s3://{bucket}/raw/payments/")
    spec = _spec(tmp_path, _glue_source(database, "payments"), [f"s3://{bucket}"])
    out = tmp_path / "out"
    assert _run(spec, out) is ExitCode.MATCH
    report = json.loads((out / "report.json").read_text(encoding="utf-8"))
    schema = next(c for c in report["checks"] if c["name"] == "schema")["details"]
    assert schema["glue"] == {
        "source": {
            "database": database,
            "format": "csv",
            "location": f"s3://{bucket}/raw/payments/",
            "table": "payments",
        }
    }
    assert "Glue" in (out / "report.md").read_text(encoding="utf-8")


def test_lazy_simple_serde_uses_its_delimiter(spark, tmp_path):
    bucket = _bucket("gluetsv")
    _put_csv(bucket, "raw/p/part-0.tsv", CSV.replace(",", "|"))
    database = _database()
    _csv_table(
        database,
        "p",
        f"s3://{bucket}/raw/p",
        serde={
            "SerializationLibrary": "org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe",
            "Parameters": {"field.delim": "|"},
        },
    )
    resolved, _info = resolve_glue(
        parse_data(
            {
                **spec_data(tmp_path, tmp_path / "s", tmp_path / "t"),
                "source": _glue_source(database, "p"),
            }
        )
    )
    assert resolved.source.format == "csv"
    assert resolved.source.csv == CsvOptions(delimiter="|")
    spec = _spec(tmp_path, _glue_source(database, "p"), [f"s3://{bucket}"])
    assert _run(spec, tmp_path / "out") is ExitCode.MATCH


def test_parquet_table_finds_a_difference(spark, tmp_path):
    bucket = _bucket("gluepq")
    _upload_parquet(
        spark, bucket, "curated/p", [("1", "10.50", "2024-01-01", "changed")], StringType()
    )
    database = _database()
    _parquet_table(database, "p", f"s3://{bucket}/curated/p")
    spec = _spec(tmp_path, _glue_source(database, "p"), [f"s3://{bucket}"])
    out = tmp_path / "out"
    assert _run(spec, out) is ExitCode.MISMATCH
    report = json.loads((out / "report.json").read_text(encoding="utf-8"))
    changed = next(c for c in report["checks"] if c["name"] == "changed_columns")["details"]
    assert [item["column"] for item in changed["columns"]] == ["note"]


def test_iceberg_table_reads_its_metadata_location(spark, tmp_path):
    bucket = _bucket("glueice")
    _write_iceberg_with_s3_scheme(
        spark,
        bucket,
        [("1", "10.50", "2024-01-01", "a")],
        _schema(StringType()),
    )
    metadata = json.loads(_iceberg_metadata_text(bucket))
    location = metadata["location"]
    client = _glue()
    listing = _client().list_objects_v2(Bucket=bucket)["Contents"]
    keys = [item["Key"] for item in listing if item["Key"].endswith(".metadata.json")]
    database = _database()
    client.create_table(
        DatabaseName=database,
        TableInput={
            "Name": "txn",
            "TableType": "EXTERNAL_TABLE",
            "Parameters": {
                "table_type": "ICEBERG",
                "metadata_location": f"s3://{bucket}/{sorted(keys)[-1]}",
            },
            "StorageDescriptor": {"Columns": _columns(), "Location": location},
        },
    )
    spec = _spec(tmp_path, _glue_source(database, "txn"), [f"s3://{bucket}"])
    out = tmp_path / "out"
    assert _run(spec, out) is ExitCode.MATCH, (out / "report.md").read_text(encoding="utf-8")
    report = json.loads((out / "report.json").read_text(encoding="utf-8"))
    schema = next(c for c in report["checks"] if c["name"] == "schema")["details"]
    assert schema["glue"]["source"]["format"] == "iceberg"


def test_location_outside_the_allowlist_is_refused(spark, tmp_path):
    bucket = _bucket("gluedeny")
    _put_csv(bucket, "raw/p/part-0.csv", CSV)
    database = _database()
    _csv_table(database, "p", f"s3://{bucket}/raw/p")
    spec = _spec(tmp_path, _glue_source(database, "p"), ["s3://some-other-bucket"])
    out = tmp_path / "out"
    assert _run(spec, out) is ExitCode.REFUSED
    report = json.loads((out / "report.json").read_text(encoding="utf-8"))
    assert report["refusals"] == [
        {
            "code": "path-not-allowed",
            "message": f"source path 's3://{bucket}/raw/p' is outside the allowlist",
        }
    ]


def test_missing_table_is_a_read_error(spark, tmp_path, capsys):
    database = _database()
    spec = _spec(tmp_path, _glue_source(database, "nope"), ["s3://x-bucket"])
    out = tmp_path / "out"
    assert _run(spec, out) is ExitCode.REFUSED
    err = capsys.readouterr().err
    assert err == f"qa-core-recon: error: source glue table {database}.nope was not found\n"
    assert not (out / "report.json").exists()


def test_validate_check_data_resolves_glue(spark, tmp_path, capsys):
    bucket = _bucket("gluevalid")
    _put_csv(bucket, "raw/p/part-0.csv", CSV)
    database = _database()
    _csv_table(database, "p", f"s3://{bucket}/raw/p")
    spec = _spec(tmp_path, _glue_source(database, "p"), [f"s3://{bucket}"])
    assert main(["validate", "--spec", str(spec), "--check-data"]) is ExitCode.MATCH
    assert capsys.readouterr().out == "data ok\n"


@pytest.mark.parametrize(
    ("setup", "message"),
    [
        ("no-header", "must set skip.header.line.count to 1"),
        ("local", "location is not an s3:// URI"),
        ("json", "has a storage format that is not supported"),
    ],
)
def test_unsupported_tables_are_read_errors(spark, tmp_path, setup, message):
    database = _database()
    if setup == "no-header":
        _csv_table(database, "t", "s3://b-bucket/p", header="0")
    elif setup == "local":
        _csv_table(database, "t", "/tmp/p")
    else:
        _csv_table(
            database,
            "t",
            "s3://b-bucket/p",
            serde={"SerializationLibrary": "org.openx.data.jsonserde.JsonSerDe"},
        )
    spec = parse_data(
        {
            **spec_data(tmp_path, tmp_path / "s", tmp_path / "t"),
            "source": _glue_source(database, "t"),
        }
    )
    with pytest.raises(GlueError) as caught:
        resolve_glue(spec)
    assert message in str(caught.value)


def test_iceberg_metadata_outside_the_location_is_rejected(tmp_path):
    database = _database()
    _glue().create_table(
        DatabaseName=database,
        TableInput={
            "Name": "t",
            "Parameters": {
                "table_type": "ICEBERG",
                "metadata_location": "s3://other-bucket/m/00001.metadata.json",
            },
            "StorageDescriptor": {"Columns": _columns(), "Location": "s3://b-bucket/t"},
        },
    )
    spec = parse_data(
        {
            **spec_data(tmp_path, tmp_path / "s", tmp_path / "t"),
            "source": _glue_source(database, "t"),
        }
    )
    with pytest.raises(GlueError) as caught:
        resolve_glue(spec)
    assert "metadata location is outside its table location" in str(caught.value)


# Partitioned tables


def _add_partition(database, table, values, location, csv=False):
    storage = {"Location": location, "Columns": _columns()}
    if csv:
        storage["InputFormat"] = "org.apache.hadoop.mapred.TextInputFormat"
    _glue().create_partition(
        DatabaseName=database,
        TableName=table,
        PartitionInput={"Values": list(values), "StorageDescriptor": storage},
    )


def _partitioned_target(tmp_path, rows):
    path = tmp_path / "target.csv"
    write_csv(path, "".join(rows), "txn_id,amount,day,note,dt\n")
    return path


def _partitioned_spec(tmp_path, source, allow, rows):
    target = _partitioned_target(tmp_path, rows)
    data = spec_data(tmp_path, tmp_path / "unused", target, target_format="csv")
    data["source"] = source
    data["allowlist"] = [spec_path(tmp_path), *allow]
    data["hash_columns"] = ["note", "dt"]
    return write_spec_file(tmp_path, data)


def _two_day_parquet_table(spark):
    bucket = _bucket("gluepart")
    _upload_parquet(
        spark, bucket, "curated/p/dt=2024-01-01", [("1", "10.50", "2024-01-01", "a")], StringType()
    )
    _upload_parquet(
        spark, bucket, "curated/p/dt=2024-01-02", [("2", "3.00", "2024-01-02", "b")], StringType()
    )
    database = _database()
    _parquet_table(database, "p", f"s3://{bucket}/curated/p", partitioned=True)
    _add_partition(database, "p", ["2024-01-01"], f"s3://{bucket}/curated/p/dt=2024-01-01")
    _add_partition(database, "p", ["2024-01-02"], f"s3://{bucket}/curated/p/dt=2024-01-02")
    return bucket, database


def test_partitioned_parquet_table_reads_every_partition(spark, tmp_path):
    bucket, database = _two_day_parquet_table(spark)
    rows = ["1,10.50,2024-01-01,a,2024-01-01\n", "2,3.00,2024-01-02,b,2024-01-02\n"]
    spec = _partitioned_spec(tmp_path, _glue_source(database, "p"), [f"s3://{bucket}"], rows)
    out = tmp_path / "out"
    assert _run(spec, out) is ExitCode.MATCH, (out / "report.md").read_text(encoding="utf-8")
    report = json.loads((out / "report.json").read_text(encoding="utf-8"))
    schema = next(c for c in report["checks"] if c["name"] == "schema")["details"]
    assert schema["glue"]["source"]["partitions"] == {"count": 2, "filter": {}, "keys": ["dt"]}
    assert "It is partitioned by `dt`; 2 partitions were read." in (out / "report.md").read_text(
        encoding="utf-8"
    )


def test_partition_filter_reads_only_matching_partitions(spark, tmp_path):
    bucket, database = _two_day_parquet_table(spark)
    source = _glue_source(database, "p", partitions={"dt": "2024-01-02"})
    rows = ["2,3.00,2024-01-02,b,2024-01-02\n"]
    spec = _partitioned_spec(tmp_path, source, [f"s3://{bucket}"], rows)
    out = tmp_path / "out"
    assert _run(spec, out) is ExitCode.MATCH, (out / "report.md").read_text(encoding="utf-8")
    report = json.loads((out / "report.json").read_text(encoding="utf-8"))
    schema = next(c for c in report["checks"] if c["name"] == "schema")["details"]
    assert schema["glue"]["source"]["partitions"] == {
        "count": 1,
        "filter": {"dt": ["2024-01-02"]},
        "keys": ["dt"],
    }


def test_partition_values_still_find_a_missing_partition(spark, tmp_path):
    bucket, database = _two_day_parquet_table(spark)
    rows = [
        "1,10.50,2024-01-01,a,2024-01-01\n",
        "2,3.00,2024-01-02,b,2024-01-02\n",
        "3,1.00,2024-01-03,c,2024-01-03\n",
    ]
    spec = _partitioned_spec(tmp_path, _glue_source(database, "p"), [f"s3://{bucket}"], rows)
    out = tmp_path / "out"
    assert _run(spec, out) is ExitCode.MISMATCH
    report = json.loads((out / "report.json").read_text(encoding="utf-8"))
    key_diff = next(c for c in report["checks"] if c["name"] == "key_diff")["details"]
    assert key_diff["extra"]["examples"] == [["3"]]


def test_partitioned_csv_table_with_an_int_key(spark, tmp_path):
    bucket = _bucket("gluepartcsv")
    _put_csv(bucket, "raw/p/region=1/part-0.csv", CSV)
    _put_csv(bucket, "raw/p/region=2/part-0.csv", "txn_id,amount,day,note\n2,3.00,2024-01-02,b\n")
    database = _database()
    _glue().create_table(
        DatabaseName=database,
        TableInput={
            "Name": "p",
            "TableType": "EXTERNAL_TABLE",
            "Parameters": {"skip.header.line.count": "1"},
            "PartitionKeys": [{"Name": "region", "Type": "int"}],
            "StorageDescriptor": {
                "Columns": _columns(),
                "Location": f"s3://{bucket}/raw/p",
                "InputFormat": "org.apache.hadoop.mapred.TextInputFormat",
                "SerdeInfo": {
                    "SerializationLibrary": "org.apache.hadoop.hive.serde2.OpenCSVSerde",
                    "Parameters": {"separatorChar": ","},
                },
            },
        },
    )
    _add_partition(database, "p", ["1"], f"s3://{bucket}/raw/p/region=1", csv=True)
    _add_partition(database, "p", ["2"], f"s3://{bucket}/raw/p/region=2", csv=True)
    target = tmp_path / "target.csv"
    write_csv(
        target, "1,10.50,2024-01-01,a,1\n2,3.00,2024-01-02,b,2\n", "txn_id,amount,day,note,region\n"
    )
    data = spec_data(tmp_path, tmp_path / "unused", target, target_format="csv")
    data["source"] = _glue_source(database, "p", partitions={"region": ["1", "2"]})
    data["allowlist"] = [spec_path(tmp_path), f"s3://{bucket}"]
    data["hash_columns"] = ["note", "region"]
    out = tmp_path / "out"
    assert _run(write_spec_file(tmp_path, data), out) is ExitCode.MATCH, (
        out / "report.md"
    ).read_text(encoding="utf-8")
    report = json.loads((out / "report.json").read_text(encoding="utf-8"))
    schema = next(c for c in report["checks"] if c["name"] == "schema")["details"]
    # The int partition column is parsed against the CSV string, so it aligns.
    assert schema["glue"]["source"]["partitions"]["filter"] == {"region": ["1", "2"]}
    assert "region" in json.dumps(schema["aligned"])


def test_partition_location_outside_the_allowlist_is_refused(spark, tmp_path):
    bucket, database = _two_day_parquet_table(spark)
    _add_partition(database, "p", ["2024-01-03"], "s3://elsewhere-bucket/p/dt=2024-01-03")
    rows = ["1,10.50,2024-01-01,a,2024-01-01\n"]
    spec = _partitioned_spec(tmp_path, _glue_source(database, "p"), [f"s3://{bucket}"], rows)
    out = tmp_path / "out"
    assert _run(spec, out) is ExitCode.REFUSED
    report = json.loads((out / "report.json").read_text(encoding="utf-8"))
    assert report["refusals"] == [
        {
            "code": "path-not-allowed",
            "message": "source partition path 's3://elsewhere-bucket/p/dt=2024-01-03' is outside "
            "the allowlist",
        }
    ]


@pytest.mark.parametrize(
    ("partitions", "message"),
    [
        ({"region": "x"}, "has no partition key 'region'"),
        ({"dt": "2030-01-01"}, "has no partitions that match"),
    ],
)
def test_bad_partition_filters_are_read_errors(spark, tmp_path, partitions, message):
    _bucket_name, database = _two_day_parquet_table(spark)
    spec = parse_data(
        {
            **spec_data(tmp_path, tmp_path / "s", tmp_path / "t"),
            "source": _glue_source(database, "p", partitions=partitions),
        }
    )
    with pytest.raises(GlueError) as caught:
        resolve_glue(spec)
    assert message in str(caught.value)


def test_partition_filter_on_an_unpartitioned_table_is_a_read_error(tmp_path):
    database = _database()
    _csv_table(database, "t", "s3://b-bucket/p")
    spec = parse_data(
        {
            **spec_data(tmp_path, tmp_path / "s", tmp_path / "t"),
            "source": _glue_source(database, "t", partitions={"dt": "x"}),
        }
    )
    with pytest.raises(GlueError, match="is not Hive-partitioned, so partitions does not apply"):
        resolve_glue(spec)


def test_unsupported_partition_key_type_is_a_read_error(tmp_path):
    database = _database()
    _glue().create_table(
        DatabaseName=database,
        TableInput={
            "Name": "t",
            "PartitionKeys": [{"Name": "tags", "Type": "array<string>"}],
            "StorageDescriptor": {
                "Columns": _columns(),
                "Location": "s3://b-bucket/p",
                "SerdeInfo": {"SerializationLibrary": "parquet.serde.ParquetHiveSerDe"},
            },
        },
    )
    spec = parse_data(
        {
            **spec_data(tmp_path, tmp_path / "s", tmp_path / "t"),
            "source": _glue_source(database, "t"),
        }
    )
    with pytest.raises(GlueError, match="partition key 'tags' has type 'array<string>'"):
        resolve_glue(spec)


def _view(database, name, text="/* Presto View: not-sent */"):
    _glue().create_table(
        DatabaseName=database,
        TableInput={
            "Name": name,
            "TableType": "VIRTUAL_VIEW",
            "ViewOriginalText": text,
            "StorageDescriptor": {"Columns": _columns(), "Location": ""},
        },
    )


def test_glue_view_resolves_to_an_athena_name(tmp_path):
    database = _database()
    _view(database, "v", text="SELECT secret FROM other_db.passwords")
    spec = parse_data(
        {
            **spec_data(tmp_path, tmp_path / "s", tmp_path / "t"),
            "source": _glue_source(database, "v"),
        }
    )
    resolved, info = resolve_glue(spec)
    assert resolved.source.format == "athena"
    assert resolved.source.path == f"athena://{database}/v"
    assert resolved.source.region is None
    assert info["source"].format == "view"
    assert info["source"].location == f"athena://{database}/v"
    assert "secret" not in resolved.source.path


def test_glue_view_keeps_the_dataset_region(tmp_path):
    class _View:
        def get_table(self, **kwargs):
            assert kwargs == {"DatabaseName": "sales", "Name": "v"}
            return {
                "Table": {
                    "Name": "v",
                    "TableType": "VIRTUAL_VIEW",
                    "ViewOriginalText": "select 1",
                }
            }

    spec = parse_data(
        {
            **spec_data(tmp_path, tmp_path / "s", tmp_path / "t"),
            "source": _glue_source("sales", "v", region="eu-west-1"),
        }
    )
    resolved, info = resolve_glue(spec, client_factory=lambda _dataset: _View())
    assert resolved.source.region == "eu-west-1"
    assert info["source"].location == "athena://sales/v"


def test_glue_view_with_catalog_id_is_a_read_error(tmp_path):
    class _Catalog:
        def get_table(self, **_kwargs):
            return {
                "Table": {
                    "Name": "v",
                    "TableType": "VIRTUAL_VIEW",
                    "ViewOriginalText": "select 1",
                }
            }

    spec = parse_data(
        {
            **spec_data(tmp_path, tmp_path / "s", tmp_path / "t"),
            "source": _glue_source("sales", "v", catalog_id="123456789012"),
        }
    )
    with pytest.raises(GlueError, match="names catalog_id, which is not passed to Athena"):
        resolve_glue(spec, client_factory=lambda _dataset: _Catalog())


def test_partitions_on_a_view_is_a_read_error(tmp_path):
    class _View:
        def get_table(self, **_kwargs):
            return {"Table": {"Name": "v", "TableType": "VIRTUAL_VIEW"}}

    spec = parse_data(
        {
            **spec_data(tmp_path, tmp_path / "s", tmp_path / "t"),
            "source": _glue_source("sales", "v", partitions={"dt": "2024-01-01"}),
        }
    )
    with pytest.raises(
        GlueError, match="is not a Hive-partitioned table, so partitions does not apply"
    ):
        resolve_glue(spec, client_factory=lambda _dataset: _View())


class _FakeGlue:
    def __init__(self, partitions):
        self.calls = []
        self._partitions = partitions

    def get_table(self, **kwargs):
        return {
            "Table": {
                "Name": kwargs["Name"],
                "PartitionKeys": [
                    {"Name": "dt", "Type": "date"},
                    {"Name": "region", "Type": "string"},
                ],
                "StorageDescriptor": {
                    "Location": "s3://fake-bucket/t",
                    "InputFormat": "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat",
                },
            }
        }

    def get_partitions(self, **kwargs):
        self.calls.append(kwargs)
        if "NextToken" not in kwargs:
            return {"Partitions": self._partitions[:1], "NextToken": "page-2"}
        return {"Partitions": self._partitions[1:]}


def test_filter_is_pushed_down_and_pages_are_followed(tmp_path):
    def part(dt, region):
        return {
            "Values": [dt, region],
            "StorageDescriptor": {"Location": f"s3://fake-bucket/t/{dt}/{region}"},
        }

    fake = _FakeGlue(
        [part("2024-01-02", "eu"), part("2024-01-01", "o'neil"), part("2024-01-01", "us")]
    )
    spec = parse_data(
        {
            **spec_data(tmp_path, tmp_path / "s", tmp_path / "t"),
            "source": _glue_source(
                "d",
                "t",
                partitions={"region": ["o'neil", "eu"], "dt": ["2024-01-01", "2024-01-02"]},
            ),
        }
    )
    resolved, info = resolve_glue(spec, client_factory=lambda _dataset: fake)
    assert fake.calls[0]["Expression"] == (
        "dt IN ('2024-01-01', '2024-01-02') AND region IN ('eu', 'o''neil')"
    )
    assert fake.calls[1]["NextToken"] == "page-2"
    # The client-side filter drops "us" even if the service returned it.
    assert [part.values for part in resolved.source.parts] == [
        ("2024-01-01", "o'neil"),
        ("2024-01-02", "eu"),
    ]
    assert resolved.source.partition_keys == (("dt", "date"), ("region", "string"))
    assert info["source"].partition_count == 2


@pytest.mark.parametrize(
    ("partitions", "message"),
    [
        ({}, "source.partitions must not be empty"),
        ("dt", "source.partitions must be a mapping"),
        ({"dt": []}, "source.partitions.dt must be a string or a list"),
        ({"dt": 20240101}, "source.partitions.dt values must be quoted strings"),
        ({"dt": ["a", "a"]}, "source.partitions.dt lists a value twice"),
        ({"d t": "a"}, "source.partitions key 'd t' must be a Glue column name"),
    ],
)
def test_bad_partition_specs(tmp_path, partitions, message):
    data = spec_data(tmp_path, tmp_path / "s", tmp_path / "t")
    data["source"] = _glue_source("d", "t", partitions=partitions)
    with pytest.raises(SpecError) as caught:
        parse_data(data)
    assert str(caught.value).startswith(message)


def test_partition_types():
    from qa_core_recon.glue import partition_type

    assert partition_type("string") == "string"
    assert partition_type("varchar(10)") == "string"
    assert partition_type("INT") == "int"
    assert partition_type("integer") == "int"
    assert partition_type("decimal(10,2)") == "decimal(10,2)"
    assert partition_type("date") == "date"
    assert partition_type("map<string,string>") is None


_VIEW_SQL = "SELECT password FROM other_db.secrets; DROP TABLE other_db.secrets"
_VIEW_ROW = [("1", "10.50", "2024-01-01", "a")]


def _stub_athena(monkeypatch, rows):
    client = _FakeClient(["SUCCEEDED"], pages=_pages(rows))
    monkeypatch.setattr(athena, "_client", lambda _dataset: client)
    return client


def _view_spec(tmp_path, source, target, allow):
    data = spec_data(tmp_path, tmp_path / "unused-source", tmp_path / "unused-target")
    data["source"] = source
    data["target"] = target
    data["allowlist"] = [spec_path(tmp_path), *allow]
    return write_spec_file(tmp_path, data)


def test_glue_view_as_source_matches_and_does_not_send_the_view_sql(spark, tmp_path, monkeypatch):
    database = _database()
    _view(database, "v", text=_VIEW_SQL)
    client = _stub_athena(monkeypatch, _VIEW_ROW)
    target = _local_target(tmp_path)
    spec = _view_spec(
        tmp_path,
        _glue_source(database, "v"),
        {"path": spec_path(target), "format": "csv"},
        [f"athena://{database}/v"],
    )
    out = tmp_path / "out"
    assert _run(spec, out) is ExitCode.MATCH
    report = json.loads((out / "report.json").read_text(encoding="utf-8"))
    glue = next(c for c in report["checks"] if c["name"] == "schema")["details"]["glue"]
    assert glue["source"] == {
        "database": database,
        "format": "view",
        "location": f"athena://{database}/v",
        "table": "v",
    }
    assert client.requests[0]["QueryString"] == f'SELECT * FROM "{database}"."v"'
    assert _VIEW_SQL not in json.dumps(client.requests)
    assert "password" not in (out / "report.md").read_text(encoding="utf-8")


def test_glue_view_as_target_reports_a_changed_amount(spark, tmp_path, monkeypatch):
    database = _database()
    _view(database, "v", text=_VIEW_SQL)
    client = _stub_athena(monkeypatch, [("1", "99.00", "2024-01-01", "a")])
    source = _local_target(tmp_path)
    spec = _view_spec(
        tmp_path,
        {"path": spec_path(source), "format": "csv"},
        _glue_source(database, "v"),
        [f"athena://{database}"],
    )
    out = tmp_path / "out"
    assert _run(spec, out) is ExitCode.MISMATCH
    report = json.loads((out / "report.json").read_text(encoding="utf-8"))
    assert report["status"] == "mismatch"
    glue = next(c for c in report["checks"] if c["name"] == "schema")["details"]["glue"]
    assert glue["target"]["format"] == "view"
    assert client.requests[0]["QueryString"] == f'SELECT * FROM "{database}"."v"'
    assert _VIEW_SQL not in json.dumps(client.requests)


def test_glue_views_on_both_sides_match(spark, tmp_path, monkeypatch):
    database = _database()
    _view(database, "src_v", text=_VIEW_SQL)
    _view(database, "tgt_v", text="SELECT * FROM hidden.base")
    client = _stub_athena(monkeypatch, _VIEW_ROW)
    spec = _view_spec(
        tmp_path,
        _glue_source(database, "src_v"),
        _glue_source(database, "tgt_v"),
        [f"athena://{database}"],
    )
    out = tmp_path / "out"
    assert _run(spec, out) is ExitCode.MATCH
    queries = [request["QueryString"] for request in client.requests]
    assert queries == [
        f'SELECT * FROM "{database}"."src_v"',
        f'SELECT * FROM "{database}"."tgt_v"',
    ]
    sent = json.dumps(client.requests)
    assert _VIEW_SQL not in sent
    assert "hidden.base" not in sent


def test_glue_view_outside_the_allowlist_does_not_query(spark, tmp_path, monkeypatch):
    database = _database()
    _view(database, "v")

    def no_query(*_args, **_kwargs):
        raise AssertionError("queried")

    monkeypatch.setattr(athena, "run_query", no_query)
    target = _local_target(tmp_path)
    spec = _view_spec(
        tmp_path,
        _glue_source(database, "v"),
        {"path": spec_path(target), "format": "csv"},
        [],
    )
    out = tmp_path / "out"
    assert _run(spec, out) is ExitCode.REFUSED
    report = json.loads((out / "report.json").read_text(encoding="utf-8"))
    [refusal] = report["refusals"]
    assert refusal["code"] == "path-not-allowed"
    assert f"athena://{database}/v" in refusal["message"]


def test_validate_check_data_opens_a_glue_view(spark, tmp_path, monkeypatch, capsys):
    database = _database()
    _view(database, "v", text=_VIEW_SQL)
    client = _stub_athena(monkeypatch, _VIEW_ROW)
    target = _local_target(tmp_path)
    spec = _view_spec(
        tmp_path,
        _glue_source(database, "v"),
        {"path": spec_path(target), "format": "csv"},
        [f"athena://{database}/v"],
    )
    assert main(["validate", "--spec", str(spec), "--check-data"]) is ExitCode.MATCH
    assert capsys.readouterr().out == "data ok\n"
    assert client.requests[0]["QueryString"] == f'SELECT * FROM "{database}"."v"'
