"""Schema check: columns on only one side, type changes, and aligned string types."""

from decimal import Decimal

from pyspark.sql.types import (
    DecimalType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

from qa_core_recon.cli import main
from qa_core_recon.exit_codes import ExitCode
from qa_core_recon.schema import ColumnSchema, compare_schemas, describe_schema, is_aligned_pair
from tests.support import spec_data, write_csv, write_spec_file
from tests.test_readers import _write_parquet
from tests.test_run import _CHECK_NAMES, _load


def _col(name, type_name, nullable=True) -> ColumnSchema:
    return ColumnSchema(name=name, type=type_name, nullable=nullable)


def test_identical_schemas_match():
    fields = (_col("id", "string"), _col("amount", "decimal(10,2)"))
    check = compare_schemas(fields, fields)
    assert check["name"] == "schema"
    assert check["status"] == "match"
    assert check["details"]["source_columns"] == ["id", "amount"]
    assert check["details"]["target_columns"] == ["id", "amount"]
    assert check["details"]["source_only"] == []
    assert check["details"]["target_only"] == []
    assert check["details"]["type_changes"] == []
    assert check["details"]["aligned"] == []


def test_column_only_on_target_is_a_mismatch():
    source = (_col("id", "string"), _col("amount", "string"))
    target = (*source, _col("extra", "int"))
    check = compare_schemas(source, target)
    assert check["status"] == "mismatch"
    assert check["details"]["source_only"] == []
    assert check["details"]["target_only"] == [{"column": "extra", "nullable": True, "type": "int"}]


def test_column_only_on_source_is_a_mismatch():
    source = (_col("id", "string"), _col("gone", "date"))
    target = (_col("id", "string"),)
    check = compare_schemas(source, target)
    assert check["status"] == "mismatch"
    assert check["details"]["source_only"] == [{"column": "gone", "nullable": True, "type": "date"}]
    assert check["details"]["target_only"] == []


def test_int_versus_bigint_is_a_type_change():
    check = compare_schemas((_col("id", "int"),), (_col("id", "bigint"),))
    assert check["status"] == "mismatch"
    assert check["details"]["type_changes"] == [
        {
            "column": "id",
            "source_nullable": True,
            "source_type": "int",
            "target_nullable": True,
            "target_type": "bigint",
        }
    ]
    assert check["details"]["aligned"] == []


def test_decimal_precision_change_is_a_type_change():
    check = compare_schemas(
        (_col("amount", "decimal(10,2)"),),
        (_col("amount", "decimal(38,2)"),),
    )
    assert check["status"] == "mismatch"
    assert check["details"]["type_changes"][0]["source_type"] == "decimal(10,2)"
    assert check["details"]["type_changes"][0]["target_type"] == "decimal(38,2)"


def test_nullability_only_change_is_a_type_change():
    check = compare_schemas(
        (_col("note", "string", nullable=True),),
        (_col("note", "string", nullable=False),),
    )
    assert check["status"] == "mismatch"
    assert check["details"]["type_changes"] == [
        {
            "column": "note",
            "source_nullable": True,
            "source_type": "string",
            "target_nullable": False,
            "target_type": "string",
        }
    ]


def test_csv_string_versus_typed_column_is_aligned_not_a_mismatch():
    source = (_col("day", "string"), _col("amount", "string"))
    target = (_col("day", "date"), _col("amount", "decimal(38,2)"))
    check = compare_schemas(source, target)
    assert check["status"] == "match"
    assert check["details"]["type_changes"] == []
    assert [item["column"] for item in check["details"]["aligned"]] == ["amount", "day"]
    assert is_aligned_pair("string", "date")
    assert is_aligned_pair("decimal(10,2)", "string")
    assert not is_aligned_pair("int", "bigint")
    assert not is_aligned_pair("date", "timestamp")


def test_aligned_pair_with_an_extra_column_still_mismatches():
    source = (_col("day", "string"),)
    target = (_col("day", "date"), _col("extra", "string"))
    check = compare_schemas(source, target)
    assert check["status"] == "mismatch"
    assert check["details"]["aligned"][0]["column"] == "day"
    assert check["details"]["target_only"][0]["column"] == "extra"


def test_date_versus_timestamp_is_a_type_change():
    check = compare_schemas((_col("when", "date"),), (_col("when", "timestamp"),))
    assert check["status"] == "mismatch"
    assert check["details"]["type_changes"][0]["source_type"] == "date"


def test_difference_lists_are_sorted_by_column_name():
    source = (_col("z", "string"), _col("a", "string"), _col("m", "int"))
    target = (_col("m", "bigint"), _col("a", "string"))
    check = compare_schemas(source, target)
    assert [item["column"] for item in check["details"]["source_only"]] == ["z"]
    assert check["details"]["type_changes"][0]["column"] == "m"
    assert check["details"]["source_columns"] == ["z", "a", "m"]
    assert check["details"]["target_columns"] == ["m", "a"]


def test_describe_schema_reads_spark_fields(spark):
    schema = StructType(
        [
            StructField("txn_id", StringType(), True),
            StructField("amount", DecimalType(10, 2), False),
        ]
    )
    frame = spark.createDataFrame([], schema)
    assert describe_schema(frame) == (
        ColumnSchema(name="txn_id", type="string", nullable=True),
        ColumnSchema(name="amount", type="decimal(10,2)", nullable=False),
    )


def test_extra_target_column_makes_run_mismatch(spark, tmp_path):
    source = tmp_path / "source.csv"
    target = tmp_path / "target.csv"
    write_csv(source, "1,10.50,2024-01-01,a\n")
    write_csv(target, "1,10.50,2024-01-01,a,x\n", "txn_id,amount,day,note,extra\n")
    spec = write_spec_file(tmp_path, spec_data(tmp_path, source, target, target_format="csv"))
    out = tmp_path / "out"
    assert main(["run", "--spec", str(spec), "--out", str(out)]) is ExitCode.MISMATCH
    report = _load(out)[0]
    assert [check["name"] for check in report["checks"]] == _CHECK_NAMES
    schema = report["checks"][6]
    assert schema["name"] == "schema"
    assert schema["status"] == "mismatch"
    assert schema["details"]["target_only"] == [
        {"column": "extra", "nullable": True, "type": "string"}
    ]
    assert report["checks"][0]["status"] == "match"
    markdown = (out / "report.md").read_text(encoding="utf-8")
    assert "### Schema" in markdown
    assert "Columns only on the target, in sorted order:" in markdown
    assert "`extra`, type `string`, nullable." in markdown


def test_csv_versus_typed_parquet_amount_is_aligned(spark, tmp_path):
    source = tmp_path / "source.csv"
    target = tmp_path / "target.parquet"
    write_csv(source, "1,10.50,2024-01-01,a\n")
    _write_parquet(
        spark,
        target,
        [("1", Decimal("10.50"), "2024-01-01", "a")],
        DecimalType(10, 2),
    )
    spec = write_spec_file(tmp_path, spec_data(tmp_path, source, target))
    out = tmp_path / "out"
    assert main(["run", "--spec", str(spec), "--out", str(out)]) is ExitCode.MATCH
    schema = _load(out)[0]["checks"][6]
    assert schema["status"] == "match"
    assert schema["details"]["type_changes"] == []
    assert schema["details"]["aligned"] == [
        {
            "column": "amount",
            "source_nullable": True,
            "source_type": "string",
            "target_nullable": True,
            "target_type": "decimal(10,2)",
        }
    ]
    markdown = (out / "report.md").read_text(encoding="utf-8")
    assert "Aligned types are a string on one side" in markdown
    assert "source type `string`, target type `decimal(10,2)`" in markdown


def test_parquet_int_versus_long_is_a_type_change(spark, tmp_path):
    source = tmp_path / "source.parquet"
    target = tmp_path / "target.parquet"
    _write_key_parquet(spark, source, IntegerType())
    _write_key_parquet(spark, target, LongType())
    data = spec_data(tmp_path, source, target, source_format="parquet", target_format="parquet")
    spec = write_spec_file(tmp_path, data)
    out = tmp_path / "out"
    assert main(["run", "--spec", str(spec), "--out", str(out)]) is ExitCode.MISMATCH
    report = _load(out)[0]
    schema = report["checks"][6]
    assert schema["status"] == "mismatch"
    change = schema["details"]["type_changes"][0]
    assert change["column"] == "txn_id"
    assert change["source_type"] == "int"
    assert change["target_type"] == "bigint"
    # Values still match. The schema check is what fails the run.
    assert report["checks"][4]["status"] == "match"


def _write_key_parquet(spark, path, key_type):
    schema = StructType(
        [
            StructField("txn_id", key_type, True),
            StructField("amount", DecimalType(38, 2), True),
            StructField("day", StringType(), True),
            StructField("note", StringType(), True),
        ]
    )
    spark.createDataFrame(
        [(1, Decimal("10.50"), "2024-01-01", "a")],
        schema,
    ).write.mode("overwrite").parquet(str(path))
