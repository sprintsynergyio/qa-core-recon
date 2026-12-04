# State

Current state of the code on this branch. Update it in the same pull request as the code.

## Version

- Package version: see `src/qa_core_recon/__init__.py`. `main` is 0.3.0 after this release bump. The latest published tag remains `v0.2.0` until `v0.3.0` is created.
- Supported runtime: Linux and macOS, Python 3.11 to 3.13, Java 17, PySpark 3.5 (Glue 5.0) or 4.1 (Glue 6.0), each with its own jar pins and a CI job. Windows: CI runs the demo smoke check and the suite (746 passed, 36 skipped) with a pinned winutils and the VC++ 2010 runtime; spec paths must be relative (no drive letter); PySpark 3.5 only; not run against real AWS.

## What Works

- Commands: `--version`, `init`, `validate` (with `--check-data`), `run`, `junit`. A composite GitHub Action (`action.yml`) runs `run` and writes JUnit XML.
- Readers: CSV, Parquet, Iceberg (Hadoop catalog) on local disk and `s3://`.
- Glue: `format: glue` resolves a Glue table to Iceberg, Parquet, or CSV on `s3://` (extra `[glue]`). Hive-partitioned Parquet and CSV tables are read per partition, with an optional `partitions` filter pushed down to `GetPartitions` (moto-tested; live run pending). Views are not supported.
- JDBC: `format: jdbc` reads one table by name over JDBC; credentials come from environment variables. Tested with embedded Derby.
- Athena: `format: athena` reads one table through the Athena API with a generated `SELECT *`. Tested with a stubbed client. A live `--extended` run of 0.3.0 on PySpark 3.5 recorded `athena-match` as expected (`docs/acceptance/aws-2026-12-04.md`). A live run on PySpark 4.1 has not been done.
- Checks: row count, amount sum, null keys, duplicate keys, key diff, changed columns, schema.
- Reports: `report.json` and `report.md`, byte-identical across runs.
- Spark master: `--master` or `QA_CORE_RECON_SPARK_MASTER`, default `local[1]`. A `spark://` standalone master is tested in CI (master and worker on one runner); `yarn`, `k8s://`, and `mesos://` are accepted but untested.
- Examples: `example_limit` (1 to 10000, default 20).
- CSV options: `csv.delimiter`, `csv.quote`, `csv.escape`, `csv.encoding`, `csv.multiline` per dataset.
- Row filter: `where` conditions (AND) on both sides.
- Rename: `rename` maps source column names to target column names.
- Column rules: `columns` sets per-column `normalize` steps and numeric `tolerance` (absolute, relative).
- Export: `export.format` `csv` or `parquet` writes every missing, extra, and changed key to `<out>/mismatches/`.

## Verified How

- Unit and integration tests under `tests/`, run in CI on Ubuntu for Python 3.11, 3.12, and 3.13.
- S3 and Glue are tested against moto. A live acceptance `--extended` run of 0.3.0 in `ap-southeast-2` on 2026-12-04 recorded all 22 checks as expected on macOS with PySpark 3.5.10 (`docs/acceptance/aws-2026-12-04.md`). The 0.2.0 8-case result is in `docs/acceptance/aws-2026-12-03.md`. A live PySpark 4.1 run and a Windows real-AWS run have not been recorded. `scripts/aws_acceptance.py` (see `docs/aws-acceptance.md`) is the live check; it is also tested against moto.

## Not Done

See `ROADMAP.md`.
