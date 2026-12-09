# State

Current state of the code on this branch. Update it in the same pull request as the code.

## Version

- Package version: see `src/qa_core_recon/__init__.py`. `main` is 0.5.0 after this release bump. The latest published tag and PyPI release remains `v0.4.0` until `v0.5.0` is created.
- Supported runtime: Linux and macOS, Python 3.11 to 3.13, Java 17, PySpark 3.5 (Glue 5.0) or 4.1 (Glue 6.0), each with its own jar pins and a CI job. Windows: CI runs the demo smoke check and the suite (871 passed, 36 skipped on `main` at `f2157ed`, Actions run 47784866137, 2026-12-07) with a pinned winutils and the VC++ 2010 runtime; spec paths must be relative (no drive letter); install `pyspark>=3.5,<4` (PySpark 4.1 is not tested there); where an Application Control policy blocks `pip.exe` and `qa-core-recon.exe`, use `python -m pip` and `python -m qa_core_recon`; a manual Windows 11 check of 0.3.0 is in `docs/acceptance/windows-2026-12-07.md`; not run against real AWS.

## What Works

- Commands: `--version`, `init`, `validate` (with `--check-data`), `run`, `junit`, `html`, `migrate`. A composite GitHub Action (`action.yml`) runs `run` and writes JUnit XML.
- Readers: CSV, Parquet, Iceberg (Hadoop catalog), and Delta Lake (optional `version` time travel) on local disk and `s3://`. Delta is tested on local tables and moto; it has not been run against a Databricks workspace or real S3.
- Glue: `format: glue` resolves a Glue table to Iceberg, Parquet, or CSV on `s3://` (extra `[glue]`). Hive-partitioned Parquet and CSV tables are read per partition, with an optional `partitions` filter pushed down to `GetPartitions`. Live-verified on PySpark 3.5.10 and 4.1.4 (`docs/acceptance/aws-2026-12-04.md`). A `VIRTUAL_VIEW` is read by name through Athena (`SELECT *` only; the stored SQL is not sent). Tested with moto and a stubbed Athena client. Not live-verified. The allowlist entry is `athena://<database>/<table>`.
- JDBC: `format: jdbc` reads one table by name over JDBC; credentials come from environment variables. Tested with embedded Derby.
- Athena: `format: athena` reads one table or view through the Athena API with a generated `SELECT *`. Tested with a stubbed client, including a view name as the source and views on both sides. Live `--extended` runs of 0.3.0 on PySpark 3.5.10 and 4.1.4 recorded `athena-match` (a table, not a view) as expected (`docs/acceptance/aws-2026-12-04.md`). No live view read has been recorded.
- Snowflake: `format: snowflake` reads one table with one generated, quoted `SELECT *` (extra `[snowflake]`). Credentials come only from environment variables. Tested with a fake connection; no live Snowflake run has been recorded (`docs/snowflake-acceptance.md`).
- Checks: row count, amount sum, null keys, duplicate keys, key diff, changed columns, schema.
- Reports: `report.json` and `report.md`, byte-identical across runs. `qa-core-recon html` writes one self-contained HTML page from a report (inline CSS, no JavaScript or external assets). `qa-core-recon migrate` checks many table pairs from one config and writes per-table reports plus `summary.json`, `summary.md`, `summary.html`, and `junit.xml`.
- Spark master: `--master` or `QA_CORE_RECON_SPARK_MASTER`, default `local[1]`. A `spark://` standalone master is tested in CI (master and worker on one runner); `yarn`, `k8s://`, and `mesos://` are accepted but untested.
- Examples: `example_limit` (1 to 10000, default 20).
- CSV options: `csv.delimiter`, `csv.quote`, `csv.escape`, `csv.encoding`, `csv.multiline` per dataset.
- Row filter: `where` conditions (AND) on both sides.
- Rename: `rename` maps source column names to target column names.
- Column rules: `columns` sets per-column `normalize` steps and numeric `tolerance` (absolute, relative).
- Export: `export.format` `csv` or `parquet` writes every missing, extra, and changed key to `<out>/mismatches/`.

## Verified How

- Unit and integration tests under `tests/`, run in CI on Ubuntu for Python 3.11, 3.12, and 3.13.
- S3 and Glue are tested against moto. Two live acceptance `--extended` runs of 0.3.0 in `ap-southeast-2` recorded all 22 checks as expected on macOS: PySpark 3.5.10 on 2026-12-04 and PySpark 4.1.4 on 2026-12-05 (`docs/acceptance/aws-2026-12-04.md`). The 0.2.0 8-case result is in `docs/acceptance/aws-2026-12-03.md`. A Windows real-AWS run has not been recorded. `scripts/aws_acceptance.py` (see `docs/aws-acceptance.md`) is the live check; it is also tested against moto.

## Not Done

See `ROADMAP.md`.
