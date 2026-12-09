# Changelog

## Unreleased

## 0.5.0 - 2026-12-09

Minor release. Glue and Athena views, Windows install guidance where an Application Control policy blocks venv executables, and a recorded 5,000-row run. A 0.4.0 spec still validates; its reports carry version `0.5.0`. Views are tested with moto and a stubbed Athena client and have not been live-verified. The 5,000-row recording was made with 0.4.0. 0.4.0 remains the latest PyPI release until the owner tags `v0.5.0`. This change does not tag or publish.

- The README, ROADMAP, STATE, and RELEASING now say 0.4.0 (tag `v0.4.0`) is the latest PyPI release. They no longer say 0.3.0 is still the latest published version.
- Windows install docs name `python -m pip` and `python -m qa_core_recon` as the supported commands where an Application Control policy blocks venv `.exe` launchers (`pip.exe`, `qa-core-recon.exe`). The policy is left unchanged. Windows installs pin `pyspark>=3.5,<4`, the line CI runs with the Hadoop 3.3.5 winutils build. A patch pin of 3.5.10 is not required. A manual Windows 11 check of 0.3.0 (`cd5276a`) on 2026-12-07 is in `docs/acceptance/windows-2026-12-07.md`. `tests/test_cli.py::test_version_via_python_m` runs `python -m qa_core_recon --version` and is not skipped on Windows.
- `format: glue` reads a Glue view (`TableType` `VIRTUAL_VIEW`) by turning it into an Athena read of the same database and table: one generated `SELECT * FROM "<database>"."<table>"`. The stored view SQL is not sent. The allowlist path is `athena://<database>/<table>`. `catalog_id` and `partitions` on a view are read errors. `format: athena` accepts a view name with that same statement, as the source, the target, or both. Tested with moto and a stubbed Athena client. Not live-verified. Athena still runs the catalog's view definition, which can read tables the allowlist does not name.
- README includes a recording of a real run on 2026-12-07 of qa-core-recon 0.4.0: 5,000 made-up rows on each side, 3 amounts changed by 1.00, status mismatch, exit 1, row counts 5000 and 5000, amount-sum difference 3.00, changed keys `TXN000010`, `TXN002500`, and `TXN005000`. The file is `docs/demo/5000-rows.gif`. It is not the committed 200-row fixture.

## 0.4.0 - 2026-12-06

Minor release. A Delta Lake reader, a Snowflake reader, multi-table migration mode, and a self-contained HTML report. A 0.3.0 spec still validates; its reports carry version `0.4.0`. The Snowflake reader has been tested with a fake connection only; it has not been run against a live Snowflake account. The Delta Lake reader has been tested on local tables and moto; it has not been run against a Databricks workspace or real S3.

- New reader: `format: snowflake` reads one table with one generated statement, `SELECT * FROM "<database>"."<schema>"."<table>"` (validated, quoted names; no free-form SQL). Credentials come only from `SNOWFLAKE_USER` plus `SNOWFLAKE_PASSWORD` or `SNOWFLAKE_PRIVATE_KEY_FILE`; a credential key in the spec is a spec error, and errors never repeat the driver's text. NUMBER maps to an exact decimal; FLOAT, TEXT, BOOLEAN, DATE, and TIMESTAMP (LTZ/TZ moved to UTC) are supported; other types are a read error. Allowlist entries are `snowflake://<account>/<database>[/<schema>[/<table>]]`. Up to 1,000,000 rows. New optional extra `[snowflake]` (snowflake-connector-python 3.12 or later, below 6). Tested with a fake connection; no live Snowflake run has been recorded.

- New reader: `format: delta` reads a Delta Lake table on local disk or `s3://`, with an optional `version` for time travel (`versionAsOf`). Jars are pinned per Spark line and SHA-256 checked: `delta-spark_2.12` and `delta-storage` 3.3.2 on PySpark 3.5, and `delta-spark_4.1_2.13` and `delta-storage` 4.4.1 on PySpark 4.1 (Delta 4.1.0 does not work with Spark 4.1.2+). They are fetched only when a spec uses Delta, and the session then registers the Delta extension and catalog. A missing table, a directory without `_delta_log`, a missing version, and an unsupported reader feature (named in the message) are read errors, exit 2. Tested on local tables and moto, including checkpoints and deletion vectors; not run against Databricks or real S3.

- New command `qa-core-recon migrate --config migration.yaml --out DIR` checks many table pairs from one config (a list of `name` and `spec` entries, version 1). Each table runs as `run` would, into `DIR/tables/<name>/` with `report.json`, `report.md`, and `report.html`. A refused or unreadable table is recorded and the others still run. The run writes `summary.json`, `summary.md`, `summary.html`, and `junit.xml` (one test case per table), with no timestamp. The exit code is 2 if any table is refused or fails, else 1 if any drifted, else 0. `examples/demo/migration.yaml` runs three demo tables.

- New command `qa-core-recon html --report report.json --out report.html` writes one self-contained HTML page from a report: the same content as `report.md`, inline CSS, no JavaScript or external assets, a `Content-Security-Policy` that blocks other loads, HTML-escaped values, and a small "Built by SprintSynergy" footer link to `https://sprintsynergy.com`. The same report always gives the same bytes; a test compares the changed-rows demo page to `examples/demo/expected/changed-rows/report.html`. `--exit-status` exits with the report's code, as for `junit`.

## 0.3.0 - 2026-12-04

Minor release. Partitioned Glue tables, JDBC and Athena sources, PySpark 4.1 (Glue 6.0) alongside 3.5, macOS and Windows CI, a Spark standalone master job, an 88% coverage floor, and extended live AWS acceptance runs on PySpark 3.5.10 and 4.1.4 (22 of 22 checks on each). A 0.2.0 spec still validates; its reports carry version `0.3.0`.

- New CSV option `csv.multiline` (default `false`): a quoted field may hold LF or CRLF line breaks, on local disk and `s3://`. The header must be one line. Without it, a field that spans lines is still a read error.
- Partitioned Glue tables: a Hive-partitioned Parquet or CSV table is read partition by partition through `glue:GetPartitions`. The new optional `partitions` filter on a Glue dataset is pushed down as a GetPartitions `Expression` and applied again locally; each partition location must be inside the allowlist; partition keys become typed columns; `report.json` records the partition count, keys, and filter. Tested with moto. Live `--extended` runs of 0.3.0 on PySpark 3.5.10 and 4.1.4 recorded `glue-partitioned` and `glue-partition-filter` as expected; see `docs/acceptance/aws-2026-12-04.md`. Glue views stay a read error, with the reason documented.
- `report.md` no longer drops the Glue line from the schema section when the spec also renames columns.
- `format: jdbc` reads one table over JDBC (table name only, no free-form SQL; credentials from environment variables; optional `driver_jar`), tested with embedded Derby. `format: athena` reads one Athena table with a generated `SELECT *` query through the Athena API, tested with a stubbed client. Live `--extended` runs of 0.3.0 on PySpark 3.5.10 and 4.1.4 recorded `athena-match` as expected; see `docs/acceptance/aws-2026-12-04.md`. Allowlist entries can be `jdbc:` URLs and `athena://<database>[/<table>]`.
- PySpark 4.1 (the Spark line in AWS Glue 6.0) is supported alongside 3.5 (Glue 5.0). The requirement is `pyspark>=3.5,!=4.0.*,<4.2`. Jar pins follow the installed line: on 4.1, `iceberg-spark-runtime-4.1_2.13:1.11.0`, `hadoop-aws:3.4.2`, and AWS SDK v2 `bundle:2.29.52`. Both lines run with ANSI mode off. CI runs the full suite on 4.1 too, and `warm_jars.py` warms both lines. Glue 4.0 / Spark 3.3 is documented as unsupported. Dependabot now ignores PySpark 4.2 and later.
- The CI jobs that exercise the PySpark 3.5 line pin `pyspark>=3.5,<4` so they do not install 4.1 from the open requirement. The no-credentials S3 test keeps the Ivy cache (`QA_CORE_RECON_IVY`) when it sets `HOME` to hide `~/.aws`, so it does not download jars from Maven Central.
- CI enforces a coverage floor: the Python 3.11 to 3.13 test jobs run `pytest --cov` and fail under 88% of statements (`[tool.coverage.report]` in `pyproject.toml`). The measured baseline on main was 92%.
- CI runs the demo specs on a Spark standalone master (`spark://127.0.0.1:7077`, one worker on the runner) and checks the reports are byte-identical to `local[1]`. `yarn`, `k8s://`, and `mesos://` stay untested.
- Rewrote the README in the shared product-page format used by the other QA-Core tools, with PyPI install, recorded 0.2.0 results, and a link to the detailed contract in `docs/reference.md`.
- Recorded two live AWS acceptance `--extended` runs of 0.3.0 in `docs/acceptance/aws-2026-12-04.md`: `ap-southeast-2`, account `237287603909`, all 22 checks as expected on each, using IAM user `qa-core-recon-acceptance` on macOS with Java 17. The first, on 2026-12-04, used Python 3.12 and PySpark 3.5.10. The second, on 2026-12-05 (12:50 AM Asia/Karachi), used PySpark 4.1.4. No Windows run against real AWS has been recorded.
- Recorded a live AWS acceptance run of 0.2.0 in `docs/acceptance/aws-2026-12-03.md`: `ap-southeast-2`, all 8 cases as expected, on a sandbox account. The run used Python 3.12, Java 17, and an IAM user with a temporary access key that was deleted afterwards (the free plan has no IAM Identity Center).
- `docs/aws-acceptance.md` now documents the `ListBucket` policy without a prefix condition (a condition causes HTTP 403 on `HeadBucket`), an IAM user fallback when Identity Center is unavailable, Python 3.11 to 3.13 (a 3.15 pre-release breaks the boto3 import), Java 17 with `JAVA_HOME` (Java 23 raises `JAVA_GATEWAY_EXITED`), macOS Homebrew commands, and `--spec` when reproducing a case from the repository root.
- `scripts/aws_acceptance.py` includes the real exception text when `import boto3` fails, and writes the CLI's stderr into `acceptance.md` when a case's exit code differs.
- `scripts/aws_acceptance.py --extended` adds `parquet-match` and `iceberg-match` (S3), and with `--glue-database` also `glue-parquet`, `glue-iceberg`, `glue-partitioned`, and `glue-partition-filter`, plus `athena-match` (the Glue CSV table read through Athena; `--athena-workgroup`, default `primary`) once `format: athena` is in the installed version. Tested with moto and stubs. Live `--extended` runs of 0.3.0 on PySpark 3.5.10 and 4.1.4 recorded every new case as expected; see `docs/acceptance/aws-2026-12-04.md`. The IAM policy in `docs/aws-acceptance.md` adds `glue:GetPartitions`, `glue:CreatePartition`, `glue:DeletePartition`, `glue:BatchDeletePartition`, `s3:AbortMultipartUpload`, and an Athena statement (`athena:GetWorkGroup` for the pre-check, plus `StartQueryExecution`, `GetQueryExecution`, `GetQueryResults`, `StopQueryExecution`, and `s3:GetBucketLocation`).

### CI And Jars

- A jar download retries HTTP 429, 500, 502, 503, and 504 up to 5 attempts in all, waiting 2, 4, 8, and 16 seconds or the server's `Retry-After`, capped at 60 seconds. The SHA-256 check is unchanged and runs on the final bytes. Other statuses, timeouts, and hash mismatches still fail at once.
- New `scripts/warm_jars.py` downloads and verifies every pinned jar. CI runs it once in a `warm-jars` job that saves the Ivy cache, and the test and action jobs start after it, so the matrix no longer sends parallel requests to Maven Central.
- New `platforms` CI jobs run on `macos-latest` and `windows-latest` with Python 3.12 and Java 17: a demo smoke check (`scripts/platform_smoke.py`, the five demo specs through the installed CLI) and the test suite. macOS runs the whole suite (777 passed, 5 skipped). macOS is now a supported runtime (classifier `Operating System :: MacOS`).
- Windows is supported with setup. New `scripts/install_winutils.py` downloads Hadoop 3.3.5's `winutils.exe` and `hadoop.dll` from a pinned commit of the community builds, checks both SHA-256 values before it writes anything, and prints the `HADOOP_HOME` and `PATH` settings (`--check` verifies an install). Both files need the Visual C++ 2010 x64 runtime. The Windows job installs them and runs the suite: 746 passed, 36 skipped (`tests/windows_skip.txt` lists the named skips), including local CSV and Parquet, Iceberg, S3 (moto), and Glue (moto). Only PySpark 3.5 is tested. A drive-letter path is still refused by spec validation, so specs name data by a relative path. Windows has not been run against real AWS.
- On Windows, a startup log that the JVM still holds open no longer fails the session start, the session's temporary folder is removed at exit once the JVM has stopped, and PySpark's `taskkill` lines no longer follow `data ok` or a status on stdout. A hung `JavaSparkContext` (seen in CI as a 10-minute stall then a dropped Py4J connection, or a 180s subprocess timeout) is now cut off after 60 seconds, the tagged JVM is killed, and the start is retried once. `session.stop` is likewise time-bounded. `.gitattributes` checks files out with LF so the committed demo reports compare byte for byte.

### Checks And Reports

- New optional spec key `columns`: per-column `normalize` steps (`trim`, `collapse_spaces`, `lower`, `upper`, `empty_as_null`) and a numeric `tolerance` (`absolute`, `relative`, and a `reason`). Normalize runs on both sides after the rename and before `where`. A tolerance column must be in `hash_columns`; it leaves the row hash and passes when the tokens are equal or the finite double values are within the limit. A non-zero limit with an empty reason is `tolerance-without-reason`. The rules are listed under `column_rules` in the changed-columns details. Without `columns`, comparison is unchanged.

## 0.2.0 - 2026-12-03

Minor release. New spec options (`example_limit`, `export`, `rename`, `csv`, `where`), a `glue` dataset format, a `schema` check, a configurable Spark master, a `junit` command with a reusable GitHub Action, and a live AWS acceptance script. Every new option is off by default. A 0.1.x spec still validates; its reports add the `schema` check and carry version `0.2.0`.

### Checks And Reports

- New optional spec key `example_limit`, from 1 to 10000, default 20. It sets the number of examples in every example list: duplicate keys, missing, extra, and changed keys, and each changed column. The counts stay the full numbers.
- A CSV source or target can set `csv: {delimiter, quote, escape, encoding}`. Each is one character; encoding is UTF-8, ISO-8859-1, windows-1252, or US-ASCII. The header and every row use the same options, on local disk and `s3://`. Without `csv`, reading is unchanged.
- New optional spec key `where`: a list of `{column, op, value}` conditions joined with AND (`=`, `!=`, `<`, `<=`, `>`, `>=`, `in`, `not_in`, `is_null`, `not_null`). Both sides are filtered after the rename and before every check. No free-form SQL. The row-count details record the filter.
- New optional spec key `rename`, a map from source column name to target column name. The target is renamed right after it is opened, so keys, amounts, `group_by`, and hash columns keep the source names. A missing mapped column, or a rename onto a column the target already has, is `unmapped-column`. The schema check lists the map under `renamed`.
- New optional spec key `export` with `format: csv` or `format: parquet`. `run` writes every missing, extra, and changed key to `<out>/mismatches/` (`missing`, `extra`, `changed`), sorted by key. `report.json` lists the files and their row counts under the key-diff details. A refused run writes no export.

- `run` adds a seventh check, `schema`. It reports columns present on only one side, type changes, and nullability changes, including columns that are not named in the spec. A string column on one side against a typed Parquet or Iceberg column is listed as aligned and is not a mismatch. The types come from the file or table schema, before amount columns are recast. A mismatch does not skip later checks. A missing named column is still `unmapped-column`.

- New dataset format `glue` with `database`, `table`, and optional `catalog_id` and `region`. `validate --check-data` and `run` call `glue:GetTable` and read the table as Iceberg (from its metadata file), Parquet, or CSV from its `s3://` location, which must pass the allowlist. Views and partitioned tables are not supported yet. The resolved table is recorded under the schema check. Needs the optional extra `qa-core-recon[glue]`. Tested with moto only.

### Spark Session

- `--master` on `validate` and `run`, or `QA_CORE_RECON_SPARK_MASTER`, sets the Spark master instead of the fixed `local[1]`. The default is still `local[1]`. A value that is not `local`, `local[N]`, `local[*]`, `local[N,F]`, `spark://host:port`, `yarn`, `k8s://https://host:port`, or `mesos://host:port` exits 2 before Spark starts. A test checks that `local[1]`, `local[4]`, and `local[*]` write byte-identical reports. Cluster masters are accepted but not tested in CI.

### Command Line And Packaging

- The supported runtime is Linux. The PyPI classifier is `Operating System :: POSIX :: Linux`. The README no longer implies OS-independent support. macOS and Windows are not claimed.
- The Publish workflow runs the test job on Python 3.11 and Java 17 before it uploads to PyPI.
- `.github/dependabot.yml` watches GitHub Actions and the Python dependencies each week.

### JUnit And GitHub Action

- New command `qa-core-recon junit --report report.json --out junit.xml`. One test case per check, a `<failure>` for a mismatch, and an `<error>` for a refused report. No timestamp, so the same report gives the same bytes. `--exit-status` exits with the report's code.
- New composite action `action.yml`. It installs Java 17, Python, and the tool from the action's ref, runs `run`, writes JUnit, and adds `report.md` to the job summary. A new CI job, `action (demo)`, runs it on two demo specs. See `docs/github-action.md`.

### Readers

- A live AWS acceptance run of this version was later recorded in `docs/acceptance/aws-2026-12-03.md` (`ap-southeast-2`, all 8 cases as expected). The procedure is in `docs/aws-acceptance.md` and `docs/release-acceptance.md`.

### Acceptance

- `scripts/aws_acceptance.py` runs the demo cases against a real S3 bucket (and a temporary Glue table when the installed version supports `format: glue`), records expected and actual exit codes in `acceptance.json` and `acceptance.md`, and deletes only what it created. `docs/aws-acceptance.md` lists the bucket, region, credentials, and IAM policy it needs. Tested with moto. A live result for 0.2.0 is in `docs/acceptance/aws-2026-12-03.md`.

## 0.1.1 - 2026-11-30

Patch release. It ships the CI matrix, action pins, jar SHA-256 checks, and the Python 3.13 symlink-loop message from pull request #10. Those fixes are already on `main`. They reach PyPI users only in this version, because PyPI cannot take another upload of 0.1.0.

### CI

- The test job runs on Python 3.11, 3.12, and 3.13 with Java 17. The check names are `test (3.11)`, `test (3.12)`, and `test (3.13)`. Publish still builds on Python 3.11.
- GitHub Actions in `ci.yml` and `publish.yml` are pinned to a full commit SHA. The version tag is a comment on the same line.

### Readers

- A symlink loop is still a read error on Python 3.13. That version's `Path.resolve` does not raise for the cycle, so the tool checks the resolved path and keeps the message `Symlink loop from ...`.

### Supply Chain

- The Iceberg runtime, `hadoop-aws`, and `aws-java-sdk-bundle` jars are hashed before the Spark session starts. The SHA-256 must match the pin in `src/qa_core_recon/spark.py`. A mismatch or a failed download is a read error and exits 2. A warm cache is checked again and does not need Maven Central.
- Each download uses its own temp file. The file is moved into the cache only after the hash matches, and a failed download does not delete a jar that is already there. A network error names the URL, the cache, and the cause. The connect timeout is 10 seconds. If no bytes arrive for 30 seconds, the download fails. If fewer than 64 KiB arrive in any 60 second stretch, the download fails. A steady 0.5 MB/s link stays above that rate. There is no short cap on the total time. The body is read in 64 KiB pieces. Every run, including one that already has the jar cached, deletes a leftover temp file for that jar when its timestamp is older than the 30 second stall. A temp file for a different jar is left alone.

## 0.1.0

First release.

### Command Line

- `qa-core-recon --version` prints `qa-core-recon 0.1.0` and exits 0.
- `--help` on the program and on `init`, `validate`, and `run` prints the exit codes and exits 0. A missing command prints help to stderr and exits 2.
- `init` writes a commented spec template. It exits 2 when the file exists, the path is a directory, the parent is missing, or the write is denied. `--force` overwrites an existing file only.
- `validate` checks that a spec loads. `validate --check-data` opens CSV, Parquet, and Iceberg on local disk and on S3 and runs the data-level refusals. It does not compare the datasets.
- `run` compares the datasets and writes `report.json` and `report.md`. Exit 0 is a match. Exit 1 is a mismatch. Exit 2 is a refusal or a read error. A refusal still writes the report. A read error does not.

### Checks And Reports

- Checks, in order: row count, amount sum, null keys, duplicate keys, key diff, and changed columns. A mismatch does not skip later checks.
- Row counts and amount sums are reported for the whole side and for each `group_by` value.
- A `group_by` column that is a string on one side and a typed column on the other (a raw CSV against a typed Parquet or Iceberg table) is parsed into the typed side's type before grouping, so a CSV `2024-01-01` and a Parquet date are one group. A string that does not parse stays its own group.
- Amounts are exact decimals at the spec scale. A YAML float or integer tolerance is rejected. Null amounts are left out of a sum. A blank amount cell is empty or holds only spaces and tabs. A cell that is only a line break or a Unicode space is `inexact-amount`.
- An optional `cast` of `half-even` or `half-up` applies only to a Parquet or Iceberg float or double amount.
- Tolerance is a quoted decimal. It applies to each total and each group sum on its own. It does not apply to the row hash or the key diff.
- A sum that does not fit `decimal(38, scale)` is a read error. No report is written.
- Null keys are counted and are a mismatch. They are excluded from the key diff.
- Duplicate keys are a mismatch. The report gives the count and up to 20 example keys. The key diff still compares one row per distinct key: the row with the smallest row hash.
- The key diff lists missing, extra, and changed keys. Changed columns name which compared fields differ. Each example list is capped at 20. The count is the full number.
- `report.json` is canonical: sorted keys, indent 2, UTF-8, and one trailing newline.
- `report.md` uses Title Case headings. Dataset text in the markdown report is escaped. Neither report file has a timestamp.

### Readers

- CSV, Parquet, and Iceberg, on local disk and on `s3://` (read as `s3a://`).
- Iceberg uses a Hadoop catalog. `table` is `namespace.table`. Metadata table names and the changelog name are rejected. `snapshot_id` selects one snapshot.
- S3 credentials come from the AWS chain. The spec has no key or secret. The tool does not copy credentials into the Spark configuration.
- Paths are checked against the allowlist before a file is opened. The check uses the path text and does not resolve symlinks.

### Spec And Refusals

- Spec version 1. Formats are `csv`, `parquet`, and `iceberg`.
- Refusal codes are `missing-key`, `float-amount`, `inexact-amount`, `tolerance-without-reason`, `unmapped-column`, `path-not-allowed`, and `sample-only`.
- `sampled: true` is `sample-only` and does not start Spark.

### Demo

- `examples/demo` is a made-up payments dataset with a fixed seed. Specs cover match, missing rows, extra rows, changed rows, a sum mismatch, Iceberg, and S3 (moto). Expected reports are committed. Tests compare those bytes.
- The difference cases list `txn_id` values from the key diff. Lists longer than 20 show the first 20 and the full count.

### Release

- `docs/release-acceptance.md` records what 0.1.0 ships and what is deferred.
- `RELEASING.md` is the owner checklist for the PyPI Trusted Publisher and the `v0.1.0` tag. This repository does not publish from a pull request.
