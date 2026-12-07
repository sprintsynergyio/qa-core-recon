<h1 align="center">qa-core-recon</h1>

<p align="center">
  <strong>Prove a target dataset matches its source after a Glue or PySpark job.</strong><br/>
  <strong>Init • Validate • Run • Report</strong><br/>
  <sub>Deterministic checks on CSV, Parquet, Iceberg, Delta Lake, Snowflake, S3, and Glue. No LLM, no API key. Linux, macOS, and Windows, Python 3.11 to 3.13, Java 17.</sub>
</p>

<p align="center">
  <a href="https://github.com/sprintsynergyio/qa-core-recon/actions/workflows/ci.yml"><img src="https://github.com/sprintsynergyio/qa-core-recon/actions/workflows/ci.yml/badge.svg" alt="CI" /></a>
  <a href="https://pypi.org/project/qa-core-recon/"><img src="https://img.shields.io/pypi/v/qa-core-recon.svg" alt="PyPI version" /></a>
  <a href="https://pypi.org/project/qa-core-recon/"><img src="https://img.shields.io/pypi/dm/qa-core-recon.svg" alt="PyPI downloads" /></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-MIT-blue.svg" alt="MIT license" /></a>
  <img src="https://img.shields.io/badge/python-3.11%20%7C%203.12%20%7C%203.13-3776AB?logo=python&logoColor=white" alt="Python 3.11, 3.12, or 3.13" />
  <a href="https://x.com/sprintsynergyio"><img src="https://img.shields.io/badge/X-@sprintsynergyio-000000" alt="Follow on X" /></a>
</p>

<p align="center">
  <a href="#quick-start">Quick Start</a> · <a href="#features">Features</a> · <a href="#how-it-works">How it works</a> · <a href="#commands">Commands</a> · <a href="#the-numbers">Results</a> · <a href="#documentation">Docs</a> · <a href="https://pypi.org/project/qa-core-recon/">PyPI</a> · <a href="https://sprintsynergy.com">SprintSynergy</a>
</p>

<p align="center">
  Daily notes on Playwright testing: <a href="https://x.com/sprintsynergyio">@sprintsynergyio</a>
</p>

---

qa-core-recon compares a source dataset to a target dataset with seven deterministic checks and writes byte-identical reports. A match, a mismatch, or a refusal is decided by the code, not by a model.

Open source, MIT licensed. Install it from PyPI as `qa-core-recon`. Version 0.5.0 is on `main`. 0.4.0 remains the latest PyPI release until 0.5.0 is tagged and published.

```text
$ qa-core-recon --version
qa-core-recon 0.5.0

$ qa-core-recon run --spec examples/demo/specs/match.yaml --out /tmp/qa-core-recon-match
match

$ qa-core-recon run --spec examples/demo/specs/changed-rows.yaml --out /tmp/qa-core-recon-changed
mismatch
```

Copied from a checkout of 0.5.0. The match command exited 0. The changed-rows command exited 1. The match report records 200 source rows and 200 target rows, the same figures as `examples/demo/expected/match/report.md`.

<table>
<tr>
<td width="33%" valign="top">

### Deterministic, not guessed

Seven checks, fixed encodings, and reports with no timestamp. The same spec and the same data write the same `report.json` and `report.md` bytes.

</td>
<td width="33%" valign="top">

### Refusal over a silent pass

If the spec, the paths, or the data cannot be compared safely, the tool exits 2 with a named refusal or a single error line. It does not invent a comparison.

</td>
<td width="33%" valign="top">

### Reads where the data lives

CSV, Parquet, Iceberg, and Delta Lake on local disk or `s3://`, Glue tables (including Hive-partitioned Parquet or CSV, and views read through Athena), JDBC, Athena, and Snowflake. The tool does not write to S3. Live acceptance runs of 0.3.0 on PySpark 3.5.10 and 4.1.4 are recorded. Glue and Athena views have not been live-verified. The Snowflake reader has not been run against a live account.

</td>
</tr>
</table>

---

## Quick Start

Install the published package (Python 3.11, 3.12, or 3.13, and Java 17, on Linux or macOS; Windows needs extra setup, see Platform notes):

```sh
pip install qa-core-recon
qa-core-recon --version
qa-core-recon init --path recon.yaml
qa-core-recon validate --spec recon.yaml
```

`qa-core-recon --version` prints `qa-core-recon 0.5.0`. `init` writes a commented template. `validate` prints `spec ok` when that file is usable. The template target is an example `s3://` path, so `validate --check-data` on it needs credentials and a bucket you can access.

To run the committed demo, clone the repository:

```sh
git clone https://github.com/sprintsynergyio/qa-core-recon.git
cd qa-core-recon
python3.11 -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"
qa-core-recon run --spec examples/demo/specs/match.yaml --out /tmp/qa-core-recon-match
cat /tmp/qa-core-recon-match/report.md
```

The command prints `match` and exits 0. The CSV files under `examples/demo/data/` are already in the repository. `python examples/demo/generate.py` rewrites the same bytes from a fixed seed.

A Glue Data Catalog reader needs the optional extra:

```sh
pip install 'qa-core-recon[glue]'
```

CI runs on Ubuntu, macOS, and Windows (see Platform notes). The full install, jar pins, and demo cases are in [docs/reference.md](docs/reference.md).

---

## Features

### Checks and reports

- Seven checks: row count, amount sum, null keys, duplicate keys, key diff, changed columns, and schema (including columns not named in the spec).
- `report.json` and `report.md` are deterministic: sorted keys, no timestamp, one trailing newline. `spec_sha256` is the SHA-256 of the spec file you passed.
- Optional `example_limit` (default 20) caps listed examples. The counts stay the full numbers. Optional `export` writes every missing, extra, and changed key to `<out>/mismatches/`.

### Readers

- CSV, Parquet, Iceberg (Hadoop catalog), and Delta Lake (with an optional `version` for time travel) on local disk and `s3://`. Delta is tested against tables written by open-source Delta Lake, locally and on moto; it has not been run against a Databricks workspace or real S3.
- `format: glue` resolves a Glue table to Iceberg, Parquet, or CSV on `s3://` (the `[glue]` extra), including Hive-partitioned Parquet or CSV with an optional `partitions` filter. A Glue view is read by name through Athena (`SELECT *` only). That path is tested with moto and a stubbed Athena client. It has not been run against live AWS.
- `format: jdbc` reads one table over JDBC (table name only; credentials from environment variables). `format: athena` reads one table with a generated `SELECT *` through the Athena API.
- `format: snowflake` reads one table with a generated, quoted `SELECT *` (the `[snowflake]` extra; credentials from environment variables only). Tested with a fake connection; no live Snowflake run has been recorded yet.
- This tool does not write to S3. Iceberg, Delta, and S3 jars are downloaded only when needed and checked against SHA-256 pins before Spark starts.

### Safety and CI

- Every path is checked against a spec allowlist before it is opened. The spec holds no credentials.
- Exit codes are 0 (`match` / `spec ok` / `data ok`), 1 (`mismatch`, `run` only), and 2 (refused, malformed, or unreadable).
- `qa-core-recon junit` writes JUnit XML. `action.yml` is a reusable GitHub Action. See [docs/github-action.md](docs/github-action.md).
- `qa-core-recon migrate` checks many table pairs from one config and writes one summary (matched, drifted, refused, error), JUnit XML, and HTML. Its exit code is 2 if any table is refused or fails, else 1 if any drifted, else 0.
- `qa-core-recon html` turns a report into one self-contained HTML file to share: inline CSS, no JavaScript, no requests to other hosts, the same bytes for the same report.

---

## How it works

1. You write a YAML spec, or generate a template with `init`. It names the source, the target, the keys, the amount columns, and an allowlist of paths the tool may open.
2. `validate` checks that the spec is usable. `validate --check-data` also opens both datasets and runs the data-level refusals. It does not compare the two sides.
3. `run` starts a local Spark session (Java 17, PySpark 3.5 or 4.1), reads both sides, runs the seven checks, and writes `report.json` and `report.md`.
4. Optional `junit` turns a report into JUnit XML. The GitHub Action runs `run` and writes that file. Optional `html` turns it into one HTML page.

The checks, encodings, refusal codes, and allowlist rules are in [docs/reference.md](docs/reference.md).

## How It Decides

### Match, mismatch, or refusal

`run` prints `match` and exits 0 when every check matches. It prints `mismatch` and exits 1 when at least one check differs. If the spec, a path, or the data cannot be compared safely, it prints a `refused:` line or a single `qa-core-recon: error:` line and exits 2. A refusal still writes a report. A read error does not. The CLI prints no traceback.

### The seven checks

| Check | What it compares |
| ----- | ---------------- |
| Row count | Total rows, and per-group rows when `group_by` is set. |
| Amount sum | Exact decimal sums at the spec scale, for the whole side and each group. An optional tolerance applies only to these sums, not to the row hash or the key diff. |
| Null keys | Rows with a null in any key column. Any null key is a mismatch. |
| Duplicate keys | Key values that appear more than once. Any duplicate is a mismatch. |
| Key diff | Missing, extra, and changed keys, from a full outer join on the keys and a SHA-256 row hash of the compared columns. |
| Changed columns | For changed keys, which compared columns differ, with counts and examples. |
| Schema | Column names, types, and nullability, including columns not named in the spec. A string column against a typed Parquet or Iceberg column is listed as aligned and is not a mismatch. |

A missing named column is a `unmapped-column` refusal, before any check runs.

---

## Commands

```sh
qa-core-recon --version
qa-core-recon init [--path recon.yaml] [--force]
qa-core-recon validate --spec recon.yaml
qa-core-recon validate --spec recon.yaml --check-data
qa-core-recon run --spec recon.yaml --out out [--force] [--master local[1]]
qa-core-recon junit --report out/report.json --out out/junit.xml
qa-core-recon html --report out/report.json --out out/report.html
qa-core-recon migrate --config migration.yaml --out out-migration [--force] [--master local[1]]
```

| Command | Success output | Exit 0 means |
| ------- | -------------- | ------------ |
| `--version` | `qa-core-recon 0.5.0` | The version line was printed. |
| `init` | Writes `recon.yaml` | The file was written. |
| `validate` | `spec ok` | The spec is usable. |
| `validate --check-data` | `data ok` | Both datasets passed the data-level refusals. The sides are not compared. |
| `run` | `match` | Every check matched. |
| `junit` | Writes JUnit XML | The report was converted. `--exit-status` uses the report's code. |
| `html` | Writes one HTML file | The report was converted. `--exit-status` uses the report's code. |
| `migrate` | One line per table, then `matched N, drifted N, refused N, error N` | Every table matched. 1: at least one drifted and none was refused or failed. 2: a table was refused or failed, or the config could not be used. |

`init` and `validate` use exit codes 0 and 2 only. `run` also uses 1 for a mismatch. `--master` or `QA_CORE_RECON_SPARK_MASTER` sets the Spark master; the default is `local[1]`. A `spark://` standalone master is tested in CI (one master and one worker on the runner); `yarn`, `k8s://`, and `mesos://` are accepted but not tested. Optional spec keys (`example_limit`, `export`, `csv`, `where`, `rename`, `columns`, `format: glue`) are documented in [docs/reference.md](docs/reference.md).

## Output

`report.json` is UTF-8 JSON with sorted keys, indent 2, and one trailing newline. `report.md` is the same result as Markdown, with Title Case headings. The files have no timestamp.

`report.json` fields include `tool` (`qa-core-recon`), `version`, `spec_sha256`, `status` (`match`, `mismatch`, or `refused`), `refusals`, `checks`, and `row_counts`. The check names, in order, are `row_count`, `amount_sum`, `null_keys`, `duplicate_keys`, `key_diff`, `changed_columns`, and `schema`.

A sample match report from two identical two-row files is in [docs/reference.md](docs/reference.md#sample-report).

## Configuration

The spec is a YAML file (`recon.yaml` by default). It is parsed with PyYAML's safe loader. A repeated key is a malformed spec. The packaged template is a valid example: `init` writes it, and `validate --spec` on that file exits 0 because both example paths sit inside the example allowlist.

Every source and target path must sit inside `allowlist` before the tool opens it. An `s3://` path matches only an `s3://` entry. The spec has no access key or secret. Credentials come from the AWS default chain.

For a live S3 or Glue run, see [docs/aws-acceptance.md](docs/aws-acceptance.md). Unset `QA_CORE_RECON_S3_ENDPOINT` and `QA_CORE_RECON_GLUE_ENDPOINT` before a live run; when they are set, requests go to that endpoint instead of AWS (the tests use this with moto).

## Limitations

- The supported runtimes are Linux, macOS, and Windows. Windows needs `winutils.exe`, `hadoop.dll`, and the Visual C++ 2010 runtime, PySpark 3.5 (`pyspark>=3.5,<4`), spec paths without a drive letter, and 36 tests are skipped there (see Platform notes). Where an Application Control policy blocks venv `.exe` launchers, use `python -m pip` and `python -m qa_core_recon`. The PyPI classifiers name Linux and macOS only.
- Glue support covers Iceberg, Parquet, and CSV tables, including Hive-partitioned Parquet or CSV, and Glue views read by name through Athena. A view's stored SQL is not sent. Athena still runs the view definition, which can read tables the allowlist does not name. Views have not been live-verified.
- The tool reads data. It does not write to S3. A JDBC source is read with `SELECT` only. An Athena source runs one generated `SELECT *` query, and Athena writes that query's result to its result location; see [docs/reference.md](docs/reference.md#athena). Athena was live-verified on PySpark 3.5.10 and 4.1.4. JDBC has been tested with embedded Derby only, not against a live database. A Snowflake source runs one generated `SELECT *`; it has been tested with a fake connection only, not against a live account.
- Amount-sum tolerance, when set, does not apply to the row hash or the key diff. A row whose amount differs is still a changed row.
- A `spark://` standalone master is tested in CI with a master and one worker on the same runner. `yarn`, `k8s://`, and `mesos://` masters are accepted by `--master` but are not tested.
- A recorded live AWS result does not replace the moto or stub tests. Error paths remain covered by those tests. See [The Numbers](#the-numbers).

## The Numbers

| Measure | Result |
| --- | --- |
| Live AWS acceptance, qa-core-recon 0.3.0, 2026-12-04, `ap-southeast-2`, PySpark 3.5.10 | 22 / 22 checks as expected |
| Live AWS acceptance, qa-core-recon 0.2.0, 2026-12-03, `ap-southeast-2` | 8 / 8 cases as expected |
| Demo match, `examples/demo/specs/match.yaml` | 200 source rows, 200 target rows, status match, exit 0 |
| Demo changed-rows, `examples/demo/specs/changed-rows.yaml` | Status mismatch, exit 1 |
| Separate run, 2026-12-07, qa-core-recon 0.4.0, 5,000 made-up rows, 3 amounts changed by 1.00 | Status mismatch, exit 1. Row counts 5000 and 5000. Amount-sum difference 3.00. Changed keys 3: `TXN000010`, `TXN002500`, `TXN005000`. |

The 0.3.0 live runs used a sandbox AWS account (`237287603909`) on macOS with Java 17 and IAM user `qa-core-recon-acceptance`: PySpark 3.5.10 (Python 3.12) on 2026-12-04, and PySpark 4.1.4 on 2026-12-05. Each covered the original S3 and Glue CSV cases plus `--extended` Parquet, Iceberg, Glue Parquet, Glue Iceberg, partitioned Glue, a Glue partition filter, and Athena (`validate --check-data` and `run` for each case), 22 of 22 checks as expected. The summary is in [docs/acceptance/aws-2026-12-04.md](docs/acceptance/aws-2026-12-04.md). No Windows run against real AWS has been recorded. The 0.2.0 result remains in [docs/acceptance/aws-2026-12-03.md](docs/acceptance/aws-2026-12-03.md). The procedure is in [docs/aws-acceptance.md](docs/aws-acceptance.md).

The demo row counts and statuses are the committed reports under `examples/demo/expected/`. The dataset is a made-up payments fixture of 200 rows (`ROW_COUNT = 200` in `examples/demo/generate.py`).

The 5,000-row line is a separate run on 2026-12-07 of qa-core-recon 0.4.0, not the committed fixture. Two made-up CSV files of 5,000 rows each, with the amount on `TXN000010`, `TXN002500`, and `TXN005000` raised by 1.00 on the target. `run` printed `mismatch` and exited 1. The recording is that run. The prompt is `demo $` and the spec paths are relative.

![A run of 5,000 rows that catches 3 changed amounts](docs/demo/5000-rows.gif)

S3 and Glue are also tested against moto on `127.0.0.1`, with fake credentials that do not call AWS.

---

## Platform notes

- **Linux.** CI runs on Ubuntu for Python 3.11, 3.12, and 3.13 with Java 17. The job names are `test (3.11)`, `test (3.12)`, and `test (3.13)`.
- **macOS.** The CI job `macos-latest (3.12, Java 17)` runs the demo smoke check (`scripts/platform_smoke.py`) and the full test suite. The jars are downloaded and verified like on Linux. The owner AWS acceptance run was done on macOS.
- **Windows.** The CI job `windows-latest (3.12, Java 17)` installs the Visual C++ 2010 runtime and a pinned winutils (`scripts/install_winutils.py`), then runs the demo smoke check and the test suite. On `main` at `f2157ed` (2026-12-07, Actions run 47784866137) that job reported 871 passed and 36 skipped (`tests/windows_skip.txt` lists the named skips; they compare an absolute path in a message, need a symlink or POSIX file permissions, call `time.tzset`, or check an OS error message). Local CSV, local Parquet, Iceberg, S3 (against moto), and Glue (against moto) tests pass there, and the Iceberg and S3 jars load. Limits: only PySpark 3.5 with the community winutils build for Hadoop 3.3.5 is tested; PySpark 4.1 is not. Install with `python -m pip install "qa-core-recon" "pyspark>=3.5,<4"` so pip stays on that line. A spec path with a drive letter such as `C:/data/a.csv` is refused by the colon rule in spec validation, so name data by a path relative to the working directory. Where an Application Control policy blocks `pip.exe` and `qa-core-recon.exe`, use `python -m pip` and `python -m qa_core_recon` and leave the policy unchanged. A manual Windows 11 check of 0.3.0 on 2026-12-07 recorded that route ([docs/acceptance/windows-2026-12-07.md](docs/acceptance/windows-2026-12-07.md)). Windows has not been run against real AWS. Setup steps are in [docs/reference.md](docs/reference.md#windows).
- **Python 3.11, 3.12, or 3.13.** `requires-python` is `>=3.11`. A 3.15 pre-release is not supported; `import boto3` can fail on it.
- **Java 17**, with `JAVA_HOME` pointing at it, for `validate --check-data` and `run`. Java 17 is the runtime AWS Glue 5.0 and 6.0 use. Java 23 is not supported: Spark then fails with `JAVA_GATEWAY_EXITED`. `init` and plain `validate` do not start a JVM.
- **PySpark 3.5 or 4.1** (`pyspark>=3.5,!=4.0.*,<4.2`): the Spark lines in AWS Glue 5.0 and 6.0. The jar pins follow the installed line. Glue 4.0 / Spark 3.3 is not supported (PySpark 3.3 stops at Python 3.10); see [docs/reference.md](docs/reference.md#spark-lines).
- **Glue extra:** `pip install 'qa-core-recon[glue]'` adds `boto3`.

## From Source

```sh
git clone https://github.com/sprintsynergyio/qa-core-recon.git
cd qa-core-recon
python3.11 -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"
# optional Glue reader and live-acceptance script:
# pip install -e ".[dev,glue]"
# optional Snowflake reader:
# pip install -e ".[dev,snowflake]"
ruff check . && ruff format --check .
pytest -q
qa-core-recon run --spec examples/demo/specs/match.yaml --out /tmp/qa-core-recon-match
```

Use `qa-core-recon` from the virtualenv in place of a PyPI install. The first Iceberg or `s3://` run downloads the pinned jars into `~/.cache/qa-core-recon/ivy` (or `QA_CORE_RECON_IVY`) and checks their SHA-256. See [docs/reference.md](docs/reference.md#jar-verification).

## Roadmap

0.5.0 is the version on `main`. 0.4.0 remains the latest tag and PyPI release until `v0.5.0` is created and published (see [RELEASING.md](RELEASING.md)). What has shipped, and what is left for later, is listed in [ROADMAP.md](ROADMAP.md). Later work includes a Windows real-AWS run, a live Snowflake trial, and widening the Spark pin.

## Documentation

| Doc | For |
|---|---|
| [docs/reference.md](docs/reference.md) | commands, checks, reports, readers, refusals, and the spec |
| [docs/aws-acceptance.md](docs/aws-acceptance.md) | how to run the live S3 and Glue acceptance script |
| [docs/acceptance/aws-2026-12-04.md](docs/acceptance/aws-2026-12-04.md) | the recorded 0.3.0 live `--extended` results (22 / 22 in `ap-southeast-2` on PySpark 3.5.10 and 4.1.4) |
| [docs/acceptance/aws-2026-12-03.md](docs/acceptance/aws-2026-12-03.md) | the recorded 0.2.0 live result (8 / 8 in `ap-southeast-2`) |
| [docs/acceptance/windows-2026-12-07.md](docs/acceptance/windows-2026-12-07.md) | a manual Windows 11 check of 0.3.0: module launch when an Application Control policy blocks venv `.exe` launchers |
| [docs/github-action.md](docs/github-action.md) | the reusable GitHub Action |
| [docs/snowflake-acceptance.md](docs/snowflake-acceptance.md) | how to run the Snowflake reader against a trial account |
| [docs/release-acceptance.md](docs/release-acceptance.md) | what 0.5.0 ships and what it leaves out |
| [CHANGELOG.md](CHANGELOG.md) | release notes |
| [ROADMAP.md](ROADMAP.md) | shipped and later work |
| [RELEASING.md](RELEASING.md) | how a release is published |

## Contributing

Found a bug or have an idea? Open an issue. We review pull requests case by case.

## License

MIT. Copyright 2026 SprintSynergy. See [LICENSE](LICENSE).

---

<p align="center">
  <strong>Built by <a href="https://sprintsynergy.com">SprintSynergy</a></strong><br/>
  <sub>SprintSynergy is an AI-based QA automation company: AI testing agents plus our QA team.</sub><br/>
  <sub>Maintained by <a href="https://github.com/sardar-usman">Muhammad Usman</a>.</sub>
</p>
