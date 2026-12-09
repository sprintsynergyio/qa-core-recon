# Roadmap

This file lists what is planned and what has shipped. It makes no performance or customer claims. A feature moves to Shipped only when it is on `main` with tests, and to Released only when a tagged version is on PyPI.

## 0.1.x

| Item | State |
| ---- | ----- |
| 0.1.0: six checks, CSV, Parquet, Iceberg, local and `s3://`, deterministic reports | Released on PyPI |
| 0.1.1: jar SHA-256 pins, action SHA pins, Python 3.11 to 3.13 CI | Released on PyPI |
| Schema check, Linux-only classifier, tests before publish | Released in 0.2.0 |

## 0.2.0

Released on PyPI (2026-12-03).

| Item | State |
| ---- | ----- |
| Configurable `example_limit` and a full mismatch export (CSV or Parquet) | Released |
| Column rename map | Released |
| CSV options: delimiter, quote, escape, encoding | Released |
| Row filter (`where`) | Released |
| AWS Glue Data Catalog table reader | Released. Unpartitioned Iceberg, Parquet, and CSV tables. |
| JUnit XML report and a reusable GitHub Action | Released |
| Configurable Spark master | Released |
| Live AWS S3 and Glue acceptance harness | Released. A live result for 0.2.0 is in `docs/acceptance/aws-2026-12-03.md` (`ap-southeast-2`, all 8 cases as expected). |

## 0.3.0

Released on PyPI (2026-12-06). Live AWS `--extended` runs on PySpark 3.5.10 (2026-12-04) and 4.1.4 (2026-12-05) were recorded (`docs/acceptance/aws-2026-12-04.md`, 22 / 22 on each). A Windows run against real AWS has not been recorded; Windows CI on that release was 746 passed, 36 skipped.

| Item | Pull request | State |
| ---- | ------------ | ----- |
| Maven Central HTTP 429 retries and a `warm-jars` CI job | #30 | Released |
| SECURITY.md, CONTRIBUTING.md, issue and PR templates, CODEOWNERS, Dependabot PySpark ignore | #31 to #35 | Released |
| Per-column normalize rules and numeric tolerance (`columns`) | #36 | Released |
| Multi-line quoted CSV fields (`csv.multiline`) | #37 | Released |
| Partitioned Glue tables with a pushed-down partition filter; Glue views documented as unsupported | #38 | Released. Live-verified on PySpark 3.5.10 and 4.1.4. |
| AWS acceptance `--extended`: Parquet, Iceberg, partitioned Glue cases | #39 | Released. Live-verified on PySpark 3.5.10 and 4.1.4. |
| JDBC sources (Derby-tested) and Athena sources | #40 | Released. Athena live-verified on PySpark 3.5.10 and 4.1.4; JDBC remains Derby-only. |
| Spark standalone master (`spark://`) tested in CI | #41 | Released |
| macOS and Windows CI jobs on Java 17 | #42 | Released. Windows CI: 746 passed, 36 skipped. No recorded Windows run against real AWS. |
| PySpark 4.1 (Glue 6.0) alongside 3.5 (Glue 5.0) | #43 | Released. CI-proven. Live-verified: `--extended` 22 / 22 on PySpark 4.1.4. |
| Coverage floor in CI (88%, baseline 92%) | #44 | Released |
| ROADMAP and RELEASING for 0.3.0 | #45 | Released |

## 0.4.0

Released on PyPI (2026-12-06; tag `v0.4.0`). CI on the 0.4.0 feature stack (pull request #52, `78bc123`): 902 passed, 5 skipped on Linux (3.11–3.13 and PySpark 4.1) and macOS; 871 passed, 36 skipped on Windows. The Snowflake reader has been tested with a fake connection only; it has not been run against a live Snowflake account. The Delta Lake reader has been tested on local tables and moto; it has not been run against a Databricks workspace or real S3. A Windows run against real AWS has not been recorded. Design: `docs/design/0.4.0.md`.

| Item | Pull request | State |
| ---- | ------------ | ----- |
| Plan: this section and `docs/design/0.4.0.md` | #48 | Released |
| Self-contained HTML report (`qa-core-recon html`): one file, no external assets, byte-identical for the same `report.json`, with a small "Built by SprintSynergy" footer link | #49 | Released |
| Migration mode (`qa-core-recon migrate`): many table pairs from one config, one summary (matched, drifted, refused), an aggregate exit code, JUnit XML, and an HTML summary | #50 | Released |
| Delta Lake reader (`format: delta`), local and `s3://`, tables written by open-source Delta or Databricks within the pinned reader's protocol support | #51 | Released. Tested on local tables and moto; not run against a Databricks workspace or real S3. |
| Snowflake reader (`format: snowflake`): one table, a generated read-only `SELECT`, credentials from environment variables; tested in CI with a fake connection | #52 | Released. Tested with a fake connection. A live proof needs an owner Snowflake trial account. |

A reader counts as live-verified only after a recorded owner run, as for S3, Glue, and Athena in 0.3.0. Until then the docs say which fake or local test proves it.

## 0.5.0

On `main` when this version-bump pull request merges. Not published. 0.4.0 stays the latest PyPI release until the owner creates the `v0.5.0` GitHub Release. This pull request does not tag or publish.

| Item | State |
| ---- | ----- |
| Glue and Athena views: `format: glue` on a `VIRTUAL_VIEW`, and `format: athena` naming a view, one generated `SELECT *`. The stored SQL is not sent. | In this version. Tested with moto and a stubbed Athena client. Not live-verified. The allowlist covers the view name. Athena can still read tables the view names. |
| Windows `python -m pip` and `python -m qa_core_recon`, and the PySpark 3.5 install pin | In this version. The manual check was 0.3.0 on Windows 11, 2026-12-07 (`docs/acceptance/windows-2026-12-07.md`). Windows CI on `main` at `f2157ed` was 871 passed, 36 skipped. |
| Recording of 5,000 made-up rows and 3 changed amounts | In this version. Recorded with 0.4.0 on 2026-12-07 (`docs/demo/5000-rows.gif`). |

## Later

The first four rows were listed under 0.5.0 before this release and are not in it.

| Item | Why it waits |
| ---- | ------------ |
| BigQuery reader | One table, generated read-only query, credentials from the standard Google environment. Same fake-first test approach as Snowflake. |
| Redshift reader | One table over the Redshift Data API or JDBC; read-only, credentials from the environment. |
| Spec generation from two tables | `qa-core-recon suggest` reads both schemas and writes a draft `recon.yaml` (keys, amounts, renames) for a person to review. Optional suggestions may propose names and keys, but only the deterministic checks decide pass or fail, and a run never calls a model. |
| dbt integration | Run recon specs as part of a dbt project (for example after `dbt build`), with results as JUnit. |
| Windows drive-letter paths, PySpark 4.1, and real AWS | Windows runs on relative paths with a pinned community winutils (Hadoop 3.3.5) and PySpark 3.5. Drive letters stay refused by the colon rule, PySpark 4.1 (Hadoop 3.4.2) has no tested winutils, and no run against real AWS has been done from Windows. |
| Glue 4 / Spark 3.3 | PySpark 3.3 supports Python up to 3.10; the package needs 3.11+. |
| PySpark 4.0, 4.2+ | No Glue release on 4.0; no Iceberg runtime for 4.2+ yet. |
