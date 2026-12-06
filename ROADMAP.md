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

On `main` when the version-bump pull request merges. Published to PyPI when the owner creates the `v0.3.0` GitHub Release. Live AWS `--extended` runs on PySpark 3.5.10 (2026-12-04) and 4.1.4 (2026-12-05) were recorded (`docs/acceptance/aws-2026-12-04.md`, 22 / 22 on each). A Windows run against real AWS has not been recorded; Windows CI on `main` is 746 passed, 36 skipped.

| Item | Pull request | State |
| ---- | ------------ | ----- |
| Maven Central HTTP 429 retries and a `warm-jars` CI job | #30 | On `main` |
| SECURITY.md, CONTRIBUTING.md, issue and PR templates, CODEOWNERS, Dependabot PySpark ignore | #31 to #35 | On `main` |
| Per-column normalize rules and numeric tolerance (`columns`) | #36 | On `main` |
| Multi-line quoted CSV fields (`csv.multiline`) | #37 | On `main` |
| Partitioned Glue tables with a pushed-down partition filter; Glue views documented as unsupported | #38 | On `main`. Live-verified on PySpark 3.5.10 and 4.1.4. |
| AWS acceptance `--extended`: Parquet, Iceberg, partitioned Glue cases | #39 | On `main`. Live-verified on PySpark 3.5.10 and 4.1.4. |
| JDBC sources (Derby-tested) and Athena sources | #40 | On `main`. Athena live-verified on PySpark 3.5.10 and 4.1.4; JDBC remains Derby-only. |
| Spark standalone master (`spark://`) tested in CI | #41 | On `main` |
| macOS and Windows CI jobs on Java 17 | #42 | On `main`. Windows CI: 746 passed, 36 skipped. No recorded Windows run against real AWS. |
| PySpark 4.1 (Glue 6.0) alongside 3.5 (Glue 5.0) | #43 | On `main`. CI-proven. Live-verified: `--extended` 22 / 22 on PySpark 4.1.4. |
| Coverage floor in CI (88%, baseline 92%) | #44 | On `main` |
| ROADMAP and RELEASING for 0.3.0 | #45 | On `main` |

## 0.4.0 (planned)

For teams that move tables between warehouses and need proof each table arrived intact. Target: about 2026-12-09. Each item lands as its own pull request off `main`, with tests on Linux, macOS, and Windows CI, docs, and a CHANGELOG entry under Unreleased. The coverage floor (88%) stays. Design: `docs/design/0.4.0.md`.

| Item | Order | State |
| ---- | ----- | ----- |
| Plan: this section and `docs/design/0.4.0.md` | 1 | In review |
| Self-contained HTML report (`qa-core-recon html`): one file, no external assets, byte-identical for the same `report.json`, with a small "Built by SprintSynergy" footer link | 2 | Planned |
| Migration mode (`qa-core-recon migrate`): many table pairs from one config, one summary (matched, drifted, refused), an aggregate exit code, JUnit XML, and an HTML summary | 3 | Planned |
| Delta Lake reader (`format: delta`), local and `s3://`, tables written by open-source Delta or Databricks within the pinned reader's protocol support | 4 | Planned |
| Snowflake reader (`format: snowflake`): one table, a generated read-only `SELECT`, credentials from environment variables; tested in CI with a fake connection | 5 | Planned. A live proof needs an owner Snowflake trial account. |

A reader counts as live-verified only after a recorded owner run, as for S3, Glue, and Athena in 0.3.0. Until then the docs say which fake or local test proves it.

## 0.5.0 (plan only)

Not started. Listed so 0.4.0 choices do not block it.

| Item | Note |
| ---- | ---- |
| BigQuery reader | One table, generated read-only query, credentials from the standard Google environment. Same fake-first test approach as Snowflake. |
| Redshift reader | One table over the Redshift Data API or JDBC; read-only, credentials from the environment. |
| Spec generation from two tables | `qa-core-recon suggest` reads both schemas and writes a draft `recon.yaml` (keys, amounts, renames) for a person to review. Optional AI suggestions may propose names and keys, but only the deterministic checks decide pass or fail, and a run never calls a model. |
| dbt integration | Run recon specs as part of a dbt project (for example after `dbt build`), with results as JUnit. |

## Later

| Item | Why it waits |
| ---- | ------------ |
| Glue views | A view is SQL for another engine; running it needs free-form SQL outside the allowlist. See `docs/reference.md`, Glue Views. |
| Windows drive-letter paths, PySpark 4.1, and real AWS | Windows runs on relative paths with a pinned community winutils (Hadoop 3.3.5) and PySpark 3.5. Drive letters stay refused by the colon rule, PySpark 4.1 (Hadoop 3.4.2) has no tested winutils, and no run against real AWS has been done from Windows. |
| Glue 4 / Spark 3.3 | PySpark 3.3 supports Python up to 3.10; the package needs 3.11+. |
| PySpark 4.0, 4.2+ | No Glue release on 4.0; no Iceberg runtime for 4.2+ yet. |
