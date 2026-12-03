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

Cut when the 0.3.0 version-bump pull request merges, after every row below is on `main` and the owner AWS run and the Windows check are recorded. "Needs owner AWS run" means the feature is tested with moto or a stub only; real-AWS support is not claimed until a live run is recorded.

| Item | Pull request | State |
| ---- | ------------ | ----- |
| Maven Central HTTP 429 retries and a `warm-jars` CI job | #30 | On `main` |
| SECURITY.md, CONTRIBUTING.md, issue and PR templates, CODEOWNERS, Dependabot PySpark ignore | #31 to #35 | On `main` |
| Per-column normalize rules and numeric tolerance (`columns`) | #36 | Open |
| Multi-line quoted CSV fields (`csv.multiline`) | #37 | Open |
| Partitioned Glue tables with a pushed-down partition filter; Glue views documented as unsupported | #38 | Open. Needs owner AWS run. |
| AWS acceptance `--extended`: Parquet, Iceberg, partitioned Glue cases | #39 | Open (stacked on #38). Needs owner AWS run. |
| JDBC sources (Derby-tested) and Athena sources (stub-tested) | #40 | Open. Athena needs owner AWS run. |
| Spark standalone master (`spark://`) tested in CI | #41 | Open |
| macOS and Windows CI jobs on Java 17 | #42 | Open (draft until both jobs pass). Windows also has a manual check. |
| PySpark 4.1 (Glue 6.0) alongside 3.5 (Glue 5.0) | #43 | Open |
| Coverage floor in CI (88%, baseline 92%) | #44 | Open |

## Later

| Item | Why it waits |
| ---- | ------------ |
| Glue views | A view is SQL for another engine; running it needs free-form SQL outside the allowlist. See `docs/reference.md`, Glue Views. |
| macOS and Windows support | Not claimed until a CI job passes there. |
| Glue 4 / Spark 3.3 | PySpark 3.3 supports Python up to 3.10; the package needs 3.11+. |
| PySpark 4.0, 4.2+ | No Glue release on 4.0; no Iceberg runtime for 4.2+ yet. |
| Coverage floor in CI | Only after a baseline is measured in CI. |
| Glue 4 / Spark 3.3 and Spark 4 | The pin is `pyspark>=3.5,<3.6` to match Glue 5.0. Widening it needs a CI job on that line. |
| Athena or JDBC sources | Starting queries needs write permissions, which conflicts with the read-only rule. |
