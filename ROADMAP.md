# Roadmap

This file lists what is planned and what has shipped. It makes no performance or customer claims. A feature moves to Shipped only when it is on `main` with tests, and to Released only when a tagged version is on PyPI.

## 0.1.x

| Item | State |
| ---- | ----- |
| 0.1.0: six checks, CSV, Parquet, Iceberg, local and `s3://`, deterministic reports | Released on PyPI |
| 0.1.1: jar SHA-256 pins, action SHA pins, Python 3.11 to 3.13 CI | On `main` and tagged `v0.1.1`. Released on PyPI once the publish job is approved. |
| Schema check, Linux-only classifier, tests before publish | On `main` (pull request #12); ships in 0.2.0 |

## 0.2.0

This release is cut when the version-bump pull request merges, after every row below is on `main`.

| Item | State |
| ---- | ----- |
| Configurable `example_limit` and a full mismatch export (CSV or Parquet) | On `main` |
| Column rename map | On `main` |
| CSV options: delimiter, quote, escape, encoding | On `main` |
| Row filter (`where`) | On `main` |
| AWS Glue Data Catalog table reader | On `main`. Unpartitioned Iceberg, Parquet, and CSV tables; tested with moto. |
| JUnit XML report and a reusable GitHub Action | On `main` (pull request #16) |
| Configurable Spark master | On `main` (pull request #15) |
| Live AWS S3 and Glue acceptance harness | On `main` (pull request #21). A live result for 0.2.0 is in `docs/acceptance/aws-2026-12-03.md` (`ap-southeast-2`, all 8 cases as expected). |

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
