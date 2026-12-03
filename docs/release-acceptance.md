# Release acceptance for 0.2.0

This is the gap audit for `qa-core-recon`, updated for 0.2.0. The 0.2.0 additions (example limit and export, rename, CSV options, row filter, Glue tables, schema check, Spark master, JUnit and the GitHub Action, the AWS acceptance script) are listed in `CHANGELOG.md` and the README; rows below that mention them were updated with each pull request. The audit first covered everything 0.1.0 shipped, plus the work from pull request #10: the Python 3.11, 3.12, and 3.13 CI matrix, commit-SHA pins on every GitHub Action, SHA-256 verification of the Maven jars before Spark starts, and the Python 3.13 symlink-loop message. Each row is either a behavior the README promises or a property this version needs in order to reconcile two datasets safely. **Shipped** means the code on this branch does that, and a test locks it. **Deferred** means it is not in 0.1.1. The reason is in the row. Nothing here is a measured runtime or a row count from a machine other than the committed demo fixture (`ROW_COUNT = 200` in `examples/demo/generate.py`).

The README Quick Start, the refusal summary, and `--help` were corrected so they match the rows below. The earlier Quick Start said every changed `txn_id` is listed. The tool lists at most `example_limit` examples (default 20); `export` writes every key. The earlier refusal summary said a non-unique key is `missing-key`. A duplicate key is a mismatch on `run`.

## Commands

| Item | v0.1 behavior | Decision |
| ---- | ------------- | -------- |
| `--version` | Prints `qa-core-recon 0.2.0` and exits 0. | Shipped. |
| `--help` | The program and `init`, `validate`, and `run` print the three exit codes and exit 0. | Shipped. `tests/test_cli.py`. |
| No command | Help goes to stderr and the process exits 2. | Shipped. `tests/test_cli.py`. |
| `init` | Writes the packaged template. Exits 2 when the file exists, the path is a directory, the parent is missing, or the write is denied. `--force` overwrites a file only. Never exits 1. | Shipped. |
| `validate` | Prints `spec ok` and exits 0, or one `refused:` or `qa-core-recon: error:` line and exits 2. | Shipped. |
| `validate --check-data` | Opens both datasets and runs the data-level refusals. It does not compare them. Different amounts still print `data ok`. | Shipped. |
| `run` | Prints `match` or `mismatch`. Exit 0 or 1. A refusal still writes both report files. A read error, a malformed spec, a bad `--out`, or a sum that does not fit `decimal(38, scale)` writes no report and exits 2. | Shipped. |
| Unexpected errors | One `qa-core-recon: error:` line, no traceback, exit 2. Exit 1 is only a real mismatch. | Shipped. |

## Checks

| Item | v0.1 behavior | Decision |
| ---- | ------------- | -------- |
| Order | Row count, amount sum, null keys, duplicate keys, key diff, changed columns, schema. A mismatch does not skip the later checks. | Shipped. |
| Row count | Totals, and one row per `group_by` value. A group missing on either side is a mismatch. A string group column is parsed into the other side's type (CSV text against a Parquet date, timestamp, integer, or decimal), with the compared-column rules. A string that does not parse stays its own group. | Shipped. `tests/test_key_diff.py` (`test_csv_group_text_*`). |
| Amount sum | Exact `decimal(38, scale)` per total and per group. Null amounts are left out. Two null sums match. Tolerance applies to each sum on its own, not to the key diff. | Shipped. |
| Null keys | Any null in a key column is a mismatch. The report gives both counts. Those rows are excluded from the key diff. | Shipped. `tests/test_run.py`, `tests/test_key_diff.py`. The demo rows have no null keys. |
| Duplicate keys | Any duplicated key value is a mismatch. The count is complete. Examples are the first 20 in sorted order, nulls first. | Shipped. The demo rows have no duplicate keys. |
| Key diff | Full outer join on the aligned key. Counts of missing, extra, and changed keys. Any count above zero is a mismatch. | Shipped. |
| Changed columns | For changed keys, each compared column has a count and up to `example_limit` examples (default 20) with source and target tokens. | Shipped. |
| Schema | Column names and types from the file or table schema, including columns not named in the spec. A column on only one side is a mismatch. A type or nullability change is a mismatch, except a string paired with a parsable typed column, which is listed as aligned and does not fail the check. Types are taken before amount columns are recast. A missing named column is still `unmapped-column`. | Shipped. `tests/test_schema.py`. |
| Row hash | SHA-256 of the amount, `group_by`, and `hash_columns` values, keys removed, names sorted. It is not its own check. An empty compared-column set cannot detect changes, and the report says so. | Shipped. |
| Example cap | `KEY_DIFF_EXAMPLE_LIMIT` and `DUPLICATE_EXAMPLE_LIMIT` are 20. The count is the full number. | Shipped. A spec flag for a different cap is deferred. The cap is what keeps a large mismatch from copying every key to the driver. |
| Demo key diff | Missing rows: count 40, first 20 ids `TXN000001` through `TXN000096` step 5. Extra rows: `TXN900001`, `TXN900002`, `TXN900003`. Changed rows: `TXN000001` through `TXN000005`. Sum mismatch: count 200, first 20 ids `TXN000001` through `TXN000020`. | Shipped. `tests/test_demo.py` compares `report.json` and `report.md` bytes and checks these ids. |

## Decimals

| Item | v0.1 behavior | Decision |
| ---- | ------------- | -------- |
| Scale | Each amount is `decimal(38, scale)` with `scale` from 0 through 38. A value that needs more digits is `inexact-amount`. It is not truncated. | Shipped. `tests/test_decimals.py`. |
| Text | ASCII only. Spaces and tabs around the number are allowed. A line break or a Unicode space is `inexact-amount`. `1_000` and non-ASCII digits are refused. | Shipped. |
| Equivalent spellings | `100` and `1e2` are the same value. Trailing zeros that do not change the value are exact. Extra non-zero fractional digits are refused. | Shipped. |
| Cast | `half-even` and `half-up` round a Parquet or Iceberg float or double only. CSV text, integers, and decimals are not rounded. `NaN` and infinities stay `inexact-amount`. | Shipped. |
| Sum overflow | The sum is an exact decimal fold, not Spark's decimal sum. A total or group sum that does not fit `decimal(38, scale)` is a read error, exit 2, and no report is written. | Shipped. `tests/test_run.py`. |
| Tolerance | A quoted string. A YAML float or integer is a malformed spec. Above zero requires a non-blank reason. | Shipped. |

## Readers

| Item | v0.1 behavior | Decision |
| ---- | ------------- | -------- |
| CSV, Parquet, Iceberg | Local files and `s3://` paths. `s3://` is opened as `s3a://`. The spec text stays `s3://`. | Shipped. `tests/test_readers.py`, `tests/test_iceberg.py`, `tests/test_s3.py`. |
| CSV details | Header schema, `inferSchema` off, `FAILFAST`, marker files skipped, part-file headers must match, a leading UTF-8 BOM is stripped. | Shipped. |
| Multi-line CSV | A field that spans lines is a read error. | Deferred. The README says multi-line CSV is not supported. |
| Iceberg catalog | Hadoop catalog only. `table` is `namespace.table`. Metadata names, `changes`, `branch_*`, and `tag_*` are rejected. Optional `snapshot_id`. | Shipped. |
| Glue Data Catalog | `format: glue` resolves an unpartitioned table through `glue:GetTable` to Iceberg, Parquet, or CSV on `s3://`. | In review (v0.2). Tested with moto. Views and partitioned tables are read errors. |
| Full read | Readers do not sample or limit. `sampled: true` is `sample-only` before Spark starts. | Shipped. |
| Column names | Case sensitive. Source and target use the same names. | Shipped. A rename map is deferred. The README describes an identity mapping. |

## Reports

| Item | v0.1 behavior | Decision |
| ---- | ------------- | -------- |
| `report.json` | UTF-8, sorted keys, indent 2, one trailing newline. No timestamp. `spec_sha256` is the SHA-256 of the spec file bytes. | Shipped. |
| `report.md` | Title Case headings. Dataset text is a code span. Backticks, line breaks, and `|` cannot break the line. | Shipped. |
| Same inputs | Two runs write the same bytes. | Shipped. |
| Output directory | Local only. `s3://` is rejected. Overlap with a dataset path is rejected. A non-empty directory needs `--force`. Publish uses temp names and renames into place. | Shipped. |
| Refused report | Status `refused`, the refusal list, null row counts, and no checks. | Shipped. |

## Large data

| Item | v0.1 behavior | Decision |
| ---- | ------------- | -------- |
| Session | `local[1]`, one shuffle partition, UTC, UI off, driver bound to `127.0.0.1`. | Shipped. Cluster or Glue-job execution is deferred. One thread is what makes the report independent of partition order. |
| What returns to the driver | Amount sums are folded in Spark. One state comes back when there is no `group_by`. One row per group comes back when `group_by` is set. Key-diff and duplicate-key examples are limited to 20. Counts are complete. | Shipped. |
| Key-diff memory | The join is cached as one row per distinct key (the hash and the compared tokens), then unpersisted. A very large key set still needs memory for that cache on the single local executor. | Accepted for 0.1.1. The README already says the session is `local[1]`. Spilling that cache, or running on a cluster, is deferred with cluster mode. |
| High-cardinality `group_by` | Every group is listed, including groups that exist on only one side. Grouping by a unique column pulls one result row per data row. | Accepted for 0.1.1. Dropping groups would hide a missing group. The README says every group is listed. |

## Security

| Item | v0.1 behavior | Decision |
| ---- | ------------- | -------- |
| Allowlist | Whole path components, before any open. An `s3://` path matches only an `s3://` entry. `.` and `..` are folded. The filesystem root and an empty allowlist path are a malformed spec. | Shipped. |
| Globs and colon paths | `* ? [ ] { } \` in a path segment are rejected. A local segment that contains a colon is rejected, including after `..` is folded. | Shipped. |
| Credentials | The spec has no key or secret. Hadoop settings do not copy them in. If Hadoop copies one into its configuration, it is removed before the call returns. Error text does not include a stack trace. | Shipped. `tests/test_s3.py`. |
| Symlinks | The allowlist uses the path text and does not resolve symlinks. A symlink loop is a read error, not a missing path. On Python 3.13, `Path.resolve` does not raise for the cycle, so the tool checks the resolved path and keeps the message `Symlink loop from ...`. | Accepted for 0.1.1. Following links would change the path-text contract the allowlist tests lock. A link placed inside an allowed directory is the operator's file. The 3.13 loop message is shipped. `tests/test_readers.py`, `tests/test_run.py`. |
| Iceberg identifiers | Each part is a letter or underscore, then letters, digits, and underscores, so the catalog cannot turn the name into a directory outside the warehouse. | Shipped. |
| Maven jars | Iceberg `1.7.1`, `hadoop-aws` `3.3.4`, and `aws-java-sdk-bundle` `1.12.262`, downloaded only when the spec needs them. Each jar is hashed before Spark starts. The SHA-256 must match the pin in `src/qa_core_recon/spark.py`. A mismatch or a failed download is a read error and exits 2. A warm cache is hashed again and does not use the network. | Shipped. `tests/test_jar_cache.py`, `tests/test_session.py`. |
| Publish action | `pypa/gh-action-pypi-publish` at a pinned commit SHA. Trusted Publisher, `id-token: write` on the publish job only, no API token, `skip-existing: true`. The Publish workflow runs a Python 3.11 / Java 17 test job and needs it before it uploads. | Shipped. `tests/test_workflows.py`. The workflow does not run on a pull request. |
| Real AWS | Reads are implemented. Tests use moto on `127.0.0.1` and do not call AWS. | Pending a live check. There is no code path that is moto-only. No live AWS run has been recorded. See Live AWS acceptance below; `scripts/aws_acceptance.py` and `docs/aws-acceptance.md` run and record it. |

## Release metadata

| Item | v0.1 behavior | Decision |
| ---- | ------------- | -------- |
| Version | `0.2.0` in `src/qa_core_recon/__init__.py`. Hatch reads it. `requires-python` is `>=3.11`. Classifiers include Python 3.11, 3.12, and 3.13. | Shipped. |
| Operating system | The classifier is `Operating System :: POSIX :: Linux`. CI and the README name Linux (Ubuntu). | Shipped. macOS and Windows are not claimed. |
| Dependabot | `.github/dependabot.yml` watches `github-actions` and `pip` weekly. | Shipped. Secret scanning and Dependabot security updates in the GitHub repository settings are still off; those need the owner. |
| License and owners | MIT, copyright SprintSynergy. Authors `SprintSynergy <usman@sprintsynergy.com>`. Project URLs use `https://github.com/sprintsynergyio/qa-core-recon`. | Shipped. |
| Package contents | The wheel has the template and no dataset files. The sdist may include the small demo CSV files and no Parquet or Iceberg files. | Shipped. `scripts/check_distributions.py`, run in CI. |
| CI | Python 3.11, 3.12, and 3.13 with Java 17. The check names are `test (3.11)`, `test (3.12)`, and `test (3.13)`. `fail-fast` is off. Ruff, pytest, build, twine, and the distribution check. Publish still builds on Python 3.11. | Shipped. `.github/workflows/ci.yml`. |
| PyPI | `.github/workflows/publish.yml` publishes on a GitHub release or a `v*` tag. | The workflow is in the repo. Publishing is the owner's step in `RELEASING.md`. This pull request does not tag and does not upload. |

## What 0.2.0 does not add

These were considered and left out on purpose.

| Item | Why it waits |
| ---- | ------------ |
| Configurable duplicate policy | Any duplicate is a mismatch. The smallest row hash only chooses which copy is compared. A spec rule that accepts duplicates would let a run pass while two rows share a key. |
| Partitioned Glue tables, multi-line CSV, cluster execution | Named above. Each one changes a contract the README already states. |


## Live AWS acceptance (pending)

This section does not record a live AWS result. On 2026-11-30 the development box had no AWS access key, secret, session token, profile, region, or `~/.aws/credentials` file. No live bucket was opened, and nothing here should be read as a passed AWS run.

S3 reads are implemented and covered by moto tests (`tests/test_s3.py`). A first live check still has to be run by the owner against a sandbox account, then recorded in this file.

### What the owner must provide

Do not send access keys, secret keys, session tokens, or other credentials in chat or in this repository. Run the commands on a machine you control, or export the credential as an environment variable there.

1. A sandbox AWS account, not a production account.
2. One S3 bucket reserved for this test, and an optional key prefix (for example `qa-core-recon/acceptance/`).
3. The AWS region of that bucket.
4. A read-only IAM user or role that can `s3:ListBucket` on that bucket (limited to the prefix if you use one) and `s3:GetObject` on keys under that prefix. No write, delete, or access to other buckets is required for the check itself. Uploading the demo files once can be done with a separate, short-lived write grant, or by you copying the files in before the read-only run.
5. How you will authenticate on the machine that runs the check: an IAM role, or an access key that never leaves that machine. Set `AWS_REGION` (or `AWS_DEFAULT_REGION`) and the usual AWS credential chain. The spec must not contain a key or a secret.
6. After the run, the exit codes and a copy of `report.json` / `report.md` (or a short confirmation that they matched the committed demo reports). Those are what get recorded here. Still do not send the credentials.

A Glue Data Catalog table is not required for this first check. `format: glue` is tested with moto only. The live check is an `s3://` path against a real bucket.

### Procedure

Use the committed demo CSV files from `examples/demo/data/match` (200 rows, fixed generator seed). Keep the allowlist limited to that bucket and prefix.

1. Create or choose the sandbox bucket and prefix in the region you named.
2. Upload `examples/demo/data/match/source.csv` and `examples/demo/data/match/target.csv` to that prefix. You can do this with the AWS console or the AWS CLI on your machine.
3. Write a spec that matches `examples/demo/specs/s3.yaml`, with `source.path` and `target.path` set to the `s3://` URIs you uploaded, and `allowlist` set to the bucket (and prefix if you use one). Do not add credentials to the spec.
4. On your machine, with Python 3.11 or later, Java 17, and `qa-core-recon` installed from this branch or from the published package once this work is released:

```bash
export AWS_REGION="<the region>"
# Use the credential chain you chose. Do not put keys in the spec.
qa-core-recon validate --spec /path/to/live-s3.yaml --check-data
qa-core-recon run --spec /path/to/live-s3.yaml --out /tmp/qa-core-recon-live-s3
```

5. `validate --check-data` should print `data ok` and exit 0. `run` should print `match` and exit 0. The reports should show the same row counts and check results as `examples/demo/expected/s3`, except `spec_sha256` and the package version, which follow the spec file and the installed version.
6. Send back the exit codes and the two report files, or a confirmation that they matched, so this section can be updated. Until that happens, the live check stays pending.

A missing bucket, a denied object, or a region mismatch is a read error, exit 2, and no report is written. That is not a recorded pass.

