# qa-core-recon reference

This is the detailed contract for install-from-source, commands, checks, reports, readers, and the spec file. For the short overview, PyPI install, and recorded results, see the [README](../README.md).

## Quick Start

The demo uses a made-up payments dataset of a few hundred rows. From the repository root, install the package, generate the CSV files, run the matching spec, and read the report.

### Install

Requires Python 3.11, 3.12, or 3.13, and Java 17, on Linux or macOS. CI runs on Ubuntu, macOS, and Windows. Windows needs extra setup and relative spec paths; see [Windows](#windows).

```bash
python3.11 -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"
```

### Generate

```bash
python examples/demo/generate.py
```

The generator uses the Python standard library and a fixed seed. Every run writes the same bytes. The files under `examples/demo/data/` are that output.

### Run

```bash
qa-core-recon run --spec examples/demo/specs/match.yaml --out /tmp/qa-core-recon-match
```

The command prints `match` and exits 0. `report.json` and `report.md` are in `/tmp/qa-core-recon-match`.

These specs exit 1. Each key-diff list holds at most 20 examples, the default `example_limit`. The count in the report is the full number. Set `example_limit` or `export` to see more; see Example Limit And Mismatch Export.

- `examples/demo/specs/missing-rows.yaml` drops every target row dated 2024-03-01. The row count, the amount sum, and the key diff all differ. Forty `txn_id` values are missing. The report lists the first 20, from `TXN000001` through `TXN000096` in steps of 5.
- `examples/demo/specs/extra-rows.yaml` adds three target rows on 2024-03-06. The row count, the amount sum, and the key diff all differ. The report lists `TXN900001`, `TXN900002`, and `TXN900003`.
- `examples/demo/specs/changed-rows.yaml` keeps every `txn_id` and changes the amount and `txn_type` on `TXN000001` through `TXN000005`. The row count matches. The amount sum, the key diff, and the changed-column check differ. The report lists those five `txn_id` values.
- `examples/demo/specs/sum-mismatch.yaml` adds 0.50 to every target amount. The row count matches. The amount sum, the key diff, and the changed-column check differ. All 200 keys are changed. The report lists the first 20, `TXN000001` through `TXN000020`.

`examples/demo/specs/iceberg.yaml` compares the matching CSV with an Iceberg table of the same rows. `examples/demo/specs/s3.yaml` reads that same pair from `s3://demo-bucket`. The tests build the Iceberg table and upload the CSV files to moto. The commands above use the local match spec.

### Read The Report

```bash
cat /tmp/qa-core-recon-match/report.md
```

`report.json` is the same result as canonical JSON: sorted keys, indent 2, and one trailing newline. Headings in `report.md` are Title Case. The files have no timestamp. `spec_sha256` is the SHA-256 of the spec file you passed. Difference cases list missing, extra, and changed `txn_id` values under the key diff and the changed-column check. Each of those lists stops at `example_limit` examples, 20 by default. The count next to the list is the full number. `export` writes every row to `mismatches/`.

## Install From Source

Requires Python 3.11, 3.12, or 3.13, and Java 17, on Linux or macOS. Java 17 is the runtime AWS Glue 5.0 and 6.0 use. The commands below use Python 3.11. Python 3.12 and 3.13 work the same way. CI runs on Ubuntu, macOS, and Windows. Windows needs extra setup and relative spec paths; see [Windows](#windows).

```bash
git clone https://github.com/sprintsynergyio/qa-core-recon.git
cd qa-core-recon
python3.11 -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"
```

PySpark 3.5 (the Spark line in AWS Glue 5.0) and PySpark 4.1 (the line in AWS Glue 6.0) are supported: the requirement is `pyspark>=3.5,!=4.0.*,<4.2`. The default install picks the newest allowed release, 4.1.x; `pip install "qa-core-recon" "pyspark>=3.5,<3.6"` keeps 3.5. The jar pins follow the installed PySpark (see Spark Lines). CI runs the full suite on both lines. Any other PySpark version stops the session with `PySpark <version> is not supported; install PySpark 3.5.x or 4.1.x`, exit 2. `init` and plain `validate` do not start a JVM. `validate --check-data` and `run` do. `run` skips the JVM when a spec-level refusal or `sample-only` stops the command first.

A spec that uses Iceberg also needs the Iceberg Spark runtime, and a spec that uses an `s3://` path also needs `hadoop-aws` and the AWS SDK bundle it was built against. The coordinates depend on the PySpark line; see Spark Lines. See Jar Verification for the cache, the SHA-256 check, and how to update a pin. A CSV or Parquet spec on local disk does not download these jars.

## Windows

CI proves this on `windows-latest` with Python 3.12, Temurin 17, and PySpark 3.5. On `main` at `f2157ed` (Actions run 47784866137, 2026-12-07) the Windows job reported 871 passed and 36 skipped (`tests/windows_skip.txt` lists the named skips), after the demo smoke check. Run these in PowerShell from a source checkout.

1. Install Python 3.12 and Java 17, and set `JAVA_HOME` to the JDK folder:

   ```powershell
   winget install --id Python.Python.3.12 -e
   winget install --id EclipseAdoptium.Temurin.17.JDK -e
   ```

2. Install the Microsoft Visual C++ 2010 x64 runtime. `winutils.exe` and `hadoop.dll` import `MSVCR100.dll`; without it every Hadoop call exits with 0xC0000135 and Spark cannot write files. CI installs it with the Chocolatey package `vcredist2010`; `winget` carries the same runtime:

   ```powershell
   winget install --id Microsoft.VCRedist.2010.x64 -e
   ```

3. Install the package and the Hadoop helper files. `scripts/install_winutils.py` downloads `winutils.exe` and `hadoop.dll` for Hadoop 3.3.5 from a pinned commit of github.com/cdarlint/winutils, checks the SHA-256 of each, and writes nothing if either differs. Apache does not publish these files. The build is the nearest to the Hadoop 3.3.4 that PySpark 3.5 bundles.

   Use `python -m pip`, and pin the PySpark 3.5 line. The package requirement is `pyspark>=3.5,!=4.0.*,<4.2`, so a plain install takes the newest allowed release, which is 4.1.x. On 2026-12-07 that resolve was PySpark 4.1.4. Windows CI does not run 4.1. It installs `pyspark>=3.5,<4` and checks that the version starts with `3.5.`. Any 3.5.x release meets that check. A pin of one patch, such as 3.5.10, is not required. 3.5.10 is only what `pyspark==3.5.*` resolved to on the machine in [the 2026-12-07 check](acceptance/windows-2026-12-07.md).

   ```powershell
   python -m venv .venv
   .venv\Scripts\Activate.ps1
   python -m pip install -e ".[dev]" "pyspark>=3.5,<4"
   python scripts\install_winutils.py
   ```

   From PyPI, the same pin is `python -m pip install "qa-core-recon" "pyspark>=3.5,<4"`.

   On some locked-down machines an Application Control policy blocks the console-script launchers a venv writes under `Scripts`, including `pip.exe` and `qa-core-recon.exe`. PowerShell then reports `An Application Control policy has blocked this file`. Leave the policy as it is. `python -m pip` and `python -m qa_core_recon` run the same programs through `python.exe`, which that check was allowed to start. They do not launch the blocked files. `python scripts\install_winutils.py` and `python scripts\platform_smoke.py` are the same kind of command. The 2026-12-07 check recorded this on Windows 11 with qa-core-recon 0.3.0 (`cd5276a`); see [windows-2026-12-07.md](acceptance/windows-2026-12-07.md).

4. Set `HADOOP_HOME` and `PATH` as the script prints (`setx HADOOP_HOME "..."` and `setx PATH "...\bin;%PATH%"`), then open a new PowerShell window. `python scripts\install_winutils.py --check` verifies an existing install.

5. Check the setup with the module entry point:

   ```powershell
   python -m qa_core_recon --version
   python scripts\platform_smoke.py
   ```

   `platform_smoke.py` calls `python -m qa_core_recon` for each demo spec and ends with `all demo cases as expected`. `pytest -q` stops at start-up with a message if `winutils.exe` is not found under `HADOOP_HOME`. `tests/test_cli.py::test_version_via_python_m` runs `python -m qa_core_recon --version` and is not listed in `tests/windows_skip.txt`, so the Linux, macOS, and Windows jobs all run it.

Limits on Windows:

- A spec path with a drive letter (`C:/data/a.csv`) is refused by the colon rule in spec validation, which also blocks `file:` URIs. Name local data by a path relative to the working directory, on the same drive, or use `s3://`.
- Only PySpark 3.5 with the Hadoop 3.3.5 winutils build is tested. PySpark 4.1 bundles Hadoop 3.4.2 and has not been run on Windows. Install `pyspark>=3.5,<4` on Windows so pip does not select 4.1.
- The skipped tests compare an absolute path in an error message, need a symlink or POSIX file permissions, call `time.tzset`, or check an OS error message. The behaviour they cover is therefore unproven on Windows. The Windows job on `main` at `f2157ed` (2026-12-07, Actions run 47784866137) recorded 871 passed and 36 skipped.
- S3 and Glue were tested against moto only. A run against real AWS from Windows has not been done.
- The JVM keeps the session folder open until it exits, so a run can leave `qa-core-recon-*` in the temp folder for a few seconds. It is removed at exit.
- If Spark does not start within 60 seconds, the process kills that JVM and tries once more. A second failure is reported as a session start error (`timed out after 60s` or the underlying `JavaSparkContext` error). A `taskkill` "process not found" line after a failed start is suppressed.


## Jar Verification

Iceberg, Delta Lake, and S3 need jars from Maven Central. The tool downloads a jar only when the spec needs it and the jar is not already in the Ivy cache (`~/.cache/qa-core-recon/ivy`, or `QA_CORE_RECON_IVY`). Each download goes to its own temp file in that cache, is synced to disk, and is hashed. The temp file is moved into place only when the SHA-256 matches the pin in `src/qa_core_recon/spark.py`. A failed download deletes that temp file and does not delete a jar that is already in the cache. A warm cache is hashed again and does not use the network.

The connect timeout is 10 seconds (`JAR_DOWNLOAD_CONNECT_TIMEOUT_SECONDS`). If the body sends no bytes for 30 seconds (`JAR_DOWNLOAD_STALL_TIMEOUT_SECONDS`), the download fails. If fewer than 64 KiB arrive in any 60 second stretch (`JAR_DOWNLOAD_MIN_SPEED_BYTES` and `JAR_DOWNLOAD_MIN_SPEED_WINDOW_SECONDS`), the download fails. A steady 0.5 MB/s link stays above that rate. There is no short cap on the total time, so a slow link can finish the AWS SDK jar. The body is read in 64 KiB pieces (`JAR_DOWNLOAD_CHUNK_BYTES`), and the stall and the speed are checked after each piece. A download that is still receiving data updates its temp file's timestamp. Every run, including one that reuses a cached jar, deletes a leftover temp file for that jar when the timestamp is older than the stall timeout. A temp file for a different jar is left alone, and a live download is left alone.

Maven Central answers HTTP 429 when many requests come from one address, as on shared CI runners. An HTTP 429, 500, 502, 503, or 504 answer is retried, up to 5 attempts in all (`JAR_DOWNLOAD_ATTEMPTS`). The waits are 2, 4, 8, and 16 seconds, or the number of seconds in the server's `Retry-After` header, and no wait is longer than 60 seconds (`JAR_DOWNLOAD_MAX_WAIT_SECONDS`). The temp file is emptied before each new attempt and is kept fresh during the wait, so a parallel run does not sweep it. The SHA-256 check runs on the bytes of the final attempt, as before. Any other HTTP status, a timeout, and a hash mismatch are not retried. `python scripts/warm_jars.py` downloads and verifies every pinned jar into the cache; CI runs it once in the `warm-jars` job, and the test jobs restore that cache.

A verified jar is passed to Spark as a local path (`spark.jars`).

### Spark Lines

| PySpark | AWS Glue | Iceberg runtime | S3 jars | S3A credentials provider |
| ------- | -------- | --------------- | ------- | ------------------------ |
| 3.5.x | 5.0 (Spark 3.5.4, Scala 2.12) | `org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.7.1` | `org.apache.hadoop:hadoop-aws:3.3.4`, `com.amazonaws:aws-java-sdk-bundle:1.12.262` | `com.amazonaws.auth.DefaultAWSCredentialsProviderChain` |
| 4.1.x | 6.0 (Spark 4.1.1, Scala 2.13) | `org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.11.0` | `org.apache.hadoop:hadoop-aws:3.4.2`, `software.amazon.awssdk:bundle:2.29.52` | `software.amazon.awssdk.auth.credentials.DefaultCredentialsProvider` |

PySpark 3.5 ships Hadoop 3.3.4, built against AWS SDK v1 bundle 1.12.262. PySpark 4.1 ships Hadoop 3.4.2, whose `hadoop-project` POM sets AWS SDK v2 2.29.52. The Glue versions and Iceberg releases come from the AWS Glue versions page (Glue 5.0: Iceberg 1.7.1; Glue 6.0: Iceberg 1.11.0). Each SHA-256 was computed from the Maven Central bytes and checked against Central's `.sha1` (and `.sha256` for the Iceberg runtimes). The PySpark 4.1 SDK bundle is about 640 MB, so the first S3 run on 4.1 downloads that much once into the cache.

Delta Lake jars: `io.delta:delta-spark_2.12:3.3.2` and `io.delta:delta-storage:3.3.2` on PySpark 3.5 (Delta 3.3 is built for Spark 3.5), and `io.delta:delta-spark_4.1_2.13:4.4.1` and `io.delta:delta-storage:4.4.1` on PySpark 4.1. Delta 4.1.0 does not work with Spark 4.1.2 and later, so the 4.1 line pins 4.4.1, which the test suite runs against (locally on PySpark 4.1.4). Each SHA-256 was checked against Central's `.sha1`.

On both lines the session sets `spark.sql.ansi.enabled=false`. Spark 4 turns ANSI mode on by default, and the checks rely on a failed cast being null, as on 3.5. On 4.1 a `snapshot_id` is passed to Iceberg as `versionAsOf`, because Iceberg 1.11 on Spark 4 rejects the `snapshot-id` read option.

PySpark 4.0 is excluded: there is no AWS Glue release on Spark 4.0, and supporting it would add a third set of pins without a Glue runtime to match. PySpark 4.2 and later wait for an Iceberg runtime built for them (Maven Central has `iceberg-spark-runtime` for Spark 4.0 and 4.1 only).

AWS Glue 4.0 (Spark 3.3) is not supported. PySpark 3.3 supports Python 3.7 to 3.10, and qa-core-recon needs Python 3.11 or later, so the two cannot be installed together; a Glue 4.0 job's output can still be checked by this tool on 3.5 or 4.1, because the check reads the files and tables, not the job.

A hash mismatch names the jar, the cache path, the expected SHA-256, and the actual SHA-256. A download that fails names the jar, the URL, the cache path, and the cause. A cache that cannot be written names the cache path and says to choose a writable directory or set `QA_CORE_RECON_IVY`. These are read errors, exit 2. Spark does not start, so nothing runs on an unverified jar.

### Update A Jar Pin

1. Change the version in the matching `PinnedJar` of the line in `src/qa_core_recon/spark.py` (`SPARK_35` or `SPARK_41`).
2. Download the jar from Maven Central, and download the `.sha1` file published next to it.
3. Compute the SHA-256 of the jar. Compute the SHA-1 of the same bytes and confirm it matches the published `.sha1` file. The Iceberg runtime also has a `.sha256` file on Maven Central. Confirm that file matches the SHA-256 you computed.
4. Put the SHA-256 in that pin, and change the cache key in `.github/workflows/ci.yml` so CI warms the new jar.
5. Run the tests. `test_each_spark_line_pins_the_glue_versions` names every coordinate, so it must change with the pin.

## Commands

Print the version:

```bash
qa-core-recon --version
```

Write a commented spec template to `recon.yaml`, or to another file with `--path`:

```bash
qa-core-recon init [--path recon.yaml] [--force]
```

If the file already exists, `init` leaves it untouched and exits with code 2. Pass `--force` to overwrite that file.

If the path is an existing directory, the parent directory is missing, or the write is denied, `init` prints one `qa-core-recon: error:` line to stderr and exits with code 2. `--force` only overwrites an existing file, so those messages leave it out. `init` never exits with code 1.

Check that a spec file loads, validates, and passes the spec-level refusals:

```bash
qa-core-recon validate --spec recon.yaml
```

A usable spec prints `spec ok` and exits with code 0.

Also open both datasets and run the data-level refusals:

```bash
qa-core-recon validate --spec recon.yaml --check-data
```

When those checks pass, the command prints `data ok` and exits with code 0. It does not compare the two datasets, so different amounts on the two sides still print `data ok`. `run` compares counts, sums, and keys and writes a report.

A refusal prints `refused: <code>: <message>` to stderr and exits with code 2. A malformed spec prints `qa-core-recon: error: <message>` to stderr and exits with code 2. A dataset that cannot be opened prints `qa-core-recon: error: <message>` to stderr and exits with code 2. That includes a missing file, a missing S3 bucket or key, access denied, and an S3 endpoint that cannot be reached.

## Run

Compare the source and the target and write a report:

```bash
qa-core-recon run --spec recon.yaml --out out
```

The command prints `match` or `mismatch` on stdout. A refusal prints the same `refused:` line as `validate` and still writes both report files, with status `refused`. A read error, a malformed spec, an unusable `--out`, and a sum that does not fit `decimal(38, scale)` print `qa-core-recon: error:` and write no report file.

`--out` is a local directory. It is created when it is missing. It is not checked against the allowlist. `s3://` is rejected. It must not equal a local source or target path, sit inside one, or contain one, or the next read can pick up `report.json` as a data file. If the directory already contains any file, the command exits 2 and writes nothing, unless you pass `--force`. A leftover `.report.json.<pid>.tmp` or `.report.md.<pid>.tmp` file from a crashed publish is removed and does not count as content. Other names, and symlinks, are left in place. After the spec loads and the output path is accepted, any previous `report.json` and `report.md` are removed, so a read error does not leave the old report in place. A malformed spec, or an output path that overlaps a dataset, leaves that directory as it was. `--force` still leaves every other file alone. Both report files are written to temporary names in that directory and then renamed into place. If either rename fails, both report files are removed.

Nothing in pass or fail calls a model. Two runs on the same inputs write byte-identical files. The report has no timestamp. It does not add a path of its own. `spec_sha256` is the SHA-256 of the spec file bytes.

| Code | Result |
| ---- | ------ |
| 0 | Every check matched. |
| 1 | At least one check did not match. |
| 2 | The run was refused, or a dataset or the output directory could not be used. |

### Example Spec

```yaml
version: 1
source:
  path: ./data/raw/payments.csv
  format: csv
target:
  path: ./data/curated/payments
  format: parquet
keys: [txn_id]
amounts:
  - column: amount
    scale: 2
group_by: [day]
hash_columns: [note]
tolerance:
  value: "0"
  reason: ""
sampled: false
allowlist: ["./data"]
```

`tolerance.value` stays a quoted string. A value above zero needs a reason. That rule is the same one `validate` already enforces. `run` then uses the value as an exact decimal limit on amount sums.

### Example Limit And Mismatch Export

Two optional top-level keys control how many mismatches you see.

```yaml
example_limit: 200      # 1 to 10000, default 20
export:
  format: csv           # csv or parquet
```

`example_limit` is the number of examples kept in each list in `report.json` and `report.md`: duplicate keys on each side, missing, extra, and changed keys, and each changed column. The counts are always the full numbers. A value outside 1 to 10000, a boolean, or a string is a malformed spec. A large limit makes a large report, so use `export` when you need every row.

`export` writes every mismatch, not only the examples, to `<out>/mismatches/`:

| File | One row per | Columns |
| ---- | ----------- | ------- |
| `missing.csv` | key in the source and not in the target | the spec keys, source values |
| `extra.csv` | key in the target and not in the source | the spec keys, target values |
| `changed.csv` | changed key and column | the spec keys (source values), `column`, `source_value`, `target_value` |

With `format: parquet` the names end in `.parquet`. Rows follow the key-diff rules: null keys are excluded, and a duplicated key is compared once, through its smallest row hash. Rows are sorted by key with nulls first (the target key for `extra`), then by column name. The three files are always written, so a match leaves header-only CSV files or empty Parquet files. CSV is UTF-8 with a header row and LF line ends. A field with a comma, a quote, or a line break is quoted, and a quote is doubled. A null is an empty field. `source_value` and `target_value` are Spark's string form of the compared value. Timestamps use the same UTC text as the report. A float or a binary value can be spelled differently than in `report.json`.

`report.json` adds `export` to the key-diff details, with the directory, the format, and each file's name and row count. `report.md` lists the same files. A refused run writes no export. `--force` replaces the three files from an earlier export, removes the other format's files, and leaves anything else in `mismatches/` alone. A run without `export` removes an earlier export. The files are written through Spark on the machine that runs the command.

### CSV Options

A CSV source or target can set how fields are split:

```yaml
source:
  path: ./data/raw/payments.csv
  format: csv
  csv:
    delimiter: ";"       # one character, default ","
    quote: '"'           # one character, default '"'
    escape: '"'          # one character, default "\\"
    encoding: ISO-8859-1 # UTF-8 (default), ISO-8859-1, windows-1252, or US-ASCII
    multiline: true      # quoted fields may hold line breaks, default false
```

Each option applies to the header and to every row, on local disk and on `s3://`. The defaults are the 0.1 behaviour, so a spec without `csv` reads exactly as before. Spark's default escape is a backslash, so a doubled quote (`"say ""hi"""`) is only read as one quote when `escape` is set to `"`. A delimiter, quote, or escape that is not exactly one character or is a line break, a delimiter equal to the quote or the escape, another encoding, or `csv` on a Parquet or Iceberg dataset is a malformed spec. `latin1`, `utf8`, and `cp1252` are accepted as aliases. A file that does not decode in the chosen encoding is a read error. `multiline` is a YAML boolean, default `false`. With `multiline: true`, a field inside quotes may hold LF or CRLF line breaks, and the break is kept in the value, so a changed line inside a field is a changed column. The header must still be one line. A line break outside quotes still ends the row, so a short row is still a read error. Without `multiline`, any field that spans lines is a read error, as in 0.2. Glue CSV tables do not set it.

### Row Filter

`where` limits both sides to the same rows, for example one partition:

```yaml
where:
  - column: txn_date
    op: ">="
    value: "2024-03-01"
  - column: status
    op: in
    value: [settled, refunded]
```

Each item has a `column`, an `op`, and usually a `value`. The operators are `=`, `!=`, `<`, `<=`, `>`, `>=`, `in`, `not_in` (a non-empty list of at most 1000 values), `is_null`, and `not_null` (no value). Values are strings, integers, or booleans. A float or a null value is a malformed spec, and so is any other key. There is no free-form SQL. All items must hold (AND). The filter runs on both sides after the rename, so it uses source names, and before every refusal and check, so the counts, sums, key diff, and exports only see the kept rows. A null cell fails every operator except `is_null`. Spark compares the column with the literal, so a string such as `"2024-03-01"` is cast to a date or a number column's type. A filter column that is missing is `unmapped-column`. `report.json` lists the filter under the row-count details as `where`, and `report.md` states it above the row counts.

### Column Rename Map

When the job renames columns, map each source name to its target name:

```yaml
rename:
  txn_id: transaction_id   # source name: target name
  amount: amount_usd
```

Every other part of the spec (`keys`, `amounts`, `group_by`, `hash_columns`) keeps the source names. The target is renamed right after it is opened, before any refusal or check, by `validate --check-data` and by `run`. All names change at once, so a swap (`a: b` and `b: a`) works. A rename key or value that is empty or not a string, a column mapped to its own name, or two source names mapped to one target name is a malformed spec. A mapped target column that is missing is `unmapped-column`. So is a rename onto a name the target already has and does not rename away. The schema check compares columns by source name and lists the map under `renamed` in `report.json`. `report.md` lists each pair as "target as source". Examples and exports use the source names.

### Column Rules

`columns` sets per-column rules. Comparison stays exact unless a column is listed here.

```yaml
columns:
  name_orig:
    normalize: [trim, lower]
  fx_rate:
    tolerance:
      absolute: "0.0001"
      relative: "0.000001"
      reason: "the job rounds FX rates through a double"
```

`normalize` is a non-empty list of `trim`, `collapse_spaces`, `lower`, `upper`, and `empty_as_null`. The steps always run in that order, whatever order the spec lists them. `trim` removes leading and trailing ASCII whitespace (space, tab, line breaks, vertical tab, form feed). `collapse_spaces` turns each run of that whitespace into one space. `lower` and `upper` change case and cannot both be set. `empty_as_null` turns an empty string into null, after the other steps, so a cell of only spaces with `trim` also becomes null. A null stays null. Normalize applies to both sides after the rename and before `where`, so filters, keys, groups, the row hash, examples, and exports all see the normalized text. It may name a key, `group_by`, `hash_columns`, or `where` column, but not an amount column. A column that is not a string on either side is a read error, exit 2.

`tolerance` needs `absolute`, `relative`, or both, each a quoted decimal string of zero or greater (`relative` below 1), and a `reason`. A YAML float is a malformed spec. A value above zero with an empty reason is the `tolerance-without-reason` refusal. The column must be in `hash_columns` and must not be a key or `group_by` column, which are matched exactly. Amount columns keep their exact decimal rules and take no tolerance. A tolerance column is taken out of the row hash. A pair passes when its tokens are equal (so two nulls, two NaNs, or the same infinity pass), or when both sides are finite numbers and `|source - target| <= absolute` or `|source - target| <= relative * max(|source|, |target|)`. Values are compared as IEEE doubles, so a limit finer than double precision for the values is not meaningful. A string side is read as a number with Spark's `try_cast`; text that is not a number, a null on one side, NaN, or an infinity is outside the tolerance unless both tokens are equal. A pair outside the tolerance counts as a changed row and a changed column, and is exported like any other change. Because the numbers are compared, a double next to a decimal is not a key-diff type mismatch for a tolerance column; the schema check still reports the type change.

`report.json` lists the rules under the changed-columns details as `column_rules`, each with `column`, `normalize`, and `tolerance` (`absolute`, `relative`, `reason`, and `compared_as: double`, or null). `report.md` lists them above the changed columns.

### Checks

Seven checks run. The first six run inside Spark. Only the aggregates come back to the driver: one total per side, one row per group, the null-key counts, the duplicate-key count, the key-diff counts, the changed-column counts, and at most `example_limit` example keys for each list (20 unless the spec sets it). With `export` set, every missing, extra, and changed key is also written to files. The schema check compares the file or table schemas, including columns not named in the spec, and does not scan row values. It uses the types from before amount columns are recast to `decimal(38, scale)`. A mismatch does not skip the later checks. The report lists the checks in this order: row count, amount sum, null keys, duplicate keys, key diff, changed columns, and schema. The row hash below is the encoding the key diff and the changed-column check use. It is not its own check.

**Row Count.** Total rows on each side. When `group_by` is set, also the rows in each group. Groups are sorted. A group that is missing on either side is a mismatch and is listed. A count of 0 on one side means that group was not present. Group values compare by value across types, so an int 1 and a decimal 1.00 are the same group. When a `group_by` column is a string on one side and a date, timestamp, integer, decimal, boolean, or float on the other, as when a raw CSV feeds a typed Parquet or Iceberg table, the string is parsed into the other side's type first, with the same rules as a compared column. A CSV `2024-01-01` and a Parquet date 2024-01-01 are one group. A string that does not parse keeps its raw text and stays its own group, so the row count reports it. Every float NaN is one shared group, shown as NaN, and it sorts after every other float. -0.0 is the same group as 0.0.

**Amount Sum.** For each amount column, the exact sum on each side, stored as `decimal(38, scale)`, for the whole side and for each group. Decimals are written as strings with the full scale, so scale 2 renders `10.50`. Null amounts are left out of the sum. They are not added as zero. A side or a group with no non-null amount has a null sum. Two null sums match. A null sum against a number, including zero, is a mismatch.

Sums are compared exactly. When the tolerance is above zero, the absolute difference must be less than or equal to that tolerance, and the report names the reason. Equality is inside the range. The same tolerance is applied to the total and to each group on its own. It is not a budget shared across groups. A missing group has no sum, so the tolerance does not cover it. Tolerance applies only to these sums. It does not apply to the row hash or to the key diff. A row whose amount differs is a changed row even when the sums are inside the tolerance, and the run does not match.

Spark's own decimal sum is not used. With precision loss allowed, that sum returns null on overflow, and null is also what an all-null column produces. This command folds the sum as an exact decimal and then requires it to fit `decimal(38, scale)`. A total or a group sum that does not fit is a read error, exit 2, and no report is written. The message says `sum` for a total and `group sum` for one group. Source is checked before target. On one side, groups are checked in sorted order and then the total. Amount columns follow the spec order.

**Null Keys.** The number of rows with a null in any key column, on each side. Any null key is a mismatch. The report gives both counts. An empty CSV field and a quoted empty field (`""`) are both read as null. Parquet and Iceberg can store a real null.

**Duplicate Keys.** The number of key values that appear more than once, on each side. Any duplicate is a mismatch. The report gives the counts and up to `example_limit` example keys (default 20). They are the first in sorted order, with nulls first. The count is the full number, so it can be higher than the number of examples. A key value is the whole key: every column in `keys`.

**Row Hash.** For every row, Spark computes a SHA-256 over the compared columns. The compared columns are the amount columns, the `group_by` columns, and the `hash_columns`, with key columns removed. Source and target use the same column names, so the hash order is those names sorted ascending. That is the target order after the identity mapping. A column that is not named in the spec is not hashed. When that set is empty, changed rows cannot be detected, and the report says so.

The encoding is one token per value, concatenated in that order. Null is the single character `n`. Every other value is `tag:length:payload`. `length` is the UTF-8 byte length of `payload`, written in decimal with no leading zeros. This keeps `("a,b", "c")` distinct from `("a", "b,c")`, and it keeps null distinct from the empty string (`string:0:`).

| Value | Token |
| ----- | ----- |
| null | `n` |
| boolean | `bool:4:true` or `bool:5:false` |
| integer | `int:<length>:<digits>` |
| decimal | `decimal:<length>:<plain value>` |
| float | `float:<length>:<text>` |
| string | `string:<length>:<text>` |
| bytes | `bytes:<length>:<lowercase hex>` |
| date | `date:10:YYYY-MM-DD` |
| timestamp | `timestamp:27:YYYY-MM-DDTHH:MM:SS.ffffffZ` |

A decimal is the plain string of its exact numeric value. Trailing zeros that only record scale are removed, so `1.0` and `1.00` both encode as `decimal:1:1`. Every significant digit is kept. The string is not rounded and is not written in scientific notation. Negative zero is `0`. When one side is an integer and the other is a decimal, both use this decimal payload, so integer `1` and decimal `1.00` match. Amount columns are already `decimal(38, scale)` before this encoding. The amount sum check still prints them at the spec scale. The row hash does not.

A float uses one payload for every NaN, including a negative NaN (`NaN`). `-0.0` and `0.0` both encode as `0.0`. Other finite floats use Python `repr`. `Infinity` and `-Infinity` are fixed words.

A date is `YYYY-MM-DD`. A `TimestampType` value is formatted in Spark with `date_format` under the UTC session, before any Python code sees it, as `YYYY-MM-DDTHH:MM:SS.ffffffZ`. The worker's local time zone is not used. `TimestampNTZ` uses that same pattern on the stored wall time and is not shifted. A string is parsed with `try_cast` into the other side's type when the types differ. A non-null string that does not parse is changed, not null. Float against double, and any other pair that cannot be aligned, is listed under `type_mismatches` and compared by its string rendering. That list makes the run a mismatch. No new refusal code is used.

The row hash is not a separate pass or fail check. `key_diff` and `changed_columns` use it.

**Key Diff.** A full outer join on the key columns. The join runs in Spark. Only the three counts, the per-column counts, and at most `example_limit` example keys (default 20) come back to the driver, unless `export` is set. Missing and changed rows are ordered by the source key values. Extra rows are ordered by the target key values. Nulls come first. A timestamp key is ordered by the timestamp itself, and the example text is the UTC form from the table above, formatted in Spark. A timestamp without a time zone keeps its wall-time text, including the microseconds. The count is the full number, so it can be higher than the number of examples.

Three counts are reported. Any count above zero is a mismatch.

| Count | Meaning |
| ----- | ------- |
| `missing` | The key is on the source and not on the target. |
| `extra` | The key is on the target and not on the source. |
| `changed` | The key is on both sides and the row hash differs. |

Rows with a null in any key column are excluded. They stay in the null-key check and are not listed as missing, extra, or changed. A target key that has no matching source key is still extra: the excluded source row is not a key, so it does not match that target key.

Key columns are aligned before the join. The join is on those aligned strings, not on Spark's own cast. A string key must equal one canonical text, with no trim. A value that does not match stays unmatched and is missing or extra. Compared columns still accept equivalent spellings, including a space before a date.

| Key type | Canonical text |
| -------- | -------------- |
| integer | Digits only. `1` matches. `01`, `+1`, ` 1`, `1.0`, `1.00`, and `1e0` do not. |
| decimal | The plain number at the column scale, with no exponent and no sign when the value is positive or zero. `decimal(10,2)` is `1.00`. `decimal(20,10)` zero is `0.0000000000`, not `0E-10`. |
| date | `YYYY-MM-DD`. A leading space does not match. |
| boolean | Exactly `true` or `false`. `TRUE`, `1`, `yes`, and ` true` do not match. |
| timestamp | `YYYY-MM-DDTHH:MM:SS.ffffffZ`, the same UTC text as the row hash. `2024-01-01` and ` 2024-01-01` do not match midnight. |
| timestamp without a time zone | The same text with no trailing `Z`. |
| float or double | Not aligned with a string. The key is listed under `type_mismatches`, the run mismatches, and the two sides are compared as strings so `01` and ` 1e0` do not join `1.0`. |

Other types that cannot be aligned are also compared as strings and listed under `type_mismatches`.

Counts are by distinct key value, not by physical row. When several rows share a key, the row with the smallest row hash is the one that is compared. Two identical copies of one row therefore do not make the key changed. A second copy whose hash is larger is not the row that is compared. The duplicate-key check still reports the duplicate. The report states this rule on every run, and it says when duplicate keys were found.

**Changed Columns.** For the changed keys, each compared column has a count of how many distinct keys differ in that column, and up to `example_limit` examples (default 20). An example has the key, the source token, and the target token, using the row-hash encoding above. Columns are sorted by name. Only columns with a count above zero are listed. A count above zero is a mismatch. Examples are the first 20 in sorted order. When several rows share a key, the compared row is the one with the smallest row hash. That choice is among the duplicate rows. It is not the order of the examples.

**Schema.** Column names and types from the file or table schema, including columns that are not named in the spec. A column present on only one side is a mismatch. A type change or a nullability change is a mismatch, except when one side is a string and the other is a type this tool already parses (a raw CSV column against a typed Parquet or Iceberg column). Those pairs are listed as aligned types and do not fail the check. The types are taken before amount columns are recast to `decimal(38, scale)`, so an `int` amount against a `decimal(10,2)` amount is still visible. Named columns that are missing entirely are still a `unmapped-column` refusal, before any check runs. Lists are sorted by column name. Column order in `source_columns` and `target_columns` follows the file or table schema.

### Report Files

`report.json` is UTF-8 JSON with sorted keys, indent 2, and one trailing newline. The fields are:

| Field | Meaning |
| ----- | ------- |
| `tool` | `qa-core-recon` |
| `version` | the package version |
| `spec_sha256` | SHA-256 of the spec file bytes |
| `status` | `match`, `mismatch`, or `refused` |
| `refusals` | a list of `{code, message}`. Empty when the datasets were compared. |
| `checks` | a list of `{name, status, details}`. Empty when the run was refused. Decimals in amount sums are strings. The names, in order, are `row_count`, `amount_sum`, `null_keys`, `duplicate_keys`, `key_diff`, `changed_columns`, and `schema`. |
| `row_counts` | `{source, target}`. Both are null when the run was refused, because the rows were not counted. |

### Sample Report

This is `report.md` from a match of two identical two-row files. Amounts were `10.50` and `1.25`, grouped by day. The spec hash is the SHA-256 of that spec file.

```text
# Reconciliation Report

## Result

Status: Match

Tool: qa-core-recon
Version: 0.4.0
Spec Hash: 35b87470e839cca880695b3166435a855a8f77f3ac338c0b5fd4a76f830af52f

## Row Counts

Source: 2
Target: 2

## Checks

### Row Count

Status: Match

Source rows: 2. Target rows: 2.

Grouped by `day`.

Groups, in sorted order:

- `day`=`2024-01-01`. Source rows: 1. Target rows: 1. Match.
- `day`=`2024-01-02`. Source rows: 1. Target rows: 1. Match.

### Amount Sum

Status: Match

Column `amount`, scale 2. Source sum: 11.75. Target sum: 11.75. Difference: 0.00. Tolerance: 0. Match.

Groups, in sorted order:

- `day`=`2024-01-01`. Source sum: 10.50. Target sum: 10.50. Difference: 0.00. Match.
- `day`=`2024-01-02`. Source sum: 1.25. Target sum: 1.25. Difference: 0.00. Match.

### Null Keys

Status: Match

Source rows with a null key: 0.
Target rows with a null key: 0.

### Duplicate Keys

Status: Match

Example limit: 20.

Source duplicate keys: 0.

Target duplicate keys: 0.

### Key Diff

Status: Match

Compared columns, in hash order: `amount`, `day`, `note`.

Rows with a null in any key column are excluded.
Counts are by distinct key value.
When a key is duplicated, the row with the smallest row hash is used.

Example limit: 20.

Missing keys: 0.

Extra keys: 0.

Changed keys: 0.

### Changed Columns

Status: Match

Example limit: 20.

Each count is the number of distinct keys whose value differs. Examples are listed in sorted order. When a key is duplicated, the compared row is the one with the smallest row hash.

No compared column differs.

### Schema

Status: Match

Source columns: `txn_id`, `amount`, `day`, `note`.
Target columns: `txn_id`, `amount`, `day`, `note`.

Columns only on the source: none.
Columns only on the target: none.
Type changes: none.
```

## JUnit And GitHub Action

`qa-core-recon junit --report out/report.json --out out/junit.xml` writes a JUnit XML file with one test case per check. A mismatch is a failure and a refusal is an error. `action.yml` is a reusable composite GitHub Action that runs the tool and writes that file. See `docs/github-action.md`.

## HTML Report

`qa-core-recon html --report out/report.json --out out/report.html` writes one HTML page from an existing report. It prints the output path and exits 0. With `--exit-status` it then exits with the report's code (0 match, 1 mismatch, 2 refused). A missing, unreadable, or non-qa-core-recon report, or a file that cannot be written, prints one `qa-core-recon: error:` line and exits 2.

The page is built from the same text as `report.md`: the same headings, sentences, lists, and code spans, so the two files cannot disagree. It is self-contained: inline CSS (light and dark), no JavaScript, fonts, images, or stylesheets from other hosts, and a `Content-Security-Policy` meta tag (`default-src 'none'`) so a browser loads nothing else. Every value from the datasets is HTML-escaped. The only external URL is a small footer link, "Built by SprintSynergy", to `https://sprintsynergy.com`. The page has no timestamp or host name, so the same `report.json` always gives the same bytes. `examples/demo/expected/changed-rows/report.html` is the committed page for the changed-rows demo, and a test compares the rendered bytes to it.

## Migration Mode

`qa-core-recon migrate --config migration.yaml --out DIR [--force] [--master ...]` checks many table pairs in one run. Each table names an ordinary spec file, so every spec rule, refusal, and allowlist applies per table.

```yaml
version: 1
tables:
  - name: payments          # 1 to 64 letters, digits, _ . -; unique, ignoring case
    spec: specs/match.yaml  # relative to this config file, or absolute
  - name: refunds
    spec: specs/changed-rows.yaml
```

`examples/demo/migration.yaml` runs three demo tables. Spec paths are relative to the config file. Dataset paths inside a spec stay relative to the working directory, as for `run`. A name may not end with `.` or be a Windows device name (`CON`, `NUL`, `COM1`, and so on), so every name is a valid directory on Linux, macOS, and Windows. At most 500 tables. A malformed config prints one `qa-core-recon: error:` line, exits 2, and writes nothing.

Each table runs exactly as `run` would, into `DIR/tables/<name>/` (`report.json`, `report.md`, and `report.html`), and starts its own local Spark session. A refused table still gets its refused report. A table whose spec is malformed or whose data cannot be read is recorded as `error` with its message, and the other tables still run. `--out` follows the `run` rules: a directory that is not empty needs `--force`.

The summary is written last, in config order, with no timestamp:

- `summary.json`: `tool`, `kind` (`migration`), `version`, `config_sha256`, `status`, `counts` (`match`, `mismatch`, `refused`, `error`), and one entry per table with `name`, `spec` (as written in the config), `status`, `message`, `row_counts`, `mismatched_checks`, `report`, and `spec_sha256` when a report was written.
- `summary.md` and `summary.html`: the same, for people. The HTML page links each table to its `report.html` and follows the HTML Report rules.
- `junit.xml`: one test case per table. A drifted table is a failure, and a refused table or one that failed is an error.

The command prints one line per table (`payments: matched`, `refunds: drifted`, `ledger: refused (<code>: <message>)`, `x: error (<message>)`) and then `matched N, drifted N, refused N, error N`. The summary `status` and the exit code are: `error` or `refused` (exit 2) when any table is in that state (`error` wins), else `mismatch` (exit 1) when any table drifted, else `match` (exit 0). The same config and data give the same bytes in every summary file.

## Exit Codes

| Code | Name | Meaning |
| ---- | ---- | ------- |
| 0 | `MATCH` | Success. For `validate`, the spec is usable. For `validate --check-data`, both datasets passed the data-level refusals. For `run`, every check matched. |
| 1 | `MISMATCH` | `run` found a difference. At least one check did not match. |
| 2 | `REFUSED` | The tool declined to run, or the input or the output directory could not be used, so there is no comparison result. A refusal still writes a report. A read error does not. |

`qa-core-recon --help`, and the `--help` text for `init`, `validate`, and `run`, print these codes and exit 0. Running `qa-core-recon` with no command prints that help to stderr and exits 2.

`init` and `validate` use codes 0 and 2 only. `--check-data` is part of `validate`, so it stays on those codes too. `run` uses 0, 1, and 2. An amount that cannot be represented at the spec scale is a refusal, exit 2, because the tool has no decimal to compare. A sum that does not fit `decimal(38, scale)` is a read error on `run`, exit 2, because a rounded total would be a wrong number. `init` and `validate` never return code 1.

A malformed spec, a refusal, an unreadable spec file, an unreadable dataset, and any unexpected error all exit with code 2. An unexpected error inside the CLI is caught, printed as one `qa-core-recon: error:` line on stderr, and exits with code 2. The CLI prints no traceback.

## Refusal Codes

| Code | Meaning |
| ---- | ------- |
| `missing-key` | `keys` is absent, null, or empty. A key that is not unique is a duplicate-key mismatch on `run`, not this refusal. |
| `float-amount` | an amount column is float or double and the spec has no cast rule to a decimal scale. |
| `inexact-amount` | an amount value is not an exact decimal at the spec scale, or the column type is not a number type. |
| `tolerance-without-reason` | a tolerance above zero is set with no written reason. |
| `unmapped-column` | a column named in the spec is missing from the source or the target. |
| `path-not-allowed` | a path is outside the allowlist. An entry is a local path or an `s3://` URI. |
| `sample-only` | the input was sampled, so a full reconciliation cannot be claimed. |

`validate` enforces the spec-level codes. `validate --check-data` also enforces the data-level codes. The same file always prints the same line.

### Spec-Level Refusals

| Code | When Validate Refuses |
| ---- | --------------------- |
| `missing-key` | `keys` is absent, null, or empty. |
| `tolerance-without-reason` | `tolerance.value`, or a `columns.<name>.tolerance` limit, is above zero and `reason` is empty or only whitespace. |
| `path-not-allowed` | `source.path` or `target.path` is outside `allowlist`. Source is checked first. |

Shape is checked before these refusals. A malformed spec exits before any refusal. `sampled: true` is well formed, so plain `validate` prints `spec ok`.

### Data-Level Refusals

These run only with `--check-data`, after the spec-level checks have passed.

| Code | When Check Data Refuses |
| ---- | ----------------------- |
| `sample-only` | `sampled` is true. Decided before either dataset is opened. |
| `unmapped-column` | A key, amount, `group_by`, or hash column is missing. The message names the side and the column. |
| `float-amount` | A Parquet or Iceberg amount column is float or double and that amount has no `cast` rule. |
| `inexact-amount` | An amount value is not an exact decimal at the spec scale, or the column type is not a number type. |

First match wins, in this order:

1. Spec shape.
2. `missing-key`, then `tolerance-without-reason`, then `path-not-allowed`.
3. `sample-only`, then `unmapped-column`, then `float-amount`, then `inexact-amount`.

Within `unmapped-column`, `float-amount`, and `inexact-amount`, source is checked before target. On one side the roles are keys, then amounts, then `group_by`, then `hash_columns`, in the order written in the spec. A column named in more than one role is checked once, at its first role. For `inexact-amount`, the reported cell is the lexicographically smallest offending text in that column, so row order does not change the line. Text longer than 80 characters is cut there and marked with `...`.

## Readers

CSV, Parquet, Iceberg, and Delta Lake, on local disk or on S3, or a Glue Data Catalog table that resolves to one of them. See Glue Data Catalog. See Iceberg for the catalog, the table identifier, and the pinned runtime. See S3 for paths, the allowlist, credentials, and the endpoint override. Plain `validate` accepts an allowlisted `s3://` path, including the packaged template. `--check-data` then reads it. A missing bucket or key is a read error, not `path-not-allowed`, because the allowlist check already passed. Source is named before target.

Every path is checked against the allowlist again before it is opened. The check uses the path text, the same way `validate` does. It does not resolve symlinks, and it does not join a relative path to the spec file. A relative path is opened from the current directory.

The Spark session is local mode on one thread (`local[1]`) by default, with `spark.sql.shuffle.partitions` set to 1, the session time zone set to UTC, and the UI turned off. `--master` on `validate` and `run`, or the `QA_CORE_RECON_SPARK_MASTER` environment variable, picks another master: `local`, `local[N]`, `local[*]`, `local[N,F]`, `spark://host:port`, `yarn`, `k8s://https://host:port`, or `mesos://host:port`. The flag wins over the variable. Any other value exits 2 before Spark starts. The report does not depend on the master, because examples and groups are sorted before they are written. CI checks that `local[1]`, `local[4]`, and `local[*]` write byte-identical reports for a demo case. A `spark://` standalone master is tested in CI: the `spark-standalone` job starts a master and one worker on the runner (`spark-class org.apache.spark.deploy.master.Master` and `...worker.Worker` from the PySpark package), and `tests/test_standalone_master.py` runs the five demo specs with `--master spark://127.0.0.1:7077` and with `local[1]`, checks that each run registered with the master, and checks that the exit codes, stdout, and `report.json` bytes are identical. That test is skipped unless `QA_CORE_RECON_TEST_MASTER` is set. A master on other hosts, `yarn`, `k8s://`, and `mesos://` are accepted but have not been tested; the cluster must reach the input paths, and Spark's own driver address is used instead of `127.0.0.1`. With a `local` master the driver binds to `127.0.0.1`. Arrow conversion is off. The session catalog is in memory, so Hive is not started. Warehouse, derby, and scratch directories are created under a temporary directory. A run does not leave `metastore_db`, `derby.log`, or `spark-warehouse` in the working directory or the repo root. Spark's startup banner is dropped, because it carries a timestamp and is not part of the tool's result. When the spec uses Iceberg, that session loads the Iceberg Spark runtime and registers a Hadoop catalog for the warehouse. When the spec uses Delta Lake, it loads the Delta jars and sets `spark.sql.extensions` to `io.delta.sql.DeltaSparkSessionExtension` and `spark.sql.catalog.spark_catalog` to `org.apache.spark.sql.delta.catalog.DeltaCatalog`. When the spec uses `s3://`, it also loads the Hadoop AWS client. A CSV or Parquet spec that stays on local disk loads none of them.

Column names are case sensitive. `Amount` does not satisfy a spec column named `amount`.

CSV is read from a file, or from a directory of part files. Marker files whose names start with `.` or `_` are skipped, so a Spark `_SUCCESS` file is not treated as a header. Every part file must use the header of the first file in sorted name order. A leading UTF-8 BOM is stripped from that header, so it does not rename the first column. The header becomes an explicit string schema, and `inferSchema` is off. The read uses `FAILFAST`, and `spark.sql.csv.parser.columnPruning.enabled` is false, so every field of every row is parsed. A short row is a read error: `source csv has a malformed row`. So is any field that spans lines, unless the dataset sets `csv.multiline: true` and the field is quoted. See CSV Options. Amount columns are parsed from those strings. A CSV amount is never a float, so a CSV file does not produce `float-amount`.

Parquet is read from a file or a directory, with `mergeSchema` off. The file schema is kept until amount columns are retyped. Iceberg keeps its table schema the same way, then the amount columns are retyped.

Readers read every row. They do not sample, limit, or keep a head. `sampled: true` is refused even when the files contain a full extract, because the spec declared a sample.

Blank amount cells are null. They are not turned into zero. A blank cell is empty or holds only spaces and tabs. A cell that holds only a line break or a Unicode space such as U+00A0 is `inexact-amount`. `run` leaves a null amount out of the sum, and it counts null keys separately.

A missing path, a missing S3 bucket or key, access denied, an S3 endpoint that cannot be reached, a CSV file that is not UTF-8, a malformed CSV row, or a file that Spark cannot read is a read error (`qa-core-recon: error:`), exit 2. It is not a refusal code. The message names the side and the path. It does not include a stack trace. A symlink loop in a source or target path is also a read error. The message is `cannot read <side> path ...: Symlink loop from ...`. It is not reported as a missing path, and it is not an unexpected error.

## Iceberg

`format: iceberg` reads an Iceberg table through a Hadoop catalog. `path` is the warehouse directory. `table` is exactly `namespace.table`, two parts, the same shape as a Glue Data Catalog name (`database.table`). A third part is rejected, so a name cannot open a metadata table, the changelog, or time-travel (`payments.txn.snapshots`, `payments.txn.changes`, `payments.txn.snapshot_id_1`). Spark reads `<table>.changes` as the changelog, including deleted rows, so `changes` is reserved too. A part that is itself a metadata table name, such as `snapshots`, or a selector such as `branch_main`, `branch_`, or `tag_`, is rejected. A table or namespace named like an Iceberg metadata table or selector (for example snapshots, changes, branch_*, tag_*) is refused on purpose, even when a real table has that name. Use `snapshot_id` to choose a snapshot. `snapshot_id` is optional. Leave it out to read the current snapshot. Set it to read that snapshot only.

```yaml
target:
  path: ./data/warehouse
  format: iceberg
  table: payments.txn
```

`path` goes through the allowlist before any read. The allowlist matches path text and does not resolve symlinks, for Iceberg and for every other format. The identifier is not a path. Each part must start with a letter or underscore and then use only letters, digits, and underscores. That keeps the Hadoop catalog from turning the identifier into a directory outside the warehouse. `table` and `snapshot_id` on a CSV or Parquet dataset are unknown keys. A missing `table`, a bad identifier, a snapshot id that is not an integer, and a snapshot id outside a 64-bit signed integer are a malformed spec.

The catalog is `org.apache.iceberg.spark.SparkCatalog` with `type` set to `hadoop`. It is registered for that warehouse only, and only when the spec uses Iceberg. The Spark session catalog stays in memory, Hive is not started, and the Iceberg catalog cache is off so a read sees the current snapshot. A Glue Iceberg table (`format: glue`) is read from its metadata file instead. See Glue Data Catalog.

The runtime jar is `org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.7.1` on PySpark 3.5 (AWS Glue 5.0 ships Iceberg 1.7.1 with Spark 3.5.4) and `iceberg-spark-runtime-4.1_2.13:1.11.0` on PySpark 4.1 (AWS Glue 6.0 ships Iceberg 1.11.0 with Spark 4.1.1), as listed in the AWS Glue versions documentation. The tool fetches that jar from Maven Central the first time a session is started for an Iceberg spec, stores it in the Ivy cache (`~/.cache/qa-core-recon/ivy`, or `QA_CORE_RECON_IVY`), and checks the SHA-256 before Spark starts. Later runs reuse the cache and check it again. CSV and Parquet do not download it. A hash mismatch or a download failure is a read error, exit 2. The message names the jar and the cache. See Jar Verification. Any other failure to start the session prints `cannot start the local Spark session` and exits 2.

Iceberg on a local warehouse is supported. An `s3://` warehouse is read through the same Hadoop catalog, with the path mapped to `s3a://`. Tables written by Glue, EMR, or Athena still store each metadata and data file as `s3://`. Those paths use the same S3A client. See S3 for credentials and the endpoint. The tool does not write to S3.

After the table is open, Iceberg uses the same checks as Parquet. Decimal columns are typed to `decimal(38, scale)` and must already fit that scale. A float or double amount is `float-amount` unless the spec sets `cast`. A missing column is `unmapped-column`. A missing table, a missing warehouse, or a snapshot id that is not in the table is a read error (`qa-core-recon: error:`), exit 2.

## Delta Lake

`format: delta` reads a Delta table. `path` is the table directory, the one that holds `_delta_log`, on local disk or `s3://`. `version` is optional. Leave it out to read the latest version. Set it to a non-negative integer to read that version only (Delta's `versionAsOf`).

```yaml
target:
  path: ./data/payments_delta
  format: delta
  version: 3
```

`path` goes through the allowlist before any read, the same as every other format. `version` on any other format is an unknown key. A version that is not an integer, a negative version, and a boolean are a malformed spec.

A local path that is missing, a file, or a directory without `_delta_log` is a read error, exit 2, and Spark is not asked to read it. A version that is not in the table's log, an `s3://` path with no table, and a table that needs a reader feature the pinned Delta release does not support are read errors too. The feature message names the feature, for example `target delta table needs a reader feature that Delta 3.3.2 does not support (qaFutureFeature): ...`. An `s3://` table uses the same credentials, region, and endpoint rules as S3, and the same S3A client.

The jars are pinned per Spark line (see Spark Lines) and fetched only when the spec uses Delta. The session registers the Delta SQL extension and the Delta catalog for that run. After the table is open, Delta uses the same checks as Parquet: the table schema is kept until amount columns are retyped, decimals are typed to `decimal(38, scale)`, and a float or double amount is `float-amount` unless the spec sets `cast`.

Tested: tables written by open-source Delta Lake on PySpark 3.5 and 4.1 (the test suite runs on both lines), including time travel, checkpoints, and deletion vectors, on local disk and on `s3://` against moto. A table written by Databricks is read the same way when the pinned Delta release supports all of its reader features; when it does not, the read error names the missing feature. No run against a Databricks workspace or real S3 has been recorded. Unity Catalog names are not supported; give the table's storage path.

## S3

An `s3://` path in the spec is read by Spark as `s3a://`. The spec keeps the `s3://` text. One trailing slash is allowed on a path and on an allowlist entry, because a Glue location often ends with `/`. That slash is not a path component. `s3://bucket/curated/` and `s3://bucket/curated` are the same location. A second slash is still an empty segment, and the spec is malformed. `.`, `..`, a query, and a fragment are still rejected. A key segment must not contain a glob character (`*`, `?`, `[`, `]`, `{`, `}`, or `\`). Spark would expand it, so `s3://bucket/pq/*` could read every object under that prefix. The same characters are rejected in a local path.

The allowlist is checked before any read, on the path text, one whole component at a time. An `s3://` path matches only an `s3://` entry. A local entry does not cover a bucket, and a bucket entry does not cover a local path.

Bucket names follow the S3 rules. A name is 3 to 63 characters. It uses lowercase letters, digits, dots, and hyphens, and it starts and ends with a letter or a digit. It cannot be an IP address, contain `..`, start with `xn--`, `sthree-`, or `amzn-s3-demo-`, or use a reserved suffix such as `-s3alias`.

Credentials come from the standard AWS chain: environment variables, the shared credentials file, a container role, then an instance role. The spec file has no fields for a key or a secret. The tool does not copy credentials into the Spark configuration, and it does not print them. If Hadoop copies a key into its own configuration while a request is in flight, the tool removes that entry before it returns. If the chain finds no credentials, the read error says that none were found.

Set `AWS_REGION` to the region of the bucket. If that variable is unset, `AWS_DEFAULT_REGION` is used. That value is copied to Hadoop as `fs.s3a.endpoint.region`. If neither variable is set, the property is left empty. Hadoop 3.3.4's DefaultS3ClientFactory then uses `us-east-1` and global bucket access. It does not ask the AWS SDK region chain. A bucket in another region needs `AWS_REGION`.

For moto, or another S3-compatible store, set `QA_CORE_RECON_S3_ENDPOINT` to the store URL, for example `http://127.0.0.1:5000`. When that variable is set, requests use path-style access. An `http://` URL turns TLS off. An `https://` URL leaves TLS on. If the endpoint override is set and neither region variable is set, the client uses `us-east-1`.

A missing bucket, a missing key, access denied, and an endpoint that cannot be reached are read errors. The message names the side and the path. The command exits 2 and does not print a stack trace.

`org.apache.hadoop:hadoop-aws:3.3.4` and `com.amazonaws:aws-java-sdk-bundle:1.12.262` are fetched only when a spec uses `s3://`. They use the same Ivy cache as the Iceberg runtime (`~/.cache/qa-core-recon/ivy`, or `QA_CORE_RECON_IVY`) and the same SHA-256 check. A local CSV, Parquet, Iceberg, or Delta spec does not download them. If a jar cannot be downloaded or the hash does not match, `--check-data` and `run` print a read error and exit 2. See Jar Verification.

These reads were tested with moto on `127.0.0.1`. The tests use fake credentials and do not call AWS. Two live acceptance `--extended` runs of 0.3.0 against real S3, Glue, and Athena in `ap-southeast-2` recorded all 22 checks as expected, on PySpark 3.5.10 (2026-12-04) and PySpark 4.1.4 (2026-12-05); see `docs/acceptance/aws-2026-12-04.md`. The earlier 0.2.0 8-case run is in `docs/acceptance/aws-2026-12-03.md`. This tool does not write to S3. See Glue Data Catalog for `format: glue`. To repeat the cases, see `docs/aws-acceptance.md` and `scripts/aws_acceptance.py`.

## Decimal Rules

Each amount column is read as Spark `decimal(38, scale)`. 38 is Spark's maximum decimal precision. `scale` comes from the spec and is an integer from 0 through 38. The integer part may use `38 - scale` digits. A value that needs more digits is `inexact-amount`. It is not truncated.

Parsing is exact. A value is accepted when it equals the same number quantized to the spec scale. At scale 2, `10`, `10.5`, `10.50`, and `10.500` are exact (`10.00` or `10.50`). `10.005` is refused. Trailing zeros add no new information. Extra non-zero fractional digits would have to be rounded, and this tool does not invent a rounded amount. Equivalent spellings of one number, such as `100` and `1e2`, are the same value.

A text amount is ASCII only: optional surrounding spaces or tabs (not line breaks), an optional sign, digits, an optional fraction, and an optional exponent such as `1e2` or `+10.5`. `1_000`, Arabic-Indic digits, and fullwidth digits are `inexact-amount`.

That refusal is `inexact-amount`, exit 2. It is not a mismatch. A mismatch means the target differs from the source, and exit 1 is reserved for `run`. A value that does not fit the declared scale gives the tool no amount to compare.

`amounts[].cast` is optional. The only values are `half-even` and `half-up`. When it is present, a Parquet or Iceberg float or double amount column is rounded to the spec scale with that mode. The value that is rounded is the shortest decimal spelling of the float (`repr`), which is the spelling Spark's `cast` uses. `2.675` at scale 2 is `2.68` for both `half-up` and `half-even`. The rule does not authorize rounding a CSV string, an integer, or a Parquet or Iceberg decimal. `10.005` at scale 2 is still `inexact-amount` when `cast` is set. Without `cast`, a float or double amount column is `float-amount` and its values are not read.

Non-finite values (`NaN`, `Infinity`) are `inexact-amount` even when a cast rule is present. A rounding mode does not define a decimal for them.

Integer Parquet columns are whole amounts. `1050` at scale 2 becomes `1050.00`. The reader does not treat an integer as minor units.

A column type other than string, decimal, integer, float, or double (for example boolean) is `inexact-amount`. The message names the side, the column, and the type, and says that type is not a number type. Float and double without `cast` are `float-amount` instead, because that refusal is more specific.

## Glue Data Catalog

A source or target can name a Glue Data Catalog table instead of a path:

```yaml
source:
  format: glue
  database: sales
  table: payments
  catalog_id: "123456789012"   # optional, quoted; defaults to the caller's account
  region: eu-west-1            # optional; else AWS_REGION, else AWS_DEFAULT_REGION
  partitions:                  # optional; Hive-partitioned tables only
    dt: ["2024-03-01", "2024-03-02"]
    region: eu
```

`path` is not allowed with `format: glue`. Install the optional extra first: `pip install "qa-core-recon[glue]"` (it adds `boto3`). Without it, a Glue spec is a read error that names the extra.

Plain `validate` checks the spec only and does not call Glue. `validate --check-data` and `run` call `glue:GetTable` once per Glue side, after the spec-level refusals and `sample-only`, and before Spark starts. The table becomes a plain dataset:

| Glue table | Read as |
| ---------- | ------- |
| `table_type` `ICEBERG` | `iceberg`, from the table's `metadata_location`. The metadata file must sit under the table location. |
| Parquet SerDe or input format | `parquet` from the table location. |
| `OpenCSVSerde`, or `LazySimpleSerDe` with `TextInputFormat` | `csv` from the table location, with the table's separator, quote, and escape characters. The table must set `skip.header.line.count` to `1`, because the tool reads column names from the header. |

The resolved location must be `s3://` (an `s3a://` location is read as `s3://`), and it goes through the allowlist like any other path. A location outside the allowlist is a `path-not-allowed` refusal and `run` writes a refused report. A view is read through Athena instead (see Glue Views). Other storage formats, a missing table, access denied, missing credentials or region, and an unreachable endpoint are read errors, exit 2. The message names the side and `database.table`. It does not include the AWS error text.

`run` records each resolved table under the schema check details as `glue` (`database`, `table`, `format`, `location`). `report.md` prints one line per Glue side.

### Partitioned Glue Tables

A Parquet or CSV table with `PartitionKeys` (Hive-style partitions) is read partition by partition. The tool calls `glue:GetPartitions` (following every page). When the dataset sets `partitions`, the call carries an `Expression` such as `dt IN ('2024-03-01', '2024-03-02') AND region = 'eu'`, so Glue lists only the matching partitions and the others are never read. The result is filtered again by the tool, so a partition outside the filter is never read even if the service returns it. `partitions` maps a partition key to one quoted string or a list of 1 to 1000 quoted strings; values are compared as the text Glue stores. A value of any other type (an unquoted date or number), an empty map or list, a repeated value, or a key that is not a Glue column name is a malformed spec. A key that is not a partition key of the table, a filter that matches no partition, or `partitions` on a table that is not Hive-partitioned (including Iceberg, where `where` already prunes files) is a read error.

Each partition's own storage location must be `s3://` and inside the allowlist. A partition outside it is `path-not-allowed`, naming that partition path, even when the table location is allowed. Partitions are read in sorted key order with the table's format and CSV options, and joined by column name. Each partition key becomes a column, cast from the Glue key type: `string`, `varchar(n)`, `char(n)`, `int`, `integer`, `bigint`, `smallint`, `tinyint`, `boolean`, `date`, `double`, `float`, and `decimal(p,s)`. Another key type is a read error. A value that does not cast is null, as in Spark, and `__HIVE_DEFAULT_PARTITION__` is null. A data file that already holds a column with a partition key's name, or partitions whose columns differ, is a read error. The keys are ordinary columns from then on: they can be `keys`, `group_by`, `hash_columns`, or `where` columns, and the other dataset must have them too.

`report.json` adds `partitions` (`count`, `filter`, `keys`) to that side's `glue` entry, and `report.md` says how many partitions were read and the filter. An unpartitioned table's entry is unchanged.

This is tested with moto: Parquet and CSV partitioned tables, a string and an int key, pagination and the pushed-down expression (with a quote in a value), the client-side filter, a partition outside the allowlist, and every read error above. Live `glue-partitioned` and `glue-partition-filter` cases were recorded in the 0.3.0 `--extended` runs on PySpark 3.5.10 and 4.1.4; see `docs/acceptance/aws-2026-12-04.md`.

### Glue Views

A Glue view (`TableType` `VIRTUAL_VIEW`) has no files. `format: glue` reads it by name through Athena. The tool does not send `ViewOriginalText`, `ViewExpandedText`, or any dialect SQL stored on the table. Athena runs the same generated statement as `format: athena`: `SELECT * FROM "<database>"."<table>"`. The dataset's allowlist path becomes `athena://<database>/<table>`. An entry `athena://<database>` covers it. An allowlist that only names `s3://` paths refuses the view with `path-not-allowed` before any query starts.

`partitions` on a view is a read error: a view is not a Hive-partitioned table. `catalog_id` on a view is a read error: that account id is not passed to Athena. Read the view with `format: athena` from an account that can query the catalog. `region` is passed through to the Athena client.

Athena executes the view definition that the catalog stores. That definition can read tables this tool never sees, so the allowlist covers the view name and does not prove every table inside the view was allowed. A Spark-only view that Athena cannot run fails as an Athena query error. The tool does not try a second engine.

`report.json` records the side under `glue` with `format` `view` and `location` `athena://<database>/<table>`.

The caller needs `glue:GetTable` on the view, and the Athena actions in the Athena section (`StartQueryExecution`, `GetQueryExecution`, `GetQueryResults`, `StopQueryExecution`) plus read access to whatever the view's stored query reads and write access to the Athena result location. This tool does not add those permissions.

This is tested with moto for `GetTable` and a stubbed Athena client: a view as the source, a view as the target, views on both sides, the exact `SELECT *` text, the stored SQL absent from the request, an allowlist refusal before a query, `catalog_id`, and `partitions`. It has not been run against live AWS. The moto release in use does not execute Athena SQL.

Credentials use the AWS default chain, the same as S3. The caller needs `glue:GetTable` on the catalog, the database, and the table (plus `glue:GetPartitions` for a partitioned table), and read access to the table location and every partition location:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {"Effect": "Allow", "Action": ["glue:GetTable", "glue:GetPartitions"],
     "Resource": ["arn:aws:glue:REGION:ACCOUNT:catalog",
                  "arn:aws:glue:REGION:ACCOUNT:database/DATABASE",
                  "arn:aws:glue:REGION:ACCOUNT:table/DATABASE/TABLE"]},
    {"Effect": "Allow", "Action": "s3:ListBucket", "Resource": "arn:aws:s3:::BUCKET",
     "Condition": {"StringLike": {"s3:prefix": ["PREFIX", "PREFIX/*"]}}},
    {"Effect": "Allow", "Action": "s3:GetObject", "Resource": "arn:aws:s3:::BUCKET/PREFIX/*"}
  ]
}
```

Lake Formation permissions are not covered or tested.

For moto, set `QA_CORE_RECON_GLUE_ENDPOINT` to the server URL. Glue support is tested against moto for CSV, LazySimpleSerDe, Parquet, and Iceberg tables, plus every error above. Live `format: glue` cases (CSV, Parquet, Iceberg, partitioned, and a partition filter) were part of the 0.3.0 `--extended` acceptance runs in `ap-southeast-2` on PySpark 3.5.10 and 4.1.4; see `docs/acceptance/aws-2026-12-04.md`. A Glue CSV case was also in the 0.2.0 run (`docs/acceptance/aws-2026-12-03.md`).

## JDBC

`format: jdbc` reads one table from a database through Spark's JDBC reader. The tool passes only a table name (`dbtable`), so Spark sends `SELECT` statements for that table and nothing else. There is no `query` key and no free-form SQL.

```yaml
target:
  format: jdbc
  url: "jdbc:postgresql://db.example.com:5432/payments"
  table: public.txn
  driver: org.postgresql.Driver
  driver_jar: /opt/jdbc/postgresql-42.7.4.jar   # optional
  user_env: RECON_DB_USER                       # optional
  password_env: RECON_DB_PASSWORD               # optional
```

| Key | Rule |
| --- | ---- |
| `url` | Required. A `jdbc:<subprotocol>:` URL with no whitespace. A URL that holds a user or password (`user=`, `password=`, `pwd=`, `token=`, `secret=`, or `user@host`) is a malformed spec, so credentials never reach `report.json` or a log. |
| `table` | Required. `name` or `schema.name`: letters, digits, `_`, or `$`. |
| `driver` | Required. The JDBC driver class, such as `org.postgresql.Driver`. |
| `driver_jar` | Optional. A local `.jar` file added to `spark.jars` when the session starts. It must exist, or the run is a read error before Spark starts. The jar is not pinned or hashed: you chose it. |
| `user_env`, `password_env` | Optional. Names of environment variables that hold the user and the password. A named variable that is not set is a read error. The values are passed to the driver and are not written to the report. |

The URL is the dataset path for the allowlist. An allowlist entry that starts with `jdbc:` covers a URL that equals it, or that continues it after `/`, `?`, `;`, or `:`: `jdbc:postgresql://db1` covers `jdbc:postgresql://db1:5432/app` but not `jdbc:postgresql://db10/app`. A JDBC URL matches only a `jdbc:` entry.

Read errors: a driver class that cannot be loaded (`target jdbc driver <class> was not found; set driver_jar`), and any other failure to open the table (`cannot read target jdbc table '<table>' from <url>`). The driver's own message is not printed, because it can echo connection properties.

The tool never writes over JDBC, but the connection is an ordinary one: use a database user that can only `SELECT` the tables you check.

This is tested with an embedded Derby database (Derby ships with PySpark): match, a changed row, `validate --check-data`, an allowlist refusal, user and password from the environment (not in the report), a missing variable, an unknown driver class, a missing table, a missing `driver_jar`, `driver_jar` loaded into a new process, and every spec error above. Other databases and drivers are not tested in CI.

## Athena

`format: athena` reads one Athena table or view through the Athena API. The tool runs exactly one query, built from validated names: `SELECT * FROM "<database>"."<table>"`. The `table` value may be a view. There is no free-form SQL, and the tool does not send a view definition.

```yaml
target:
  format: athena
  database: sales
  table: txn
  workgroup: primary                         # optional
  region: ap-southeast-2                     # optional, else AWS_REGION
  output_location: s3://my-athena-results/   # optional, else the workgroup setting
```

`database` and `table` are letters, digits, and underscores. The dataset path for the allowlist is `athena://<database>/<table>`. An entry `athena://<database>` covers every table in that database; `athena://<database>/<table>` covers one table. An Athena path matches only an `athena://` entry.

The tool calls `StartQueryExecution`, polls `GetQueryExecution` once a second until the query succeeds, fails, or is cancelled, and reads the rows with `GetQueryResults`, following every page. A failed or cancelled query is a read error that includes Athena's reason. A query still running after 600 seconds (`QA_CORE_RECON_ATHENA_TIMEOUT` to change it) is stopped with `StopQueryExecution` and is a read error. More than 1,000,000 rows is a read error; read the table's files with `format: glue` instead.

Athena returns every value as text with a column type. Each column is cast to the matching Spark type: `varchar`, `char`, and `string` to string; `boolean`; `tinyint`, `smallint`, `integer`, `bigint`; `double`; `float` and `real` to float; `decimal(p,s)`; `date`; `timestamp`. A missing value is null. Any other type (`array`, `map`, `row`, `struct`, `varbinary`, `json`) is a read error that names the column. The header row Athena puts first is dropped when it repeats the column names.

Athena writes each query result to the workgroup's result location (or `output_location`). That is Athena's own output, not a change to the data being checked, but it is a write: the caller needs `s3:PutObject` there. The tool itself makes no S3 write. IAM for an Athena source:

| Action | Resource |
| ------ | -------- |
| `athena:StartQueryExecution`, `athena:GetQueryExecution`, `athena:GetQueryResults`, `athena:StopQueryExecution` | The workgroup. |
| `glue:GetDatabase`, `glue:GetTable`, `glue:GetPartitions` | The catalog, the database, and the table. |
| `s3:GetObject`, `s3:ListBucket` | The table's data. |
| `s3:GetBucketLocation`, `s3:GetObject`, `s3:PutObject`, `s3:ListBucket` | The query result location. |

`QA_CORE_RECON_ATHENA_ENDPOINT` points the Athena client at another endpoint. boto3 is needed: `pip install "qa-core-recon[glue]"`.

This is tested with a stubbed Athena client: match, a changed row, a view name as the source, views on both sides, an allowlist refusal before any query, type casts and nulls, an unsupported column type, the exact request (checked against the botocore API model), paging, a failed query, the timeout and stop, the row limit, access denied, and every spec error above. The moto release in use does not speak the current Athena protocol, so there is no moto test. A live `athena-match` case (a table, not a view) was recorded in the 0.3.0 `--extended` runs on PySpark 3.5.10 and 4.1.4 (`docs/acceptance/aws-2026-12-04.md`). No live run has read an Athena or Glue view.

## Snowflake

`format: snowflake` reads one Snowflake table. The tool runs exactly one statement, built from validated names: `SELECT * FROM "<database>"."<schema>"."<table>"`. There is no free-form SQL and no other statement.

```yaml
target:
  format: snowflake
  account: myorg-myaccount     # account identifier
  database: SALES
  schema: PUBLIC
  table: TXN
  warehouse: RECON_WH          # optional, else the user's default warehouse
  role: RECON_READER           # optional, else the user's default role
```

`account` is a Snowflake account identifier (`orgname-accountname`, or an account locator with its region). `database`, `schema`, `table`, `warehouse`, and `role` are letters, digits, underscores, and `$`, starting with a letter or underscore. The names are quoted in the query, so they are used exactly as written; Snowflake stores an unquoted name in upper case, so write `TXN`, not `txn`, for a table created as `create table txn`. Column names come back the same way: an unquoted column `txn_id` is `TXN_ID` in Snowflake, so it does not match a spec column `txn_id` (column names are case sensitive). Use the target's names in a `rename` map, or create the columns with quoted lower-case names.

Credentials come only from environment variables. `SNOWFLAKE_USER` is required, with exactly one of `SNOWFLAKE_PASSWORD` or `SNOWFLAKE_PRIVATE_KEY_FILE` (key-pair authentication; set `SNOWFLAKE_PRIVATE_KEY_FILE_PWD` too when the key is encrypted). A `user`, `password`, `private_key`, `private_key_file`, `token`, or `authenticator` key in the spec is a malformed spec. No error message repeats the driver's text, because it can include the user name.

The dataset path for the allowlist is `snowflake://<account>/<database>/<schema>/<table>`. An entry `snowflake://<account>/<database>` covers every table in that database, `.../<schema>` every table in that schema, and the full path one table. Parts are compared exactly as written. A Snowflake path matches only a `snowflake://` entry. The allowlist is checked before the tool connects.

Rows are fetched 10,000 at a time. More than 1,000,000 rows is a read error. Each column is mapped by its Snowflake type: `NUMBER(p,s)` to `decimal(p,s)` (an integer column is `decimal(38,0)`); `FLOAT` to double; `TEXT` to string; `BOOLEAN`; `DATE`; `TIMESTAMP_NTZ` to timestamp as stored; `TIMESTAMP_LTZ` and `TIMESTAMP_TZ` to timestamp after moving the value to UTC. A missing value is null. `VARIANT`, `OBJECT`, `ARRAY`, `BINARY`, `TIME`, `GEOGRAPHY`, and any other type is a read error that names the column. A `FLOAT` amount column is `float-amount` unless the spec sets `cast`, as for Parquet.

A missing table (or one the role cannot read), no running warehouse, a failed sign-in, an account that cannot be reached, and missing credentials are read errors, exit 2. The login timeout is 60 seconds. The tool sets no statement timeout of its own; set `STATEMENT_TIMEOUT_IN_SECONDS` on the user or the warehouse to cap a long query.

snowflake-connector-python is needed: `pip install "qa-core-recon[snowflake]"` (version 3.12 or later, below 6). The role needs `USAGE` on the warehouse, database, and schema, and `SELECT` on the table.

This is tested with a fake connection: match, a changed row, an allowlist refusal before connecting, the exact statement and connector arguments, type mapping and nulls, unsupported types, the row limit, a missing table, no warehouse, sign-in and connection failures, missing or ambiguous credentials, a missing connector, and every spec error above. The connector arguments were also accepted by snowflake-connector-python 5.2.0 against an account name that does not exist (the connection failed as expected, and the error was reported as `cannot reach Snowflake account ...`). No run against a live Snowflake account has been recorded. The live procedure is in [snowflake-acceptance.md](snowflake-acceptance.md).

## Spec File

`recon.yaml` is parsed with PyYAML's safe loader. A repeated key at any level is a malformed spec: the error names the key and the line, and the last value is not kept. The packaged template is a valid example. `init` writes it, and `validate --spec` on that file exits 0, because both example paths sit inside the example allowlist. The template target is an example `s3://` path. `validate --check-data` on that file reads the example bucket, so it needs credentials and a bucket you can access. The tests in this repository use moto and do not call AWS.

| Field | Rule |
| ----- | ---- |
| `version` | Integer `1`. Any other version is rejected. |
| `source`, `target` | Each has `path` and `format`. Format is `csv`, `parquet`, or `iceberg`. Iceberg also has `table` and an optional `snapshot_id`. Format `glue` has `database`, `table`, optional `catalog_id`, `region`, and `partitions`, and no `path`. See Glue Data Catalog. |
| `source`, `target` | Each has `path` and `format`. Format is `csv`, `parquet`, or `iceberg`. Iceberg also has `table` and an optional `snapshot_id`. Format `glue` has `database`, `table`, optional `catalog_id` and `region`, and no `path`. See Glue Data Catalog. Format `jdbc` has `url`, `table`, `driver`, and optional `driver_jar`, `user_env`, `password_env`; see JDBC. Format `athena` has `database`, `table`, and optional `workgroup`, `region`, `output_location`; see Athena. Format `snowflake` has `account`, `database`, `schema`, `table`, and optional `warehouse` and `role`, and no `path`; see Snowflake. |
| `keys` | List of column names. Absent, null, or empty is a `missing-key` refusal. |
| `amounts` | List of `{column, scale}` with optional `cast`. `scale` is an integer from 0 through 38. `cast` is `half-even` or `half-up`. The list may be empty. |
| `group_by`, `hash_columns` | Lists of column names. Either list may be empty. |
| `tolerance` | `value` and `reason`. |
| `columns` | Optional map of column name to `normalize` and `tolerance`. See Column Rules. |
| `sampled` | Boolean. `true` means the spec describes a sample. |
| `allowlist` | List of local paths, `s3://` URIs, `jdbc:` URLs, `athena://<database>[/<table>]`, or `snowflake://<account>/<database>[/<schema>[/<table>]]` entries. An empty list allows no path. |

Unknown keys are rejected. Column names are non-empty single-line strings. Formats and the version number are exact: `csv`, `parquet`, `iceberg`, `glue`, `jdbc`, `athena`, `snowflake`, and integer `1`.

`sampled` must be a real boolean. Write `true` or `false`. A string such as `"false"` is a malformed spec. A missing `sampled` is a malformed spec, so an omitted declaration cannot be treated as a full reconciliation. A spec written by an earlier `init`, before this field existed, must add `sampled: false` before it will validate. `sampled: true` loads successfully. `validate` prints `spec ok`. `validate --check-data` refuses with `sample-only` and does not start Spark. An allowlisted `s3://` path is read after Spark starts. See S3.

`amounts[].cast`, when present, must be the string `half-even` or `half-up`. Null, a number, or any other string is a malformed spec. Omitting the key means there is no cast rule.

`tolerance.value` is a monetary amount. It must be a quoted string, parsed with `decimal.Decimal`. A YAML float is an error and is never converted. A YAML integer is an error too, because only a quoted string keeps the exact digits. The value must be finite and zero or greater. Zero may have an empty reason. A value above zero needs a reason that contains something other than whitespace.

Paths are local paths or `s3://bucket/key` URIs (a `jdbc` dataset's path is its URL, an `athena` dataset's is `athena://<database>/<table>`, and a `snowflake` dataset's is `snowflake://<account>/<database>/<schema>/<table>`). Any other scheme is a malformed spec, which exits 2 with `qa-core-recon: error:`, and is not a `path-not-allowed` refusal. A local path whose first segment contains a colon is malformed too. That segment is taken from the path text, split on `/` and `\`, skipping empty pieces and `.`, before `..` is folded. `file:/etc/hosts`, `file:/../tmp/x.csv`, and `./file:/../etc` are rejected. Spark would open them as absolute files. A local segment must not contain a glob character (`*`, `?`, `[`, `]`, `{`, `}`, or `\`). Spark expands those, so `p/a[1].csv` can read a different file. A file of that shape inside a directory is a read error and is not opened.

## Allowlist Matching

Matching compares normalised whole path components. It reads the path text in the spec. It does not look at the filesystem, so it does not resolve symlinks and it does not treat the path as relative to the spec file or the current directory. Readers run this same check again before opening a file.

| Path | Allowlist Entry | Result |
| ---- | --------------- | ------ |
| `./data/x.csv` | `./data` | Allowed. `data` is one whole component, and `x.csv` sits under it. |
| `./database/x.csv` | `./data` | Outside. `database` and `data` are different components. |
| `./data/../data/x.csv` | `./data` | Allowed. Normalisation folds this back to `data/x.csv`. |
| `./data/../../secret.csv` | `./data` | Outside. `..` climbs out of `data`. |
| `./data/x.csv` | `./data/` | Allowed. A trailing slash does not add a component. |
| `s3://demo-bucket/curated/payments` | `s3://demo-bucket` | Allowed. The bucket matches, then the key sits under it. |
| `s3://demo-bucket-other/file.csv` | `s3://demo-bucket` | Outside. The bucket name differs by a whole component. |
| `s3://demo-bucket/curated2/file.csv` | `s3://demo-bucket/curated` | Outside. `curated2` and `curated` are different key components. |
| `s3://demo-bucket/curated/payments/` | `s3://demo-bucket/curated/` | Allowed. One trailing slash is not a component. |
| `/data/x.csv` | `./data` | Outside. An absolute path matches only an absolute entry. |

An `s3://` path matches only an `s3://` entry, by bucket and then by key components. Key segments are literal. A segment that is `.` or `..`, an empty segment, a query (`?`), a fragment (`#`), or a glob character (`*`, `?`, `[`, `]`, `{`, `}`, or `\`) makes the spec malformed. The same glob characters are rejected in every segment of a local path and a local allowlist entry. One trailing slash is allowed and is not an empty segment. A second slash, as in `s3://bucket/key//`, is an empty segment and is rejected. Comparison is case sensitive. Bucket names must follow the S3 naming rules. See S3.

An allowlist entry that normalises to an empty path (`.` or `./data/..`), the filesystem root (`/`), or a path that still contains `..` is a malformed spec. A source or target path may still use `..`; that path is normalised and then compared with the allowlist.
