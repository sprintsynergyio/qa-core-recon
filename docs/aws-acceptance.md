# Live AWS Acceptance

`scripts/aws_acceptance.py` runs qa-core-recon against a real S3 bucket, and optionally a real Glue Data Catalog table. It records the exit codes next to the expected ones. A live `--extended` result for 0.3.0 was recorded on 2026-12-04 in `ap-southeast-2` on PySpark 3.5.10: all 22 checks as expected. See `docs/acceptance/aws-2026-12-04.md`. The earlier 0.2.0 8-case result is in `docs/acceptance/aws-2026-12-03.md`. The script is also tested against moto (`tests/test_aws_acceptance.py`), including a full `--extended --glue-database` run. A live run on the default PySpark 4.1 line has not been done. Athena unit tests use a stubbed client; moto cannot serve botocore's Athena protocol.

## What the run does

1. Checks the caller with `sts:GetCallerIdentity` and checks the bucket with `HeadBucket`. If either fails, it exits 2 before uploading anything.
2. Uploads the demo files `examples/demo/data/{match,changed-rows}/{source,target}.csv` under one prefix. The default prefix is `qa-core-recon-acceptance/<UTC time>-<random>`.
3. Writes one spec per case and runs `validate --check-data` and `run --force` for each:

   | Case | `validate --check-data` | `run` |
   | ---- | ----------------------- | ----- |
   | `match` | 0 | 0 (`match`) |
   | `changed-rows` | 0 | 1 (`mismatch`) |
   | `outside-allowlist` (same files, allowlist on another prefix) | 2 | 2 (`refused`, `path-not-allowed`) |
   | `glue-match`, only with `--glue-database` and a version that has `format: glue` | 0 | 0 (`match`) |
   | `parquet-match`, only with `--extended`: the match source written as Parquet by a local Spark session and uploaded to `<prefix>/parquet/match-source/` | 0 | 0 (`match`) |
   | `iceberg-match`, only with `--extended`: the match source written by Spark as the Iceberg table `payments.txn` in a Hadoop catalog at `s3://<bucket>/<prefix>/iceberg` | 0 | 0 (`match`) |
   | `glue-parquet`, with `--extended` and `--glue-database`: a Glue Parquet table on the Parquet files | 0 | 0 (`match`) |
   | `glue-iceberg`, with `--extended` and `--glue-database`: a Glue Iceberg table (`table_type` `ICEBERG`, `metadata_location` = the newest metadata file) | 0 | 0 (`match`) |
   | `glue-partitioned`, with `--extended` and `--glue-database`: a Hive-partitioned Glue CSV table, one partition per `txn_date` (5 partitions, `txn_date=YYYY-MM-DD/part-00000.csv`) | 0 | 0 (`match`, 5 partitions read) |
   | `glue-partition-filter`, with `--extended` and `--glue-database`: the partitioned table with `partitions: {txn_date: ["2024-03-01", "2024-03-02"]}` against a target holding only those two dates | 0 | 0 (`match`, 2 partitions read) |
   | `athena-match`, with `--extended`, `--glue-database`, and a version that has `format: athena`: the `glue-match` CSV table read through Athena in `--athena-workgroup` (default `primary`), results written to `<prefix>/athena-results/` | 0 | 0 (`match`) |

4. Deletes the objects it uploaded and the Glue tables it created (with their partitions). Spark chooses the Iceberg file names, so with `--extended` it also lists and deletes every object under `<prefix>/iceberg/` and `<prefix>/athena-results/`; the prefix is unique to the run. With `--keep`, it leaves them. It never deletes anything it did not create.
5. Writes `acceptance.json` and `acceptance.md` to `--work`, or to a temporary directory whose path is printed. The files hold the version, region, bucket, prefix, and the exit codes. They hold no credentials. When a case does not match, the CLI's stderr is kept for that case in both files.

Exit codes: 0 when every case is as expected, 1 when one is not, 2 when the run could not start.

## Prerequisites

- Python 3.11, 3.12, or 3.13. Do not use a 3.15 pre-release: `import boto3` can fail even after `pip install boto3`, and the script then reports a misleading missing-package error.
- Java 17, with `JAVA_HOME` pointing at it. Java 23 is not supported: Spark then fails with `JAVA_GATEWAY_EXITED`.

On macOS with Homebrew:

```bash
brew install python@3.12 openjdk@17
python3.12 -m venv .venv && source .venv/bin/activate
export JAVA_HOME="$(brew --prefix openjdk@17)/libexec/openjdk.jdk/Contents/Home"
export PATH="$JAVA_HOME/bin:$PATH"
java -version   # must say 17, not 23
```

Add the two `export` lines to `~/.zshrc` so a new terminal keeps Java 17 ahead of any other JDK (for example Java 23 from `brew install openjdk`).

## What the owner provides

| Item | Choice |
| ---- | ------ |
| Account | A sandbox or non-production AWS account. |
| Region | One region for both the bucket and the Glue database, for example `eu-west-1`. Pass it as `--region`. The script also sets `AWS_REGION` for the CLI when it is unset. |
| Bucket | An existing bucket in that region, used only for this check. For example `sprintsynergy-recon-acceptance-<account id>`. Keep Block Public Access on. The default SSE-S3 encryption works. If the bucket uses SSE-KMS, add `kms:Decrypt` and `kms:GenerateDataKey` on that key. |
| Glue database (optional) | An existing database, for example `recon_acceptance`, created once with `aws glue create-database --database-input Name=recon_acceptance`. The script creates and deletes one table in it, or four with `--extended` (`<name>`, `<name>_parquet`, `<name>_iceberg`, `<name>_partitioned`, all named `qa_core_recon_acceptance_*`). |
| Credentials | Prefer short-lived credentials on the default chain: IAM Identity Center (`aws sso login --profile recon-sandbox`, then `export AWS_PROFILE=recon-sandbox`), or an assumed role. Never put credentials in a spec, a commit, or a CI secret for this. |

If the account has no IAM Identity Center (the AWS free plan does not include it), create an IAM user, attach an inline copy of the policy below, and create an access key used only for this run. Configure it with `aws configure --profile recon-sandbox`, then `export AWS_PROFILE=recon-sandbox`. Deactivate and delete the access key when the run is finished. Do not leave a long-lived key in place, and never paste the keys into chat or a commit.

## IAM policy for the acceptance run

Replace `REGION`, `ACCOUNT`, `BUCKET`, and `DATABASE`. The object prefix is still `qa-core-recon-acceptance/`. `WORKGROUP` is the `--athena-workgroup` value (default `primary`). Leave out the Glue and Athena statements when you do not pass `--glue-database`, and the two Athena statements when you do not pass `--extended`.

The `s3:ListBucket` statement must have no prefix condition. The script's bucket check uses `HeadBucket`, which AWS authorizes as `s3:ListBucket` on the bucket with no prefix. A `s3:prefix` condition on that statement returns HTTP 403 and the run exits before it uploads anything.

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "ListBucket",
      "Effect": "Allow",
      "Action": "s3:ListBucket",
      "Resource": "arn:aws:s3:::BUCKET"
    },
    {
      "Sid": "ReadWriteAcceptanceObjects",
      "Effect": "Allow",
      "Action": ["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:AbortMultipartUpload"],
      "Resource": "arn:aws:s3:::BUCKET/qa-core-recon-acceptance/*"
    },
    {
      "Sid": "AcceptanceGlueTable",
      "Effect": "Allow",
      "Action": [
        "glue:GetDatabase",
        "glue:GetTable",
        "glue:CreateTable",
        "glue:DeleteTable",
        "glue:GetPartitions",
        "glue:CreatePartition",
        "glue:DeletePartition",
        "glue:BatchDeletePartition"
      ],
      "Resource": [
        "arn:aws:glue:REGION:ACCOUNT:catalog",
        "arn:aws:glue:REGION:ACCOUNT:database/DATABASE",
        "arn:aws:glue:REGION:ACCOUNT:table/DATABASE/qa_core_recon_acceptance_*"
      ]
    },
    {
      "Sid": "AcceptanceAthenaQuery",
      "Effect": "Allow",
      "Action": [
        "athena:GetWorkGroup",
        "athena:StartQueryExecution",
        "athena:GetQueryExecution",
        "athena:GetQueryResults",
        "athena:StopQueryExecution"
      ],
      "Resource": "arn:aws:athena:REGION:ACCOUNT:workgroup/WORKGROUP"
    },
    {
      "Sid": "AthenaResultsBucket",
      "Effect": "Allow",
      "Action": "s3:GetBucketLocation",
      "Resource": "arn:aws:s3:::BUCKET"
    }
  ]
}
```

`HeadBucket` is covered by this unrestricted `s3:ListBucket` on the bucket. `sts:GetCallerIdentity` needs no permission. The CLI also lists a key as a prefix when it checks for a directory; `s3:ListBucket` on this bucket covers that. Object reads and writes stay limited to the `qa-core-recon-acceptance/` prefix.

Changes for 0.3 (`--extended`): `glue:GetPartitions` is what qa-core-recon itself calls to read a partitioned table. `glue:CreatePartition` lets the script register the five `txn_date` partitions. The script never calls `glue:DeletePartition` or `glue:BatchDeletePartition`; they are listed so that deleting the partitioned table is not refused in an account that checks them, and can be dropped if your `DeleteTable` succeeds without them. `s3:AbortMultipartUpload` lets Spark's S3A client clean up if an Iceberg write is interrupted; the demo files are small enough for single-part uploads. The Iceberg write itself uses `s3:PutObject`, `s3:GetObject`, `s3:DeleteObject`, and `s3:ListBucket`, all already in the policy.

For `athena-match`, qa-core-recon itself calls `StartQueryExecution`, `GetQueryExecution`, `GetQueryResults`, and `StopQueryExecution` (the last only on its timeout). `athena:GetWorkGroup` is not used by the tool; it is there so you can pre-check that the workgroup exists and does not enforce its own result location (`aws athena get-work-group`). If that pre-check is denied, you can skip it; the run itself reports a clear error. Athena reads the table with the caller's own permissions, so it also uses `glue:GetDatabase`, `glue:GetTable`, `glue:GetPartitions`, `s3:ListBucket`, and `s3:GetObject`, and writes its result with `s3:PutObject` and `s3:GetBucketLocation` under `<prefix>/athena-results/`. If the workgroup enforces its own result location ("Override client-side settings"), Athena writes there instead: the run then needs `s3:PutObject` and `s3:GetObject` on that location, and the script does not clean it up. Athena charges per query by data scanned (the demo table is under 1 KB; the minimum charge is 10 MB per query).

`s3:PutObject`, `s3:DeleteObject`, `glue:CreateTable`, and `glue:DeleteTable` are only there so the script can set up and clean up. qa-core-recon itself only reads. For everyday use, give the role `s3:ListBucket` and `s3:GetObject` on the data prefix, plus `glue:GetTable` on the tables when you use `format: glue`.

## Run it

From the repository root, with the prerequisites above and a virtualenv already using Python 3.11, 3.12, or 3.13:

```bash
pip install -e ".[dev,glue]"
export AWS_PROFILE=recon-sandbox    # or any other short-lived credentials
python scripts/aws_acceptance.py \
  --bucket sprintsynergy-recon-acceptance-ACCOUNT \
  --region eu-west-1 \
  --work acceptance-out
# optional Glue case:
#   --glue-database recon_acceptance
# optional 0.3 cases (Parquet, Iceberg, partitioned Glue, and Athena with
# --glue-database; starts a local Spark session):
#   --extended
#   --athena-workgroup primary
```

The first run downloads the `hadoop-aws` and AWS SDK jars (and, with `--extended`, the Iceberg runtime) into the Ivy cache and checks their SHA-256.

To reproduce one case after a run with `--keep`, stay in the repository root and pass `--spec`. The file path is not a positional argument:

```bash
qa-core-recon validate --spec acceptance-out/specs/match.yaml --check-data
```

## Record the result

When the summary says `all cases as expected`, copy `acceptance-out/acceptance.md` to `docs/acceptance/aws-<date>.md` in a pull request. Then change the Real AWS row in `docs/release-acceptance.md` and the README results section to point at it. Recorded results include `docs/acceptance/aws-2026-12-04.md` (0.3.0 `--extended`) and `docs/acceptance/aws-2026-12-03.md` (0.2.0).

Unset `QA_CORE_RECON_S3_ENDPOINT` and `QA_CORE_RECON_GLUE_ENDPOINT` before a live run. When they are set, every request goes to that endpoint instead of AWS.
