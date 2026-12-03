# Live AWS Acceptance

`scripts/aws_acceptance.py` runs qa-core-recon against a real S3 bucket, and optionally a real Glue Data Catalog table. It records the exit codes next to the expected ones. No live result has been recorded in this repository yet. The script is tested against moto only (`tests/test_aws_acceptance.py`). A live result counts only after the owner runs it on a sandbox account and commits the summary.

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

4. Deletes the objects it uploaded and the Glue table it created. With `--keep`, it leaves them. It never deletes anything it did not create.
5. Writes `acceptance.json` and `acceptance.md` to `--work`, or to a temporary directory whose path is printed. The files hold the version, region, bucket, prefix, and the exit codes. They hold no credentials. When a case does not match, the CLI's stderr is kept for that case.

Exit codes: 0 when every case is as expected, 1 when one is not, 2 when the run could not start.

## What the owner provides

| Item | Choice |
| ---- | ------ |
| Account | A sandbox or non-production AWS account. |
| Region | One region for both the bucket and the Glue database, for example `eu-west-1`. Pass it as `--region`. The script also sets `AWS_REGION` for the CLI when it is unset. |
| Bucket | An existing bucket in that region, used only for this check. For example `sprintsynergy-recon-acceptance-<account id>`. Keep Block Public Access on. The default SSE-S3 encryption works. If the bucket uses SSE-KMS, add `kms:Decrypt` and `kms:GenerateDataKey` on that key. |
| Glue database (optional) | An existing database, for example `recon_acceptance`, created once with `aws glue create-database --database-input Name=recon_acceptance`. The script creates and deletes one table in it. |
| Credentials | Short-lived credentials on the default chain: IAM Identity Center (`aws sso login --profile recon-sandbox`, then `export AWS_PROFILE=recon-sandbox`), or an assumed role. Do not use long-lived access keys, and never put credentials in a spec, a commit, or a CI secret for this. |

## IAM policy for the acceptance run

Replace `REGION`, `ACCOUNT`, `BUCKET`, and `DATABASE`. The prefix is fixed to `qa-core-recon-acceptance/`. Leave out the Glue statement when you do not pass `--glue-database`.

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "ListAcceptancePrefix",
      "Effect": "Allow",
      "Action": "s3:ListBucket",
      "Resource": "arn:aws:s3:::BUCKET",
      "Condition": {"StringLike": {"s3:prefix": ["qa-core-recon-acceptance", "qa-core-recon-acceptance/*"]}}
    },
    {
      "Sid": "ReadWriteAcceptanceObjects",
      "Effect": "Allow",
      "Action": ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"],
      "Resource": "arn:aws:s3:::BUCKET/qa-core-recon-acceptance/*"
    },
    {
      "Sid": "AcceptanceGlueTable",
      "Effect": "Allow",
      "Action": ["glue:GetTable", "glue:CreateTable", "glue:DeleteTable", "glue:GetDatabase"],
      "Resource": [
        "arn:aws:glue:REGION:ACCOUNT:catalog",
        "arn:aws:glue:REGION:ACCOUNT:database/DATABASE",
        "arn:aws:glue:REGION:ACCOUNT:table/DATABASE/qa_core_recon_acceptance_*"
      ]
    }
  ]
}
```

`HeadBucket` is covered by `s3:ListBucket`. `sts:GetCallerIdentity` needs no permission. The CLI also lists a key as a prefix when it checks for a directory, so it needs `s3:ListBucket`, which the condition above allows.

`s3:PutObject`, `s3:DeleteObject`, `glue:CreateTable`, and `glue:DeleteTable` are only there so the script can set up and clean up. qa-core-recon itself only reads. For everyday use, give the role `s3:ListBucket` and `s3:GetObject` on the data prefix, plus `glue:GetTable` on the tables when you use `format: glue`.

## Run it

From a checkout, on Linux with Java 17:

```bash
python3.11 -m venv .venv && . .venv/bin/activate
pip install -e ".[dev]"            # boto3 comes with moto; add [glue] once it exists
export AWS_PROFILE=recon-sandbox    # or any other short-lived credentials
python scripts/aws_acceptance.py \
  --bucket sprintsynergy-recon-acceptance-ACCOUNT \
  --region eu-west-1 \
  --work acceptance-out
# optional Glue case:
#   --glue-database recon_acceptance
```

The first run downloads the `hadoop-aws` and AWS SDK jars into the Ivy cache and checks their SHA-256.

## Record the result

When the summary says `all cases as expected`, copy `acceptance-out/acceptance.md` to `docs/acceptance/aws-<date>.md` in a pull request. Then change the Real AWS row in `docs/release-acceptance.md` and the README S3 paragraph to point at it. Until then, the README and the release notes say S3 and Glue are tested with moto only.

Unset `QA_CORE_RECON_S3_ENDPOINT` and `QA_CORE_RECON_GLUE_ENDPOINT` before a live run. When they are set, every request goes to that endpoint instead of AWS.
