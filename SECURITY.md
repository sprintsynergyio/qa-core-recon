# Security Policy

## Supported Versions

| Version | Supported |
| ------- | --------- |
| 0.3.x | Yes, once released |
| 0.2.x | Yes |
| 0.1.x and older | No. Upgrade to the latest 0.2.x. |

Fixes land on `main` and ship in the next patch release of each supported line.

## Reporting A Vulnerability

Please report privately. Do not open a public issue, discussion, or pull request for a security problem.

- Email `usman@sprintsynergy.com` with the subject `qa-core-recon security`.
- When GitHub private vulnerability reporting is turned on for this repository, you can also use the Security tab, then "Report a vulnerability".

Include the qa-core-recon version (`qa-core-recon --version`), the Python, Java, and PySpark versions, the operating system, a minimal spec that shows the problem, and what an attacker could do with it. Remove real credentials, bucket names, and data before you send anything.

We aim to acknowledge a report within 3 working days and to agree a fix and disclosure date with you. Credit is given in the release notes unless you ask us not to.

## Security Model

qa-core-recon is read-only against your data. These points describe the code as it is today:

- It reads the source and target datasets and never writes to them. It does not write to S3. Reports, JUnit XML, and mismatch exports are written only to the local `--out` directory.
- The only AWS Glue API call is `GetTable`. It does not create, change, or delete Glue databases or tables.
- Every source and target path must sit inside the spec's `allowlist`, including the location a Glue table resolves to. A path outside it is refused before any read.
- AWS credentials stay on the AWS default credential chain. They are not written to the spec, the Spark configuration that is logged, or the reports.
- The Iceberg runtime, `hadoop-aws`, and `aws-java-sdk-bundle` jars are checked against SHA-256 pins before Spark starts. A mismatch stops the run.
- GitHub Actions in this repository are pinned to commit SHAs. PyPI releases use a Trusted Publisher, not an API token.
- No AI model decides pass or fail. The checks are deterministic code.

`scripts/aws_acceptance.py` is a test harness, not part of the tool. It does write: it uploads fixtures under one prefix of a bucket you name, creates and deletes Glue tables in a database you name, and cleans up afterwards. Run it only in a sandbox account with the policy in `docs/aws-acceptance.md`.

## Out Of Scope

- Problems in Spark, Hadoop, the AWS SDK, or Iceberg themselves. Report those upstream. We will still update a pin when a fixed version is available.
- Findings that need an attacker who can already edit your spec file, your jar cache, or your AWS credentials.
