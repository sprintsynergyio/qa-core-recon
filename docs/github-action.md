# GitHub Action And JUnit Report

## JUnit XML

`qa-core-recon junit` turns a `report.json` into a JUnit XML file that CI systems show as test results.

```bash
qa-core-recon run --spec recon.yaml --out out
qa-core-recon junit --report out/report.json --out out/junit.xml
```

- One test suite, `qa-core-recon`. Each check in the report is one test case, named after the check (`row_count`, `amount_sum`, and so on).
- A check with status `mismatch` has a `<failure>`. Its body is the check's `details` as sorted JSON, so the counts and examples are the same as in the report.
- A refused report has one test case, `refused`, with one `<error>` per refusal.
- The suite has `spec_sha256`, `status`, and `version` properties. There is no timestamp or host name, and every `time` is `0`, so the same report always gives the same file.
- The XML only mirrors the report. It does not re-check anything.

Exit codes: `0` when the file was written. With `--exit-status`, the command instead exits with the report's own code: `0` match, `1` mismatch, `2` refused. A report that cannot be read, is not a qa-core-recon report, or a file that cannot be written exits `2`.

## Reusable Action

`action.yml` at the repository root is a composite action. It installs Java 17 and Python, installs qa-core-recon from the action's own ref (not from PyPI), creates the parent of `out`, runs `qa-core-recon run --force`, writes the JUnit file, and appends `report.md` to the job summary.

```yaml
jobs:
  recon:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v5
      - id: recon
        uses: sprintsynergyio/qa-core-recon@<commit-sha>   # pin a full commit SHA or a release tag
        with:
          spec: recon/payments.yaml
          out: recon-out
          junit: recon-out/junit.xml
      - if: always()
        uses: actions/upload-artifact@v4
        with:
          name: recon-report
          path: recon-out
```

| Input | Default | Meaning |
| ----- | ------- | ------- |
| `spec` | required | Path to the spec, relative to the workspace. |
| `out` | `qa-core-recon-out` | Directory for `report.json`, `report.md`, and any `mismatches/` export. |
| `junit` | `qa-core-recon-out/junit.xml` | JUnit file. An empty value skips it. |
| `fail-on-mismatch` | `true` | Fail the step on exit code 1. A refusal or an error (exit 2) always fails. |
| `python-version` | `3.11` | 3.11, 3.12, or 3.13. |
| `setup` | `true` | Set to `false` when the job already has Python and Java 17. |

| Output | Meaning |
| ------ | ------- |
| `status` | `match`, `mismatch`, `refused`, or `error` (exit 2 with no report). |
| `exit-code` | The `run` exit code. |
| `report` | Path to `report.json`. |

Inputs reach the shell only through environment variables. The action runs on Linux runners only, which is the supported runtime. Reading `s3://` paths needs AWS credentials in the job, for example from `aws-actions/configure-aws-credentials` with an OIDC role. Do not put keys in the spec. To pick a Spark master, set `QA_CORE_RECON_SPARK_MASTER` in the step's `env` once the configurable master is released.

The `action (demo)` job in `.github/workflows/ci.yml` runs this action on the match and changed-rows demo specs for every pull request and checks the outputs and the JUnit file.
