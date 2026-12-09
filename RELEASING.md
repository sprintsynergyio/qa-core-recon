# Releasing

These steps publish `qa-core-recon` 0.5.0 to PyPI. The publish workflow uses a Trusted Publisher. It does not use an API token. What this version ships, and what it leaves out, is in `docs/release-acceptance.md`.

0.1.0, 0.1.1, 0.2.0, 0.3.0, and 0.4.0 are already on PyPI. 0.4.0 is the latest release until this version is tagged. The Trusted Publisher and the GitHub `pypi` environment were added for 0.1.0. Confirm they are still in place, then create the `v0.5.0` GitHub Release from `main`. This repository does not publish from a pull request. This version-bump pull request does not tag and does not publish.

## Confirm The Project And Publisher

Open <https://pypi.org/project/qa-core-recon/>.

The page should show 0.4.0 until 0.5.0 is published, then 0.5.0. If the project is missing, or if it belongs to a different owner, stop.

Sign in to pypi.org as an owner of `qa-core-recon`. Open the account menu, then Publishing, and confirm a Trusted Publisher with these values:

| Field | Value |
| ----- | ----- |
| PyPI project name | `qa-core-recon` |
| Owner | `sprintsynergyio` |
| Repository name | `qa-core-recon` |
| Workflow name | `publish.yml` |
| Environment name | `pypi` |

If that publisher is missing, add it with those values before you create the release. The publisher accepts uploads only from that GitHub workflow in that environment.

## Confirm The GitHub Environment

In the GitHub repository, open Settings, then Environments, and confirm an environment named `pypi`.

You can add a required reviewer on that environment. The workflow then waits for approval before it publishes. Leave the rule off when the release should publish as soon as the workflow starts.

## Before The Version Bump

Every 0.5.0 row in `ROADMAP.md` must be on `main`. A feature that only ran against moto, a stub, or a fake connection stays marked as not live-verified in the docs. Glue and Athena views have no recorded live AWS run. The Snowflake reader has no recorded live run. The Delta Lake reader has no recorded Databricks or real-S3 run. No Windows run against real AWS has been recorded. The 5,000-row recording was made with 0.4.0. Those limits belong in the release notes.

The version-bump pull request changes `src/qa_core_recon/__init__.py` to `0.5.0`, moves the CHANGELOG `Unreleased` entries under `## 0.5.0 - <date>`, and updates `docs/release-acceptance.md` for 0.5.0. A version bump also changes the `version` in every `examples/demo/expected/*/report.json` and `report.md`, and in `examples/demo/expected/changed-rows/report.html` (regenerate it with `qa-core-recon html --report examples/demo/expected/changed-rows/report.json --out examples/demo/expected/changed-rows/report.html`).

## Create Release v0.5.0

Merge the 0.5.0 version-bump pull request last, after every 0.5.0 feature pull request. Then create the release from `main`, after that merge commit is on `main`:

1. Open Releases, then Draft a new release.
2. Set the tag to `v0.5.0` and create that tag from `main`.
3. Set the release title to `v0.5.0`.
4. Paste the release notes from the pull request body.
5. Publish the release.

The publish workflow runs when a GitHub release is published, and when a tag named `v*` is pushed. It does not run on a pull request or on a push to a branch. Publishing the Release creates the tag, so do not also push the tag by hand. That would start a second Publish run.

Do not tag or publish from a computer that is still on a branch. The tag must point at the merge commit on `main`.

## Watch The Workflow

Open the Actions tab and watch the Publish workflow (`publish.yml`) for that release.

The workflow builds the sdist and the wheel, then publishes them with `pypa/gh-action-pypi-publish`. A green run means PyPI accepted the files. A skipped-existing result means 0.5.0 was already on PyPI. That is not a successful first upload of this version.

## Verify The Install

Use a new virtual environment:

```bash
python3.11 -m venv /tmp/qa-core-recon-verify
source /tmp/qa-core-recon-verify/bin/activate
pip install qa-core-recon==0.5.0
qa-core-recon --version
```

The version line is `qa-core-recon 0.5.0`.

## Yank A Release

A yank tells installers to skip that version unless the user pins it. The files stay on PyPI. `pip install qa-core-recon==0.2.0` still works after a yank of 0.2.0. `pip install qa-core-recon` moves on to a later version.

To yank a version:

1. Sign in to pypi.org as an owner of `qa-core-recon`.
2. Open the project, then the version you want to yank (for example 0.5.0).
3. Choose Yank, and write a short reason.

This repository does not store a PyPI token, so the yank is done on the website. Do not delete the files from the publish workflow. PyPI will not accept another upload of the same version. Publish a new version when users need a fixed package.
