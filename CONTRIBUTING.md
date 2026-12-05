# Contributing

Thanks for helping with qa-core-recon. This file covers how to set up, what a pull request needs, and the rules the project keeps.

## Ground Rules

- **Deterministic.** The same spec and data give byte-identical `report.json` and `report.md`. No timestamps, no random order, no AI model deciding pass or fail.
- **Read-only.** The tool never writes to the source, the target, S3, or the Glue Data Catalog. Output goes only to the local `--out` directory.
- **Strict by default.** A new comparison rule is opt-in in the spec. Without it, a 0.2.x spec must keep its current result.
- **Docs match code.** Every claim in `README.md`, `docs/`, `STATE.md`, and `ROADMAP.md` must be backed by code and a test in the same pull request. Something tested only with moto is not described as working on real AWS. Mark it as needing an owner AWS run and add the case to `scripts/aws_acceptance.py`.
- **No security reports in public.** See `SECURITY.md`.

## Set Up

You need Python 3.11, 3.12, or 3.13, Java 17, and Linux or macOS. CI runs on Ubuntu, macOS, and Windows. On Windows, install the Visual C++ 2010 runtime and run `python scripts\install_winutils.py` first (see docs/reference.md, Windows); 36 tests are skipped there (`tests/windows_skip.txt` lists the named skips), and tests build spec paths with `tests/support.py::spec_path` so they work without a drive letter.

```bash
git clone https://github.com/sprintsynergyio/qa-core-recon.git
cd qa-core-recon
python3.11 -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"
java -version   # must say 17
```

If `java -version` shows another version, point `JAVA_HOME` at a Java 17 install and put `$JAVA_HOME/bin` first on `PATH`. Spark fails with `JAVA_GATEWAY_EXITED` on an unsupported Java.

## Before You Push

```bash
ruff check .
ruff format --check .
pytest -q --cov --cov-report=term   # CI fails under the floor in pyproject.toml
```

The full suite starts one local Spark session and a moto server. The first Iceberg or `s3://` test downloads the pinned jars into `~/.cache/qa-core-recon/ivy`.

## Pull Requests

- Branch from `main`, one feature or fix per pull request. Never push to `main`.
- Add or change tests with the code. A bug fix needs a test that fails without it.
- Add a line under `## Unreleased` in `CHANGELOG.md`.
- Update `STATE.md` when what works changes, and `ROADMAP.md` when an item moves.
- A new spec key needs spec validation with clear error messages, an entry in `docs/reference.md`, and report output when it changes a result.
- Changing a jar version or hash follows "Update A Jar Pin" in `docs/reference.md`.
- New GitHub Actions are pinned to a full commit SHA with the tag in a comment.
- CI must be green. Maintainers merge, tag, and publish; see `RELEASING.md`.

## Reporting Bugs And Asking For Features

Use the issue templates. A bug report needs the spec (with paths and secrets removed), `report.json` or the error output, `qa-core-recon --version`, and your Python, Java, and PySpark versions.

## License

By contributing, you agree that your contribution is licensed under the project's license (see `LICENSE`).
