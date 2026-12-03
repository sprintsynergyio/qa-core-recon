## What changes

<!-- One feature or fix. What it does and why. -->

## How it is tested

<!-- Tests added or changed. Anything tested only with moto must say "needs owner AWS run". -->

## Checklist

- [ ] `ruff check .`, `ruff format --check .`, and `pytest -q` pass locally
- [ ] Tests cover the change (a bug fix has a test that fails without it)
- [ ] `CHANGELOG.md` has a line under `## Unreleased`
- [ ] `docs/reference.md`, `STATE.md`, and `ROADMAP.md` match the code, where affected
- [ ] No claim of real-AWS support without a recorded owner run
- [ ] Without a new spec option, existing specs give the same result
- [ ] New GitHub Actions are pinned to a commit SHA
