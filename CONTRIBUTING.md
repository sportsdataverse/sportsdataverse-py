<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [Contributing to sportsdataverse-py](#contributing-to-sportsdataverse-py)
  - [Development setup](#development-setup)
    - [Coverage numbers](#coverage-numbers)
    - [Worktrees](#worktrees)
  - [Python version support](#python-version-support)
  - [Code standards for new modules](#code-standards-for-new-modules)
  - [Quality gates (`quality.yml`)](#quality-gates-qualityyml)
    - [The scoreboard and its baselines](#the-scoreboard-and-its-baselines)
    - [Mutation registry](#mutation-registry)
  - [Deprecating a public API](#deprecating-a-public-api)
  - [Codegen and the docs site](#codegen-and-the-docs-site)
  - [Adding a league](#adding-a-league)
  - [Test fixtures](#test-fixtures)
    - [Parser data diff (`data-diff.yml`)](#parser-data-diff-data-diffyml)
  - [Documentation & the docs site](#documentation--the-docs-site)
    - [Updating docs (everyday — including a commit after a release)](#updating-docs-everyday--including-a-commit-after-a-release)
    - [At release time](#at-release-time)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# Contributing to sportsdataverse-py

`sportsdataverse-py` is the Python sister to the SportsDataverse R packages
(`wehoop`, `hoopR`, `cfbfastR`, etc.), providing tidy access to play-by-play,
box score, schedule, and roster data across multiple sports. See the
[README](README.md) for an overview of the package and supported data sources.

This document captures the conventions contributors should follow when
adding or modifying code in this repository.

## Development setup

This project uses [uv](https://docs.astral.sh/uv/) as its canonical package
manager. uv reads PEP 621 `[project]` and PEP 735 `[dependency-groups]`
metadata directly from `pyproject.toml` — there is no `requirements.txt`
or `setup.py` source-of-truth anymore.

Install uv:

```sh
# macOS / Linux
curl -LsSf https://astral.sh/uv/install.sh | sh

# Windows (PowerShell)
powershell -ExecutionPolicy ByPass -c "irm https://astral.sh/uv/install.ps1 | iex"
```

See the [uv install docs](https://docs.astral.sh/uv/getting-started/installation/)
for other options.

Common workflow from the repo root:

```sh
# Create the venv and install runtime + all extras + the dev group
uv sync --all-extras --dev

# Run the test suite
uv run pytest

# Type-check
uv run mypy   # the [tool.mypy] files list scopes it; a path argument breaks the ratchet

# Lint
uv run ruff check --no-fix sportsdataverse/

# Add a new runtime dep
uv add some-package

# Add a new dev-only dep
uv add --dev some-package
```

`uv.lock` is committed so every contributor gets a reproducible install. If
you bump a dep or the package `version`, run `uv lock` and commit the
regenerated lockfile alongside the `pyproject.toml` change; the `quality`
workflow fails on a stale lock.

**pip fallback.** Contributors who cannot use uv can still install from the
`[project.optional-dependencies]` table:

```sh
pip install -e ".[tests]"
```

**Conda fallback.** Contributors who prefer conda can build the package
locally from the recipe in `recipe/`:

```sh
conda install -n base conda-build
conda build recipe/
conda install --use-local sportsdataverse
```

See [`recipe/README.md`](recipe/README.md) for the full conda workflow,
including the conda-forge feedstock submission flow.

### Coverage numbers

The README shows two coverage badges. Both numbers come from the `coverage delta (offline suite)`
job in `.github/workflows/quality.yml` when it runs on `main` (nightly, or a dispatch on `main`).
The **coverage** badge reads the shields.io endpoint JSON that its `publish coverage badge (main only)`
job writes to the orphan `badges` branch. The **coverage (all, incl. generated)** badge reads
[Codecov](https://app.codecov.io/gh/sportsdataverse/sportsdataverse-py), which receives that job's
`coverage.xml`. The badge publisher also writes the total to `badges/coverage-all.json`.

- **coverage** is line coverage of hand-written code, `coverage_handwritten_percent` from
  `tools/quality_scoreboard.py`. Generated modules (`*_espn_ext.py`, `sportsdataverse/parsed/`
  and any file carrying the codegen marker) are left out. This is the number the scoreboard
  gates and ratchets against `baseline/coverage-devel.json`.
- **coverage (all, incl. generated)** is the plain pytest-cov total over the whole package,
  generated code included. The coverage job runs `tests/codegen` as well as the offline
  suite, because `tests/codegen` is what calls the generated wrappers; only the subprocess
  drift test is left out (`codegen.yml` runs that check as `generate.py --check`). It is
  published for transparency and is not gated. `tests/codegen` also executes some hand-written
  code, so the gated hand-written numbers include what it covers.

The same job uploads its `coverage.xml` to [Codecov](https://app.codecov.io/gh/sportsdataverse/sportsdataverse-py).
`codecov.yml` ignores nothing, so Codecov's number is the whole-package total (all generated
code, not only the ESPN wrappers), and its statuses are
informational. Pull requests do not upload. To measure a branch, run
`gh workflow run quality.yml --ref <branch> -f coverage_only=true`, which runs the coverage job
without the mutation registry.

The hand-written badge shows the last published passing measurement on `main`. Publication
requires a successful coverage job and the artifact ID from that same run attempt. A test
failure, coverage drop below the gate, timeout or missing upload leaves the previous badge
in place. To cite a specific run, check its gate result and its `coverage-scoreboard-<attempt>`
artifact if available. A failed attempt can still upload diagnostics.

The whole-package badge shows the latest report Codecov received, including reports from
failed attempts. It can differ from `badges/coverage-all.json`, which updates alongside the
hand-written badge. A missing or failed Codecov upload leaves its previous report in place.

### Worktrees

Every `git worktree` needs its own venv. Run `uv sync --all-extras --dev` (or
`uv sync --all-extras --frozen` to keep `uv.lock` untouched) inside the worktree, which creates
`<worktree>/.venv` with the package installed editable from that worktree.

Never point `UV_PROJECT_ENVIRONMENT` at another checkout's venv. `uv sync` reinstalls the
editable `sportsdataverse` into whatever environment it is given, so a worktree synced into the
main checkout's `.venv` repoints that checkout's import at the worktree's source, and every test
run there silently exercises the wrong code. The same trap applies to a script run with the main
checkout's interpreter from inside a worktree: check `sportsdataverse.__file__` when in doubt.

## Python version support

Supported: 3.10, 3.11, 3.12, 3.13, 3.14. The suite runs on **3.13.2 only**; a separate
job installs every extra and imports every module on the **3.10 floor** (`tests.yml`
`floor-import`). No other version runs the full suite. New modules use modern type syntax
(`dict[str, X]`, `X | None`). DO add `from __future__ import annotations` — nearly every
`.py` file under `sportsdataverse/` already does, and it keeps `X | None` valid on the 3.10
floor.

## Code standards for new modules

The package is in the middle of a tooling refresh. New modules adopt a
stricter typed baseline; legacy modules stay un-typed for the time being.
The rules below apply to **new modules** (and to legacy modules that you
are intentionally migrating).

- **Python target:** 3.10–3.14. `pyproject.toml` `[tool.ruff]` pins
  `line-length = 120` and `fix = false`. Ruff reports findings by default.
  To apply safe fixes to one file, run `uv run ruff check --fix path/to/file.py`.
  The `[project]` classifiers cover through py314. Ruff runs
  its default rules plus `BLE001` (`[tool.ruff.lint] extend-select`); the import-sorting
  `I` rules are **not** enabled and the standalone isort hook was removed, so import order
  is not enforced. Keep the load-bearing `# isort: off` block in
  `sportsdataverse/__init__.py` as it is.
- **Pre-commit hooks** (`.pre-commit-config.yaml`). A plain `pre-commit install` wires all
  three stages, because the config sets
  `default_install_hook_types: [pre-commit, commit-msg, pre-push]`. On an older clone, run
  `pre-commit install --hook-type pre-commit --hook-type commit-msg --hook-type pre-push`.
  - **At commit:** `ruff-check` applies safe fixes and `ruff-format` formats the selected files.
    The pre-commit-hooks file checks
    (`trailing-whitespace`, `check-merge-conflict`, `check-ast`, `check-toml` / `-json` /
    `-xml` / `-yaml`, `check-symlinks`, `end-of-file-fixer`, `requirements-txt-fixer`,
    `check-added-large-files`, `debug-statements`); the pygrep-hooks
    (`python-use-type-annotations`, `python-no-eval`, `python-no-log-warn`, the three `rst-*`
    checks, `text-unicode-replacement-char`, `python-check-mock-methods`,
    `python-check-blanket-noqa`, `python-check-blanket-type-ignore`); `sync-pre-commit-deps`;
    `check-github-workflows` (check-jsonschema); `actionlint`; `doctoc`; `markdownlint-cli2`;
    and the local `sync-docs-changelog` (on `CHANGELOG.md` / `changelog.d/`) and `sdv-codegen`
    (`generate.py --check` on codegen inputs and `CHANGELOG.md`).
  - **At commit-msg:** `conventional-commit-no-ai` (Conventional Commits, no AI
    `Co-Authored-By` trailer).
  - **At push:** `mypy-ratchet-prepush` (`uv run mypy`, when `sportsdataverse/**.py` is
    pushed), `codegen-drift-prepush` (generation drift and docs coverage, also on `docs/docs/`),
    `preflight-id-contract-prepush` (`tests/test_id_conventions.py`) and
    `validation-contracts-prepush` (`tests/contracts/`, when `tools/validation/` or
    `tests/contracts/` is pushed).

  Run `uv run pre-commit run codegen-drift-prepush --hook-stage pre-push --all-files`
  to check the current tree without pushing. This runs `generate.py --check` and the PR
  documentation checks together. A shared factory or annotation can expose new
  DataFrame readers even when the generated pages already match. Check every reader
  for a captured schema and refresh arguments. Document a deprecated, columnless
  endpoint with an `unverified` reason instead of guessing columns.

  When doctoc rewrites a staged file's table of contents, pre-commit aborts the commit:
  `git add` the file again and re-commit, then check `git log -1`.
- **Type hints required** on all new public functions and helpers
  (parameters and return types). Internal one-line lambdas and trivial
  callbacks may be omitted at author discretion.
- **Lint + typecheck before committing.** From the repo root:

  ```sh
  uv run mypy   # the [tool.mypy] files ratchet scopes it; a path argument breaks the gate
  uv run ruff check --no-fix sportsdataverse/<your_module>.py
  ```

  **Before merging anything**, run what the pull request's jobs run and see every failure at once:

  ```sh
  uv run python tools/pr_preflight.py           # `--quick` leaves out the slow test suites
  ```

  It reads the steps from `quality.yml` and `codegen.yml` and runs them on your last commit merged
  into `main`, in a temporary worktree. `--list` shows the steps, and the jobs only CI can run.

  The strict-typing gate is a **ratchet** keyed on `[tool.mypy] files`
  in `pyproject.toml` — append your module's path to that `files` list
  once it type-checks cleanly. The gate checks *only* the listed modules
  (with `follow_imports = "skip"`), so it stays green while the
  not-yet-typed legacy surface is left untouched. We intentionally do
  **not** use `[[tool.mypy.overrides]]` for this: that mechanism tunes
  per-module strictness but can't scope the gate, so it would pull the
  whole package into checking (~95 pre-existing legacy errors) and the
  gate would never be green.
- **Polars 2.x.** Runtime is `polars>=2.0,<3` (the lock resolves 2.2, and 2.0 on Python 3.10);
  polars 1.x is not supported, so new code may use 2.x-only API that 2.0 also has (see `CLAUDE.md`, "Polars version"). New code uses
  the modern API surface (`group_by`, `with_row_index`, `map_elements`,
  varargs `pl.struct(*cols)`, etc.). The 0.18 → 1.x migration of the
  legacy `*_pbp.py` modules landed in May 2026; if you see lingering
  0.18-style call sites, treat them as bugs.
- **Tests for new live-API modules** go under `tests/<pkg>/` (mirroring the
  source layout) and use the `skip_if_no_live` decorator from
  `tests/conftest.py`. Live tests are gated by the `SDV_PY_LIVE_TESTS=1`
  environment variable, which `live-tests.yml` sets on manual runs (never on
  PRs; opt out with a `workflow_dispatch` `live_tests=false`) and the nightly
  `live-tests-cron.yml` always sets; `nba_stats` /
  `wnba_stats` / `nbagl_stats` live tests use the separate
  `SDV_PY_NBA_STATS_LIVE=1` gate that no workflow sets. The gates keep PR CI
  and routine local runs off upstream APIs.
- **Warnings are errors** (`pytest.ini`). A test that exercises a warning path asserts
  it with `pytest.warns(..., match=...)`; one that trips a warning incidentally filters
  exactly that message, with a comment naming the test that asserts it. Fix a warning
  from package code at the source.
- **New `load_*` dataset modules** should mirror the existing
  `sportsdataverse/<sport>/<sport>_loaders.py` pattern: a thin parquet /
  CSV reader keyed by season, returning a `pl.DataFrame` (with
  `return_as_pandas=True` opt-in), pulling from the corresponding
  `sportsdataverse-data` GitHub release. Match the column shape of the
  R-side loader the dataset is mirroring so downstream users can swap
  engines without changing call sites.
- **New codegen native-API families** (a `tools/codegen/endpoints/<stem>.yaml`)
  default to the shared JSON `_get`. If the host returns CSV / HTML (not JSON),
  point `getter_module:` at a small module exposing a content-type-aware `_get`
  (see `sportsdataverse/mlb/mlb_statcast_runtime.py` for the Baseball Savant
  one) and give each endpoint a `parser:` that consumes that shape — otherwise
  the JSON-only getter silently returns `{}`. Add a `returns_schema:` per
  endpoint (`tools/codegen/schemas/native/<stem>/*.yaml`) so the docs render a
  `col_name | type | description` table; column names must match the parser's
  snake-cased output. Validate the parser against a **real captured payload**,
  not a hand-written fixture.

## Quality gates (`quality.yml`)

`.github/workflows/quality.yml` runs on every pull request into `main` or a `devel-*` branch,
on pushes to those branches, in the merge queue, nightly (`schedule`, 08:00 UTC) and on manual
dispatch. Its jobs:

- **`ruff + mypy`**: the quality scoreboard (below), `ruff check --no-fix` and `ruff format --check` over
  `sportsdataverse/ tests/ tools/`, `uv run --frozen mypy` (the `[tool.mypy] files` ratchet) and
  `pytest tests/contracts/`. The install step is `uv sync --locked`, so a stale `uv.lock` fails here.
  Before the read-only Ruff checks it runs the `guard` tests
  (`tools/hooks/run_guards.py`), the full mutation-registry dry-run, and, on a PR or merge-queue run,
  the registry rows the diff touches (`--changed-since HEAD^1 --max-rows 20 --budget 600`; a queue run
  passes its `base_sha`).
- **`coverage delta (offline suite)`** (nightly and on dispatch, not on merges): the offline suite once under pytest-cov
  (`pytest -n auto --dist loadgroup --ignore=tests/codegen --cov=sportsdataverse`), then the
  scoreboard with `--coverage-json`. It uploads `coverage.json` + `scoreboard-ci.json` as the
  `coverage-scoreboard-<attempt>` artifact. On `main` a passing coverage job enables publication
  of the hand-written badge (see [Coverage numbers](#coverage-numbers)).
- **`mutation registry (I/N)`** (nightly and on dispatch): see [Mutation registry](#mutation-registry).
- **`nightly red -> tracking issue`**: a failed nightly coverage, mutation or WBB export check updates
  the tracking issue labeled `nightly:red`.

Before landing a PR, fetch the target branch and the PR head into a trusted checkout of the default
branch with the development dependencies. Copy the `python tools/merge_inputs.py --pr …` command from
the quality job summary. Run it immediately before merging, including when using admin privileges.
It checks the open PR and both live branch tips, requires the applicable checks to have finished
successfully and checks each initial checkout against the merge commit’s ordered parents on GitHub.
The quality log must also contain the command for that pair. Suites tied to other or multiple PRs
cannot supply required evidence. A missing result, partial rollup or expired log blocks verification.

Keep the candidate checkout first in each required job. Before renaming jobs, narrowing path filters
or upgrading checkout, stage compatible verification on the default branch while the existing jobs
still run. Keep old and new jobs during the transition and remove old names only after the trusted
policy requires their replacements. Regenerate results on the new base before landing dependent PRs.

Wait for pending checks and rerun the command. If the inputs
changed, refresh the branch and review the new result. Pass the verified head to
`gh pr merge --match-head-commit`. This read-only check does not approve or merge anything.

### The scoreboard and its baselines

For a review of the package structure and a prioritized refactoring plan, see
[the maintainability review](docs/architecture/maintainability.md).

The scoreboard reports both the total number of entries in the mypy file list
and how many distinct hand-written library modules it includes. To find candidates
for the typing gate, run `uv run --frozen python tools/quality_scoreboard.py --write build/scoreboard.json`
after creating `build/`. Inspect `details.handwritten_files_outside_mypy` in the JSON.
These counts describe the scope of the configured check. Run `uv run --frozen mypy`
to check the files.

`tools/quality_scoreboard.py` measures hand-written code only (generated modules are excluded):
counts of ruff rule families (`UP`, `B`, `SIM`, `C901`, stale `noqa` comments, ...), size metrics
and, when given a pytest-cov JSON report, hand-written coverage overall and per hotspot module.
`--check` exits 1 when any metric is worse than the baseline and otherwise ends with
`SCOREBOARD OK: no metric regressed`. Counts are strict; a coverage percentage may drop by
0.1 point (`COVERAGE_TOLERANCE`) before it counts. Run it locally (about 15 s without coverage):

```sh
uv run --frozen python tools/quality_scoreboard.py --check --baseline baseline/scoreboard-devel.json
```

Which baseline gates a pull request:

- **Read from the tested base commit.** CI reads `baseline/` from the PR merge commit's first
  parent or the merge group's base SHA. A PR that edits
  `baseline/scoreboard-devel.json` to loosen it gets a warning annotation for reviewers.
- **Scoreboard file.** A PR into `devel-<topic>` is held to `baseline/scoreboard-<topic>-base.json`
  (the topic's branch-point snapshot) when the base branch has one, otherwise to
  `baseline/scoreboard-devel.json`. A PR into `main` uses `scoreboard-devel.json`, and the coverage
  job always uses `baseline/coverage-devel.json`. A push gates against the checkout's own files.
  Topic checks also enforce the destination's `scoreboard-devel.json` mypy inventory even when
  an older topic snapshot supplies the numerical thresholds.
- **Required baseline.** The destination must already contain `baseline/scoreboard-devel.json`.
  If the tested base commit or its scoreboard is unavailable, CI fails. It never substitutes a
  candidate file. Scheduled and manually dispatched runs use their own checkout.
- **Worse than both baselines.** A sync PR (an upstream branch merged into its topic, such as
  `devel-test-harness` into `devel-<topic>`) carries metrics the upstream already accepted, so
  `tools/upstream_baseline.sh` adds the upstream's baseline as a second `--baseline`. A metric then
  fails only when it is worse than **both**. The allowance applies only when the PR head contains
  the upstream tip and the base does not; an ordinary task PR gets none, so never merge the upstream
  into a task PR.

**Adding checked modules.** After the expanded `uv run --frozen mypy` passes, run
`uv run --frozen python -m tools.maintainer_inventory --sync` and review the diff.
This refreshes both the protected counts and the guide from one inventory.
Use `--check` to preview changes without writing. The older
`tools/quality_scoreboard.py --protect-mypy-additions` updates only the scoreboard.
Commit the new paths and updated counts with the change. A CLI or generated target can leave the
handwritten count unchanged. The command preserves unrelated metrics and rejects removals, duplicate
or missing paths, pending replacements and lower counts.

**Renaming or retiring a checked module** needs a separate review before the code change.
The scoreboard protects the destination's recorded mypy paths as well as its counts. An upstream
snapshot can satisfy a numerical metric, but cannot tell whether a destination-only module was
intentionally replaced. For a rename, consolidation or incoming sync that removes a recorded path:

1. In a baseline-only PR on the destination, add a `details.mypy_target_replacements` object to each
   applicable baseline that records the path. For example, use
   `{"sportsdataverse/old.py": "sportsdataverse/new.py"}`. Keep the inventory and floors intact.
   Every old path must be recorded and each new path must be distinct and outside the inventory.
2. After that approval lands, submit the code change or sync. The exact replacement must be checked
   by mypy. Retiring a target without a rename requires checking another module in its place.
   A mapping supplied only by the code PR or upstream has no effect.
3. Refresh the destination snapshot after integration. This records the new targets and clears the
   temporary mapping. Reapply any other pending approvals explicitly during review.

**Refreshing a baseline** is a deliberate, reviewed commit to `baseline/`, made after the code
it measures has merged. The two files differ: `scoreboard-devel.json` holds lint and size
metrics only (the lint job passes no coverage report), while `coverage-devel.json` adds the
coverage metrics. Re-seed them with `--write`:

```sh
# lint + size only; never give this file coverage metrics, or the lint job fails them as "not measured"
uv run --frozen python tools/quality_scoreboard.py --write baseline/scoreboard-devel.json
# For coverage, verify a green CI run at the exact branch-head SHA. Select the artifact
# coverage-scoreboard-<attempt> for the successful coverage attempt (e.g. coverage-scoreboard-2
# for attempt 2) and copy scoreboard-ci.json. Never use a failed attempt's diagnostic snapshot.
# To measure a pytest-cov JSON report locally instead, run the following command.
uv run --frozen python tools/quality_scoreboard.py --write baseline/coverage-devel.json --coverage-json coverage.json
```

A metric a baseline tracks can only disappear by re-seeding that baseline, never by omission.

### Mutation registry

`tests/mutants/registry.yaml` lists mutations that some test must catch, and
`tools/run_mutants.py` applies each one. A row names the source `file`, a `snippet` that occurs
**exactly once** in it (never a line number), the `mutant` that replaces it, the pytest `test`
(a file or node id, `-k` allowed) that must go red, the audit `finding` it guards, an optional
`group`, and `expected`:

- **`expected: kill`**: the run fails if `test` stays green under the mutant. The test must also
  be green without it.
- **`expected: {survive_until: <task>}`**: documents a measured test gap. It is reported, never
  fatal, until the named task lands its killing test; then flip the row to `kill` and point `test`
  at that test. An early kill is reported as `killed early`.

Whatever `expected` says, a row that cannot be applied fails the run: the snippet drifted or is
duplicated, the test file is gone, the mutant does not compile, or pytest selects nothing,
crashes or hangs. Fix the row in the PR that moved the code. The mutation is a text replacement
made in place and restored in a `finally`; if the runner is killed hard, `git checkout -- <file>`
restores the source.

```sh
uv run --frozen python tools/run_mutants.py --list                      # print the rows, run nothing
uv run --frozen python tools/run_mutants.py --dry-run                   # validate every snippet + test path
uv run --frozen python tools/run_mutants.py --only <id|finding|group>   # one row, finding or group
uv run --frozen python tools/run_mutants.py --shard 2/14                # one round-robin CI shard
uv run --frozen python tools/run_mutants.py --dry-run --paths a.py b.py  # rows touching these files
uv run --frozen python tools/run_mutants.py --changed-since origin/main # rows this branch touches
uv run --frozen python tools/run_mutants.py                             # every row (slow: ~20 s a row)
```

`--changed-since REF` selects the rows whose source or test file changed in `REF...HEAD`, plus the
registry rows that are new or edited; `--max-rows N` caps the selection and `--budget SECONDS` starts no
new row once that much time has passed (the first row always runs). The pre-commit hook dry-runs
the rows touching the staged files, pre-push dry-runs every row, and a PR runs the dry-run plus its
touched rows. The full registry runs nightly; `gh workflow run quality.yml --ref <branch>` runs it
for a branch.

In CI the nightly `mutants` job is a 14-shard matrix; each shard runs `--shard I/N` with I/N taken from
`strategy.job-index` / `strategy.job-total`, so editing the matrix can never leave a row unrun.
When the slowest shard nears the job's `timeout-minutes`, add a shard or raise the timeout.

**A new guard gets a row.** A test written to stop a specific bug lands with a registry row in
the same PR: the mutant re-introduces the bug and `test` names the new test, so the row proves
the test can fail. Run `--only <id>` before pushing.

## Deprecating a public API

Public APIs are **never removed without warning**. The policy lives in
`sportsdataverse/_deprecation.py` and is enforced through one helper so the
message format and `stacklevel` stay consistent package-wide.

- **Window:** a deprecated API keeps working, unchanged, for **at least two
  minor releases** (deprecated in `0.0.57` → removable no earlier than `0.1.0`).
- **Every call warns:** for the whole window the API emits a
  `DeprecationWarning` that names *both* the replacement *and* the target
  removal version, so downstream users get an actionable, time-boxed migration
  path. Removal happens only in the named release and is called out in the
  changelog.
- **`removed_in` is a commitment, not a hint.** An alias whose `removed_in`
  version has shipped must be REMOVED in that release, not carried forward. The
  eleven NFL per-type loader aliases marked `removed_in="0.1.0"` were carried
  through 0.1.0-0.1.4 and are removed in 0.2.0; do not let that happen again.
- **Exception: a wrapper whose upstream route never returns data** may be removed without a
  window, as a breaking change named in the changelog with the probe dates (Yahoo's dead feed,
  #1250; Core v2 `player_injuries` for the leagues that answer HTTP 500 or list no athletes,
  #1508). A window would only keep an always-failing call alive.
- **Emit via the helper, never hand-rolled `warnings.warn`:**

  ```python
  # In-body — when the function preserves custom legacy behavior:
  from sportsdataverse._deprecation import warn_deprecated

  def old_loader(...):
      warn_deprecated(
          "old_loader",
          replacement="new_loader(kind='passing')",
          removed_in="0.4.0",
      )
      ...

  # Decorator — for a plain forwarding alias:
  from sportsdataverse._deprecation import deprecated

  @deprecated(replacement="new_fn", removed_in="0.4.0")
  def old_fn(*args, **kwargs):
      return new_fn(*args, **kwargs)
  ```

  Generated `sportsdataverse.parsed.*` alias modules carry their own
  codegen-emitted deprecation banner (template-driven, since `0.0.54`) — don't
  hand-edit those; change the codegen template instead.

## Codegen and the docs site

Both the API wrappers and the docs site are generated by
`tools/codegen/generate.py`; the pipeline, its inputs, the drift gate and the
`sources.yaml` provider registry are documented in
[`docs/docs/architecture/codegen.md`](docs/docs/architecture/codegen.md). Read that
before touching anything under `tools/codegen/`, and regenerate (`generate.py` then
`--check`) after editing endpoint YAML, schemas, templates, `tools/codegen/*.py`, a
public docstring, an `__all__`, or `CHANGELOG.md`.

The `sdv-docs` MCP server (`sdv_docs/`, extra `sportsdataverse[mcp]`, Python >=
3.10) answers questions about this surface from a prebuilt SQLite index. It must
never import `sportsdataverse` — a test guards that.

## Adding a league

Which steps a new league takes depends on its source. In every case, regenerate
(`uv run python tools/codegen/generate.py`, then `--check`) and make sure each new public
function resolves in `tools/codegen/sources.yaml`, or `--check` fails naming it.
[`docs/docs/architecture/codegen.md`](docs/docs/architecture/codegen.md) has the details.

- **An ESPN league.** Add one line to `tools/codegen/endpoints/leagues.yaml`:
  `{prefix: <lg>, sport: <espn sport>, league: <espn league slug>, scopes: [...]}`, plus an
  optional `group:` that nests the module under a container (`hockey`, `baseball`, `football`,
  `soccer`). An endpoint in the five ESPN YAMLs (`generate.ESPN_APIS`) is emitted for every league
  whose `scopes` include the endpoint's `scope:` (`universal`, `ncaa`, `football`, `mlb`), minus
  its `exclude_leagues` (ESPN league slugs such as `usa.1`, not prefixes) (the `espn_cdn` endpoints also take an `include_prefixes` allowlist,
  so a new league reaches them only when added there). A league whose ESPN surface is thin lists
  the shorts a live probe saw return data in its own `endpoints:` allowlist (lacrosse), and gets
  wrappers for those alone; an unknown short fails the build. An endpoint whose ESPN path has no
  `{league}` segment sends the slug as a query param instead (`league_query: league`, golf's
  leaderboard). The regen writes `sportsdataverse/<lg>/<lg>_espn_ext.py` and wires
  the league's `__init__.py`. For a top-level league to reach the flat `sportsdataverse.<fn>`
  namespace, add its `from sportsdataverse.<lg> import *` line to the hand-written
  `sportsdataverse/__init__.py`.
- **A flat-API family** (a non-ESPN host). Write `tools/codegen/endpoints/<stem>.yaml` and add a
  `("<stem>", "<league prefix>")` tuple to `FLAT_APIS` in `tools/codegen/generate.py`; a family
  that nests under `hockey/` or `basketball/` also needs its home in `_NESTED_HOMES` (via
  `_EURO_HOCKEY_HOMES` / `_BASKETBALL_HOMES`). Give each endpoint a parser and a `returns_schema:`
  validated against a real capture (see "New codegen native-API families" above). Some endpoint
  YAMLs are written by a `tools/codegen/gen_*.py` generator from a vendor spec; edit the generator's
  input, not its output.
- **A HockeyTech league.** No parser code: add a `LeagueConfig` row to `LEAGUES` (and the code to
  the `LeagueCode` literal) in `sportsdataverse/hockeytech/_leagues.py`; create
  `sportsdataverse/hockey/<lg>/__init__.py` calling `build_family("<lg>")` (copy
  `hockey/echl/__init__.py`); add the league to `_HOCKEYTECH_MODULE_LEAGUES` in `generate.py`;
  add its wildcard import and its `_MOVED` back-compat entry to `sportsdataverse/__init__.py`. See
  `CLAUDE.md`, "Hockey — HockeyTech multi-league", for the canvas, `league_id` and key caveats.

## Test fixtures

Committed fixtures live under `tests/fixtures/<surface>/` (about 150 directories). Each directory
carries a `README.md` recording provenance (source URL and capture date); give a new one its README. A
parser test asserts against a **real captured payload**, never a hand-written one; adding a parser
means dropping a fixture in the right directory (with its README) and a test in the matching
`test_*_parsers.py`.

Capture tools, all run once with network access and their output committed:

- `uv run python -m tools.capture_espn_fixtures`: per-league ESPN scoreboard / teams / standings /
  leaders payloads into `tests/fixtures/espn/`, which `generate.py --schemas` introspects offline.
- `uv run python -m tools.capture_cfb_fixtures`: ESPN CFB summary payloads into
  `tests/cfb/fixtures/summary_<game_id>.json`.
- `tools/fixtures/gen_*_fixtures.py`: the NBA, WNBA and G League engine fixtures and the NBA tracking
  fixtures (`uv run python tools/fixtures/gen_wnba_engine_fixtures.py --game-ids ...`; each script's
  docstring gives its arguments). They call stats.nba.com / stats.wnba.com, so run them from a
  residential IP.
- `SDV_REFS_REPO=<path> uv run python tools/codegen/vendor_captures.py`: trimmed copies of
  the maintainers' private real captures (nba_stats, wnba_stats, On3) into `tests/fixtures/`,
  for the returns-schema generators. It refuses to write a trimmed file that parses to different
  columns or dtypes than the full capture.

### Parser data diff (`data-diff.yml`)

A pull request that touches `sportsdataverse/**`, the endpoint YAMLs or schemas, or a committed
fixture runs `tools/pr_data_diff.py`: it runs every parser the repo maps to a committed capture (the
native captures `tests/codegen/test_native_schema_sweep.py` sweeps, ESPN `ENDPOINT_PARSERS` and the
curated returns-schema parsers on `tests/fixtures/espn/<short>_<league>.json`, and the soccer/cricket
`site-v2` captures) at the PR's base and at its head, then posts one comment, updated on each push,
listing the frames whose output changed. For Kalshi, Polymarket, OpenLigaDB and TheSportsDB, the
comparison also runs every JSON capture in the provider directory in both pandas and Polars modes.
It records parser warnings and native dtypes before conversion. Both sides read **head's** fixtures and run in head's
environment, so the comment measures only the code change (a dependency bump in `pyproject.toml` or
`uv.lock` does not show). The base also runs its own case list, so a captured endpoint, parser mapping
or fixture that the PR removes or repoints shows as a finding. Per changed frame or case:

- `(rows)`: the row count, base → head. Values are compared only when it is unchanged.
- `(+N columns)` / `(-N columns)`: columns added or removed, with their dtypes.
- `(column order)` / `(row order)`: the same columns, or the same rows, in another order.
- a column row: its dtype change, a null-rate move of more than 1 point, and the % of rows whose value
  changed (rows lined up by a stable sort on the id columns, if any, ties broken by the other columns;
  null equals null, NaN equals NaN).
- `(error)`: the parser raises on one side only, or a different error on each side.
- `(parser)`: the case runs another parser function at head. `(case)`: the case is on one side only.
- `(ids at head)`: the dtype of each `*_id`, `id`, `*_key` and `*Id` column in that frame.

Under the table, **Id dtypes at head** counts the id names that carry more than one dtype across all
head frames (the one-dtype-per-id rule; an all-null `Null` column is skipped) and lists the ones this
PR introduced. With no change the table gives way to "No change on the N frames compared".

The supplemental capture panel checks Fox and NCAA college football adapters, HockeyTech
play and shift joins, and ESPN summary sections in both frame modes. The report separates
these probes from the original endpoint count. For a generated NBA reader, the report names
the capture, parser and request context only when both revisions ran the shared runtime
and returned comparable rows. The generated readers receive captured responses offline.

The CFB Fox readers replay the captured CFB box score and shared NFL Bifrost roster, game log
and odds tables in both backends. Copies lose a middle cell, and indexed rows also exercise
duplicate and absent indices. Four NCAA men's basketball pages run with event and possession
lineups. The first differing event uses a one-based row number within the contest, since these
pages identify players by name. NHL stints use the captured shifts, plays and local xG models.
The two cutoffs exclude and include the first goal at second 519.

Changes to the download or cache modules also show a separate HTTP comparison. Each revision
runs 16 real HockeyTech bodies through three cache modes and 12 scripted transport sequences.
The report distinguishes missing inputs, routing differences, retry counts and response changes.
These traces contribute no parser frames. The full artifact includes them even on unrelated PRs.

**Not compared** closes every comment; read it before trusting a "No change". It counts and names the
cases that raise on both sides, the frames, columns and dict sections whose values could not be
compared, the parsers without a capture that the PR removes or repoints, the files it changes whose
output no case checks (a parser file without a case, the `parse*` functions no case calls, any other
file under `sportsdataverse/`), and a base without a case list of its own (it ran head's). It also
counts the mapped parsers with no committed capture at the path the case list reads.
Review the active readers first. The full report and the profile manifest's `coverage` field
list each missing input, reader, registry and parser owner. An exact schema alias reuses a
capture and function. A different endpoint that merely calls the same function still needs
its own case. The reviewed source list in `tests/fixtures/replay_sources.json` includes
secondary inputs such as shift charts and model files.

The check is informational and never fails on a diff; the job fails only when the tool itself breaks,
no frame's values could be compared, or the comment could not be posted. A fork PR gets the job summary
but no comment (its token is read-only). The `data-diff` artifact holds both profiles (a parquet per
frame plus `manifest.json`) and `full.md`, the uncapped report. Run both profiles from the candidate checkout with
`uv run python tools/pr_data_diff.py profile --require-source-plan --src <checkout> --out <dir>`, then
`... diff --base <dir> --head <dir> --md out.md`; dispatch the workflow with a `base` to time it.

## Documentation & the docs site

The docs live under `docs/` (Docusaurus) and publish to
<https://py.sportsdataverse.org> via **Vercel**, which auto-builds and
redeploys on every push to `main`. `.github/workflows/docs-deploy.yml` builds the
site and publishes it to the `gh-pages` branch, which Vercel serves at
py.sportsdataverse.org.

**The default docs always track the code.** The unversioned `docs/docs/`
tree is the live `current` version, served at the root `/docs/`
(`lastVersion: 'current'`, labeled **main (latest)**). So any docs change you push to
`main` appears at the default URL on the next Vercel build — **no
re-versioning needed**. Frozen per-release archives live at `/docs/<x.y.z>/`
and are never touched by edits to `current`.

### Updating docs (everyday — including a commit after a release)

1. Edit the **source of truth**, not the built output:
   - **Reference pages** (`docs/docs/<league>/reference/*`, the per-league
     `index.md`, `reference/parameters.md`) are *generated*. Edit the endpoint
     metadata under `tools/codegen/endpoints/*.yaml` (or the templates /
     schemas), then regenerate with `python tools/codegen/generate.py --docs`.
     Never hand-edit the generated files — the `--check` drift gate (CI + the
     `sdv-codegen` pre-commit hook) will fail.
   - **Conceptual pages** (`docs/docs/intro.md`, `ecosystem.md`,
     `architecture/*`, `parsers/*`) and the notebook intros are hand-authored
     — edit them directly.
   - **Home page**: `docs/src/pages/index.tsx`.
   - **Changelog**: add a fragment file, `changelog.d/<slug>.<group>.md`; do
     not edit `CHANGELOG.md`, which holds released sections only. The group is
     one of `breaking`, `added`, `changed`, `deprecated`, `removed`, `fixed`,
     `security`, `data`; the slug is lowercase letters, digits, `.`, `_` and
     `-`; to use a branch name, lowercase it and turn `/` and any other
     character into `-` (branch `Fix/ESPN-Rankings` becomes
     `fix-espn-rankings`), so
     you need no PR number to name it. Write each change as one bullet,
     `- **<Area>:** <what changed for a user>. (#<PR>)`, at most three lines;
     the full write-up belongs in the PR description. A change that spans two
     groups is two files. [`changelog.d/README.md`](changelog.d/README.md) has
     an example. Because every PR adds its own file, two open PRs never conflict
     on the changelog. `tests/test_sync_docs_changelog.py` rejects a misnamed
     fragment or one that is not a bullet list. The docs site's
     `/changelog-unreleased` page is built from the fragments when the site is
     deployed (it is gitignored); `/CHANGELOG` and `/changelog-archive` are
     rendered from `CHANGELOG.md` by the `sync-docs-changelog` pre-commit hook,
     or by `uv run python tools/codegen/generate.py` if no hook ran.
2. Commit (pre-commit runs the drift gate, doctoc, markdownlint, and the
   changelog sync). Preview locally with `cd docs && yarn build` if you like.
3. Push to `main`. `docs-deploy.yml` builds the site (rendering
   `/changelog-unreleased` from `changelog.d/` first) and publishes it to the
   `gh-pages` branch, which Vercel serves as-is; the change is live at the default
   `/docs/` — because `current` **is** the default. **That's the whole
   workflow; a post-release docs commit is no different from any other.**

### At release time

A release is one branch + PR that carries the version bump, the folded changelog and the docs
snapshot, followed by a GitHub Release once it has merged to `main`.

**1. Pick the version.** Pending `changelog.d/*.breaking.md` fragments force a minor (or major)
bump: `tools/release_changelog.py` refuses to release them as a patch of the newest
`## x.y.z Release` heading. That is how 0.2.0 came after 0.1.4: first as the PyPI pre-release
**`0.2.0b1`** (a PEP 440 beta; see "Pre-releases" below), then as the final `0.2.0`.

**2. Bump the version** in `pyproject.toml` (`[project] version`) and in `recipe/meta.yaml`
(`{% set version = "..." %}`; `tools/check_recipe_mirror.py` asserts the two match), then re-lock
and re-sync so the lockfile's self entry and the installed distribution agree with it
(`tests/test_release_metadata.py` checks both):

```sh
uv lock
uv sync --all-extras --dev
```

**3. Fold the changelog fragments** into a release section in the same commit as the bump, since
`tests/test_release_metadata.py` also requires the newest `CHANGELOG.md` heading to be the
`pyproject.toml` version. The script writes `## <x.y.z> Release: <Month D, YYYY>` above the
newest release, with the groups in order and each group's bullets sorted, deletes the fragments
and stages both:

```sh
uv run python tools/release_changelog.py <x.y.z>   # --date YYYY-MM-DD for a date other than today
# then: write the **Highlights** paragraph under the new heading,
npx --yes doctoc@2 --github CHANGELOG.md
uv run python tools/codegen/generate.py && uv run python tools/codegen/generate.py --check
```

**4. Snapshot the docs.** Freeze a permanent snapshot of the docs for that release, and keep going.
Only the three newest snapshots are built
(`VERSIONS_TO_KEEP=3` in `docusaurus.config.ts`), so `/docs/0.0.50/` is no longer
served:

```sh
cd docs && yarn version:docs <x.y.z>   # snapshots docs/docs/ -> versioned_docs/version-<x.y.z>/
git add docs/versioned_docs docs/versioned_sidebars docs/versions.json
git commit -m "docs: snapshot <x.y.z>"
```

Do **not** bump `lastVersion` — leave it `'current'` so the live `main`
docs stay the default and keep tracking the code. The snapshot becomes a
read-only archive at `/docs/<x.y.z>/` in the version dropdown. (To backport a
fix into an already-released archive — rare — edit
`docs/versioned_docs/version-<x.y.z>/...` directly.)

**5. Publish through a GitHub Release.** After the release PR merges, publish a GitHub Release
on `main` tagged `v<x.y.z>` (the convention since `v0.1.1`):

```sh
gh release create v<x.y.z> --target main --title "sportsdataverse-py <x.y.z>" --notes "<the Highlights paragraph>"
```

`.github/workflows/python-publish.yml` runs on `release: published`: it builds the sdist and
wheel with `uv build` and uploads them to PyPI through Trusted Publishing (the `pypi`
environment; no token). A manual `workflow_dispatch` only builds and uploads the artifacts, as
a dry run, and never publishes; the rolling `docs-index` release is skipped.

Publish the release right after the merge. The merge deploys the docs, which already describe the new
version, so until PyPI has it an install pinned to that version (such as `"sportsdataverse[mcp]>=0.2.0"`)
fails and an unpinned one gets the previous release. Check `pip index versions sportsdataverse` once the
`publish` run finishes.

**Pre-releases (`0.2.0b1`).** A beta follows the same five steps with a PEP 440 pre-release
version, with three differences:

- Steps 2-3 use the pre-release version: `version = "0.2.0b1"` in `pyproject.toml` and
  `recipe/meta.yaml`, and `uv run python tools/release_changelog.py 0.2.0b1`, which writes a
  `## 0.2.0b1 Release` heading (the minor-bump check reads its release part, `0.2.0`).
- Skip step 4: a beta is served by **main (latest)**; snapshot the docs at the final release.
- Step 5 marks the GitHub Release as a pre-release, tagged `v0.2.0b1`:

  ```sh
  gh release create v0.2.0b1 --target main --prerelease --title "sportsdataverse-py 0.2.0b1" --notes "<the Highlights paragraph>"
  ```

  `release: published` fires for a pre-release too, so `python-publish.yml` uploads it to PyPI,
  which marks it as a pre-release. `pip install sportsdataverse` keeps resolving the newest
  stable version, so tell users to install the beta with `pip install --pre sportsdataverse`
  (or `pip install --pre "sportsdataverse[extra]"`); uv takes it from a specifier that names a
  pre-release, such as `uv add "sportsdataverse>=0.2.0b1"`.
