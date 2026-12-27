<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [Maintenance checks](#maintenance-checks)
  - [Recovering interrupted worktree cleanup](#recovering-interrupted-worktree-cleanup)
  - [Reviewing CI over seven days](#reviewing-ci-over-seven-days)
  - [Comparing installed releases](#comparing-installed-releases)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# Maintenance checks

## Recovering interrupted worktree cleanup

Before removing a checkout, capture the current PR audit outside the checkout.
Keep that JSON with an incremental Git bundle containing the exact local heads
and a record of its prerequisite commits. Confirm the audit reports the expected
repository, branch names and tips. Retain any untracked work separately.

```sh
python tools/worktree_audit.py 123 > before.json
git bundle verify recovery.bundle
python tools/worktree_recovery.py before.json recovery.bundle
```

Run these from the same repository. The report compares any remaining files to
the recorded head using a temporary index. It distinguishes missing tracked files,
unknown files, ignored dependencies, links, registered paths and reused names.
It does not inspect link targets or remove anything. Use an audit from this
version or newer. A matching bundle protects commits only. Review every finding
and get separate approval before any deletion.

## Reviewing CI over seven days

Refresh origin/main, authenticate the GitHub CLI with Actions read access and run

```sh
python tools/weekly_checks.py --cache ../ci-job-pages --with-validation > weekly.json
```

The optional validation section counts gating findings in the latest scheduled
main archive, which can predate the seven-day window. A successful reporting
job can still show drift. Check its revision and date before diagnosing a
regression. Missing datasets and reruns with ambiguous artifact identity stay
unknown. Exit status describes collection completeness, not data quality.

A partial collection exits 2 and lists unavailable requests. Re-run with the same
private cache to resume. Only completed job pages for the same run, attempt and
commit are reused. The seven-day window, artifact lists and runs refresh on each
invocation. Never use a partial report as a passing check.

Inspect `mutation_coverage` by run head and attempt. The artifact reports its
checkout separately because PR runs test a merge commit. Older artifacts have
unknown checkout identities and may use a combined error status. An empty
report records a selection of zero. No artifact leaves the selection unknown. A null
`missing` list means the matrix could not be established. An empty list
means the expected artifacts were read. Review their individual outcomes
even on successful workflows. Deferred rows stay open until a later
scheduled descendant kills the same definition.

The summary reports the latest verified main lag in commits, each main push,
and the oldest deferred mutation without a subsequent matching kill. Workflow startup and the first required job start are measured
from the original push run creation, excluding retries. Job wait measures each
required job from creation to start. Verification time ends at the first observed
completion of both required jobs on that revision or a newer first-parent
revision within the last 1,000 main commits. A null value means no evidence.
The report fetches one jobs page per push. Missing mutation artifacts can
also mean no mutations were selected. A cancellation followed by a newer push can indicate a
superseded run. GitHub does not supply the cancellation reason here.

Each PR or merge group still receives at most 20 mutations and 600 seconds.
The full scheduled job writes one file per shard. A nightly entry must match
the ID and registry definition and start later than the deferral. Only a verified Git ancestor of the nightly revision is
credited. Missing local history and squash merges can leave a deferral open.
Each PR run is tracked separately, even when the mutation definition repeats. Historical runs without artifacts, expired artifacts
and interrupted uploads cannot supply individual outcomes. A report with no
artifacts gives no mutation coverage evidence.

## Comparing installed releases

Run `python tools/check_installed.py --types` with pandas stubs and mypy in the build environment.
The Linux and Windows wheel jobs compare the seven new basketball leagues in fresh interpreters,
requesting the package first and then the nested leagues first. For each league the public list
must match the ordered wrapper and parser exports, function discovery must match that list, and
the root must bind the exact same objects. Keep the seven league initializers explicit so strict
type checkers can read them. Update their imports and static `__all__` lists together. The runtime list keeps provider order.
The installed checks compare object identities and the contract tests compare both lists.

The [December 26 root comparison](validation/reports/installed-root-exports-2026-12-26.csv)
records every change from `b492df8a7896` to `99b433a5c9c0`. The two installed wheels exported
12,028 and 12,240 public names. There were 212 additions, five changed call shapes and six
annotation-only changes. No existing binding changed owner or alias, disappeared or varied with
import order. To reproduce, run `python tools/compare_exports.py mbb --base OLD --head NEW
--check-order --report delta.json` on installed wheel directories. Filter the report to keys
with a single dot to exclude the MBB namespace. A nonzero exit signals the listed differences.

On Windows with Python 3.13.2, Polars 2.2.0 and PyArrow 24.0.0, three fresh processes per wheel
using `tools/benchmark_import.py --runs 3` measured median startup at 7.20 and 7.88 seconds.
Imported submodules rose from 1,308 to 1,347. The first captured load took 105 and 83 ms.
These local samples include concurrent builds. Repeat on an idle machine before attributing a
timing change to an import or changing eager loading.

Use `tools/compare_exports.py` with two unpacked wheels and the checked-in
`tests/fixtures/espn` directory. Its sibling directories supply CFB schedules,
WNBA rosters and the PWHL player, goalie and skater captures. The probe checks
root aliases, frame backends, Arrow schema, IDs, warnings and absent releases.
The separate mypy command follows imports across the Torvik decoder and NFL
field-position curve loader and the NFL frame backends without expanding the repository-wide import policy.

```sh
mypy --config-file tests/typing/imports.ini tests/typing/import_boundaries.py
```
