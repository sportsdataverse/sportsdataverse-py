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
python tools/weekly_checks.py > weekly.json
```

The summary reports the latest verified main lag in commits, each main push,
and the oldest deferred mutation without a subsequent matching kill. Queue
seconds use workflow start time, excluding retries. They do not measure job
runner allocation. A cancellation followed by a newer push can indicate a
superseded run. GitHub does not supply the cancellation reason here.

Each PR or merge group still receives at most 20 mutations and 600 seconds.
The full scheduled job writes one file per shard. A nightly entry must match
the ID and registry definition and start later than the deferral. The revision
shown is the nightly main SHA. It does not prove that a PR was merged or that
its revision was tested. Historical runs without artifacts, expired artifacts
and interrupted uploads cannot supply individual outcomes. A report with no
artifacts gives no mutation coverage evidence.

## Comparing installed releases

Use `tools/compare_exports.py` with two unpacked wheels and the checked-in
`tests/fixtures/espn` directory. Its sibling directories supply CFB schedules,
WNBA rosters and the PWHL player, goalie and skater captures. The probe checks
root aliases, frame backends, Arrow schema, IDs, warnings and absent releases.
The separate mypy command follows imports across the Torvik decoder and NFL
field-position curve loader and the NFL frame backends without expanding the repository-wide import policy.

```sh
mypy --config-file tests/typing/imports.ini tests/typing/import_boundaries.py
```
