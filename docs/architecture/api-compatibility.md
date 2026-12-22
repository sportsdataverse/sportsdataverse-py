<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [Checking a release for API drift](#checking-a-release-for-api-drift)
  - [December 22, 2026 comparison with v0.2.0](#december-22-2026-comparison-with-v020)
  - [Migrating the Statcast input](#migrating-the-statcast-input)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# Checking a release for API drift

Run this from a checkout with the development dependencies installed. Point
`--base` at a trusted checkout of the last release. Each process imports
the code under comparison, so use reviewed checkouts.

```sh
python tools/compare_exports.py cfb --base ../sdv-v020 --head . --check-order \
  --fixtures tests/fixtures/espn --report compat.json
```

Exit 1 means differences were found. The JSON report names the affected bindings
and includes the old and new signatures, alias paths and the output changes.
Inspect `call_shape` for changed defaults and parameters. A signature change
alone can be a new type annotation. Compare `collisions` with the intended
root import order before moving a league wildcard.

## December 22, 2026 comparison with v0.2.0

For the CFB and root namespaces together, the earlier tag exposed 11,282
bindings and the review branch exposed 11,650. Of 495 signature changes, 147
changed a parameter or default. Most additions predate the typing work.

| Finding | Observation |
| --- | --- |
| Added / removed | 369 / 1. The missing name is the incidental `sportsdataverse.cfb.Callable`. Import it from `collections.abc`. |
| Rebound / alias changes | 0 / 1. The root `Callable` remains available. |
| Import order | Identical bindings with the package or the CFB submodule requested first. |
| Scoreboards | The same captured flat feeds produced the same row counts and ordered schemas. |
| MLB advancement | The same real 2024 plays grew from 14,902 rows and 3 columns to 25,968 rows and 9 columns. Dropping `post_bat_score` now raises `ValueError`. |
| MLB baserunning | The earlier version required the sprint-speed argument. With just the complete play frame, the new version produces 628 rows and 5 columns. |

The probe compares schemas, counts and exception types. Run `tools/pr_data_diff.py`
and the sport oracles for value-level checks. Other league namespaces and
live availability are outside this comparison.

## Migrating the Statcast input

Keep inning, half, outs and both score columns when pruning the feed. Do not
fill a missing score with zero. Re-read the source pitches and preserve the
play key before grouping. The two functions now use the count of outs and
runs scored to distinguish advancement from a runner being put out.

```python
import polars as pl
import sportsdataverse as sdv

plays = pl.read_parquet("tests/fixtures/mlb_fielding/baserunning_plays_2024.parquet")
context = {"inning", "inning_topbot", "outs_when_up", "bat_score", "post_bat_score"}
assert context <= set(plays.columns)
opportunities = sdv.advancement_opportunities(plays)
assert {"game_pk", "at_bat_number", "outcome", "outs"} <= set(opportunities.columns)
runner_values = sdv.mlb_baserunning_value(plays)
assert runner_values.height > 0
```

For future changes to required columns or units, include the input projection,
an example in the new units, and the relevant captured test in the migration
note. Keep a breaking-change fragment in `changelog.d/`.
