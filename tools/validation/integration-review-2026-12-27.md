<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [Validation notes for December 27, 2026](#validation-notes-for-december-27-2026)
  - [Matching main runs and live partitions](#matching-main-runs-and-live-partitions)
  - [Box comparison window](#box-comparison-window)
  - [R file memory and parity](#r-file-memory-and-parity)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# Validation notes for December 27, 2026

## Matching main runs and live partitions

Run `python -m tools.main_checks --contains cbec801db959`. The original
integration remains visible if a later revision passes. Each push contributes
only its latest attempt. A passing test pair does not clear generation or docs
failures. The [first push](https://github.com/sportsdataverse/sportsdataverse-py/actions/runs/52127512391)
missed two PWHL tables. The [next push](https://github.com/sportsdataverse/sportsdataverse-py/actions/runs/52129112167)
also missed KIJHL standings. #2181 supplied the same verified schemas.
[Push 52129112161](https://github.com/sportsdataverse/sportsdataverse-py/actions/runs/52129112161)
passed the whole-game and offline suites on attempt 1 at cbec801db959.
This verifies the integration pair independently of the failed codegen run.
Use the pre-push regeneration and coverage check in CONTRIBUTING.md.

For #2184 and #2185, run the same command with `--contains ddf2ed08f501`.
The [#2184 run](https://github.com/sportsdataverse/sportsdataverse-py/actions/runs/52137496096)
was cancelled. On the [combined revision](https://github.com/sportsdataverse/sportsdataverse-py/actions/runs/52138257157),
the whole-game job passed and offline tests were running at review time.
Codegen and docs deployment passed independently. Use the test pair on
one attempt before counting either change as verified on main.

- Run `python -m tools.main_checks --contains 3325e2c8e176`. The tests on
  #2186, #2187 and #2188 were cancelled. The quality job on #2187 failed
  because the guide listed 1,387 targets. #2188 restored 1,389 and passed
  quality and codegen. Its docs deployment was cancelled. Check both the
  offline and whole-game jobs on one descendant revision and attempt.
- Run `python -m tools.live_status`. The runner disconnected on
  [job 161203622945](https://github.com/sportsdataverse/sportsdataverse-py/actions/runs/52132879469/job/161203622945).
  The remaining partition has no step result or retrievable last test.
  MLB, Torvik, WBB and all 32 notebooks passed separately.
  The plugin now flushes the first, each hundredth, failed and final
  reported test hashes to the job log. Progress cannot certify completion.
  Compare the two final inventories against a reference collection on the
  same revision and check both job results before calling the suite recovered.

Run `python -m tools.live_status` before declaring recovery. It verifies
the three attempt-specific archives against their owner, revision and digest,
compares the combined outcomes with an independent collection and checks
the notebook log. For a rerun, it also lists the original job conclusions.
Older unsuffixed notebook logs cannot certify a retry. For a local comparison,
use the commands below.

The split jobs upload hashed pytest node IDs with each outcome, including
selected tests never reached. A missing file cannot certify a timed-out job.
Download both inventory artifacts from the same schedule and attempt, keeping
the original filenames. On the same revision in the runner environment,
collect an independent reference for the combined selection. The Torvik
test has its own step and is excluded from both sides of the comparison.
Upload failures produce warnings and appear in `inventory_steps` independently
of provider status. A successful upload alone cannot prove the suite passed.

```sh
GITHUB_SHA=$(git rev-parse HEAD) SDV_TEST_PARTITION=reference SDV_PY_LIVE_TESTS=1 \
  uv run --frozen python -m pytest -p tools.live_inventory --collect-only -q \
  --deselect=tests/mbb/test_mbb_torvik_timemachine.py::test_live_bundle_2025
uv run --frozen python -m tools.live_inventory
```

The local comparison rejects mixed attempts, overlap and gaps against a supplied
reference. Without the reference it checks overlap only. A local replay
matched all six selected IDs across two test modules. An offline collection
selected 69,966 tests with one deselection. Neither result substitutes for a
scheduled run.

The [earlier mutation run](https://github.com/sportsdataverse/sportsdataverse-py/actions/runs/52126216455)
had 1,761 kills, one survivor and 135 missing results. The CFB interference
test now catches the wrong side of the marker. The old edit had no effect
on the 44 enforced cases across 23 seasons. Run `python -m tools.nightly_status`
to check all 14 artifacts against the scheduled registry. A local kill does
not fill the cancelled shard. Shards 8 and 9 still need verification.
The revised `cfb-team-codes-interference-team` and
`nhl-box-agreement-espn-stat-keys` were killed locally. Require all 14
shards, one result per definition and no survivors on the new attempt.

To investigate a missing report, run
`python -m tools.nightly_status --run-id 52126216455 --timings` with
Actions read access and full Git history. The command retains the failing
exit status. For each shard it uses recorded execution times or checks the
ordered prefix of the job log against the registry at that revision.
The cancelled eighth job logged 120 of 135 cases in 2,644.9 seconds of
case time. The next expected ID was `fd-distance-zero-derived`.
The log does not establish whether that case started. All 135 results
remain unverified. The other 13 archives account for 1,762 results.

With `--timings`, `forecast.shards` reassigns timings to today's matrix only
for unchanged mutation definitions. Read `unknown` alongside the largest
observed total. The lower bound covers recorded case time, allowing half
a tenth of a second for log rounding. It excludes job setup, unobserved
cases and future variation. The forecast cannot satisfy the nightly gate.

For main pushes, inspect `pushes` in `python -m tools.weekly_checks`.
`previous_push_run` and `next_push_run` identify adjacent observed pushes.
A newer push is a possible replacement, not proof of why GitHub cancelled
a job. `exact_verified` requires both jobs on that push. `verified_by` may
instead name a descendant. Compare `pending_seconds`, `first_job_seconds`
and `job_seconds` to separate waiting from execution.

The parser profile records outcomes per case in `reader_evidence`.
A nonempty table proves only that rows were emitted. Null stages, recorded
CBS refusals and no-data responses do not verify positive row fields.

The direct comparison covers five baseball captures (532 events) and
five football captures (1,085 events). Two football captures contain the
same bytes under different names. The replay manifest records the alias.
Separate tests compare the order and fields of 498 substitution and game
events, and 432 download traces across three cache modes. These checks run
in the quality workflow. See the [basketball](basket-review-40.md) and
[college football](cfb-review-40.md) reviews for release evidence.

**Recheck on main at `5010b09ca8a`.** All five failures from the second
attempt of live run 52132879469 passed locally. The replay checked the
three published tendency tables, TGL standings and the documentation
schema inventory. Neither this replay nor the original WBB pass closes
the scheduled incident. Retain the runner loss from the first attempt.

Nightly run 52126216455 supplied 13 of 14 mutation archives. One case
survived, 1,761 were killed and job 8 did not supply a report. The coverage
archive reconciled 205,463 covered lines across 220,116 statements in
1,510 files. Its separate hand-written measure was 94.52%. Run
`python -m tools.nightly_status` to check the next schedule against its
own registry. Rerunning tests locally cannot fill that missing report.

**Release review, December 27.** The #2173 candidate at `be9cffd1db4`
built a 0.3.0 wheel. Imports of `sportsdataverse`, `sdv_cli` and `sdv_docs`
passed from the extracted wheel on Windows. The migration guide exists
in both the current docs and the 0.3.0 snapshot. The main branch added
23 changelog fragments since their common ancestor `45228b42393`.
Review the adjusted college basketball loaders, PWHL scoring default
(5.20 to 4.84), goalie selection and MLB input requirements when the
release owner picks a revision. Regenerate the references and check
the built routes there. These checks confer no release approval.

## Box comparison window

Run `python -m tools.validation.box_history DIRECTORY`. The four latest
scheduled runs examined (50892489224, 49503657467, 47958125632 and 46546248914)
had no verifiable report artifacts. Keep local replays separate. A review
requires four complete comparable weeks with both the aggregate report and
the matching discrepancy archive. The latter keeps individual game, team
and player keys alongside the totals. The collector verifies archive digests
and checks each reported finding count against the stored rows. A missing
detail archive leaves its aggregate available for historical inspection.
See [the independent comparison](release-review-2026-12-27.md) before changing
a measurement method or setting a floor.

## R file memory and parity

Run `python tools/validation/rds_benchmark.py` with the parent of #2159
available locally and Rscript on PATH. Each process reads the same checked-in
Parquet bytes and uses the same basename and gzip timestamp. Peak working set
includes Python, Polars and input data. Elapsed seconds measure writing only.

| Capture | Before / after peak bytes | Before / after seconds | RDS bytes |
| --- | ---: | ---: | ---: |
| Wyscout 2058017, 590 columns | 91,467,776 / 89,911,296 | 0.361 / 0.374 | 139,125 |
| NBA 2024, 598,705 plays | 428,859,392 / 157,044,736 | 7.417 / 5.575 | 1,762,427 |
| MBB 2025 schedule | 64,770,048 / 64,618,496 | 0.013 / 0.012 | 6,852 |
| PWHL 2025 slice | 87,171,072 / 68,517,888 | 0.124 / 0.100 | 63,698 |

On Windows with Python 3.13.2 and R 4.6.1, the outputs matched byte for byte
and read back identically in R. Checks covered dimensions, missing values,
the schedule's Date column and valid UTF-8 text. In a second run the NBA
capture also used less memory (427,089,920 versus 157,790,208 bytes).
Treat timings as observations. The wide frame showed no consistent speedup.
