<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [CFB historical line replay](#cfb-historical-line-replay)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# CFB historical line replay

**Hold the backfill.** A missing eligible pregame line materially changed win probability in the December 23, 2026 replay. Do not substitute a live quote to recover the old score. Its timestamp can leak the outcome. Recover dated pregame inputs or treat those games as a separate evaluation cohort before considering a release.

Of 5,040 persisted core outputs, 340 lacked a matching core payload. Of the 4,700 comparable games, 4,110 retained their inputs and 590 changed. All 590 had a captured summary. There were 22 finals without drives, three postponements and two cancellations. The other 563 games yielded 96,512 ordered, matched play IDs. No available EPA changed. Play 401282184101000003 retained a null EPA in both runs.

| Changed inputs | Games | Plays | Max absolute WP change (percentage points) | Home calibration bias, old → new | Brier, old → new |
| --- | ---: | ---: | ---: | ---: | ---: |
| No eligible book | 43 | 7,475 | 61.118 | +0.00281 → −0.12080 | 0.05739 → 0.22380 |
| Inferred switch | 149 | 25,659 | 9.634 | −0.05100 → −0.05117 | 0.06607 → 0.06773 |
| Same book correction | 86 | 14,655 | 12.738 | −0.02718 → −0.02534 | 0.15570 → 0.15026 |
| Ambiguous prior | 285 | 48,723 | 9.215 | +0.00422 → +0.00403 | 0.08993 → 0.09065 |
| All played | 563 | 96,512 | 61.118 | −0.01530 → −0.02460 | 0.09118 → 0.10386 |

Calibration bias is the mean first pre-play home probability minus the home win rate. Brier is the mean squared error of the same estimates. Each game has equal weight. These descriptive comparisons use a selected subset of historical games. They cannot establish out-of-sample predictive performance.

A unique top-level spread and total match identifies a *possible* prior provider. Multiple matches or no match remain ambiguous. A correction includes changes to availability or favorite flags. A switch can include a move away from a forecast provider. A missing eligible book activates the flagged spread and total defaults, 2.5 and 55.5. Across cohorts 180 played games used a default total. The largest change occurred at play 401643789101894501, where the old spread of 22.5 matched only a live quote.

[Per-game evidence](cfb-line-peaks.csv) includes the 590 changed games, exclusions, first home forecasts, the play ID with the largest absolute movement and its signed new-minus-old possession probability difference. Read identifiers as strings to retain all digits. Blanks in the new spread and total indicate unavailable quotes.

Point `CFB` at the frozen `cfb/` directory in cfbfastR-cfb-raw. The full audit writes per-play IDs and paired outcomes as JSON Lines and groups calibration by season, cohort and their intersection. Use a fresh path for the report.

```sh
python -m tools.compare_cfb_lines "$CFB/betting/json" --summaries "$CFB/json/raw" --details --report cohorts.json > paired.jsonl
```

The offline regression fixture projects the betting fields of game 400869222 and compresses its unchanged raw summary. Both runs inject explicit inputs and disable participant fetching.

**Staging the provenance check.** The 2026-12-24 rehearsal used sdv-py
`3984a1be3f6f` on the import path of cfbfastR-cfb-raw `69ba13550106`
and cfbfastR-cfb-data `124782b99736`. Their checked-in locks still point
to `601239e35468` and `caa538d429fb` respectively. The processor read the archived
`betting.odds_full` from the latter's `final_401628455.json` in place of
its network call. The raw producer's `capture_betting`, the data producer's
Python and R reshapers and the Python loader agreed on the ESPN BET close,
home −48.5 and total 55.5. The test JSON retains each provider, endpoint
reference and quote fields used in selection. The 911 rows in
`tests/cfb/betting_2023.parquet` are the unmodified public
`espn_cfb_betting` release. Both concatenation orders leave the legacy
rows unlabelled.

The processor request and the later `odds_full` request are separate. The
historical exercise proves the selection on those bytes only. None of
the 5,040 core outputs in the 23,024 raw files supplied a capture timestamp.
The updated archive still yields the same 590 changed game IDs. Do not
use commit time, a kickoff date, or the later request as a substitute for
a timestamp on the exact response used to select the line.

For a production candidate run
`python -m tools.validation.cfb_betting_release 2024 2025 2026 --directory STAGED --captures DATED`.
Each staged core game needs a trusted `DATED/GAME_ID.json` containing
`response` (the complete ESPN core response used for that selection),
`observed_at` (when the response was received), and `kickoff` (from the
schedule). Both times must include UTC offsets. The check compares the
game and book references, spread, total, favorite, availability and
quote period, then requires observation strictly before kickoff. The
capture collector and schedule remain trust inputs. Without
`--captures` the command only verifies release columns and labels.

On 26 December 2026 UTC, the line selections at raw revision
`79d8134d4581` matched the frozen replay for all 590 changed games. Of the 27 without scores, 22 lacked drives, three
were postponed and two were canceled. Use
`python -m tools.validation.cfb_opening_review REPLAY.jsonl`
to see those IDs separately. Each other game contributes exactly its
first paired play. The source names describe the newly selected line.
These comparisons measure the effect of changing selection on the
observed games, without controlling for differences between books.

| Source | Quote | Games | Old Brier | Replay Brier |
| --- | --- | ---: | ---: | ---: |
| 5Dimes.eu | current | 1 | 0.261843 | 0.261843 |
| Caesars Sportsbook | current | 12 | 0.095700 | 0.091055 |
| DraftKings | close | 10 | 0.158229 | 0.163929 |
| DraftKings | current | 285 | 0.073878 | 0.074653 |
| ESPN BET | close | 114 | 0.170439 | 0.168272 |
| Westgate | current | 98 | 0.054976 | 0.055061 |
| Eligible controls | all | 520 | 0.093972 | 0.093940 |
| No eligible book | absent | 43 | 0.057390 | 0.223798 |

Use `python -m tools.validation.cfb_opening_review REPLAY.jsonl --captures DATED --schedule cfb_schedule_master.parquet`
to audit the 43 missing prices. The command lists missing and invalid
receipts and exits nonzero if any remain. Both this command and the betting
release check accept the raw producer's schedule master. Require a unique game
with a confirmed date and time and exact kickoff agreement across time zones.
Omitting the schedule checks only the collector's own clock. A dated candidate
still needs a separate replay. This audit
leaves the original 590 games and their scores unchanged.

For a decision audit add `--require-decision` to either command alongside
`--captures` and `--schedule`. Each trusted envelope must then include a
timezone-aware `decided_at` from the processor decision for that exact
response. Observation must be at or before the decision and both must
precede the independently confirmed kickoff. Never copy the observation
time into a missing decision field. Even without this flag, an explicit
decision outside that interval invalidates a candidate.

None of those 43 historical files had a dated receipt. Keep rollout on
hold. For future games use the raw producer's pregame quote collector
before kickoff and verify the full response as described above.
The 25 December 06:54 UTC receipt for 401874417 matched its schedule,
pre-kickoff timing and processor selection (DraftKings current, home
−2.5, total 42.5). It contributes no evidence for the historical 43.
