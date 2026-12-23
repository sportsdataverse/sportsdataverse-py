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
