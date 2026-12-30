<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [Weekly box-score evidence](#weekly-box-score-evidence)
  - [Find discrepancies after a scrape](#find-discrepancies-after-a-scrape)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# Weekly box-score evidence

Download the validation workflow's `box-report-*` artifacts to separate week folders. Pass their JSON paths to `python -m tools.validation.box_report --history week*/box_report.json --out history.json`. The history retains missing game counts on each side, unreadable sources, the nonzero agreement rate and a concrete example for each level that differs. The example picks the most frequently missed statistic, breaking ties alphabetically, then the first game, team and player by key. A null rebuild is scored as zero, as in the existing comparison.

**Reading the coverage notes**

The rates retain the historical zero rule. Check the counts below the weekly
table before interpreting a high rate. A player with no credited events can
legitimately be absent from the rebuilt box. `official_only_rows` counts
those unmatched identities, while `missing_rebuilt_values` counts nulls on
existing rows where the box supplies a number. `unobserved_zero_matches`
counts the apparent zero matches from both situations. These counts overlap.

The weekly comparison starts a new window when coverage reporting changes.
Conflicting official credits, missing values on matched rows or a difference
in the sets of graded games across levels interrupt the window. See
`games_only_at_level` for the affected game IDs. A game missing from all
inputs requires an independent schedule check.

The ESPN basketball and NFL parity checks also emit warnings in the scheduled
workflow. Investigate a missing side, disputed key or malformed pair before
refreshing floors. For basketball, check the sampled season and game against
both rosters and exclude bench-only lines. For NFL, inspect the individual
passer counts and the two halves of the reported team statistic together.

The following is a **single** local observation from December 23, 2026, replayed twice against the same downloaded release files. Both passes produced the same graded counts and rates. The source tags are in `box_report.SOURCES`. Read the final column as official value → value rebuilt from plays.

| Source | Season | Games graded at this level | Example |
| --- | ---: | ---: | --- |
| NBA.com | 2027 | 434 | Game 0022600265, team 1610612737, assists 32 → 0 |
| WNBA.com | 2026 | 353 | Game 1022600001, player 1629566, assists 1 → 0 |
| NHL.com | 2027 | 600 | Game 2026020065, VGK, goals 4 → 3 |
| PWHL | 2027 | 27 | Game 374, team 5, goals 3 → 2 |
| NCAA baseball | 2026 | 8,515 | Game 6437865, Cal Poly, at bats 39 → 38 |
| ESPN NFL | 2026 | 273 | Game 401872657, player 4696044, rushing yards 65 → 66 |

These observations do not establish causes. Repeated weekly misses can include the same game. Four consecutive weekly reports with comparable graded levels and statistics qualify a source for **manual stability review**. Inspect the distribution of misses and the games missing from each side before proposing any floor. An incomplete report, unreadable input, stalled feed, absent week or season change interrupts the series. No threshold changes here.

## Find discrepancies after a scrape

Open the weekly JSON and locate `sources → source name → levels → team or player → example`. The adjacent `evidence` object follows that game into the history JSON. The job summary lists review flags. A level without measured differences has no selected example. More than 10,000 rows for one game suppress the optional trace to bound memory use. Older reports can lack evidence, and a failed trace records an unavailable status without removing the discrepancy.

- NBA and WNBA show same-team events, shot and free-throw evidence, and passer tokens compared with observed player columns. The reducer may also recognize aliases from descriptions. Mentions are clues only.
- NFL separates counted and nullified credits from plays without a usable player. Check missing yardage and shared play IDs before treating the sum as complete.
- NHL and PWHL separate shootout attempts from goals and show blocking attribution where applicable. Check the official scoring convention and game completeness before interpreting a one-goal difference.
- NCAA baseball compares available batting lines on the raw school label, including sacrifices, bunt choices and unmatched keys. The bunt sample shows at most five play numbers on differing shared surname keys. A unique long prefix with matching at bats can suggest truncation. The report never merges those names. Sums cover only the available player keys, which can exclude duplicate surnames.

Use the recorded input sizes and digests when reproducing an example. A new release with the same filename may contain different plays. These signals never change grades or authorize a rebuild.

The Monday validation job stores a separate `box-audit-<run id>-<attempt>` artifact for 90 days. Download it and start with the level that triggered the warning. The Parquet rows identify the game, team, player when applicable, field and both values. A row-level finding has no field. Missing, ambiguous and unreported values are distinct from observed zeros. Duplicate keys are excluded from the comparison. A difference needs investigation and can reflect a feed delay, a definition mismatch, or a parser error.

The report covers the six sources above plus ESPN NBA, WNBA, MBB and WBB at their existing sample rates and play date cutoff. NFL players have separate passing, receiving and rushing lines. A category the player does not have can legitimately have no values. A present category with missing fields needs inspection. These diagnostics run before the existing rate calculations collapse repeated keys or score missing counts as zero. The weekly audit emits warnings. It preserves the existing gates. A missing diagnostic is reported as unvalidated.

For an individual producer, pass aligned local Parquet files after compilation and before publication. Use the same statistic definitions on each side. Include one unique game_id per expected final from an independent schedule to find games absent from both sides. The weekly two-file comparisons alone cannot detect those games.

```sh
python -m tools.validation.box_audit --rebuilt computed.parquet --official team_box.parquet --expected finals.parquet --stats points fgm fga --out team-findings.parquet
```

Supply `game_id` and `team_id` on both sides, plus `player_id` with `--player`. Use matching key types and integer counting stats. Filter to the same finals, participants and season before comparing. Run once per partition with a fresh output path. Exit 0 means no findings on the supplied data, 1 indicates findings, and 2 indicates unusable input or output. Keep the original files for diagnosis. Never publish an inferred replacement from this comparison alone.

The offline `box_report --history` command measures aggregate comparability only.
Its `aggregate_window_complete` field identifies comparable weeks. It leaves
`review_eligible` false because local aggregate files cannot verify scheduled runs
or matching discrepancy archives. Use `python -m tools.validation.box_history DIRECTORY`
to verify both artifacts and determine eligibility for manual review.

Each scheduled run counts once. The verifier rejects duplicate JSON keys,
nonfinite numbers and missing levels. It reconciles reported percentages
with counts of misses, including the player-only NFL report. The row audit
also has to cover the graded games and statistics, unpaired games and
repeated official rows. An unusable detail file leaves the aggregate
available for inspection and prevents the window from qualifying.

Current archives include 11 graded tables from six sources and eight ESPN
basketball samples (team and player for NBA, WNBA, MBB and WBB). All 19
must verify. The samples do not contribute extra weeks or season totals.
