<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [Weekly box-score evidence](#weekly-box-score-evidence)
  - [Find discrepancies after a scrape](#find-discrepancies-after-a-scrape)
  - [Run several local audits after compilation](#run-several-local-audits-after-compilation)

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

**Replaying the same games.** Download the trusted `box-report-RUN` JSON and extract `box-games-RUN-ATTEMPT` from the same successful upload. The scheduled workflow retains these artifacts for 90 days. Locally, add `--capture-dir box-games` to the normal box report command and use a fresh directory each time. Only the selected games from the public play and box files are retained. Do not mix captures across attempts or replace them with newer releases.

```sh
python -m tools.validation.box_replay box_report.json box-games --source "WNBA.com"
```

The command runs offline. It checks the report receipts and example keys, manifest digest, filenames, file hashes, byte and row counts and game membership before grading the original keys. Use trusted workflow artifacts. These checks do not authenticate a separately supplied report or independently recreate a full release digest from a slice.

- Exit 0 means the selected values and missing-row status reproduced. The history command also requires the original and current grading rules to match.
- Exit 1 means at least one result changed. Inspect the JSON for a match with the official value, a different value, a missing row or an unknown number. This does not certify the season.
- Exit 2 means the evidence could not be verified. Inspect the capture status and the original artifacts. A clean source has no selected games. Earlier reports lack this artifact.

A source is skipped if its receipts are stale, a selected game is missing from any required input, or a slice exceeds 20,000 rows or 32 MiB. A failed capture leaves the grade intact. The report records local capture success separately from GitHub upload status.

Only the weekly comparison applies these identity rules. V3 assist recovery requires repeated independent shooter descriptions for a unique rostered passer, a separate active scorer and matching scoring and assist text. The baseball rule accepts a 12-character hyphenated token only with a unique matching batting line, consistent runner evidence and no existing target. Neither uses official statistic totals. These sources start new comparison windows. Unaffected sports retain their existing windows.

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

To detect participants missing from both inputs, add `--expected-keys` with an
independent Parquet list of game and team IDs. In player mode, include
`player_id` and list only participants expected to have a line. Supply
`--team-totals` to reconcile both sets of player lines to the team box.
Use additive, identically named integer stats. Exclude team-only credits,
rates and sparse category joins. The key types must match in all inputs.
When using `--expected` too, cover the same final games in both lists.

```sh
python -m tools.validation.box_audit --player --rebuilt computed.parquet --official player_box.parquet --expected finals.parquet --expected-keys participants.parquet --team-totals team_box.parquet --stats points assists --out checks.parquet
```

For team sums, `kind` names the player source. A null player ID marks the
team result. The `official` column carries the team total and `rebuilt` carries
the player sum. Missing, unexpected or duplicated participants prevent
verification for the affected side. An unknown individual stat withholds
only that sum. A missing team ID affects both sides of its game. A missing
game ID cannot be localized and blocks sums across that input. The CLI
reports which optional references were used. These local checks do not
change the scheduled grader or its thresholds.

The offline `box_report --history` command measures aggregate comparability only.
Its `aggregate_window_complete` field identifies comparable weeks. It leaves
`review_eligible` false because local aggregate files cannot verify scheduled runs
or matching discrepancy archives. Use `python -m tools.validation.box_history DIRECTORY`
to check the report, discrepancy ledger and selected game captures before manual review.

For each scheduled run with selected examples the collector downloads the exact
`box-games-RUN-ATTEMPT` archive, checks its run, revision and digest, and saves
`games-RUN.zip` with a separate `games-RUN.json` receipt. Existing local evidence
is never replaced. Only registered game files and manifests are unpacked into
a temporary directory. The collector replays each source under the current code.

Inspect `runs[].games.sources` for the replay result. A matching example and
ruleset yields `reproduced`. A verified report explicitly recording no examples
needs no game archive. A changed result, changed rules, unavailable archive or
legacy report without capture status blocks that source from manual review.
`unverified_game_runs` lists these runs per source. A missing game artifact
does not erase aggregate or row evidence. Four comparable scheduled weeks and
the original input and detail checks are still required. Do not infer a new
release threshold from a successful replay.

Each scheduled run counts once. The verifier rejects duplicate JSON keys,
nonfinite numbers and missing levels. It reconciles reported percentages
with counts of misses, including the player-only NFL report. The row audit
also has to cover the graded games and statistics, unpaired games and
repeated official rows. An unusable detail file leaves the aggregate
available for inspection and prevents the window from qualifying.

Current archives include 11 graded tables from six sources and eight ESPN
basketball samples (team and player for NBA, WNBA, MBB and WBB). All 19
must verify. The samples do not contribute extra weeks or season totals.

**Review a weekly ZIP offline**

Get the SHA-256 digest from the matching workflow artifact receipt. Provide the
original ZIP and the digest for the same run and attempt. For example, with
the expected digest in `$digest`, run

```sh
python -m tools.validation.box_audit_summary box-audit.zip --archive-sha256 "$digest" --json-out review.json --require-complete --fail-on-findings
```

This reads in memory and writes a new report. Use a fresh output name each
time. With both flags, exit 2 means incomplete evidence or a delivery error,
1 means verified discrepancies, and 0 means all levels were checked without
findings. An invalid ZIP or digest stops the review before report creation.
For local tables, pass the directory and omit `--archive-sha256`.

Review missing rows first. In `levels`, compare `impact` within each table,
since a game can appear in multiple tables and categories. For each measured
statistic, `net` is rebuilt minus official, while `absolute` sums magnitudes.
The Markdown view shows the top five by magnitude. JSON retains every
statistic with a difference. In `opposing`, a fully offset group means player
differences sum to zero for that game, team and statistic. Unreported player
values and missing rows are excluded. Check the original plays before
changing attribution. This replay alone does not prove multiweek coverage.

**Trace a particular game**

Append `--source "ESPN NFL players" --game-id 401872958` to the verified ZIP
command above. Use the exact source name from `--help` and preserve leading
zeros. The JSON `game.levels` lists findings with usable identities. A zero
match does not show that the game was sampled. The exit status and overall
totals still cover every source.

Start with `coverage` for missing lines. Each statistic in `cases` has at most
one example per direction. In `attribution`, the offset is the smaller of the
two opposing magnitudes. An 80-yard overcount paired with an 80-yard
undercount has an offset of 80 and an absolute difference of 160. A player
table's `linked` section compares measured player and team gaps for the
same game, team and named statistic. Check the actual roster and official
credits before attributing any residual.

**Compare two weekly ZIPs**

Append `--baseline-zip earlier.zip --baseline-sha256 "$earlier_digest"` to
the verified ZIP command. Both archives must verify. Inspect the official
and rebuilt row counts before interpreting change. The JSON comparison
separates new, changed, unchanged and absent findings by source, level,
game, team, player, kind and statistic. Invalid keys are counted separately.
A value change refers to the stored evidence, including formatting. Missing
findings may reflect different coverage. Neither a self-comparison nor two
different receipts satisfy the four-week history gate.

## Run several local audits after compilation

Use `python -m tools.validation.box_audit --suite jobs.json --out reports/run-01`.
Choose a fresh directory for each run. A suite contains a nonempty JSON list.
Paths are relative to the suite file and must stay under its directory.

```json
[{"name":"WBB teams","official":"official.parquet","rebuilt":"computed.parquet","expected":"finals.parquet","rules":"teams.json"}]
```

A minimal teams.json looks like this.

```json
{"stats":["team_score"],"final_score":"team_score","nonnegative":["team_score"]}
```

Supply independent completed games with game_id, home_id, away_id,
home_score and away_score. Use matchups for side coverage alone. For player
jobs set player and optionally one_team. Supply expected_keys for roster
coverage, team_totals with additive for selected counting stats, or
player_score with the roster and finals. Use at_most pairs to compare makes
with attempts and sums lists like [["points","ft","twos","twos","threes","threes","threes"]]
for exact identities. Use only stats that share the same accounting rules.
In comparisons to a separate reference, inspect kind for the source being
checked. The reference value appears in official and the observation in rebuilt.

Read summary.json for job names, rule digests and numbered Parquet files.
Exit 0 means every job passed the configured checks, 1 means findings, and
2 means incomplete validation. Invalid jobs take precedence over findings.
Treat a missing summary as incomplete. Fix invalid jobs before relying on a
clean result. Re-run with a new output path to preserve the evidence.
