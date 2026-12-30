<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [Offline release checks](#offline-release-checks)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# Offline release checks

Use this for two-team games, on one league, season and level at a time. It reads local, aligned
Parquet files and writes a new report directory. It has no release or database
credentials and makes no network requests.

Run from the repository root. Supply the actual full commit IDs of the
producer and installed library. The model identifier is optional.

```sh
python -m tools.validation.release_check \
  --dataset mbb-2026 --producer "$PRODUCER_SHA" --library "$SDV_SHA" \
  --baseline previous.parquet --candidate candidate.parquet \
  --official independent-box.parquet --finals completed-schedule.parquet \
  --stats fgm fga --out reviews/mbb-2026-team
```

- Use one game_id per completed game in finals. An independent schedule
  catches games missing from both the play feed and the box feed.
- Align team counts on game_id and team_id. For player counts add player_id
  and pass --player. Use the same identifier types throughout. Account for
  DNPs and team-only events in the source adapter. Never fill missing counts
  with zeros. Count fields must be ordinary column names.
- Supply the previous and candidate play-derived aggregates separately.
  Both are checked against the same independently sourced official counts.
  Keep the input schema stable. The command records the full schema but
  compares values only for keys and selected counts. Producer, library and
  model are caller-provided metadata. Verify them against the running job.
- After an independently authorized publication, optionally add --readback
  with a fresh local download of the exact candidate asset and use a new
  output directory. A byte mismatch is a finding even if the rows agree.
  This option only applies when the checked candidate itself is published.

A missing baseline identity or a game without exactly two candidate teams
requires review, even when the candidate and official inputs share the same
gap. See lost-keys.parquet and team-counts.parquet when emitted.

The exit code is 0 for a clean candidate, 1 for review and 2 for invalid
input or output. Previous findings are shown even when the candidate fixes
them. The two findings files contain individual keys, fields and values.
Require manifest.json before consuming the report. No manifest means the
check did not finish. Never reuse an output directory or infer success from
the absence of a findings file. A clean report covers only the supplied
files, statistics and schedule. Existing validation floors and the separate
decision to publish still apply.


**League checks**

Run these commands from the same checkout with local files. Each command writes JSON to
standard output on a completed comparison. Retain the report with the files it describes.
Exit 1 means findings need review. Exit 2 means the requested check could not finish.
Neither exit status authorizes a repair or a publication.

```sh
python -m tools.validation.cfb_usage_release usage/ 2026
python -m tools.validation.basketball_turnovers nba 2004 published.parquet --candidate staged.parquet
python -m tools.validation.mlb_pitch_release 2026 mlb_pitches_2026.parquet 824445.json.gz
python -m tools.validation.nhl_edge_release skater 2024 skaters.parquet --game-type 2 --capture season.json.gz
```

- **CFB** expects `adv_team_usage_2026.parquet`, `adv_position_group_usage_2026.parquet` and
  `adv_player_usage_2026.parquet` together. Use the requested ending year in each filename.
  `team_credit` lists the plays ESPN books to nobody (an athlete named TEAM).
  A positive team-minus-players gap can include plays without an identified player.
  Check the game and team keys before assigning credit. The files alone cannot identify
  a game absent from all three. Check schedule coverage separately.
- **NBA and WNBA** use the NBA ending year or the WNBA calendar year. First run against
  the published partition alone to inventory discrepancies. Then supply a staged file
  for a row-by-row check. Match source hashes and event keys before comparing counts.
- **MLB** accepts zero or more Stats API game feeds in JSON or gzip. Only supplied finals
  get independent checks. With no feeds, the season argument selects validation rules.
  Pitch keys alone cannot prove the year or the completeness of a partition.
- **NHL EDGE** accepts skater, goalie or team files for a single ending year. Use game
  type 2 for the regular season or 3 for playoffs. For a source comparison include all
  pages for the same cohort and the club totals for player files. A 404 is represented
  by null. A missing page key means the capture is incomplete. A check without a
  capture covers only the supplied file.

Use `--expected-keys` with an independent list of participants and optionally
`--team-totals` for aligned additive player statistics as in [the box audit](box-history.md).
A supplied readback is also compared with the candidate at key and statistic
level. In readback findings, rebuilt denotes the served file and official
denotes the candidate. Byte differences still require review even if all
compared counts agree.

`finding-changes.parquet` preserves the multiplicity of each full finding
across baseline and candidate. A changed value appears as one disappearance
and one introduction. A disappearance alone does not establish a repair.
The manifest includes aggregate counts and SHA-256 digests of output tables.

To compare a bundle with an independently reviewed release plan, add
`--plan plan.json` to `release_bundle`. Key the JSON object by exactly the
dataset names supplied to `--expect`. For each dataset provide the full
lowercase commit hashes in `producer` and `library`, a `model` label (or
JSON null), the `level` (`player` or `team`) and the list of `stats`.
Order does not matter for statistics. Drift returns 1. A malformed or
incomplete plan returns 2, keeping the individual receipt results visible.

For independent replay, keep a separate copy of each original input
under the report's `inputs/` directory. Name the files `baseline.parquet`,
`candidate.parquet`, `official.parquet`, `finals.parquet` and, when used,
`readback.parquet`, `expected_keys.parquet` and `team_totals.parquet`.
The copies must preserve the original bytes. Keep the baseline distinct
from the candidate, even if they currently contain identical data.

```sh
python -m tools.validation.release_bundle --expect mbb-2026 wbb-2026 \
  --reports out/mbb out/wbb --plan plan.json --verify-inputs
```

The command reads local files only. It replays all supplied comparisons,
including participant, team and final-game checks, and verifies the coverage
files and review decision. A report without a readback remains under review.
A legacy manifest without output hashes cannot support a verified replay.

Use `impact` to inspect each dataset's baseline, candidate and readback
separately. Finding rows may repeat for one game. The summary separates null
game IDs, counts distinct supplied IDs, shows up to ten IDs in lexical order,
and groups findings by kind and statistic. A null statistic denotes a
structural finding. An empty impact object means no verified details.
