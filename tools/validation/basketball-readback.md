<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [ESPN basketball publication readback](#espn-basketball-publication-readback)
  - [Test evidence](#test-evidence)
  - [College probability changes](#college-probability-changes)
  - [College rates and staff](#college-rates-and-staff)
  - [Situational team totals](#situational-team-totals)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# ESPN basketball publication readback

Run once per league and season with an independent annual ESPN schedule and a
fresh download of the release assets. Freeze the expected SHA-256 values from
approved staging **before** downloading. Comparing to hashes calculated from
the downloads themselves cannot establish freshness.

```sh
python -m tools.validation.basketball_readback \
  --manifest expected.json --schedule mbb_schedule_2027.parquet \
  --releases downloaded --mirrors producer-copy --require-rosters \
  --out mbb-2027-readback.json
```

Replace each placeholder with the corresponding lowercase 64-digit digest.

```json
{
  "league": "mbb",
  "season": 2027,
  "files": {
    "pbp": {"path": "play_by_play_2027.parquet", "sha256": "<digest>"},
    "team_box": {"path": "team_box_2027.parquet", "sha256": "<digest>"},
    "player_box": {"path": "player_box_2027.parquet", "sha256": "<digest>"},
    "game_rosters": {"path": "game_rosters_2027.parquet", "sha256": "<digest>"},
    "rosters": {"path": "rosters_2027.parquet", "sha256": "<digest>"}
  }
}
```

Supported leagues are `mbb`, `wbb`, `nba` and `wnba`. Relative paths apply
under both roots. Omit `--mirrors` if no independent copy exists. For
historical seasons without rosters, omit both roster entries and
`--require-rosters`. A daily roster check needs all five assets.

Every scheduled final counts, including games with no advertised play feed.
The report checks file digests, expected game and team coverage, team UID,
player keys, final scores, play sequence and roster membership. Each side
must have at least five distinct participants. Their points must add up to
the schedule score. Only an explicit did_not_play flag permits null points.
An athlete on both sides of a game or a difference between the player box
and game roster in either direction requires review. A player on
a game roster but absent from that team's season snapshot needs review for
transfers or trades. Findings count affected rows per check and show up to
ten examples. Findings can overlap.

The team and player file checks list `available_counts` for field goals,
three-pointers and free throws made and attempted, plus assists. Older files
can omit these columns. For each column present in both files, the report
compares participant totals with the team box. An absent value on an active
line, nonzero DNP count, negative count, missing team value or duplicate
team key leaves that comparison unverified. The report separates these sides
from measured mismatches. A difference warrants investigation because some
attempts can belong to the team alone.

When the relevant fields exist, each player and team line must satisfy
`points = 2 × field goals made + threes made + free throws made`.
Makes cannot exceed attempts, even for two-pointers derived by subtracting
threes. Examples use `observed` for the measured count and `expected` for the
team total, computed score or upper bound.

If the schedule includes a Boolean `play_by_play_available` column, missing
games are split into advertised, unavailable and unknown (null). All three
still require review. A missing play number or tied last play leaves the
ending ambiguous. Otherwise terminal conflicts are classified as incomplete,
reversed or mismatched. No scores are swapped or filled in automatically.

Invalid identities remain blocking findings. Only valid keys enter roster
joins. Missing-player reports count affected games and distinct team and
athlete pairs separately from rows. Duplicate participants cannot supply
the five-player minimum. If the game roster identifies a missing player,
points and all available shooting and assist totals for that side are
unverified even when five participants remain and the sums match.
The points report separates sides with unverifiable
totals from sides whose measured points disagree with the final.

The default exit code covers the season release checks. For individual
credit review, add `--fail-on-credit-review`. With that flag, unresolved
or unavailable scoring evidence returns 1 after the release checks pass.
Inspect `credit_review.review` and `credit_review.unavailable` even when
the structural `status` is clean. A review signal may reflect a legitimate
exception, including an unnumbered free throw.

Add `--review-game 401806600` to focus the bounded examples on one
scheduled final. The example ID belongs to the WBB test capture. Supply
a game from the chosen season and league. The report retains season-wide
checks and adds `game_review` with the independent final, observed table
counts and scoring evidence. Missing game tables leave credits unverified.
Compare `period_credits` against `score_transitions` to distinguish temporary
scoreboard corrections from excess marked points. In
`shot_flags.players.residuals.candidates`, a sole eligible player is a lead
for source review. No assignment or correction is performed.

Exit 0 means the selected checks passed. Exit 2 means review the JSON or
resolve the input error on stderr and rerun with a new output path. Reconcile
the schedule's freshness and the release timestamp separately. Keep the
producer's cell-level correction audit and the box-stat reconciliation
checks in the release process. File coverage alone cannot validate a changed
assist, technical free throw or other individual event. This tool has no
publication, rebuild or database operations.

## Test evidence

The existing 2026 `tests/contracts/fixtures/bball_box_parity` captures supply
the plays and boxes. The eight finals in `readback_finals.csv` come from
the corresponding hoopR and wehoop producer schedules under
`<league>/schedules/parquet/<league>_schedule_2026.parquet`, selected by
captured game ID. Each row includes the parent file digest. The MBB roster
CSV columns are the original season, team and athlete IDs from
`mbb/rosters/parquet/rosters_2026.parquet` for those four teams and the
same keys plus game ID from `mbb/game_rosters/parquet/game_rosters_2026.parquet`
for the two captured games.


## College probability changes

Use `--wp-baseline PATH` with the original, independent MBB or WBB play
file. Use the same schedule and team boxes that went into the rescore.
The command checks the two probabilities and the Boolean pace flag,
preserves every other column's type and value in row order, and records
the baseline digest. Capture the three input hashes and the installed
library revision separately. A clean comparison does not measure model
calibration.

## College rates and staff

Save the published Parquets under `releases/TAG/NAME`. Export the six tags'
asset metadata as a JSON array. Each entry needs `tag`, `name`, `size` in bytes
and a `digest` of the form `sha256:HEX` from GitHub. The tags use prefixes
`mbb_` and `wbb_` with suffixes `adjusted_breakdowns`, `head_coaches` and
`assistant_coaches`. Include only the Parquet entries.

```sh
python -m tools.validation.college_release --through 2026 --assets assets.json --directory releases
```

This checks exact season ranges, attribution fields, keys, schema, file
integrity, both public reader formats and the behavior on a missing
rate season. The inventory must come from a trusted release. A digest
alone cannot tell whether a source omitted a team.

## Situational team totals

For each league, export one season of `situational_team` with numeric
counts. Supply an independent list of final games with one row per
`season, game_id, team_id` and a separate team box with the same keys and
integer `fga, fgm, fg3a, fg3m, fta, ftm, tov`. Use the same team IDs and
season definition across all three inputs. Each game needs both sides.

```sh
python -m tools.validation.situational_readback --season 2026 \
  --table team.parquet --finals schedule.parquet --box team_box.parquet
```

The report derives opponent counts from the other team. It compares
the all-games row with those boxes and checks that each split family
sums to that row. Inspect each difference, including technical free
throws outside possessions. A missing column or a partial season needs
investigation even when the remaining totals reconcile. Exit 0 means
the supplied inputs agree, 1 flags differences and 2 means invalid input.

For college games with non-Division I opponents, add `--scoped` and a
Boolean `audit_team` on each independent schedule side. Set it from the
season's eligibility list before reading the table. Keep both box sides.
A false side may have a null ID if the same side is unidentified in both
files. Identified teams must have consistent membership across games.
Every game must include an audited team. Missing eligible teams still fail.
