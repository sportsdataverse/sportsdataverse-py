<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [rolling_windows fixtures](#rolling_windows-fixtures)
  - [Source](#source)
  - [Selection rule](#selection-rule)
  - [Expected counts](#expected-counts)
  - [Known data quirk: ESPN "TEAM" sentinel plays](#known-data-quirk-espn-team-sentinel-plays)
  - [Stephen Curry shots (`nba_stats_shots_201939_2024_2025.parquet`)](#stephen-curry-shots-nba_stats_shots_201939_2024_2025parquet)
  - [College shot slices (`{mbb,wbb}_{shots,schedule,team_box}_<season>_slice.parquet`)](#college-shot-slices-mbbwbb_shotsscheduleteam_box_season_sliceparquet)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# rolling_windows fixtures

Real released CFB play-by-play, sliced to the 36 games (2021-2024) in which
Kyle McCord (ESPN athlete id `4433971`; Ohio State 2021-23, Syracuse 2024)
threw a pass.

## Source

- `cfbfastR-cfb-data` (published CFB pbp + schedules), HEAD
  `6e0391dc30192acb8c60de8da6c8247a42d9ad49` at capture time.
- `cfb/pbp/parquet/play_by_play_{2021,2022,2023,2024}.parquet`
- `cfb/cfb_schedules/parquet/cfb_schedules_{2021,2022,2023,2024}.parquet`

## Selection rule

1. Read the four pbp season files, projected to `FOOTBALL_PBP_COLUMNS`
   (see `sportsdataverse/analytics/rolling_windows.py`) plus the columns
   `metric_curves.football_attempts` reads (`FOOTBALL_ATTEMPT_COLUMNS` in
   `sportsdataverse/analytics/metric_curves.py`: `yds_fg, fg_attempt, fg_made,
   fg_kicker_player_id, fg_kicker_player_name, air_yards, completion,
   pass_attempt, distance, first_down_created, touchdown, penalty_no_play,
   scrimmage_play, defense_score_play`) and ESPN's raw `start.down, start.distance`
   (so `football_attempts` is exercised on a frame that carries both the raw and
   the repaired down/distance, as `load_cfb_pbp` does), concatenated
   `how="diagonal_relaxed"`.
   The blobs are read at the pinned commit (`git show <sha>:<path>`), so the
   2026-10-01 regeneration that added the metric_curves columns changed no
   row: the rolling_windows hand counts below still hold.
2. `games` = the unique `game_id`s where `passer_player_id == 4433971`.
3. `cfb_pbp_4433971_2021_2024.parquet` = every play (any player) from those
   games — not just McCord's own plays — so team-level (`play` unit) and
   receiver/rusher-side events reflect the real game population.
4. `cfb_schedule_4433971_2021_2024.parquet` = the matching `game_id` +
   `start_date` rows, deduped on `game_id`.

## Expected counts

- `pbp.height` = 6048 (35 columns)
- `pbp["game_id"].n_unique()` = 36
- `sched.height` = 36
- metric_curves populations: 102 field-goal attempts (74 made; one at 19
  yards, four at exactly 45), 4,704 standing scrimmage plays on downs 1-4 with
  a distance, 126 fourth-down rushes/passes that stood (70 converted), and no
  `air_yards` at all (CFB air yards are 2025+ only). `start.down` /
  `start.distance` equal `down` / `distance` on every standing play (measured on
  all five released seasons at the pinned commit and at HEAD `38a878fd`).

Reproduced exactly against the source above.

## Known data quirk: ESPN "TEAM" sentinel plays

Within the population `football_events` selects (`EPA_scrimmage` not null, `down`
1-4, regular season/postseason), 20 distinct plays carry a synthetic negative
`passer_player_id`/`rusher_player_id` with `passer_player_name`/`rusher_player_name
== "TEAM"` (16 dropback-flagged, 4 carry-flagged) -- ESPN's play text couldn't be
attributed to an individual (mostly kneel-type snaps), and `cfb_pbp.py` stamps
that participant `"TEAM"` (see `sportsdataverse/cfb/cfb_pbp.py:5330`).
`football_events` excludes these from player units (`dropback`/`target`/`carry`)
since `"TEAM"` isn't a real player and its sentinel id would poison a player's
rolling window; the team-level `play` unit is unaffected.

## Stephen Curry shots (`nba_stats_shots_201939_2024_2025.parquet`)

Every stats.nba shot row for Stephen Curry (`person_id` 201939) in END-year
seasons 2024 and 2025, verbatim (all 19 columns, every season type).

- Source: `hoopR-nba-stats-data` HEAD `3bce10e581bb523ba8454a7b096c1e6d163a7588`,
  `nba_stats/shots/parquet/shots_{2024,2025}.parquet` -- byte-identical in
  row count and season-type split to the published
  `nba_stats_shots/shots_{2024,2025}.parquet` assets (checked 2026-10-01).
- Selection: `pl.concat([pl.read_parquet(f"shots_{y}.parquet").filter(pl.col("person_id") == 201939) for y in (2024, 2025)])`.
- Expected counts: 2871 rows (1461 + 1410); 2833 in the regular season
  (`season_type_id == "2"`, 1445 + 1258) plus playoffs (`"4"`, 0 + 130) --
  the population `metric_curves.shot_attempts` keeps; the other 38 are
  play-in games (`"5"`). 1760 three-point attempts.

`nba_stats_schedule_201939_2024_2025.parquet` is the matching `game_id` +
`game_date` rows for every game in the shots fixture (154 games, 2023-10-24 to
2025-05-06), deduped on `game_id`.

- Source: the published `nba_stats_schedules/nba_schedule_{2024,2025}.parquet`
  assets (`sportsdataverse-data` releases), downloaded 2026-10-01.
- Selection: `pl.concat([read(y).select("game_id", "game_date") for y in (2024, 2025)]).unique("game_id").filter(pl.col("game_id").is_in(shots["game_id"].unique().implode())).sort("game_id")`.
- `shot_events` population (regular season + playoffs): 2833 `fga` and 1740
  `fg3a` events over 152 games; the 38 play-in shots (20 threes) are excluded.
  Hand count (plain Python, same ordering) for season 2025: `fga`/200 cur 0.48,
  prev 0.43, season_start 0.455, career 0.448158; `fg3a`/200 cur 0.405, prev
  0.405, season_start 0.38, career 0.401948; `fg3a`/50 cur 0.38, prev 0.44,
  season_start 0.46, career 0.402959.

## College shot slices (`{mbb,wbb}_{shots,schedule,team_box}_<season>_slice.parquet`)

Real ESPN college shots, for `college_shot_events()`, with the team box score of the same games as the oracle.

- Source: `sportsdataverse-data` releases `espn_{mens,womens}_college_basketball_shots`, `..._schedules` and
  `..._team_boxscores`, seasons 2013, 2015 (men) and 2008 (women), downloaded 2026-12-22.
- Shots: every row of the games below, columns `COLLEGE_SHOT_COLUMNS`. Schedule: every game of the teams
  involved, because Division I membership is read from it. Before writing, the slice was asserted to give the
  same events as the full schedule.

| Slice | Game | Why | Field goals attempted, box (made) |
|---|---|---|---|
| `mbb_2015` | 400585783 | ESPN logged the game twice: 225 field-goal rows | 277: 63 (30), 2641: 46 (19) |
| `mbb_2015` | 400586842 | an ordinary game with a few equal rows (repeated tips) that must be kept: 143 rows | 136 in all |
| `mbb_2015` | 400585684 | team 2823 is not in Division I, so only team 197 counts | 197: 63 (35) |
| `mbb_2013` | 323140002 | 24 missed threes carry `score_value` 0 | 2: 54 (22), 2870: 52 (15) |
| `wbb_2008` | 273130043 | 27 missed threes carry `score_value` 0 | 24: 65 (37), 43: 66 (14) |

`mbb_player_box_2013_slice.parquet` is the player box of game 323140002 (27 rows, 21 columns, release
`espn_mens_college_basketball_player_boxscores`, downloaded 2026-12-23). It is the oracle for attempts per player
before 2014. Every player with minutes matches the shots file but one: 62414 has three attempts in the box and none
in the plays, where they are credited to 57256, who has no box line.
