<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [BB-D20 play-style corpus](#bb-d20-play-style-corpus)
  - [Training corpus (read by `tools/models/play_style/fit_play_style.py`)](#training-corpus-read-by-toolsmodelsplay_stylefit_play_stylepy)
  - [2024-25 raw inputs (the builders' release rows)](#2024-25-raw-inputs-the-builders-release-rows)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# BB-D20 play-style corpus

Real captures for `tests/nba/test_nba_play_style.py` and `tests/mbb/test_mbb_play_style.py` (BB-D20), read from
the sportsdataverse-data releases on 2026-11-05, and for `tests/wnba/test_wnba_play_style.py` (NM-0406), read on
2026-12-12 (zstd level 19). Nothing is synthetic or edited: rows are only
filtered and columns only dropped; the feature files are the builders' output rounded to 6 decimals.

## Training corpus (read by `tools/models/play_style/fit_play_style.py`)

The bundled artifacts (`sportsdataverse/{nba,mbb}/models/*_play_style_*.json`) are the fit of these files and
record their sha256; the tests refit them and compare the centers. `fit_play_style.py --rebuild` rewrites them
from the releases.

| File | Rows | Seasons | Built by |
|---|---:|---|---|
| `nba_play_style_offense_player.parquet` | 3,502 | 2016-2026 | `nba_play_style_features(range(2016, 2027), side="offense", entity="player")` |
| `nba_play_style_defense_player.parquet` | 2,883 | 2018-2026 | `nba_play_style_features(range(2018, 2027), side="defense", entity="player")` |
| `nba_play_style_defense_team.parquet` | 330 | 2016-2026 | `nba_play_style_features(range(2016, 2027), side="defense", entity="team")` (every candidate feature) |
| `mbb_play_style_player.parquet` | 5,799 | 2025-2026 | `college_play_style_features([2025, 2026], league="mens")` |
| `wbb_play_style_player.parquet` | 5,661 | 2025-2026 | `college_play_style_features([2025, 2026], league="womens")` |
| `wnba_play_style_player.parquet` | 2,357 | 2006-2026 | `wnba_play_style_features(range(2006, 2027))` (regular-season record games, one row per player-season) |

NBA seasons are end years (2026 = 2025-26). Training seasons are 2016-2022 (defense player 2018-2022) and the
holdout seasons 2023-2026; college trains on 2025 and holds out 2026; the WNBA trains on 2006-2022 and holds out
2023-2026. `k` and the team feature set are chosen
on the training seasons only.

## 2024-25 raw inputs (the builders' release rows)

| File | Rows | Release (loader) | Kept |
|---|---:|---|---|
| `nba_synergy_2025.parquet` | 5,869 | `nba_stats_synergy` (`load_nba_stats_synergy(2024, season_type="regular-season", per_mode="totals")`) | Both type groupings. Cols: `player_id, team_id, type_grouping, play_type, poss, poss_pct, season`. `poss_pct` is stats.nba.com's play-type frequency, the Synergy-mix oracle. |
| `nba_synergy_defensive_2016.parquet` | 2,355 | `nba_stats_synergy` (`load_nba_stats_synergy(2015, type_grouping="defensive", ...)`, read 2026-12-31) | The whole 2015-16 defensive totals file, the same columns: a season whose defensive play types do not add up to a player's possessions. |
| `nba_player_stats_scoring_2025.parquet` | 569 | `nba_stats_leaguedash` `player_stats_scoring_2025` | Regular Season. Cols: `player_id, season, season_type, fga, pct_fga_3_pt, pct_uast_fgm, pct_pts_paint, pct_pts_2_pt_mr`. |
| `nba_player_tracking_{drives,possessions,catchshoot,pullupshot,passing,defense}_2025.parquet` | 569 each | `nba_stats_leaguedash` `player_tracking_*_2025` | Regular Season; the columns the builders read. |
| `nba_matchups_rollup_2025.parquet` | 2,269 | `nba_stats_matchups` (`load_nba_stats_matchups_rollup(2024, ...)`) | Regular season totals. Cols: `def_player_id, season, position, percent_of_time`. |
| `nba_hustle_player_2025.parquet` / `nba_hustle_team_2025.parquet` | 567 / 30 | `nba_stats_hustle` | Regular season totals; the hustle columns the builders read. |
| `nba_team_stats_{opponent,defense}_2025.parquet` | 30 each | `nba_stats_leaguedash` `team_stats_*_2025` | Regular Season; the columns the builders read. |
| `mbb_shots_2025_team.parquet` | 2,245 | `espn_mens_college_basketball_shots` (`load_mbb_shots([2025])`) | Every 2025 shot of ESPN team 2275 (the corpus's 2025 team ids sorted, `sample(1, seed=20)`). Cols: `game_id, season, team_id, athlete_id_1, athlete_id_2, type_text, score_value, scoring_play`. |
| `wnba_shots_2025_team.parquet` | 5,001 | `espn_wnba_pbp` (`load_wnba_pbp([2025])`) | ESPN team 17's (Las Vegas) 2025 shooting plays (4,854, free throws included) and its shot-like rows that are not shooting plays (147 jump balls and shot-clock turnovers), playoffs included, so the regular-season and shooting-play filters have rows to drop. Cols: `game_id, season, season_type, team_id, athlete_id_1, athlete_id_2` (Int32), `type_text, text, score_value, scoring_play, shooting_play`. |
| `wnba_player_box_2025_team.parquet` | 608 | `espn_wnba_player_boxscores` (`load_wnba_player_boxscore([2025])`) | Every 2025 box row of the same team (476 regular season, 132 playoffs), the columns `wnba_play_style_features` reads (`game_id, athlete_id, team_id` Int32). |
| `wnba_shot_types_2012_2018.parquet` | 16 | `espn_wnba_pbp` (`load_wnba_pbp`, 2012-2018) | Up to two real regular-season rows of each odd type: shooting plays typed `No Shot`, `No Shot (Default Shot)`, `Not Available`, `Lost Ball Turnover`, `Poss Lost Ball Turnover` (attempts in their text), `Free_Throw_Clear_Path_*` and `DelayTech Foul` (free throws), and `JumpShot` rows that are not shooting plays (a foul, a bad pass). Same columns as the shot fixture. |
| `wnba_schedule_2025_team.parquet` | 58 | `espn_wnba_schedule` (`load_wnba_schedule([2025])`) | The schedule rows of that team's games plus the season's All-Star game and Commissioner's Cup final (`type_abbreviation` `ALLSTAR`, `CC`). Cols: `game_id, season, season_type` (Int32), `type_abbreviation`. |
| `mbb_player_box_2025_team.parquet` | 494 | `espn_mens_college_basketball_player_boxscores` (`_load_player_box([2025], "mens")`) | Every 2025 box row of the same team, the columns `aggregate_player_seasons` reads (`starter` included): the lineup-role hand count. |

Release facts the builders handle, found while building these tests:

- stats.nba.com publishes a player's Synergy play type only above a volume floor, so a player's published rows
  do not add up to his possessions; `poss / poss_pct` recovers the stint's total.
- The leaguedash families carry `season` as Int32 and Synergy / hustle as Int64; the builders cast every key to
  Int64 and assert the dtypes before each join.
- ESPN's college `TipShot` count doubled from 2025 to 2026 (9,177 to 19,481), a labeling change, so the
  college model has no tip-in feature.
- The ESPN WNBA play-by-play gives a missed shot `score_value` 0, so the WNBA builder takes the three-point
  attempts from the box and the rim share from the play-by-play (rim attempts over its own field-goal
  attempts, applied to the box's). The two count attempts differently: per qualifier they differ by up to
  28 attempts a season in 2006-2020 and by at most two from 2021; the 2002 box has none and the
  2003-2005 box is missing games the play-by-play has (2003: 182 of 237), so the model starts in 2006.
  A shooting play is an attempt unless its type or text names a free throw: ESPN's `No Shot`, `Not
  Available` and turnover types carry real attempts in their text. The WNBA logs 0 to 18 dunks a regular season, so its model has no dunk share.
- ESPN files the WNBA All-Star game and (2021+) the Commissioner's Cup final as `season_type` 2; the
  corpus leaves out the games the schedule types `ALLSTAR` or `CC`. The pro player-box rule that also
  drops a game of a team with a sliver of the season's games is a guard: it drops nothing more in
  2006-2026.
- `wnba_player_id` comes from the player crosswalk release: 0 to 4 qualifiers a season have no match
  (Camille Little, ESPN 732, in 11 seasons, is the largest gap).
