---
title: "NBA dataset loaders — Play"
sidebar_label: "Play"
sidebar_position: 2
description: "NBA dataset loaders — Play — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# NBA dataset loaders — Play

## load_nba_play_context_team

Release: [nba_play_context](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_play_context) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_play_context/nba_play_context_team_{season}.parquet`

:::caution[Coverage]
One row per offense per season: transition and halfcourt scoring splits. Regular season only. Before 2017-18 the feed writes 0-0 on non-scoring rows; the garbage-time margin rule reads that as a blank and keeps the running score. Season is the ending year, so 2026 is 2025-26.
:::

### Returns {#load_nba_play_context_team-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | NBA season, ending year (2026 = 2025-26). Regular season only. |
| `offense_team_id` | Int64 | NBA stats id of the offense. |
| `poss` | Int64 | Offensive possessions (garbage time, by CTG's score-margin rule only, and end-of-quarter heaves dropped). Every possession, lineup known or not. |
| `points` | Int64 | Points scored on those possessions. |
| `transition_poss` | Int64 | Transition possessions: the first shot, free-throw trip or turnover comes within 6.0 seconds of the possession start (not after a timeout, not a period's first possession). |
| `transition_points` | Int64 | Points on transition possessions. |
| `halfcourt_poss` | Int64 | Non-transition possessions (poss - transition_poss). |
| `pts_per_100` | Float64 | Points per 100 possessions. |
| `transition_freq` | Float64 | Share (0-1) of possessions that were transition. |
| `transition_pts_per_100` | Float64 | Points per 100 transition possessions; null when there are none. |
| `non_transition_pts_per_100` | Float64 | Points per 100 non-transition possessions (same value as halfcourt_pts_per_100). |
| `freq_off_steal` | Float64 | Share (0-1) of all possessions that were transition starting from a steal. |
| `freq_off_live_rebound` | Float64 | Share (0-1) of all possessions that were transition starting from a live defensive rebound. |
| `transition_pts_added_per_100` | Float64 | CTG's Pts+/Poss: (transition_pts_per_100 - the league's non-transition points per 100) x transition_freq, points per 100 possessions. Positive = transition adds scoring. One season-wide league baseline for every table. |
| `halfcourt_pts_per_100` | Float64 | Points per 100 non-transition possessions (same value as non_transition_pts_per_100). |

```python
load_nba_play_context_team(seasons=2026)
```

## load_nba_play_context_lineup

Release: [nba_play_context](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_play_context) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_play_context/nba_play_context_lineup_{season}.parquet`

:::caution[Coverage]
One row per five-player offensive lineup per season: transition and halfcourt scoring splits. Regular season only. Before 2017-18 the feed writes 0-0 on non-scoring rows; the garbage-time margin rule reads that as a blank and keeps the running score. Season is the ending year, so 2026 is 2025-26.
:::

### Returns {#load_nba_play_context_lineup-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | NBA season, ending year (2026 = 2025-26). Regular season only. |
| `offense_team_id` | Int64 | NBA stats id of the offense. |
| `lineup_id` | String | The five offensive player ids sorted ascending and hyphen-joined; one key per five-man group. |
| `off_player_1` | Int64 | Player id 1 of the lineup in ascending id order (the order in lineup_id, not a position). |
| `off_player_2` | Int64 | Player id 2 of the lineup in ascending id order (the order in lineup_id, not a position). |
| `off_player_3` | Int64 | Player id 3 of the lineup in ascending id order (the order in lineup_id, not a position). |
| `off_player_4` | Int64 | Player id 4 of the lineup in ascending id order (the order in lineup_id, not a position). |
| `off_player_5` | Int64 | Player id 5 of the lineup in ascending id order (the order in lineup_id, not a position). |
| `poss` | Int64 | Offensive possessions (garbage time, by CTG's score-margin rule only, and end-of-quarter heaves dropped). Only lineups with 50 or more are listed. |
| `points` | Int64 | Points scored on those possessions. |
| `pts_per_100` | Float64 | Points per 100 possessions. |
| `transition_poss` | Int64 | Transition possessions: the first shot, free-throw trip or turnover comes within 6.0 seconds of the possession start (not after a timeout, not a period's first possession). |
| `transition_points` | Int64 | Points on transition possessions. |
| `transition_freq` | Float64 | Share (0-1) of possessions that were transition. |
| `transition_pts_per_100` | Float64 | Points per 100 transition possessions; null when there are none. |
| `non_transition_pts_per_100` | Float64 | Points per 100 non-transition possessions (same value as halfcourt_pts_per_100). |
| `transition_pts_added_per_100` | Float64 | CTG's Pts+/Poss: (transition_pts_per_100 - the league's non-transition points per 100) x transition_freq, points per 100 possessions. Positive = transition adds scoring. One season-wide league baseline for every table. |
| `halfcourt_poss` | Int64 | Non-transition possessions (poss - transition_poss). |
| `halfcourt_pts_per_100` | Float64 | Points per 100 non-transition possessions (same value as non_transition_pts_per_100). |
| `freq_off_steal` | Float64 | Share (0-1) of all possessions that were transition starting from a steal. |
| `freq_off_live_rebound` | Float64 | Share (0-1) of all possessions that were transition starting from a live defensive rebound. |

```python
load_nba_play_context_lineup(seasons=2026)
```

## load_nba_play_context_player

Release: [nba_play_context](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_play_context) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_play_context/nba_play_context_player_{season}.parquet`

:::caution[Coverage]
One row per player per offense per season: the offense's play-context splits with the player on and off the floor. Regular season only. Before 2017-18 the feed writes 0-0 on non-scoring rows; the garbage-time margin rule reads that as a blank and keeps the running score. Season is the ending year, so 2026 is 2025-26.
:::

### Returns {#load_nba_play_context_player-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | NBA season, ending year (2026 = 2025-26). Regular season only; possessions with all five offensive players known. |
| `player_id` | Int64 | NBA stats person id. |
| `offense_team_id` | Int64 | NBA stats id of the team they played offense for (a traded player has a row per team). |
| `on_poss` | Int64 | Team offensive possessions with the player on the floor (CTG counting). |
| `off_poss` | Int64 | Team offensive possessions with the player off the floor (team total minus on). |
| `on_points` | Int64 | Team points with the player on the floor. |
| `off_points` | Int64 | Team points with the player off the floor (team total minus on). |
| `on_pts_per_100` | Float64 | Team points per 100 possessions with the player on the floor. |
| `off_pts_per_100` | Float64 | Team points per 100 possessions with the player off the floor (team total minus on). |
| `diff_pts_per_100` | Float64 | on_pts_per_100 minus off_pts_per_100. Positive = the offense scores more with the player on. A raw split, no luck or opponent adjustment. |
| `on_transition_freq` | Float64 | Share (0-1) of team possessions that were transition, with the player on the floor. |
| `off_transition_freq` | Float64 | Share (0-1) of team possessions that were transition, with the player off the floor (team total minus on). |
| `diff_transition_freq` | Float64 | on_transition_freq minus off_transition_freq. Positive = the team runs more with the player on. |
| `on_transition_pts_per_100` | Float64 | Team points per 100 transition possessions with the player on the floor; null when there were none. |
| `off_transition_pts_per_100` | Float64 | Team points per 100 transition possessions with the player off the floor (team total minus on). |
| `diff_transition_pts_per_100` | Float64 | on_transition_pts_per_100 minus off_transition_pts_per_100; null when the on side has no transition possessions. |
| `on_halfcourt_pts_per_100` | Float64 | Team points per 100 non-transition possessions with the player on the floor. |
| `off_halfcourt_pts_per_100` | Float64 | Team points per 100 non-transition possessions with the player off the floor (team total minus on). |
| `diff_halfcourt_pts_per_100` | Float64 | on_halfcourt_pts_per_100 minus off_halfcourt_pts_per_100. |
| `on_transition_pts_added_per_100` | Float64 | CTG's Pts+/Poss with the player on the floor: (transition points per 100 - the league's non-transition points per 100) x transition frequency; null when there were no transition possessions. |
| `off_transition_pts_added_per_100` | Float64 | CTG's Pts+/Poss with the player off the floor (team total minus on). |

```python
load_nba_play_context_player(seasons=2026)
```

## load_nba_play_context_shots

Release: [nba_play_context](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_play_context) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_play_context/nba_play_context_shots_{season}.parquet`

:::caution[Coverage]
One row per shot with its play context (transition or halfcourt, putback, second chance, assisted). Regular season only. Before 2017-18 the feed writes 0-0 on non-scoring rows; the garbage-time margin rule reads that as a blank and keeps the running score. Season is the ending year, so 2026 is 2025-26.
:::

### Returns {#load_nba_play_context_shots-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | NBA season, ending year (2026 = 2025-26). Regular season only. |
| `game_id` | String | NBA stats game id (10-character string). |
| `possession_number` | Int64 | Possession number within the game. |
| `order_index` | Int64 | Order of the shot's action within the game's play-by-play. |
| `period` | Int64 | Period of the shot (5 and up are overtimes). |
| `team_id` | Int64 | NBA stats id of the shooting team. |
| `person_id` | Int64 | NBA stats person id of the shooter. |
| `shot_value` | Int64 | Points the shot is worth if made (2 or 3). |
| `shot_made` | Boolean | True if the shot went in. |
| `ctg_shot_zone` | String | CTG zone: at_rim (under 4 ft), short_mid (4-14 ft), long_mid (14 ft to the arc), corner_3 or arc_3. |
| `is_assisted` | Boolean | True for a made shot the play-by-play credits with an assist. |
| `is_putback` | Boolean | Unassisted two by the player who got the offensive rebound, within 2 seconds of it. |
| `is_second_chance_shot` | Boolean | The shooting team rebounded earlier in the same possession. About 2.6% of 2026 putbacks read false, where the rebound falls outside the possession window. |
| `shot_context` | String | transition, putback or halfcourt. Transition wins over putback (CTG's rule). Every shot is kept, garbage time included. |

```python
load_nba_play_context_shots(seasons=2026)
```
