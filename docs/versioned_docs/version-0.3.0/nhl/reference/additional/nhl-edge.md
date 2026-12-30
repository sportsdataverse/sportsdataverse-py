---
title: "NHL — additional Python functions — NHL EDGE"
sidebar_label: "NHL EDGE"
sidebar_position: 4
description: "NHL — additional Python functions — NHL EDGE — function reference in sdv-py, the SportsDataverse Python package."
---
# NHL — additional Python functions — NHL EDGE

### nhl_edge_season {#nhl_edge_season}

`nhl_edge_season(season: 'int | str', kind: 'EdgeKind' = 'skater', *, player_ids: 'Iterable[int] | None' = None, game_type: 'int' = 2, sleep_seconds: 'float' = 0.1, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Fetch an NHL EDGE season as one wide row per skater, goalie or team.

Skating speed and distance, shot speed, zone time and shot location from
puck and player tracking, 2021-22 onward. One request per page, one at a
time: 6 for a skater or a team, 4 for a goalie. A full regular season is
about 5,500 requests for skaters, 400 for goalies and 192 for teams, so pass
`player_ids` when a few players will do. A failed request raises rather
than leaving a hole; only a 404 becomes a null.

The skater frame is the `detail_frames` input of
`~sportsdataverse.nhl.nhl_edge_value.nhl_edge_skating_value`.

The columns, with `*` for a `_percentile` twin (`_rank` on the team frame):

- every frame: `season`, `game_type`, then `player_id` and
  `player_name`, or `team_id`
- skaters and teams: `top_speed*`, `speed_bursts_18*` / `_20*` /
  `_22*` (18 to 20, 20 to 22, over 22 mph), `distance_km*`,
  `distance_km_per_60*`, both also by strength (`_es`, `_pp`,
  `_pk`), `distance_km_max_game*`, `distance_km_max_period*`,
  `top_shot_speed*`, `avg_shot_speed*`, `shots_70_to_80_mph*` up to
  `shots_over_100_mph*`, `oz_time_pct*` / `nz_` / `dz_` (also by
  strength), and `sog*` / `goals*` / `shooting_pct*`, overall and
  from `_high` danger, `_mid` range and `_long` range
- skaters: `current_team_abbrev` (today's club, not the season's),
  position, games, assists, points and `oz_start_pct*` / `nz_` / `dz_`
- teams: name, conference, record, and per game
  `shot_attempt_differential*` and `sog_differential*`
- goalies: `current_team_abbrev`, record, `goals_against_avg*`,
  `goal_differential_per_60*`, `goal_support_avg*`, `point_pct*`,
  `games_above_900*` (starts with a save percentage above .900),
  `save_pct_5v5*`, `save_pct_5v5_close*`, `shots_against_5v5*`, and
  `shots_against*` / `saves*` / `goals_against*` / `save_pct*` by
  location

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `season` | `int \| str` |  | Season end year (`2024` for 2023-24) or `"20232024"`. |
| `kind` | `EdgeKind` | `'skater'` | `"skater"` (default), `"goalie"` or `"team"`. |
| `player_ids` | `Iterable[int] \| None` | `None` | NHL player ids to fetch (team ids for `kind="team"`). `None` (default) fetches everyone `nhl_edge_season_ids` lists. |
| `game_type` | `int` | `2` | `2` for the regular season (default), `3` for the playoffs. |
| `sleep_seconds` | `float` | `0.1` | Pause after each request, in seconds. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per skater, goalie or team that EDGE has a page for. Speeds are km/h, distances km, shares 0 to 1. A skater's percentile is among forwards or among defensemen. The table holds the columns of all three kinds; a frame has its own kind's.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season's end year (2024 for 2023-24), the season asked for. |
| `game_type` | Int64 | 2 for the regular season, 3 for the playoffs. |
| `player_id` | Int64 | NHL player id (skater and goalie frames). |
| `player_name` | String | Player's first and last name (skater and goalie frames). |
| `current_team_abbrev` | String | The player's current or last club as EDGE lists it today, not the season's club (skater and goalie frames). |
| `position` | String | Skater's position: C, L, R or D. |
| `shoots` | String | Hand the skater shoots with, L or R. |
| `games_played` | Int64 | Games played, over every club the player was with that season. |
| `assists` | Int64 | Assists by the skater. |
| `points` | Int64 | Points: a skater's goals plus assists, or a team's standings points. |
| `top_speed` | Float64 | Top skating speed in km/h; for a team, its fastest skater's. |
| `top_speed_percentile` | Float64 | EDGE percentile of top_speed among the season's forwards or defensemen, whichever the skater is, 0 to 1. |
| `speed_bursts_18` | Int64 | Skating bursts from 18 to 20 mph. |
| `speed_bursts_18_percentile` | Float64 | EDGE percentile of speed_bursts_18 among the season's forwards or defensemen, whichever the skater is, 0 to 1. |
| `speed_bursts_20` | Int64 | Skating bursts from 20 to 22 mph. |
| `speed_bursts_20_percentile` | Float64 | EDGE percentile of speed_bursts_20 among the season's forwards or defensemen, whichever the skater is, 0 to 1. |
| `speed_bursts_22` | Int64 | Skating bursts over 22 mph. |
| `speed_bursts_22_percentile` | Float64 | EDGE percentile of speed_bursts_22 among the season's forwards or defensemen, whichever the skater is, 0 to 1. |
| `distance_km` | Float64 | Kilometers skated. |
| `distance_km_percentile` | Float64 | EDGE percentile of distance_km among the season's forwards or defensemen, whichever the skater is, 0 to 1. |
| `distance_km_per_60` | Float64 | Kilometers skated per 60 minutes. |
| `distance_km_per_60_percentile` | Float64 | EDGE percentile of distance_km_per_60 among the season's forwards or defensemen, whichever the skater is, 0 to 1. |
| `distance_km_es` | Float64 | Kilometers skated at even strength. |
| `distance_km_per_60_es` | Float64 | Kilometers skated per 60 minutes at even strength. |
| `distance_km_pp` | Float64 | Kilometers skated on the power play. |
| `distance_km_per_60_pp` | Float64 | Kilometers skated per 60 minutes on the power play. |
| `distance_km_pk` | Float64 | Kilometers skated on the penalty kill. |
| `distance_km_per_60_pk` | Float64 | Kilometers skated per 60 minutes on the penalty kill. |
| `distance_km_max_game` | Float64 | Most kilometers skated in one game. |
| `distance_km_max_game_percentile` | Float64 | EDGE percentile of distance_km_max_game among the season's forwards or defensemen, whichever the skater is, 0 to 1. |
| `distance_km_max_period` | Float64 | Most kilometers skated in one period. |
| `distance_km_max_period_percentile` | Float64 | EDGE percentile of distance_km_max_period among the season's forwards or defensemen, whichever the skater is, 0 to 1. |
| `top_shot_speed` | Float64 | Hardest shot in km/h. |
| `top_shot_speed_percentile` | Float64 | EDGE percentile of top_shot_speed among the season's forwards or defensemen, whichever the skater is, 0 to 1. |
| `avg_shot_speed` | Float64 | Average shot speed in km/h. |
| `avg_shot_speed_percentile` | Float64 | EDGE percentile of avg_shot_speed among the season's forwards or defensemen, whichever the skater is, 0 to 1. |
| `shots_70_to_80_mph` | Int64 | Shot attempts at 70 to 80 mph. |
| `shots_70_to_80_mph_percentile` | Float64 | EDGE percentile of shots_70_to_80_mph among the season's forwards or defensemen, whichever the skater is, 0 to 1. |
| `shots_80_to_90_mph` | Int64 | Shot attempts at 80 to 90 mph. |
| `shots_80_to_90_mph_percentile` | Float64 | EDGE percentile of shots_80_to_90_mph among the season's forwards or defensemen, whichever the skater is, 0 to 1. |
| `shots_90_to_100_mph` | Int64 | Shot attempts at 90 to 100 mph. |
| `shots_90_to_100_mph_percentile` | Float64 | EDGE percentile of shots_90_to_100_mph among the season's forwards or defensemen, whichever the skater is, 0 to 1. |
| `shots_over_100_mph` | Int64 | Shot attempts over 100 mph. |
| `shots_over_100_mph_percentile` | Float64 | EDGE percentile of shots_over_100_mph among the season's forwards or defensemen, whichever the skater is, 0 to 1. |
| `oz_time_pct` | Float64 | Share of time with the puck in the offensive zone, 0 to 1. |
| `oz_time_pct_percentile` | Float64 | EDGE percentile of oz_time_pct among the season's forwards or defensemen, whichever the skater is, 0 to 1. |
| `nz_time_pct` | Float64 | Share of time with the puck in the neutral zone, 0 to 1. |
| `nz_time_pct_percentile` | Float64 | EDGE percentile of nz_time_pct among the season's forwards or defensemen, whichever the skater is, 0 to 1. |
| `dz_time_pct` | Float64 | Share of time with the puck in the defensive zone, 0 to 1. |
| `dz_time_pct_percentile` | Float64 | EDGE percentile of dz_time_pct among the season's forwards or defensemen, whichever the skater is, 0 to 1; a lower value gets a higher percentile. |
| `oz_time_pct_es` | Float64 | Share of time with the puck in the offensive zone at even strength, 0 to 1. |
| `nz_time_pct_es` | Float64 | Share of time with the puck in the neutral zone at even strength, 0 to 1. |
| `dz_time_pct_es` | Float64 | Share of time with the puck in the defensive zone at even strength, 0 to 1. |
| `oz_time_pct_pp` | Float64 | Share of time with the puck in the offensive zone on the power play, 0 to 1. |
| `nz_time_pct_pp` | Float64 | Share of time with the puck in the neutral zone on the power play, 0 to 1. |
| `dz_time_pct_pp` | Float64 | Share of time with the puck in the defensive zone on the power play, 0 to 1. |
| `oz_time_pct_pk` | Float64 | Share of time with the puck in the offensive zone on the penalty kill, 0 to 1. |
| `nz_time_pct_pk` | Float64 | Share of time with the puck in the neutral zone on the penalty kill, 0 to 1. |
| `dz_time_pct_pk` | Float64 | Share of time with the puck in the defensive zone on the penalty kill, 0 to 1. |
| `oz_start_pct` | Float64 | Share of the skater's zone starts that were in the offensive zone, 0 to 1. |
| `oz_start_pct_percentile` | Float64 | EDGE percentile of oz_start_pct among the season's forwards or defensemen, whichever the skater is, 0 to 1. |
| `nz_start_pct` | Float64 | Share of the skater's zone starts that were in the neutral zone, 0 to 1. |
| `nz_start_pct_percentile` | Float64 | EDGE percentile of nz_start_pct among the season's forwards or defensemen, whichever the skater is, 0 to 1. |
| `dz_start_pct` | Float64 | Share of the skater's zone starts that were in the defensive zone, 0 to 1. |
| `dz_start_pct_percentile` | Float64 | EDGE percentile of dz_start_pct among the season's forwards or defensemen, whichever the skater is, 0 to 1; a lower value gets a higher percentile. |
| `sog` | Int64 | Shots on goal in the season's games of that type. |
| `sog_percentile` | Float64 | EDGE percentile of sog among the season's forwards or defensemen, whichever the skater is, 0 to 1. |
| `goals` | Int64 | Goals scored in the season's games of that type. |
| `goals_percentile` | Float64 | EDGE percentile of goals among the season's forwards or defensemen, whichever the skater is, 0 to 1. |
| `shooting_pct` | Float64 | Goals per shot on goal, 0 to 1. |
| `shooting_pct_percentile` | Float64 | EDGE percentile of shooting_pct among the season's forwards or defensemen, whichever the skater is, 0 to 1. |
| `sog_high` | Int64 | Shots on goal from the high-danger area. |
| `sog_high_percentile` | Float64 | EDGE percentile of sog_high among the season's forwards or defensemen, whichever the skater is, 0 to 1. |
| `goals_high` | Int64 | Goals scored from the high-danger area. |
| `goals_high_percentile` | Float64 | EDGE percentile of goals_high among the season's forwards or defensemen, whichever the skater is, 0 to 1. |
| `shooting_pct_high` | Float64 | Goals per shot on goal from the high-danger area, 0 to 1. |
| `shooting_pct_high_percentile` | Float64 | EDGE percentile of shooting_pct_high among the season's forwards or defensemen, whichever the skater is, 0 to 1. |
| `sog_mid` | Int64 | Shots on goal from mid-range. |
| `sog_mid_percentile` | Float64 | EDGE percentile of sog_mid among the season's forwards or defensemen, whichever the skater is, 0 to 1. |
| `goals_mid` | Int64 | Goals scored from mid-range. |
| `goals_mid_percentile` | Float64 | EDGE percentile of goals_mid among the season's forwards or defensemen, whichever the skater is, 0 to 1. |
| `shooting_pct_mid` | Float64 | Goals per shot on goal from mid-range, 0 to 1. |
| `shooting_pct_mid_percentile` | Float64 | EDGE percentile of shooting_pct_mid among the season's forwards or defensemen, whichever the skater is, 0 to 1. |
| `sog_long` | Int64 | Shots on goal from long range. |
| `sog_long_percentile` | Float64 | EDGE percentile of sog_long among the season's forwards or defensemen, whichever the skater is, 0 to 1. |
| `goals_long` | Int64 | Goals scored from long range. |
| `goals_long_percentile` | Float64 | EDGE percentile of goals_long among the season's forwards or defensemen, whichever the skater is, 0 to 1. |
| `shooting_pct_long` | Float64 | Goals per shot on goal from long range, 0 to 1. |
| `shooting_pct_long_percentile` | Float64 | EDGE percentile of shooting_pct_long among the season's forwards or defensemen, whichever the skater is, 0 to 1. |
| `catches` | String | Hand the goalie catches with, L or R. |
| `wins` | Int64 | Games won by the goalie or team. |
| `losses` | Int64 | Regulation losses by the goalie or team. |
| `ot_losses` | Int64 | Overtime and shootout losses by the goalie or team. |
| `goals_against_avg` | Float64 | Goals the goalie allowed per 60 minutes. |
| `goals_against_avg_percentile` | Float64 | EDGE percentile of goals_against_avg among the season's goalies, 0 to 1; a lower value gets a higher percentile. |
| `goal_differential_per_60` | Float64 | Goals for minus goals against with the goalie in net, per 60 minutes. |
| `goal_differential_per_60_percentile` | Float64 | EDGE percentile of goal_differential_per_60 among the season's goalies, 0 to 1. |
| `goal_support_avg` | Float64 | Goals the goalie's team scored with the goalie in net, per 60 minutes. |
| `goal_support_avg_percentile` | Float64 | EDGE percentile of goal_support_avg among the season's goalies, 0 to 1. |
| `point_pct` | Float64 | Share of possible standings points won in the goalie's games, 0 to 1. |
| `point_pct_percentile` | Float64 | EDGE percentile of point_pct among the season's goalies, 0 to 1. |
| `games_above_900` | Int64 | Starts in which the goalie's save percentage was above .900. |
| `games_above_900_percentile` | Float64 | EDGE percentile of games_above_900 among the season's goalies, 0 to 1. |
| `games_above_900_pct` | Float64 | Share of the goalie's starts with a save percentage above .900, 0 to 1. |
| `games_above_900_pct_percentile` | Float64 | EDGE percentile of games_above_900_pct among the season's goalies, 0 to 1. |
| `save_pct_5v5` | Float64 | Goalie's save percentage at five on five, 0 to 1. |
| `save_pct_5v5_percentile` | Float64 | EDGE percentile of save_pct_5v5 among the season's goalies, 0 to 1. |
| `save_pct_5v5_close` | Float64 | Goalie's save percentage at five on five with the score close, 0 to 1. |
| `save_pct_5v5_close_percentile` | Float64 | EDGE percentile of save_pct_5v5_close among the season's goalies, 0 to 1. |
| `shots_against_5v5` | Int64 | Shots on goal the goalie faced at five on five. |
| `shots_against_5v5_percentile` | Float64 | EDGE percentile of shots_against_5v5 among the season's goalies, 0 to 1. |
| `shots_against_5v5_per_60` | Float64 | Shots on goal the goalie faced per 60 minutes at five on five. |
| `shots_against_5v5_per_60_percentile` | Float64 | EDGE percentile of shots_against_5v5_per_60 among the season's goalies, 0 to 1. |
| `shots_against` | Int64 | Shots on goal the goalie faced. |
| `shots_against_percentile` | Float64 | EDGE percentile of shots_against among the season's goalies, 0 to 1. |
| `saves` | Int64 | Saves by the goalie. |
| `saves_percentile` | Float64 | EDGE percentile of saves among the season's goalies, 0 to 1. |
| `goals_against` | Int64 | Goals the goalie allowed. |
| `goals_against_percentile` | Float64 | EDGE percentile of goals_against among the season's goalies, 0 to 1; a lower value gets a higher percentile. |
| `save_pct` | Float64 | Goalie's saves per shot faced, 0 to 1. |
| `save_pct_percentile` | Float64 | EDGE percentile of save_pct among the season's goalies, 0 to 1. |
| `shots_against_high` | Int64 | Shots on goal the goalie faced from the high-danger area. |
| `shots_against_high_percentile` | Float64 | EDGE percentile of shots_against_high among the season's goalies, 0 to 1. |
| `saves_high` | Int64 | Saves by the goalie on shots from the high-danger area. |
| `saves_high_percentile` | Float64 | EDGE percentile of saves_high among the season's goalies, 0 to 1. |
| `goals_against_high` | Int64 | Goals the goalie allowed from the high-danger area. |
| `goals_against_high_percentile` | Float64 | EDGE percentile of goals_against_high among the season's goalies, 0 to 1; a lower value gets a higher percentile. |
| `save_pct_high` | Float64 | Goalie's saves per shot faced from the high-danger area, 0 to 1. |
| `save_pct_high_percentile` | Float64 | EDGE percentile of save_pct_high among the season's goalies, 0 to 1. |
| `shots_against_mid` | Int64 | Shots on goal the goalie faced from mid-range. |
| `shots_against_mid_percentile` | Float64 | EDGE percentile of shots_against_mid among the season's goalies, 0 to 1. |
| `saves_mid` | Int64 | Saves by the goalie on shots from mid-range. |
| `saves_mid_percentile` | Float64 | EDGE percentile of saves_mid among the season's goalies, 0 to 1. |
| `goals_against_mid` | Int64 | Goals the goalie allowed from mid-range. |
| `goals_against_mid_percentile` | Float64 | EDGE percentile of goals_against_mid among the season's goalies, 0 to 1; a lower value gets a higher percentile. |
| `save_pct_mid` | Float64 | Goalie's saves per shot faced from mid-range, 0 to 1. |
| `save_pct_mid_percentile` | Float64 | EDGE percentile of save_pct_mid among the season's goalies, 0 to 1. |
| `shots_against_long` | Int64 | Shots on goal the goalie faced from long range. |
| `shots_against_long_percentile` | Float64 | EDGE percentile of shots_against_long among the season's goalies, 0 to 1. |
| `saves_long` | Int64 | Saves by the goalie on shots from long range. |
| `saves_long_percentile` | Float64 | EDGE percentile of saves_long among the season's goalies, 0 to 1. |
| `goals_against_long` | Int64 | Goals the goalie allowed from long range. |
| `goals_against_long_percentile` | Float64 | EDGE percentile of goals_against_long among the season's goalies, 0 to 1; a lower value gets a higher percentile. |
| `save_pct_long` | Float64 | Goalie's saves per shot faced from long range, 0 to 1. |
| `save_pct_long_percentile` | Float64 | EDGE percentile of save_pct_long among the season's goalies, 0 to 1. |
| `team_id` | Int64 | NHL team id (team frame). |
| `team_abbrev` | String | Team abbreviation (team frame), e.g. "TOR". |
| `team_name` | String | Team nickname (team frame), e.g. "Maple Leafs". |
| `conference` | String | Conference name (team frame). |
| `division` | String | Division name (team frame). |
| `top_speed_rank` | Int64 | Team's EDGE rank in top_speed, 1 is best (team frame). |
| `speed_bursts_18_rank` | Int64 | Team's EDGE rank in speed_bursts_18, 1 is best (team frame). |
| `speed_bursts_20_rank` | Int64 | Team's EDGE rank in speed_bursts_20, 1 is best (team frame). |
| `speed_bursts_22_rank` | Int64 | Team's EDGE rank in speed_bursts_22, 1 is best (team frame). |
| `distance_km_rank` | Int64 | Team's EDGE rank in distance_km, 1 is best (team frame). |
| `distance_km_per_60_rank` | Int64 | Team's EDGE rank in distance_km_per_60, 1 is best (team frame). |
| `distance_km_max_game_rank` | Int64 | Team's EDGE rank in distance_km_max_game, 1 is best (team frame). |
| `distance_km_max_period_rank` | Int64 | Team's EDGE rank in distance_km_max_period, 1 is best (team frame). |
| `top_shot_speed_rank` | Int64 | Team's EDGE rank in top_shot_speed, 1 is best (team frame). |
| `avg_shot_speed_rank` | Int64 | Team's EDGE rank in avg_shot_speed, 1 is best (team frame). |
| `shots_90_to_100_mph_rank` | Int64 | Team's EDGE rank in shots_90_to_100_mph, 1 is best (team frame). |
| `shots_over_100_mph_rank` | Int64 | Team's EDGE rank in shots_over_100_mph, 1 is best (team frame). |
| `oz_time_pct_rank` | Int64 | Team's EDGE rank in oz_time_pct, 1 is best (team frame). |
| `nz_time_pct_rank` | Int64 | Team's EDGE rank in nz_time_pct, 1 is best (team frame). |
| `dz_time_pct_rank` | Int64 | Team's EDGE rank in dz_time_pct, 1 is best (lowest first) (team frame). |
| `shot_attempt_differential` | Float64 | Team shot attempts for minus against, per game. |
| `shot_attempt_differential_rank` | Int64 | Team's EDGE rank in shot_attempt_differential, 1 is best (team frame). |
| `sog_differential` | Float64 | Team shots on goal for minus against, per game. |
| `sog_differential_rank` | Int64 | Team's EDGE rank in sog_differential, 1 is best (team frame). |
| `sog_rank` | Int64 | Team's EDGE rank in sog, 1 is best (team frame). |
| `goals_rank` | Int64 | Team's EDGE rank in goals, 1 is best (team frame). |
| `shooting_pct_rank` | Int64 | Team's EDGE rank in shooting_pct, 1 is best (team frame). |
| `sog_high_rank` | Int64 | Team's EDGE rank in sog_high, 1 is best (team frame). |
| `goals_high_rank` | Int64 | Team's EDGE rank in goals_high, 1 is best (team frame). |
| `shooting_pct_high_rank` | Int64 | Team's EDGE rank in shooting_pct_high, 1 is best (team frame). |
| `sog_mid_rank` | Int64 | Team's EDGE rank in sog_mid, 1 is best (team frame). |
| `goals_mid_rank` | Int64 | Team's EDGE rank in goals_mid, 1 is best (team frame). |
| `shooting_pct_mid_rank` | Int64 | Team's EDGE rank in shooting_pct_mid, 1 is best (team frame). |
| `sog_long_rank` | Int64 | Team's EDGE rank in sog_long, 1 is best (team frame). |
| `goals_long_rank` | Int64 | Team's EDGE rank in goals_long, 1 is best (team frame). |
| `shooting_pct_long_rank` | Int64 | Team's EDGE rank in shooting_pct_long, 1 is best (team frame). |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | `season` / `kind` / `game_type` is not one EDGE has. |
| `AssetFetchError` | A request failed after retries (e.g. 429 or 5xx). |

**Example**

```python
from sportsdataverse.nhl import nhl_edge_season

print(nhl_edge_season(2024, player_ids=[8478402]).glimpse())

# Every team

teams = nhl_edge_season(2024, "team")
print(teams.sort("speed_bursts_22", descending=True).head())
```

### nhl_edge_season_ids {#nhl_edge_season_ids}

`nhl_edge_season_ids(season: 'int | str', kind: 'EdgeKind' = 'skater', *, game_type: 'int' = 2) -> 'list[int]'`

List the skaters, goalies or teams of a season, by NHL id.

EDGE has no index of its players, so the ids come from the league's own
pages: the teams from one club's regular-season schedule (every club plays
every other), and the players from each club's season statistics. That is 1
request for teams and 33 for players.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `season` | `int \| str` |  | Season end year (`2024` for 2023-24) or `"20232024"`. |
| `kind` | `EdgeKind` | `'skater'` | `"skater"` (default), `"goalie"` or `"team"`. |
| `game_type` | `int` | `2` | `2` for the regular season (default), `3` for the playoffs. With `kind="team"` it changes nothing: all the season's teams are listed, and EDGE has no playoff page for those that missed. |

**Returns**

Sorted ids, each once, a player traded during the season included.

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | `season` / `kind` / `game_type` is not one EDGE has. |
| `AssetFetchError` | A request failed after retries. |

**Example**

```python
from sportsdataverse.nhl import nhl_edge_season_ids

print(len(nhl_edge_season_ids(2024, "goalie")))
```

### nhl_edge_season_rows {#nhl_edge_season_rows}

`nhl_edge_season_rows(pages: 'Mapping[int, Mapping[str, Mapping[str, Any] | None]]', season: 'int | str', kind: 'EdgeKind' = 'skater', *, game_type: 'int' = 2, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Turn NHL EDGE pages already fetched into one wide row per skater, goalie or team.

No network access. Every id must carry every page in
`EDGE_SEASON_PAGES[kind]`; pass `None` for a page EDGE answered 404. An
id whose pages are all `None` (EDGE has nothing on the player) gives no row,
nor does one whose detail page does not list the season and game type asked for:
EDGE answers some playoffs a team missed with its regular season.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pages` | `Mapping[int, Mapping[str, Mapping[str, Any] \| None]]` |  | `{id: {page: raw JSON or None}}`, with the player ids (or team ids for `kind="team"`) as keys and the names in `EDGE_SEASON_PAGES[kind]` as pages. Only the detail page says whose it is, so keep the others filed under the id they were fetched for. |
| `season` | `int \| str` |  | Season end year (`2024` for 2023-24) or `"20232024"`: the one the pages were fetched for. It labels the rows. |
| `kind` | `EdgeKind` | `'skater'` | `"skater"` (default), `"goalie"` or `"team"`. |
| `game_type` | `int` | `2` | `2` for the regular season (default), `3` for the playoffs. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per id, in the order given; the columns of `nhl_edge_season`. No ids gives a zero-row frame with that schema.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season's end year (2024 for 2023-24), the season asked for. |
| `game_type` | Int64 | 2 for the regular season, 3 for the playoffs. |
| `player_id` | Int64 | NHL player id (skater and goalie frames). |
| `player_name` | String | Player's first and last name (skater and goalie frames). |
| `current_team_abbrev` | String | The player's current or last club as EDGE lists it today, not the season's club (skater and goalie frames). |
| `position` | String | Skater's position: C, L, R or D. |
| `shoots` | String | Hand the skater shoots with, L or R. |
| `games_played` | Int64 | Games played, over every club the player was with that season. |
| `assists` | Int64 | Assists by the skater. |
| `points` | Int64 | Points: a skater's goals plus assists, or a team's standings points. |
| `top_speed` | Float64 | Top skating speed in km/h; for a team, its fastest skater's. |
| `top_speed_percentile` | Float64 | EDGE percentile of top_speed among the season's forwards or defensemen, whichever the skater is, 0 to 1. |
| `speed_bursts_18` | Int64 | Skating bursts from 18 to 20 mph. |
| `speed_bursts_18_percentile` | Float64 | EDGE percentile of speed_bursts_18 among the season's forwards or defensemen, whichever the skater is, 0 to 1. |
| `speed_bursts_20` | Int64 | Skating bursts from 20 to 22 mph. |
| `speed_bursts_20_percentile` | Float64 | EDGE percentile of speed_bursts_20 among the season's forwards or defensemen, whichever the skater is, 0 to 1. |
| `speed_bursts_22` | Int64 | Skating bursts over 22 mph. |
| `speed_bursts_22_percentile` | Float64 | EDGE percentile of speed_bursts_22 among the season's forwards or defensemen, whichever the skater is, 0 to 1. |
| `distance_km` | Float64 | Kilometers skated. |
| `distance_km_percentile` | Float64 | EDGE percentile of distance_km among the season's forwards or defensemen, whichever the skater is, 0 to 1. |
| `distance_km_per_60` | Float64 | Kilometers skated per 60 minutes. |
| `distance_km_per_60_percentile` | Float64 | EDGE percentile of distance_km_per_60 among the season's forwards or defensemen, whichever the skater is, 0 to 1. |
| `distance_km_es` | Float64 | Kilometers skated at even strength. |
| `distance_km_per_60_es` | Float64 | Kilometers skated per 60 minutes at even strength. |
| `distance_km_pp` | Float64 | Kilometers skated on the power play. |
| `distance_km_per_60_pp` | Float64 | Kilometers skated per 60 minutes on the power play. |
| `distance_km_pk` | Float64 | Kilometers skated on the penalty kill. |
| `distance_km_per_60_pk` | Float64 | Kilometers skated per 60 minutes on the penalty kill. |
| `distance_km_max_game` | Float64 | Most kilometers skated in one game. |
| `distance_km_max_game_percentile` | Float64 | EDGE percentile of distance_km_max_game among the season's forwards or defensemen, whichever the skater is, 0 to 1. |
| `distance_km_max_period` | Float64 | Most kilometers skated in one period. |
| `distance_km_max_period_percentile` | Float64 | EDGE percentile of distance_km_max_period among the season's forwards or defensemen, whichever the skater is, 0 to 1. |
| `top_shot_speed` | Float64 | Hardest shot in km/h. |
| `top_shot_speed_percentile` | Float64 | EDGE percentile of top_shot_speed among the season's forwards or defensemen, whichever the skater is, 0 to 1. |
| `avg_shot_speed` | Float64 | Average shot speed in km/h. |
| `avg_shot_speed_percentile` | Float64 | EDGE percentile of avg_shot_speed among the season's forwards or defensemen, whichever the skater is, 0 to 1. |
| `shots_70_to_80_mph` | Int64 | Shot attempts at 70 to 80 mph. |
| `shots_70_to_80_mph_percentile` | Float64 | EDGE percentile of shots_70_to_80_mph among the season's forwards or defensemen, whichever the skater is, 0 to 1. |
| `shots_80_to_90_mph` | Int64 | Shot attempts at 80 to 90 mph. |
| `shots_80_to_90_mph_percentile` | Float64 | EDGE percentile of shots_80_to_90_mph among the season's forwards or defensemen, whichever the skater is, 0 to 1. |
| `shots_90_to_100_mph` | Int64 | Shot attempts at 90 to 100 mph. |
| `shots_90_to_100_mph_percentile` | Float64 | EDGE percentile of shots_90_to_100_mph among the season's forwards or defensemen, whichever the skater is, 0 to 1. |
| `shots_over_100_mph` | Int64 | Shot attempts over 100 mph. |
| `shots_over_100_mph_percentile` | Float64 | EDGE percentile of shots_over_100_mph among the season's forwards or defensemen, whichever the skater is, 0 to 1. |
| `oz_time_pct` | Float64 | Share of time with the puck in the offensive zone, 0 to 1. |
| `oz_time_pct_percentile` | Float64 | EDGE percentile of oz_time_pct among the season's forwards or defensemen, whichever the skater is, 0 to 1. |
| `nz_time_pct` | Float64 | Share of time with the puck in the neutral zone, 0 to 1. |
| `nz_time_pct_percentile` | Float64 | EDGE percentile of nz_time_pct among the season's forwards or defensemen, whichever the skater is, 0 to 1. |
| `dz_time_pct` | Float64 | Share of time with the puck in the defensive zone, 0 to 1. |
| `dz_time_pct_percentile` | Float64 | EDGE percentile of dz_time_pct among the season's forwards or defensemen, whichever the skater is, 0 to 1; a lower value gets a higher percentile. |
| `oz_time_pct_es` | Float64 | Share of time with the puck in the offensive zone at even strength, 0 to 1. |
| `nz_time_pct_es` | Float64 | Share of time with the puck in the neutral zone at even strength, 0 to 1. |
| `dz_time_pct_es` | Float64 | Share of time with the puck in the defensive zone at even strength, 0 to 1. |
| `oz_time_pct_pp` | Float64 | Share of time with the puck in the offensive zone on the power play, 0 to 1. |
| `nz_time_pct_pp` | Float64 | Share of time with the puck in the neutral zone on the power play, 0 to 1. |
| `dz_time_pct_pp` | Float64 | Share of time with the puck in the defensive zone on the power play, 0 to 1. |
| `oz_time_pct_pk` | Float64 | Share of time with the puck in the offensive zone on the penalty kill, 0 to 1. |
| `nz_time_pct_pk` | Float64 | Share of time with the puck in the neutral zone on the penalty kill, 0 to 1. |
| `dz_time_pct_pk` | Float64 | Share of time with the puck in the defensive zone on the penalty kill, 0 to 1. |
| `oz_start_pct` | Float64 | Share of the skater's zone starts that were in the offensive zone, 0 to 1. |
| `oz_start_pct_percentile` | Float64 | EDGE percentile of oz_start_pct among the season's forwards or defensemen, whichever the skater is, 0 to 1. |
| `nz_start_pct` | Float64 | Share of the skater's zone starts that were in the neutral zone, 0 to 1. |
| `nz_start_pct_percentile` | Float64 | EDGE percentile of nz_start_pct among the season's forwards or defensemen, whichever the skater is, 0 to 1. |
| `dz_start_pct` | Float64 | Share of the skater's zone starts that were in the defensive zone, 0 to 1. |
| `dz_start_pct_percentile` | Float64 | EDGE percentile of dz_start_pct among the season's forwards or defensemen, whichever the skater is, 0 to 1; a lower value gets a higher percentile. |
| `sog` | Int64 | Shots on goal in the season's games of that type. |
| `sog_percentile` | Float64 | EDGE percentile of sog among the season's forwards or defensemen, whichever the skater is, 0 to 1. |
| `goals` | Int64 | Goals scored in the season's games of that type. |
| `goals_percentile` | Float64 | EDGE percentile of goals among the season's forwards or defensemen, whichever the skater is, 0 to 1. |
| `shooting_pct` | Float64 | Goals per shot on goal, 0 to 1. |
| `shooting_pct_percentile` | Float64 | EDGE percentile of shooting_pct among the season's forwards or defensemen, whichever the skater is, 0 to 1. |
| `sog_high` | Int64 | Shots on goal from the high-danger area. |
| `sog_high_percentile` | Float64 | EDGE percentile of sog_high among the season's forwards or defensemen, whichever the skater is, 0 to 1. |
| `goals_high` | Int64 | Goals scored from the high-danger area. |
| `goals_high_percentile` | Float64 | EDGE percentile of goals_high among the season's forwards or defensemen, whichever the skater is, 0 to 1. |
| `shooting_pct_high` | Float64 | Goals per shot on goal from the high-danger area, 0 to 1. |
| `shooting_pct_high_percentile` | Float64 | EDGE percentile of shooting_pct_high among the season's forwards or defensemen, whichever the skater is, 0 to 1. |
| `sog_mid` | Int64 | Shots on goal from mid-range. |
| `sog_mid_percentile` | Float64 | EDGE percentile of sog_mid among the season's forwards or defensemen, whichever the skater is, 0 to 1. |
| `goals_mid` | Int64 | Goals scored from mid-range. |
| `goals_mid_percentile` | Float64 | EDGE percentile of goals_mid among the season's forwards or defensemen, whichever the skater is, 0 to 1. |
| `shooting_pct_mid` | Float64 | Goals per shot on goal from mid-range, 0 to 1. |
| `shooting_pct_mid_percentile` | Float64 | EDGE percentile of shooting_pct_mid among the season's forwards or defensemen, whichever the skater is, 0 to 1. |
| `sog_long` | Int64 | Shots on goal from long range. |
| `sog_long_percentile` | Float64 | EDGE percentile of sog_long among the season's forwards or defensemen, whichever the skater is, 0 to 1. |
| `goals_long` | Int64 | Goals scored from long range. |
| `goals_long_percentile` | Float64 | EDGE percentile of goals_long among the season's forwards or defensemen, whichever the skater is, 0 to 1. |
| `shooting_pct_long` | Float64 | Goals per shot on goal from long range, 0 to 1. |
| `shooting_pct_long_percentile` | Float64 | EDGE percentile of shooting_pct_long among the season's forwards or defensemen, whichever the skater is, 0 to 1. |
| `catches` | String | Hand the goalie catches with, L or R. |
| `wins` | Int64 | Games won by the goalie or team. |
| `losses` | Int64 | Regulation losses by the goalie or team. |
| `ot_losses` | Int64 | Overtime and shootout losses by the goalie or team. |
| `goals_against_avg` | Float64 | Goals the goalie allowed per 60 minutes. |
| `goals_against_avg_percentile` | Float64 | EDGE percentile of goals_against_avg among the season's goalies, 0 to 1; a lower value gets a higher percentile. |
| `goal_differential_per_60` | Float64 | Goals for minus goals against with the goalie in net, per 60 minutes. |
| `goal_differential_per_60_percentile` | Float64 | EDGE percentile of goal_differential_per_60 among the season's goalies, 0 to 1. |
| `goal_support_avg` | Float64 | Goals the goalie's team scored with the goalie in net, per 60 minutes. |
| `goal_support_avg_percentile` | Float64 | EDGE percentile of goal_support_avg among the season's goalies, 0 to 1. |
| `point_pct` | Float64 | Share of possible standings points won in the goalie's games, 0 to 1. |
| `point_pct_percentile` | Float64 | EDGE percentile of point_pct among the season's goalies, 0 to 1. |
| `games_above_900` | Int64 | Starts in which the goalie's save percentage was above .900. |
| `games_above_900_percentile` | Float64 | EDGE percentile of games_above_900 among the season's goalies, 0 to 1. |
| `games_above_900_pct` | Float64 | Share of the goalie's starts with a save percentage above .900, 0 to 1. |
| `games_above_900_pct_percentile` | Float64 | EDGE percentile of games_above_900_pct among the season's goalies, 0 to 1. |
| `save_pct_5v5` | Float64 | Goalie's save percentage at five on five, 0 to 1. |
| `save_pct_5v5_percentile` | Float64 | EDGE percentile of save_pct_5v5 among the season's goalies, 0 to 1. |
| `save_pct_5v5_close` | Float64 | Goalie's save percentage at five on five with the score close, 0 to 1. |
| `save_pct_5v5_close_percentile` | Float64 | EDGE percentile of save_pct_5v5_close among the season's goalies, 0 to 1. |
| `shots_against_5v5` | Int64 | Shots on goal the goalie faced at five on five. |
| `shots_against_5v5_percentile` | Float64 | EDGE percentile of shots_against_5v5 among the season's goalies, 0 to 1. |
| `shots_against_5v5_per_60` | Float64 | Shots on goal the goalie faced per 60 minutes at five on five. |
| `shots_against_5v5_per_60_percentile` | Float64 | EDGE percentile of shots_against_5v5_per_60 among the season's goalies, 0 to 1. |
| `shots_against` | Int64 | Shots on goal the goalie faced. |
| `shots_against_percentile` | Float64 | EDGE percentile of shots_against among the season's goalies, 0 to 1. |
| `saves` | Int64 | Saves by the goalie. |
| `saves_percentile` | Float64 | EDGE percentile of saves among the season's goalies, 0 to 1. |
| `goals_against` | Int64 | Goals the goalie allowed. |
| `goals_against_percentile` | Float64 | EDGE percentile of goals_against among the season's goalies, 0 to 1; a lower value gets a higher percentile. |
| `save_pct` | Float64 | Goalie's saves per shot faced, 0 to 1. |
| `save_pct_percentile` | Float64 | EDGE percentile of save_pct among the season's goalies, 0 to 1. |
| `shots_against_high` | Int64 | Shots on goal the goalie faced from the high-danger area. |
| `shots_against_high_percentile` | Float64 | EDGE percentile of shots_against_high among the season's goalies, 0 to 1. |
| `saves_high` | Int64 | Saves by the goalie on shots from the high-danger area. |
| `saves_high_percentile` | Float64 | EDGE percentile of saves_high among the season's goalies, 0 to 1. |
| `goals_against_high` | Int64 | Goals the goalie allowed from the high-danger area. |
| `goals_against_high_percentile` | Float64 | EDGE percentile of goals_against_high among the season's goalies, 0 to 1; a lower value gets a higher percentile. |
| `save_pct_high` | Float64 | Goalie's saves per shot faced from the high-danger area, 0 to 1. |
| `save_pct_high_percentile` | Float64 | EDGE percentile of save_pct_high among the season's goalies, 0 to 1. |
| `shots_against_mid` | Int64 | Shots on goal the goalie faced from mid-range. |
| `shots_against_mid_percentile` | Float64 | EDGE percentile of shots_against_mid among the season's goalies, 0 to 1. |
| `saves_mid` | Int64 | Saves by the goalie on shots from mid-range. |
| `saves_mid_percentile` | Float64 | EDGE percentile of saves_mid among the season's goalies, 0 to 1. |
| `goals_against_mid` | Int64 | Goals the goalie allowed from mid-range. |
| `goals_against_mid_percentile` | Float64 | EDGE percentile of goals_against_mid among the season's goalies, 0 to 1; a lower value gets a higher percentile. |
| `save_pct_mid` | Float64 | Goalie's saves per shot faced from mid-range, 0 to 1. |
| `save_pct_mid_percentile` | Float64 | EDGE percentile of save_pct_mid among the season's goalies, 0 to 1. |
| `shots_against_long` | Int64 | Shots on goal the goalie faced from long range. |
| `shots_against_long_percentile` | Float64 | EDGE percentile of shots_against_long among the season's goalies, 0 to 1. |
| `saves_long` | Int64 | Saves by the goalie on shots from long range. |
| `saves_long_percentile` | Float64 | EDGE percentile of saves_long among the season's goalies, 0 to 1. |
| `goals_against_long` | Int64 | Goals the goalie allowed from long range. |
| `goals_against_long_percentile` | Float64 | EDGE percentile of goals_against_long among the season's goalies, 0 to 1; a lower value gets a higher percentile. |
| `save_pct_long` | Float64 | Goalie's saves per shot faced from long range, 0 to 1. |
| `save_pct_long_percentile` | Float64 | EDGE percentile of save_pct_long among the season's goalies, 0 to 1. |
| `team_id` | Int64 | NHL team id (team frame). |
| `team_abbrev` | String | Team abbreviation (team frame), e.g. "TOR". |
| `team_name` | String | Team nickname (team frame), e.g. "Maple Leafs". |
| `conference` | String | Conference name (team frame). |
| `division` | String | Division name (team frame). |
| `top_speed_rank` | Int64 | Team's EDGE rank in top_speed, 1 is best (team frame). |
| `speed_bursts_18_rank` | Int64 | Team's EDGE rank in speed_bursts_18, 1 is best (team frame). |
| `speed_bursts_20_rank` | Int64 | Team's EDGE rank in speed_bursts_20, 1 is best (team frame). |
| `speed_bursts_22_rank` | Int64 | Team's EDGE rank in speed_bursts_22, 1 is best (team frame). |
| `distance_km_rank` | Int64 | Team's EDGE rank in distance_km, 1 is best (team frame). |
| `distance_km_per_60_rank` | Int64 | Team's EDGE rank in distance_km_per_60, 1 is best (team frame). |
| `distance_km_max_game_rank` | Int64 | Team's EDGE rank in distance_km_max_game, 1 is best (team frame). |
| `distance_km_max_period_rank` | Int64 | Team's EDGE rank in distance_km_max_period, 1 is best (team frame). |
| `top_shot_speed_rank` | Int64 | Team's EDGE rank in top_shot_speed, 1 is best (team frame). |
| `avg_shot_speed_rank` | Int64 | Team's EDGE rank in avg_shot_speed, 1 is best (team frame). |
| `shots_90_to_100_mph_rank` | Int64 | Team's EDGE rank in shots_90_to_100_mph, 1 is best (team frame). |
| `shots_over_100_mph_rank` | Int64 | Team's EDGE rank in shots_over_100_mph, 1 is best (team frame). |
| `oz_time_pct_rank` | Int64 | Team's EDGE rank in oz_time_pct, 1 is best (team frame). |
| `nz_time_pct_rank` | Int64 | Team's EDGE rank in nz_time_pct, 1 is best (team frame). |
| `dz_time_pct_rank` | Int64 | Team's EDGE rank in dz_time_pct, 1 is best (lowest first) (team frame). |
| `shot_attempt_differential` | Float64 | Team shot attempts for minus against, per game. |
| `shot_attempt_differential_rank` | Int64 | Team's EDGE rank in shot_attempt_differential, 1 is best (team frame). |
| `sog_differential` | Float64 | Team shots on goal for minus against, per game. |
| `sog_differential_rank` | Int64 | Team's EDGE rank in sog_differential, 1 is best (team frame). |
| `sog_rank` | Int64 | Team's EDGE rank in sog, 1 is best (team frame). |
| `goals_rank` | Int64 | Team's EDGE rank in goals, 1 is best (team frame). |
| `shooting_pct_rank` | Int64 | Team's EDGE rank in shooting_pct, 1 is best (team frame). |
| `sog_high_rank` | Int64 | Team's EDGE rank in sog_high, 1 is best (team frame). |
| `goals_high_rank` | Int64 | Team's EDGE rank in goals_high, 1 is best (team frame). |
| `shooting_pct_high_rank` | Int64 | Team's EDGE rank in shooting_pct_high, 1 is best (team frame). |
| `sog_mid_rank` | Int64 | Team's EDGE rank in sog_mid, 1 is best (team frame). |
| `goals_mid_rank` | Int64 | Team's EDGE rank in goals_mid, 1 is best (team frame). |
| `shooting_pct_mid_rank` | Int64 | Team's EDGE rank in shooting_pct_mid, 1 is best (team frame). |
| `sog_long_rank` | Int64 | Team's EDGE rank in sog_long, 1 is best (team frame). |
| `goals_long_rank` | Int64 | Team's EDGE rank in goals_long, 1 is best (team frame). |
| `shooting_pct_long_rank` | Int64 | Team's EDGE rank in shooting_pct_long, 1 is best (team frame). |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | An id lacks a page, its detail page is another id's, or `season` / `kind` / `game_type` is not one EDGE has. |

**Example**

```python
from sportsdataverse.nhl import nhl_edge_season_rows
from sportsdataverse.nhl.nhl_edge_season import EDGE_SEASON_PAGES

pages = {8478402: {page: my_cache.get(8478402, page) for page in EDGE_SEASON_PAGES["skater"]}}
print(nhl_edge_season_rows(pages, 2024))
```
