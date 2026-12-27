---
title: "NHL dataset loaders — Edge"
sidebar_label: "Edge"
sidebar_position: 1
description: "NHL dataset loaders — Edge — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# NHL dataset loaders — Edge

## load_nhl_edge_skater_season

Release: [nhl_edge_skater_season](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nhl_edge_skater_season) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nhl_edge_skater_season/nhl_edge_skater_season_{season}.parquet`

:::caution[Coverage]
One row per (skater, game type): skating speed, bursts and distance, shot speed, zone time, zone starts, and shots by distance. Built from the public NHL EDGE pages. EDGE starts in 2021-22, and season is the END year like the other NHL loaders, so 2022 is the first season. game_type is 2 for the regular season and 3 for the playoffs: filter on it before adding or ranking rows. current_team_abbrev is the club EDGE lists for the player today, not the season's club. Percentiles are among the season's forwards or defensemen, whichever the skater is. Speeds are in km/h, while burst and shot-speed bands are in mph. The live source is nhl_edge_season.
:::

### Returns {#load_nhl_edge_skater_season-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season's end year (2024 for 2023-24). |
| `game_type` | Int64 | 2 for the regular season, 3 for the playoffs. |
| `player_id` | Int64 | NHL player id of the skater (Int64). |
| `player_name` | String | Player's first and last name. |
| `current_team_abbrev` | String | The player's current or last club as EDGE lists it today, not the season's club. |
| `position` | String | Skater's position: C, L, R or D. |
| `shoots` | String | Hand the skater shoots with, L or R. |
| `games_played` | Int64 | Games played, over every club the player was with that season. |
| `assists` | Int64 | Assists by the skater. |
| `points` | Int64 | Points: goals plus assists. |
| `top_speed` | Float64 | Top skating speed in km/h. |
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

```python
load_nhl_edge_skater_season(seasons=2024)
```

## load_nhl_edge_goalie_season

Release: [nhl_edge_goalie_season](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nhl_edge_goalie_season) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nhl_edge_goalie_season/nhl_edge_goalie_season_{season}.parquet`

:::caution[Coverage]
One row per (goalie, game type): save percentage overall, at five on five and by shot distance, with EDGE percentiles among the season's goalies. Built from the public NHL EDGE pages. EDGE starts in 2021-22, and season is the END year like the other NHL loaders, so 2022 is the first season. game_type is 2 for the regular season and 3 for the playoffs: filter on it before adding or ranking rows. current_team_abbrev is the club EDGE lists for the player today, not the season's club. For a few goalies EDGE's goals_against is one off the league's official total. The live source is nhl_edge_season with kind='goalie'.
:::

### Returns {#load_nhl_edge_goalie_season-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season's end year (2024 for 2023-24). |
| `game_type` | Int64 | 2 for the regular season, 3 for the playoffs. |
| `player_id` | Int64 | NHL player id of the goalie (Int64). |
| `player_name` | String | Player's first and last name. |
| `current_team_abbrev` | String | The player's current or last club as EDGE lists it today, not the season's club. |
| `catches` | String | Hand the goalie catches with, L or R. |
| `games_played` | Int64 | Games played, over every club the player was with that season. |
| `wins` | Int64 | Games won by the goalie. |
| `losses` | Int64 | Regulation losses by the goalie. |
| `ot_losses` | Int64 | Overtime and shootout losses by the goalie. |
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

```python
load_nhl_edge_goalie_season(seasons=2024)
```

## load_nhl_edge_team_season

Release: [nhl_edge_team_season](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nhl_edge_team_season) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nhl_edge_team_season/nhl_edge_team_season_{season}.parquet`

:::caution[Coverage]
One row per (team, game type): the team's skating, shot speed, zone time and shots by distance, with EDGE's ranks. Built from the public NHL EDGE pages. EDGE starts in 2021-22, and season is the END year like the other NHL loaders, so 2022 is the first season. game_type is 2 for the regular season and 3 for the playoffs: filter on it before adding or ranking rows. The live source is nhl_edge_season with kind='team'.
:::

### Returns {#load_nhl_edge_team_season-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season's end year (2024 for 2023-24). |
| `game_type` | Int64 | 2 for the regular season, 3 for the playoffs. |
| `team_id` | Int64 | NHL id of the team (Int64). |
| `team_abbrev` | String | Team abbreviation, e.g. "TOR". |
| `team_name` | String | Team nickname, e.g. "Maple Leafs". |
| `conference` | String | Name of the team's conference, e.g. "Eastern". |
| `division` | String | Name of the team's division, e.g. "Atlantic". |
| `games_played` | Int64 | Games the team played, of that game type. |
| `wins` | Int64 | Games the team won, of that game type. |
| `losses` | Int64 | Games the team lost in regulation. |
| `ot_losses` | Int64 | Games the team lost in overtime or a shootout. |
| `points` | Int64 | Standings points the team earned. |
| `top_speed` | Float64 | Top skating speed in km/h of the team's fastest skater. |
| `top_speed_rank` | Int64 | Team's EDGE rank in top_speed, 1 is best. |
| `speed_bursts_18` | Int64 | Skating bursts from 18 to 20 mph. |
| `speed_bursts_18_rank` | Int64 | Team's EDGE rank in speed_bursts_18, 1 is best. |
| `speed_bursts_20` | Int64 | Skating bursts from 20 to 22 mph. |
| `speed_bursts_20_rank` | Int64 | Team's EDGE rank in speed_bursts_20, 1 is best. |
| `speed_bursts_22` | Int64 | Skating bursts over 22 mph. |
| `speed_bursts_22_rank` | Int64 | Team's EDGE rank in speed_bursts_22, 1 is best. |
| `distance_km` | Float64 | Kilometers skated. |
| `distance_km_rank` | Int64 | Team's EDGE rank in distance_km, 1 is best. |
| `distance_km_per_60` | Float64 | Kilometers skated per 60 minutes. |
| `distance_km_per_60_rank` | Int64 | Team's EDGE rank in distance_km_per_60, 1 is best. |
| `distance_km_es` | Float64 | Kilometers skated at even strength. |
| `distance_km_per_60_es` | Float64 | Kilometers skated per 60 minutes at even strength. |
| `distance_km_pp` | Float64 | Kilometers skated on the power play. |
| `distance_km_per_60_pp` | Float64 | Kilometers skated per 60 minutes on the power play. |
| `distance_km_pk` | Float64 | Kilometers skated on the penalty kill. |
| `distance_km_per_60_pk` | Float64 | Kilometers skated per 60 minutes on the penalty kill. |
| `distance_km_max_game` | Float64 | Most kilometers skated in one game. |
| `distance_km_max_game_rank` | Int64 | Team's EDGE rank in distance_km_max_game, 1 is best. |
| `distance_km_max_period` | Float64 | Most kilometers skated in one period. |
| `distance_km_max_period_rank` | Int64 | Team's EDGE rank in distance_km_max_period, 1 is best. |
| `top_shot_speed` | Float64 | Hardest shot in km/h. |
| `top_shot_speed_rank` | Int64 | Team's EDGE rank in top_shot_speed, 1 is best. |
| `avg_shot_speed` | Float64 | Average shot speed in km/h. |
| `avg_shot_speed_rank` | Int64 | Team's EDGE rank in avg_shot_speed, 1 is best. |
| `shots_70_to_80_mph` | Int64 | Shot attempts at 70 to 80 mph. |
| `shots_80_to_90_mph` | Int64 | Shot attempts at 80 to 90 mph. |
| `shots_90_to_100_mph` | Int64 | Shot attempts at 90 to 100 mph. |
| `shots_90_to_100_mph_rank` | Int64 | Team's EDGE rank in shots_90_to_100_mph, 1 is best. |
| `shots_over_100_mph` | Int64 | Shot attempts over 100 mph. |
| `shots_over_100_mph_rank` | Int64 | Team's EDGE rank in shots_over_100_mph, 1 is best. |
| `oz_time_pct` | Float64 | Share of time with the puck in the offensive zone, 0 to 1. |
| `oz_time_pct_rank` | Int64 | Team's EDGE rank in oz_time_pct, 1 is best. |
| `nz_time_pct` | Float64 | Share of time with the puck in the neutral zone, 0 to 1. |
| `nz_time_pct_rank` | Int64 | Team's EDGE rank in nz_time_pct, 1 is best. |
| `dz_time_pct` | Float64 | Share of time with the puck in the defensive zone, 0 to 1. |
| `dz_time_pct_rank` | Int64 | Team's EDGE rank in dz_time_pct, 1 is best (lowest first). |
| `oz_time_pct_es` | Float64 | Share of time with the puck in the offensive zone at even strength, 0 to 1. |
| `nz_time_pct_es` | Float64 | Share of time with the puck in the neutral zone at even strength, 0 to 1. |
| `dz_time_pct_es` | Float64 | Share of time with the puck in the defensive zone at even strength, 0 to 1. |
| `oz_time_pct_pp` | Float64 | Share of time with the puck in the offensive zone on the power play, 0 to 1. |
| `nz_time_pct_pp` | Float64 | Share of time with the puck in the neutral zone on the power play, 0 to 1. |
| `dz_time_pct_pp` | Float64 | Share of time with the puck in the defensive zone on the power play, 0 to 1. |
| `oz_time_pct_pk` | Float64 | Share of time with the puck in the offensive zone on the penalty kill, 0 to 1. |
| `nz_time_pct_pk` | Float64 | Share of time with the puck in the neutral zone on the penalty kill, 0 to 1. |
| `dz_time_pct_pk` | Float64 | Share of time with the puck in the defensive zone on the penalty kill, 0 to 1. |
| `shot_attempt_differential` | Float64 | Team shot attempts for minus against, per game. |
| `shot_attempt_differential_rank` | Int64 | Team's EDGE rank in shot_attempt_differential, 1 is best. |
| `sog_differential` | Float64 | Team shots on goal for minus against, per game. |
| `sog_differential_rank` | Int64 | Team's EDGE rank in sog_differential, 1 is best. |
| `sog` | Int64 | Shots on goal in the season's games of that type. |
| `sog_rank` | Int64 | Team's EDGE rank in sog, 1 is best. |
| `goals` | Int64 | Goals scored in the season's games of that type. |
| `goals_rank` | Int64 | Team's EDGE rank in goals, 1 is best. |
| `shooting_pct` | Float64 | Goals per shot on goal, 0 to 1. |
| `shooting_pct_rank` | Int64 | Team's EDGE rank in shooting_pct, 1 is best. |
| `sog_high` | Int64 | Shots on goal from the high-danger area. |
| `sog_high_rank` | Int64 | Team's EDGE rank in sog_high, 1 is best. |
| `goals_high` | Int64 | Goals scored from the high-danger area. |
| `goals_high_rank` | Int64 | Team's EDGE rank in goals_high, 1 is best. |
| `shooting_pct_high` | Float64 | Goals per shot on goal from the high-danger area, 0 to 1. |
| `shooting_pct_high_rank` | Int64 | Team's EDGE rank in shooting_pct_high, 1 is best. |
| `sog_mid` | Int64 | Shots on goal from mid-range. |
| `sog_mid_rank` | Int64 | Team's EDGE rank in sog_mid, 1 is best. |
| `goals_mid` | Int64 | Goals scored from mid-range. |
| `goals_mid_rank` | Int64 | Team's EDGE rank in goals_mid, 1 is best. |
| `shooting_pct_mid` | Float64 | Goals per shot on goal from mid-range, 0 to 1. |
| `shooting_pct_mid_rank` | Int64 | Team's EDGE rank in shooting_pct_mid, 1 is best. |
| `sog_long` | Int64 | Shots on goal from long range. |
| `sog_long_rank` | Int64 | Team's EDGE rank in sog_long, 1 is best. |
| `goals_long` | Int64 | Goals scored from long range. |
| `goals_long_rank` | Int64 | Team's EDGE rank in goals_long, 1 is best. |
| `shooting_pct_long` | Float64 | Goals per shot on goal from long range, 0 to 1. |
| `shooting_pct_long_rank` | Int64 | Team's EDGE rank in shooting_pct_long, 1 is best. |

```python
load_nhl_edge_team_season(seasons=2024)
```

## load_nhl_edge_skating_value

Release: [nhl_edge_skating_value](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nhl_edge_skating_value) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nhl_edge_skating_value/nhl_edge_skating_value_{season}.parquet`

:::caution[Coverage]
One row per skater of the regular season: nhl_edge_skating_value over load_nhl_edge_skater_season, an equal-weight composite of top speed, distance, bursts of 20 to 22 mph and offensive-zone time. Built from the public NHL EDGE pages. EDGE starts in 2021-22, and season is the END year like the other NHL loaders, so 2022 is the first season. Scores are relative to every skater with a game, few or many, so a skater with little ice time scores low on distance: join games_played from load_nhl_edge_skater_season to set a floor.
:::

### Returns {#load_nhl_edge_skating_value-returns}

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | NHL player id of the skater (Int64). |
| `season` | Int64 | Season's end year (2024 for 2023-24). |
| `top_speed` | Float64 | Skater's top skating speed from the EDGE data, used as a component of `skating_value`. |
| `distance_km` | Float64 | Distance the skater covered on the ice, in kilometers, used as a component of `skating_value`. |
| `speed_bursts_20` | Float64 | Skating bursts from 20 to 22 mph, used as a component of `skating_value`. |
| `oz_time_pct` | Float64 | Share of time spent in the offensive zone, as a fraction from 0 to 1, used as a component of `skating_value`. |
| `skating_value` | Float64 | Weighted mean z-score of top_speed, distance_km, speed_bursts_20 and oz_time_pct across the season's skaters. |
| `skating_value_rank` | Int64 | Rank of skating_value in the season, 1 = highest. |

```python
load_nhl_edge_skating_value(seasons=2024)
```
