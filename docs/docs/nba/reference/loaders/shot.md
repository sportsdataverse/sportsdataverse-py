---
title: "NBA dataset loaders — Shot"
sidebar_label: "Shot"
sidebar_position: 5
description: "NBA dataset loaders — Shot — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# NBA dataset loaders — Shot

## load_nba_shots

Release: [espn_nba_shots](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nba_shots) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_nba_shots/shots_{season}.parquet` · [dataset page](https://github.com/sportsdataverse/hoopR-nba-data/blob/main/docs/datasets/shots.md)
### Returns {#load_nba_shots-returns}

| col_name | type | description |
|---|---|---|
| `game_id` | Int32 | Unique game identifier. |
| `season` | Int32 | Season year. |
| `period_number` | Int32 | Numeric period (1-4 for quarters; 5+ for OT). |
| `clock_display_value` | String | Game clock display string (e.g. '8:32'). |
| `team_id` | Int32 | Unique team identifier. |
| `athlete_id_1` | Int32 | Primary athlete identifier (e.g. shooter). |
| `athlete_id_2` | Int32 | Secondary athlete identifier (e.g. assister / fouler). |
| `type_id` | Int32 | Type identifier (numeric). |
| `type_text` | String | Display text for the type field. |
| `scoring_play` | Boolean | TRUE if the play resulted in points scored. |
| `score_value` | Int32 | Point value of the play (2 / 3 / 1). |
| `coordinate_x` | Float64 | X coordinate on the court (half-court layout). |
| `coordinate_y` | Float64 | Y coordinate on the court (half-court layout). |
| `coordinate_x_raw` | Float64 | X coordinate as returned by the API before any adjustment. |
| `coordinate_y_raw` | Float64 | Y coordinate as returned by the API before any adjustment. |
| `athlete_name_1` | String | Name of the shooter on the attempt. |
| `athlete_name_2` | String | Name of the secondary athlete on the attempt (e.g. the assister). |
| `team_name` | String | Full team display name (e.g. 'Las Vegas Aces'). |
| `team_mascot` | String | Mascot (nickname) portion of the shooting team's name. |
| `team_abbrev` | String | Abbreviation for team. |

```python
load_nba_shots(seasons=2002)
```

## load_nba_shot_value

Release: [nba_shot_value](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_shot_value) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_shot_value/nba_shot_value_{season}.parquet`

:::caution[Coverage]
One row per shooter per season: makes and points above the shot-make model's expectation, regressed shooting talent and shot-selection quality. The shot-make booster was trained on the 2022-23 to 2024-25 regular seasons and its walk-forward check starts in 2018-19, so xfg before then is not validated (recentering still matches each season's make rate); it reads the play-by-play shot label, so it credits part of the shooter's skill to the shot. Season is the ending year, so 2026 is 2025-26.
:::

### Returns {#load_nba_shot_value-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | NBA season, ending year (2026 = 2025-26). |
| `player_id` | Int64 | NBA stats person id of the shooter. |
| `player_name` | String | Shooter's surname as the shots table writes it (e.g. Jokić), from their last attempt for team_id. |
| `team_id` | Int64 | Team with the player's most regular-season attempts (lowest team id on a tie). |
| `n_att` | Int64 | Regular-season located field-goal attempts (two and three; only players with 50 or more are listed). |
| `actual_makes` | Int64 | Field goals made on those attempts. |
| `exp_makes` | Float64 | Expected makes: the sum of each attempt's xfg (the shot-make model, recentered to the season's regular-season make rate). |
| `points_above_expected` | Float64 | Field-goal points scored minus xpoints over the attempts (free throws excluded). Positive = scored more than the shots' make chances imply. |
| `raw_above_pct` | Float64 | Makes above expected per attempt, (actual_makes - exp_makes) / n_att, as a fraction (0.05 = 5 points of FG%). |
| `talent_pct` | Float64 | raw_above_pct shrunk toward 0 by n_att / (n_att + 58.1): the regressed shooting-talent estimate, a fraction. Positive = better shooter than their shots' make chances. |
| `xev_per_shot` | Float64 | Mean expected points per attempt (xfg x shot value): the value of the looks they take, independent of makes. |
| `league_xev_per_shot` | Float64 | League mean expected points per regular-season attempt that season (every shooter, not only the listed ones); the same on every row. |
| `selection_quality` | Float64 | xev_per_shot minus league_xev_per_shot, points per shot. Positive = higher-value looks than the league average (rim and three heavy). The model reads the shot type, so this also credits shot type. |

```python
load_nba_shot_value(seasons=2026)
```

## load_nba_shot_xfg

Release: [nba_shot_value](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_shot_value) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_shot_value/nba_shot_xfg_{season}.parquet`

:::caution[Coverage]
One row per field-goal attempt, scored by the shot-make model (xfg, xpoints). The shot-make booster was trained on the 2022-23 to 2024-25 regular seasons and its walk-forward check starts in 2018-19, so xfg before then is not validated (recentering still matches each season's make rate); it reads the play-by-play shot label, so it credits part of the shooter's skill to the shot. Season is the ending year, so 2026 is 2025-26.
:::

### Returns {#load_nba_shot_xfg-returns}

| col_name | type | description |
|---|---|---|
| `game_id` | String | NBA stats game id (10-character string, e.g. 0022500001). |
| `season` | Int64 | NBA season, ending year (2026 = 2025-26). |
| `season_type_id` | String | Third digit of the game id: '2' regular season, '4' playoffs, '5' play-in, '6' NBA Cup final. |
| `period` | Int64 | Period of the shot (5 and up are overtimes). |
| `clock` | String | Game clock remaining in the period at the shot, ISO 8601 duration (e.g. PT11M36.00S). |
| `team_id` | Int64 | NBA stats id of the shooting team. |
| `person_id` | Int64 | NBA stats person id of the shooter (load_nba_shot_value calls it player_id). |
| `shot_value` | Int64 | Points the shot is worth if made (2 or 3). |
| `shot_distance` | Int64 | Shot distance in feet as the play-by-play records it (whole feet). The model does not read it; it uses the distance from x_legacy / y_legacy. |
| `x_legacy` | Int64 | Shot location, tenths of a foot left or right of the hoop. |
| `y_legacy` | Int64 | Shot location, tenths of a foot from the hoop toward half court. |
| `action_type` | String | Play-by-play action (Made Shot or Missed Shot). |
| `sub_type` | String | Play-by-play shot type (e.g. Jump Shot, Driving Layup Shot), written by the scorer after the play. |
| `shot_result` | String | Made or Missed. |
| `xfg_booster` | Float64 | Raw make chance (0-1) from the bundled shot-make booster (location, value and shot type; trained on the 2022-23 to 2024-25 regular seasons), before recentering. |
| `xfg` | Float64 | Make chance (0-1): xfg_booster after one logit shift per season so the regular-season mean equals that season's observed regular-season make rate. Every season type gets the same shift. |
| `xpoints` | Float64 | Expected points of the attempt: xfg x shot_value. |

```python
load_nba_shot_xfg(seasons=2026)
```

## load_nba_shot_lineups

Release: [nba_shot_lineups](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_shot_lineups) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_shot_lineups/shot_lineups_{season}.parquet`

:::caution[Coverage]
One row per NBA field-goal attempt with the five players of each side on the court, built from the league's shot chart and possessions. matched is False where no possession of the shooting team holds the shot's clock, and the players are null there. game_id and the player and team ids are the league's own, not ESPN's. Season is the ending year, so 2026 is 2025-26. load_nba_stats_shots and load_nba_stats_possessions name the same season by its first year, so 2026 here is 2025 there.
:::

### Returns {#load_nba_shot_lineups-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, named by the year it ends (the WNBA season is its calendar year). |
| `game_id` | String | The league's own game id (ten digits, as text), the join key to the stats shots and possessions. |
| `period` | Int64 | Period of the game; 5 and up are overtimes. |
| `clock_seconds` | Float64 | Seconds left in the period when the shot was taken. |
| `team_id` | Int64 | League id of the shooting team. |
| `opp_team_id` | Int64 | League id of the defending team. |
| `shooter_id` | Int64 | League person id of the shooter. |
| `shot_value` | Int64 | 2 or 3, the points the shot is worth. |
| `made` | Boolean | True when the shot went in. |
| `x_legacy` | Int64 | Shot location, tenths of a foot left or right of the hoop. |
| `y_legacy` | Int64 | Shot location, tenths of a foot from the hoop toward midcourt. |
| `off_player_1` | Int64 | League person id of the shooting team's player 1 of 5 on the court, in no order of position. |
| `off_player_2` | Int64 | League person id of the shooting team's player 2 of 5 on the court, in no order of position. |
| `off_player_3` | Int64 | League person id of the shooting team's player 3 of 5 on the court, in no order of position. |
| `off_player_4` | Int64 | League person id of the shooting team's player 4 of 5 on the court, in no order of position. |
| `off_player_5` | Int64 | League person id of the shooting team's player 5 of 5 on the court, in no order of position. |
| `def_player_1` | Int64 | League person id of the defending team's player 1 of 5 on the court, in no order of position. |
| `def_player_2` | Int64 | League person id of the defending team's player 2 of 5 on the court, in no order of position. |
| `def_player_3` | Int64 | League person id of the defending team's player 3 of 5 on the court, in no order of position. |
| `def_player_4` | Int64 | League person id of the defending team's player 4 of 5 on the court, in no order of position. |
| `def_player_5` | Int64 | League person id of the defending team's player 5 of 5 on the court, in no order of position. |
| `matched` | Boolean | True when a possession of the shooting team holds the shot's clock. |
| `full_lineup` | Boolean | True when all ten players are known. |

```python
load_nba_shot_lineups(seasons=2026)
```
