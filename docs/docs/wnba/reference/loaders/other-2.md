---
title: "WNBA dataset loaders — Other: official_seasons–shot_lineups"
sidebar_label: "Other: official_seasons–shot_lineups"
sidebar_position: 8
description: "WNBA dataset loaders — Other: official_seasons–shot_lineups — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# WNBA dataset loaders — Other: official_seasons–shot_lineups

## load_wnba_official_seasons

Release: [espn_wnba_official_seasons](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_wnba_official_seasons) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_wnba_official_seasons/official_seasons_{season}.parquet`

:::caution[Coverage]
One row per official and WNBA season: how the regular-season games they worked were played (fouls, free throws, pace, home results), built by sportsdataverse.wnba.wnba_official_seasons. It describes the games, not the official's calls, and the officials of a game share its numbers. ESPN lists some officials under two or three ids; each is one row here, under the lowest of the ids that season, so match seasons on official_name. Seasons before 2013 are not published: ESPN names the officials of too few games. Season is the calendar year.
:::

### Returns {#load_wnba_official_seasons-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, named by the year it ends (the WNBA season is its calendar year). |
| `official_id` | Int64 | ESPN official id where the officials release carries one (WNBA, WBB); null where it has names only (NBA, MBB). |
| `official_name` | String | Official's name, whitespace-normalized; the key when official_id is null. |
| `games` | Int64 | Completed games of the season type the officials table lists the official on. |
| `fouls_per_game` | Float64 | Both teams' fouls per game (ESPN team box fouls), over fouls_per_game_n games. |
| `fouls_per_game_n` | Int64 | Games with a two-team box behind fouls_per_game. |
| `fta_per_game` | Float64 | Both teams' free-throw attempts per game, over fta_per_game_n games. |
| `fta_per_game_n` | Int64 | Games with a two-team box behind fta_per_game. |
| `pace` | Float64 | Possessions (FGA - ORB + TOV + 0.44 FTA, averaged over the two teams) per regulation length (48 minutes NBA, 40 otherwise), over the games' minutes including overtime. |
| `pace_n` | Int64 | Games with a box possession estimate and a known last period behind pace. |
| `home_win_pct` | Float64 | Share of the official's non-neutral-site games with a recorded winner that the home team won. |
| `home_win_pct_n` | Int64 | Non-neutral-site games with a recorded home winner behind home_win_pct. |
| `home_minus_away_fouls` | Float64 | Home team's fouls minus the away team's, per non-neutral-site game. |
| `home_minus_away_fouls_n` | Int64 | Non-neutral-site games with a two-team box behind home_minus_away_fouls. |

```python
load_wnba_official_seasons(seasons=2026)
```

## load_wnba_shot_lineups

Release: [wnba_shot_lineups](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/wnba_shot_lineups) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/wnba_shot_lineups/shot_lineups_{season}.parquet`

:::caution[Coverage]
One row per WNBA field-goal attempt with the five players of each side on the court, built from the league's shot chart and possessions. matched is False where no possession of the shooting team holds the shot's clock, and the players are null there. game_id and the player and team ids are the league's own, not ESPN's. Season is the calendar year.
:::

### Returns {#load_wnba_shot_lineups-returns}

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
load_wnba_shot_lineups(seasons=2026)
```
