---
title: "NHL — additional Python functions — sportsdataverse-data releases"
sidebar_label: "sportsdataverse-data releases"
sidebar_position: 2
description: "NHL — additional Python functions — sportsdataverse-data releases — function reference in sdv-py, the SportsDataverse Python package."
---
# NHL — additional Python functions — sportsdataverse-data releases

### load_nhl_games {#load_nhl_games}

`load_nhl_games(return_as_pandas: 'bool' = False) -> 'pl.DataFrame | _pd.DataFrame'`

Load the NHL games-in-data-repo manifest (no `seasons` argument).

Mirrors fastRhockey (R) `load_nhl_games()` which reads a manifest of every
NHL game that has processed data in the data repository.

Tries the sportsdataverse-data release asset first; falls back to the raw
fastRhockey-data GitHub path.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `return_as_pandas` | `bool` | `False` | return a pandas DataFrame instead of polars. |

**Returns**

A polars (or pandas) DataFrame of all games in the data repository.

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | Unique game identifier. |
| `season_full` | String | Full season label (e.g. 20212022). |
| `game_type` | String | Game type the row belongs to. |
| `game_date` | String | Game date. |
| `game_time` | String | Scheduled start time of the game. |
| `home_team_abbr` | String | Home team abbreviation. |
| `away_team_abbr` | String | Away team abbreviation. |
| `home_team_name` | String | Home team name. |
| `away_team_name` | String | Away team name. |
| `home_score` | Int64 | Home team final score. |
| `away_score` | Int64 | Away team final score. |
| `game_state` | String | Game state (e.g., FINAL, LIVE). |
| `venue` | String | Venue where the game was played. |
| `series_letter` | String | Single-letter identifier for the playoff series to which this game belongs, used to group games within the same bracket matchup in the NHL games dataset. |
| `playoff_round` | Int64 | Playoff round identifier. |
| `series_game_number` | Int64 | Number of the game within its playoff series, counting from 1. |
| `season` | Int64 | Season year (echoed from arg). |
| `game_json` | Boolean | Whether processed game JSON is available. |
| `game_json_url` | String | URL to the processed game JSON. |
| `PBP` | Boolean | Whether play-by-play data is available. |
| `team_box` | Boolean | Whether team box score data is available. |
| `player_box` | Boolean | Whether player box score data is available. |
| `skater_box` | Boolean | Whether skater box data is available. |
| `goalie_box` | Boolean | Whether goalie box data is available. |
| `game_info` | Boolean | Whether game info data is available. |
| `game_rosters` | Boolean | Whether game rosters data is available. |
| `scoring` | Boolean | Whether scoring data is available. |
| `penalties` | Boolean | Penalty count. |
| `scratches` | Boolean | Logical flag indicating whether a scratches list (players healthy-scratched and not dressing) is available for this game in the NHL games loader output. |
| `linescore` | Boolean | Logical flag indicating whether linescore data (period-by-period scoring breakdown) is available for this game in the NHL games loader output. |
| `three_stars` | Boolean | Whether three stars data is available. |
| `shifts` | Boolean | Number of shifts. |
| `officials` | Boolean | Whether officials data is available. |
| `shots_by_period` | Boolean | Whether shots-by-period data is available. |
| `shootout` | Boolean | Whether shootout data is available. |

**Example**

```python
load_nhl_games()
```

### load_nhl_goalie_box {#load_nhl_goalie_box}

`load_nhl_goalie_box(seasons: 'int | _Iterable[int]', return_as_pandas: 'bool' = False) -> 'pl.DataFrame | _pd.DataFrame'`

Alias of load_nhl_goalie_boxscores() for naming parity with fastRhockey (R).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `seasons` | `int \| _Iterable[int]` |  | A season or list of seasons, as END years (2026 = the 2025-26 season). |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

Exactly what `load_nhl_goalie_boxscores` returns -- one row per goalie per game, the requested seasons stacked; see its documented columns. A pandas DataFrame when `return_as_pandas` is True.

| col_name | type | description |
|---|---|---|
| `home_away` | String | Home or away indicator. |
| `team_id` | Int64 | Unique team identifier. |
| `team_abbrev` | String | Team abbreviation. |
| `player_id` | Int64 | Unique player identifier. |
| `player_name` | String | Player name. |
| `sweater_number` | Int64 | Jersey number. |
| `even_strength_shots_against` | String | Even-strength shots against (saves/total). |
| `power_play_shots_against` | String | Power-play shots against (saves/total). |
| `shorthanded_shots_against` | String | Shorthanded shots against (saves/total). |
| `save_shots_against` | String | Total shots against (saves/total). |
| `save_pctg` | Float64 | Save percentage. |
| `even_strength_goals_against` | Int64 | Even-strength goals against. |
| `power_play_goals_against` | Int64 | Power-play goals against. |
| `shorthanded_goals_against` | Int64 | Shorthanded goals against. |
| `pim` | Int64 | Penalty minutes. |
| `goals_against` | Int64 | Goals against. |
| `toi` | String | Time on ice. |
| `starter` | Boolean | Whether the goalie started the game. |
| `decision` | String | Goalie decision (W/L/O). |
| `shots_against` | Int64 | Shots faced. |
| `saves` | Int64 | Saves made. |
| `game_id` | Int64 | Unique game identifier. |
| `season` | Int64 | Season year (echoed from arg). |
| `game_date` | String | Game date. |

### load_nhl_player_box {#load_nhl_player_box}

`load_nhl_player_box(seasons: 'int | _Iterable[int]', return_as_pandas: 'bool' = False) -> 'pl.DataFrame | _pd.DataFrame'`

Alias of load_nhl_player_boxscore() for naming parity with fastRhockey (R).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `seasons` | `int \| _Iterable[int]` |  | A season or list of seasons, as END years (2026 = the 2025-26 season). |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

Exactly what `load_nhl_player_boxscore` returns -- one row per player per game, the requested seasons stacked; see its documented columns. A pandas DataFrame when `return_as_pandas` is True.

| col_name | type | description |
|---|---|---|
| `home_away` | String | Home or away indicator. |
| `team_id` | Int64 | Unique team identifier. |
| `team_abbrev` | String | Team abbreviation. |
| `player_id` | Int64 | Unique player identifier. |
| `player_name` | String | Player name. |
| `sweater_number` | Int64 | Jersey number. |
| `position` | String | Player position. |
| `goals` | Int64 | Goals scored. |
| `assists` | Int64 | Assists. |
| `points` | Int64 | Total points (goals + assists). |
| `plus_minus` | Int64 | Plus/minus rating. |
| `pim` | Int64 | Penalty minutes. |
| `hits` | Int64 | Hits. |
| `power_play_goals` | Int64 | Power-play goals. |
| `shots_on_goal` | Int64 | Shots on goal. |
| `faceoff_winning_pctg` | Float64 | Faceoff win percentage. |
| `toi` | String | Time on ice. |
| `blocked_shots` | Int64 | Blocked shots. |
| `shifts` | Int64 | Number of shifts. |
| `giveaways` | Int64 | Giveaways. |
| `takeaways` | Int64 | Takeaways. |
| `game_id` | Int64 | Unique game identifier. |
| `season` | Int64 | Season year (echoed from arg). |
| `game_date` | String | Game date. |
| `even_strength_shots_against` | String | Even-strength shots against (saves/total). |
| `power_play_shots_against` | String | Power-play shots against (saves/total). |
| `shorthanded_shots_against` | String | Shorthanded shots against (saves/total). |
| `save_shots_against` | String | Total shots against (saves/total). |
| `save_pctg` | Float64 | Save percentage. |
| `even_strength_goals_against` | Int64 | Even-strength goals against. |
| `power_play_goals_against` | Int64 | Power-play goals against. |
| `shorthanded_goals_against` | Int64 | Shorthanded goals against. |
| `goals_against` | Int64 | Goals against. |
| `starter` | Boolean | Whether the goalie started the game. |
| `decision` | String | Goalie decision (W/L/O). |
| `shots_against` | Int64 | Shots faced. |
| `saves` | Int64 | Saves made. |

### load_nhl_skater_box {#load_nhl_skater_box}

`load_nhl_skater_box(seasons: 'int | _Iterable[int]', return_as_pandas: 'bool' = False) -> 'pl.DataFrame | _pd.DataFrame'`

Alias of load_nhl_skater_boxscores() for naming parity with fastRhockey (R).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `seasons` | `int \| _Iterable[int]` |  | A season or list of seasons, as END years (2026 = the 2025-26 season). |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

Exactly what `load_nhl_skater_boxscores` returns -- one row per skater per game, the requested seasons stacked; see its documented columns. A pandas DataFrame when `return_as_pandas` is True.

| col_name | type | description |
|---|---|---|
| `home_away` | String | Home or away indicator. |
| `team_id` | Int64 | Unique team identifier. |
| `team_abbrev` | String | Team abbreviation. |
| `player_id` | Int64 | Unique player identifier. |
| `player_name` | String | Player name. |
| `sweater_number` | Int64 | Jersey number. |
| `position` | String | Player position. |
| `goals` | Int64 | Goals scored. |
| `assists` | Int64 | Assists. |
| `points` | Int64 | Total points (goals + assists). |
| `plus_minus` | Int64 | Plus/minus rating. |
| `pim` | Int64 | Penalty minutes. |
| `hits` | Int64 | Hits. |
| `power_play_goals` | Int64 | Power-play goals. |
| `shots_on_goal` | Int64 | Shots on goal. |
| `faceoff_winning_pctg` | Float64 | Faceoff win percentage. |
| `toi` | String | Time on ice. |
| `blocked_shots` | Int64 | Blocked shots. |
| `shifts` | Int64 | Number of shifts. |
| `giveaways` | Int64 | Giveaways. |
| `takeaways` | Int64 | Takeaways. |
| `game_id` | Int64 | Unique game identifier. |
| `season` | Int64 | Season year (echoed from arg). |
| `game_date` | String | Game date. |

### load_nhl_team_box {#load_nhl_team_box}

`load_nhl_team_box(seasons: 'int | _Iterable[int]', return_as_pandas: 'bool' = False) -> 'pl.DataFrame | _pd.DataFrame'`

Alias of load_nhl_team_boxscore() for naming parity with fastRhockey (R).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `seasons` | `int \| _Iterable[int]` |  | A season or list of seasons, as END years (2026 = the 2025-26 season). |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

Exactly what `load_nhl_team_boxscore` returns -- one row per team per game, the requested seasons stacked; see its documented columns. A pandas DataFrame when `return_as_pandas` is True.

| col_name | type | description |
|---|---|---|
| `home_away` | String | Home or away indicator. |
| `team_id` | Int64 | Unique team identifier. |
| `team_abbrev` | String | Team abbreviation. |
| `team_name` | String | Team name. |
| `goals` | Int64 | Goals scored. |
| `shots_on_goal` | Int64 | Shots on goal. |
| `pim` | Int64 | Penalty minutes. |
| `hits` | Int64 | Hits. |
| `blocked_shots` | Int64 | Blocked shots. |
| `giveaways` | Int64 | Giveaways. |
| `takeaways` | Int64 | Takeaways. |
| `power_play_goals` | Int64 | Power-play goals. |
| `faceoff_win_pctg` | Float64 | Faceoff win percentage. |
| `saves` | Int64 | Saves made. |
| `save_pctg` | Float64 | Save percentage. |
| `goals_against` | Int64 | Goals against. |
| `game_id` | Int64 | Unique game identifier. |
| `season` | Int64 | Season year (echoed from arg). |
| `game_date` | String | Game date. |

### nhl_teams {#nhl_teams}

`nhl_teams(return_as_pandas: 'bool' = False) -> 'pl.DataFrame | _pd.DataFrame'`

Load NHL team ID information and logos

This is a fixed file, not the current league: it has 25 teams, the Arizona Coyotes among them, and lacks
Columbus, Florida, Minnesota, Nashville, Seattle, Utah, Vegas and Winnipeg. For today's 32 teams use
`espn_nhl_teams()`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `return_as_pandas` | `bool` | `False` | If True, returns a pandas dataframe. If False, returns a polars dataframe. |

**Returns**

Polars dataframe with one row per team in the file.

| col_name | type | description |
|---|---|---|
| `espn_team_id` | Int64 | ESPN's id for the team. |
| `team` | String | City or region of the team, such as `Anaheim`. |
| `mascot` | String | Team nickname, such as `Ducks`. |
| `abbreviation` | String | Team abbreviation used by ESPN, such as `ANA`. |
| `display_name` | String | Full team name, such as `Anaheim Ducks`. |
| `short_name` | String | Short team name, the same as the nickname for most teams. |
| `color` | String | Primary team color as a hexadecimal code without the leading `#`. |
| `alternate_color` | String | Secondary team color as a hexadecimal code without the leading `#`. |
| `logo` | String | URL of the team logo for light backgrounds. |
| `logo_dark` | String | URL of the team logo for dark backgrounds. |
| `logos_href_3` | String | URL of the scoreboard version of the logo for light backgrounds. |
| `logos_href_4` | String | URL of the scoreboard version of the logo for dark backgrounds. |

**Example**

```python
from sportsdataverse.nhl import nhl_teams
teams = nhl_teams()
print(teams.shape)
teams.head()

# Pandas round-trip — convenient for joining against your own roster table

teams_pd = nhl_teams(return_as_pandas=True)
list(teams_pd.columns)[:10]
```
