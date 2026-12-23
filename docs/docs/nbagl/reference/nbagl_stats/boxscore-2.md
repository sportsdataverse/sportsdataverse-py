---
title: "NBA G League — G League Stats API (stats.nba.com, LeagueID=20) — Box scores: boxscoresummaryv2–boxscoreusagev3"
sidebar_label: "Box scores: boxscoresummaryv2–boxscoreusagev3"
sidebar_position: 2
description: "NBA G League — G League Stats API (stats.nba.com, LeagueID=20) — Box scores: boxscoresummaryv2–boxscoreusagev3 — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# NBA G League — G League Stats API (stats.nba.com, LeagueID=20) — Box scores: boxscoresummaryv2–boxscoreusagev3

## nbagl_stats_boxscoresummaryv2

Box score summary v2.

**Endpoint URL:** `GET https://stats.nba.com/stats/boxscoresummaryv2`

**Valid URL:** [https://stats.nba.com/stats/boxscoresummaryv2?GameID=2022500137](https://stats.nba.com/stats/boxscoresummaryv2?GameID=2022500137)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `GameID` | `game_id` |  |  | `Y` |  |

### Returns {#nbagl_stats_boxscoresummaryv2-returns}

**`return_parsed=True`** (default) — A dict of DataFrames keyed by result-set name (`GameSummary`, `OtherStats`, `Officials`, `InactivePlayers`, `GameInfo`, `LineScore`, `LastMeeting`, `SeasonSeries`, `AvailableVideo`) (one table per documented key below); pass `return_as_pandas=True` for a dict of `pandas.DataFrame`s (same keys).

**GameSummary**

| col_name | type | description |
|---|---|---|
| `game_date_est` | String |  |
| `game_sequence` | Int64 |  |
| `game_id` | String | NBA Stats game id: ten digits as text, leading zeros kept; G League ids start with 20. |
| `game_status_id` | Int64 |  |
| `game_status_text` | String |  |
| `gamecode` | String |  |
| `home_team_id` | Int64 | NBA Stats id of the home team. |
| `visitor_team_id` | Int64 |  |
| `season` | String |  |
| `live_period` | Int64 |  |
| `live_pc_time` | String |  |
| `natl_tv_broadcaster_abbreviation` | String |  |
| `live_period_time_bcast` | String |  |
| `wh_status` | Int64 |  |

**OtherStats**

| col_name | type | description |
|---|---|---|
| `league_id` | String | League id; 20 is the G League. |
| `team_id` | Int64 | NBA Stats id of the team. |
| `team_abbreviation` | String | Team's three-letter abbreviation, such as OSC. |
| `team_city` | String | City or region in the team's name, such as College Park. |
| `pts_paint` | Int64 | Points scored in the paint. |
| `pts_2_nd_chance` | Int64 | Second-chance points the team scored, i.e., points on possessions extended by an offensive rebound. |
| `pts_fb` | Int64 | Fast-break points the team scored. |
| `largest_lead` | Int64 |  |
| `lead_changes` | Int64 |  |
| `times_tied` | Int64 |  |
| `team_turnovers` | Int64 |  |
| `total_turnovers` | Int64 |  |
| `team_rebounds` | Int64 | Team rebounds (rebounds credited to the team rather than a player). |
| `pts_off_to` | Int64 | Points the team scored off the opponent's turnovers. |

**Officials**

| col_name | type | description |
|---|---|---|
| `official_id` | Int64 |  |
| `first_name` | String | Official's first name. |
| `last_name` | String | Official's last name. |
| `jersey_num` | String |  |

**InactivePlayers**

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | NBA Stats id of the player. |
| `first_name` | String | Player's first name. |
| `last_name` | String | Player's last name. |
| `jersey_num` | String |  |
| `team_id` | Int64 | NBA Stats id of the team. |
| `team_city` | String | City or region in the team's name, such as College Park. |
| `team_name` | String | Team's name without the city, such as Skyhawks. |
| `team_abbreviation` | String | Team's three-letter abbreviation, such as OSC. |

**GameInfo**

| col_name | type | description |
|---|---|---|
| `game_date` | String |  |
| `attendance` | Int64 |  |
| `game_time` | String |  |

**LineScore**

| col_name | type | description |
|---|---|---|
| `game_date_est` | String |  |
| `game_sequence` | Int64 |  |
| `game_id` | String | NBA Stats game id: ten digits as text, leading zeros kept; G League ids start with 20. |
| `team_id` | Int64 | NBA Stats id of the team. |
| `team_abbreviation` | String | Team's three-letter abbreviation, such as OSC. |
| `team_city_name` | String |  |
| `team_nickname` | String |  |
| `team_wins_losses` | String |  |
| `pts_qtr1` | Int64 |  |
| `pts_qtr2` | Int64 |  |
| `pts_qtr3` | Int64 |  |
| `pts_qtr4` | Int64 |  |
| `pts_ot1` | Int64 |  |
| `pts_ot2` | Int64 | Scoring or score-margin metric for points ot2 in the requested NBA or WNBA Stats split. |
| `pts_ot3` | Int64 | Scoring or score-margin metric for points ot3 in the requested NBA or WNBA Stats split. |
| `pts_ot4` | Int64 | Scoring or score-margin metric for points ot4 in the requested NBA or WNBA Stats split. |
| `pts_ot5` | Int64 | Scoring or score-margin metric for points ot5 in the requested NBA or WNBA Stats split. |
| `pts_ot6` | Int64 | Scoring or score-margin metric for points ot6 in the requested NBA or WNBA Stats split. |
| `pts_ot7` | Int64 | Scoring or score-margin metric for points ot7 in the requested NBA or WNBA Stats split. |
| `pts_ot8` | Int64 | Scoring or score-margin metric for points ot8 in the requested NBA or WNBA Stats split. |
| `pts_ot9` | Int64 | Scoring or score-margin metric for points ot9 in the requested NBA or WNBA Stats split. |
| `pts_ot10` | Int64 | Scoring or score-margin metric for points ot10 in the requested NBA or WNBA Stats split. |
| `pts` | Int64 | Points scored in the game. |

**LastMeeting**

| col_name | type | description |
|---|---|---|
| `game_id` | String | NBA Stats game id: ten digits as text, leading zeros kept; G League ids start with 20. |
| `last_game_id` | String |  |
| `last_game_date_est` | String |  |
| `last_game_home_team_id` | Int64 |  |
| `last_game_home_team_city` | String |  |
| `last_game_home_team_name` | String |  |
| `last_game_home_team_abbreviation` | String |  |
| `last_game_home_team_points` | Int64 |  |
| `last_game_visitor_team_id` | Int64 |  |
| `last_game_visitor_team_city` | String |  |
| `last_game_visitor_team_name` | String |  |
| `last_game_visitor_team_city1` | String |  |
| `last_game_visitor_team_points` | Int64 |  |

**SeasonSeries**

| col_name | type | description |
|---|---|---|
| `game_id` | String | NBA Stats game id: ten digits as text, leading zeros kept; G League ids start with 20. |
| `home_team_id` | Int64 | NBA Stats id of the home team. |
| `visitor_team_id` | Int64 |  |
| `game_date_est` | String |  |
| `home_team_wins` | Int64 |  |
| `home_team_losses` | Int64 |  |
| `series_leader` | String |  |

**AvailableVideo**

| col_name | type | description |
|---|---|---|
| `game_id` | String | NBA Stats game id: ten digits as text, leading zeros kept; G League ids start with 20. |
| `video_available_flag` | Int64 |  |
| `pt_available` | Int64 |  |
| `pt_xyz_available` | Int64 |  |
| `wh_status` | Int64 |  |
| `hustle_status` | Int64 |  |
| `historical_status` | Int64 |  |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nbagl_stats_boxscoresummaryv2-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |
| `ImportError` | `curl_cffi` is not installed -- stats.nba.com / stats.wnba.com block plain `requests`, so the transport needs it (`pip install curl_cffi` or `sportsdataverse[all]`). |

### Example {#nbagl_stats_boxscoresummaryv2-example}

```python
nbagl_stats_boxscoresummaryv2()
```

## nbagl_stats_boxscoresummaryv3

Box score summary v3.

**Endpoint URL:** `GET https://stats.nba.com/stats/boxscoresummaryv3`

**Valid URL:** [https://stats.nba.com/stats/boxscoresummaryv3?GameID=2022500137](https://stats.nba.com/stats/boxscoresummaryv3?GameID=2022500137)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `GameID` | `game_id` |  |  | `Y` |  |

### Returns {#nbagl_stats_boxscoresummaryv3-returns}

**`return_parsed=True`** (default) — A dict of DataFrames keyed by result-set name (`PlayerStats`, `TeamStats`, `Officials`) (one table per documented key below); pass `return_as_pandas=True` for a dict of `pandas.DataFrame`s (same keys).

**PlayerStats**

| col_name | type | description |
|---|---|---|
| `game_id` | String | Unique 10-character game identifier from the league's stats API. |
| `game_code` | String |  |
| `game_status` | Int64 |  |
| `game_status_text` | String |  |
| `period` | Int64 |  |
| `game_clock` | String |  |
| `game_time_utc` | String |  |
| `game_et` | String |  |
| `away_team_id` | Int64 | NBA Stats id of the away team. |
| `home_team_id` | Int64 | NBA Stats id of the home team. |
| `duration` | String |  |
| `attendance` | Int64 |  |
| `sellout` | Int64 |  |
| `series_game_number` | String |  |
| `game_label` | String | Label the stats API gives the game, such as a playoff round or special-event name; an empty string when the game has no label. |
| `game_sub_label` | String |  |
| `series_text` | String |  |
| `if_necessary` | Boolean |  |
| `is_neutral` | Boolean | True when the game is played at a neutral site rather than the home team's arena, otherwise false. |
| `video_available_flag` | Int64 |  |
| `pt_available` | Int64 |  |
| `pt_xyz_available` | Int64 |  |
| `wh_status` | Int64 |  |
| `hustle_status` | Int64 |  |
| `historical_status` | Int64 |  |
| `game_subtype` | String |  |
| `team_id` | Int64 | NBA Stats id of the team. |
| `team_name` | String | Team's name without the city, such as Skyhawks. |
| `team_city` | String | City or region in the team's name, such as College Park. |
| `team_tricode` | String | Three-letter team abbreviation. |
| `team_slug` | String | URL-friendly slug for the team name. |
| `team_wins` | Int64 | Team's win total entering the game. |
| `team_losses` | Int64 | Team's loss total entering the game. |
| `score` | Int64 |  |
| `in_bonus` | String | Whether the team is currently in the bonus (penalty) foul situation, as reported by the stats API. |
| `timeouts_remaining` | Int64 | Timeouts the team has remaining. |
| `seed` | Int64 | Team's playoff seed, populated for postseason games. |
| `person_id` | Int64 | NBA Stats id of the player. |
| `name` | String |  |
| `name_i` | String |  |
| `first_name` | String | Player's first name. |
| `family_name` | String |  |
| `jersey_num` | String |  |

**TeamStats**

| col_name | type | description |
|---|---|---|
| `game_id` | String | Unique 10-character game identifier from the league's stats API. |
| `game_code` | String |  |
| `game_status` | Int64 |  |
| `game_status_text` | String |  |
| `period` | Int64 |  |
| `game_clock` | String |  |
| `game_time_utc` | String |  |
| `game_et` | String |  |
| `away_team_id` | Int64 | NBA Stats id of the away team. |
| `home_team_id` | Int64 | NBA Stats id of the home team. |
| `duration` | String |  |
| `attendance` | Int64 |  |
| `sellout` | Int64 |  |
| `series_game_number` | String |  |
| `game_label` | String | Label the stats API gives the game, such as a playoff round or special-event name; an empty string when the game has no label. |
| `game_sub_label` | String |  |
| `series_text` | String |  |
| `if_necessary` | Boolean |  |
| `is_neutral` | Boolean | True when the game is played at a neutral site rather than the home team's arena, otherwise false. |
| `video_available_flag` | Int64 |  |
| `pt_available` | Int64 |  |
| `pt_xyz_available` | Int64 |  |
| `wh_status` | Int64 |  |
| `hustle_status` | Int64 |  |
| `historical_status` | Int64 |  |
| `game_subtype` | String |  |
| `team_id` | Int64 | NBA Stats id of the team. |
| `team_name` | String | Team's name without the city, such as Skyhawks. |
| `team_city` | String | City or region in the team's name, such as College Park. |
| `team_tricode` | String | Three-letter team abbreviation. |
| `team_slug` | String | URL-friendly slug for the team name. |
| `team_wins` | Int64 | Team's win total entering the game. |
| `team_losses` | Int64 | Team's loss total entering the game. |
| `score` | Int64 |  |
| `in_bonus` | String | Whether the team is currently in the bonus (penalty) foul situation, as reported by the stats API. |
| `timeouts_remaining` | Int64 | Timeouts the team has remaining. |
| `seed` | Int64 | Team's playoff seed, populated for postseason games. |
| `dummy_key` | String | Placeholder key emitted by the stats API's box score summary payload; carries no data. |

**Officials**

| col_name | type | description |
|---|---|---|
| `person_id` | Int64 | NBA Stats id of the official. |
| `name` | String |  |
| `name_i` | String |  |
| `first_name` | String | Official's first name. |
| `family_name` | String |  |
| `jersey_num` | String |  |
| `assignment` | String |  |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nbagl_stats_boxscoresummaryv3-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |
| `ImportError` | `curl_cffi` is not installed -- stats.nba.com / stats.wnba.com block plain `requests`, so the transport needs it (`pip install curl_cffi` or `sportsdataverse[all]`). |

### Example {#nbagl_stats_boxscoresummaryv3-example}

```python
nbagl_stats_boxscoresummaryv3()
```

## nbagl_stats_boxscoretraditionalv2

Box score traditional v2.

**Endpoint URL:** `GET https://stats.nba.com/stats/boxscoretraditionalv2`

**Valid URL:** [https://stats.nba.com/stats/boxscoretraditionalv2?EndPeriod=14&EndRange=0&GameID=2022500137&RangeType=0&StartPeriod=0&StartRange=0](https://stats.nba.com/stats/boxscoretraditionalv2?EndPeriod=14&EndRange=0&GameID=2022500137&RangeType=0&StartPeriod=0&StartRange=0)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `EndPeriod` | `end_period` |  |  | `Y` |  |
| `EndRange` | `end_range` |  |  | `Y` |  |
| `GameID` | `game_id` |  |  | `Y` |  |
| `RangeType` | `range_type` |  |  | `Y` |  |
| `StartPeriod` | `start_period` |  |  | `Y` |  |
| `StartRange` | `start_range` |  |  | `Y` |  |

### Returns {#nbagl_stats_boxscoretraditionalv2-returns}

**`return_parsed=True`** (default) — A dict of DataFrames keyed by result-set name (`PlayerStats`, `TeamStats`, `TeamStarterBenchStats`) (one table per documented key below); pass `return_as_pandas=True` for a dict of `pandas.DataFrame`s (same keys).

**PlayerStats**

| col_name | type | description |
|---|---|---|
| `game_id` | String | NBA Stats game id: ten digits as text, leading zeros kept; G League ids start with 20. |
| `team_id` | Int64 | NBA Stats id of the team. |
| `team_abbreviation` | String | Team's three-letter abbreviation, such as OSC. |
| `team_city` | String | City or region in the team's name, such as College Park. |
| `player_id` | Int64 | NBA Stats id of the player. |
| `player_name` | String | Player's full name. |
| `nickname` | String | First name the player goes by, such as AJ. |
| `start_position` | String | Position the player started the game at (F, C, or G); empty for reserves. |
| `comment` | String | Why the player did not play, such as DNP - Coach's Decision; blank for a player who did. |
| `min` | String | Minutes played, as MM:SS text. |
| `fgm` | Int64 | Field goals made in the game. |
| `fga` | Int64 | Field goals attempted in the game. |
| `fg_pct` | Float64 | Share of field goals made, 0 to 1. |
| `fg3_m` | Int64 | Three-point field goals made. |
| `fg3_a` | Int64 | Three-point field goal attempts. |
| `fg3_pct` | Float64 | Share of three-point field goals made, 0 to 1. |
| `ftm` | Int64 | Free throws made in the game. |
| `fta` | Int64 | Free throws attempted in the game. |
| `ft_pct` | Float64 | Share of free throws made, 0 to 1. |
| `oreb` | Int64 | Offensive rebounds in the game. |
| `dreb` | Int64 | Defensive rebounds in the game. |
| `reb` | Int64 | Total rebounds in the game. |
| `ast` | Int64 | Assists in the game. |
| `stl` | Int64 | Steals in the game. |
| `blk` | Int64 | Blocked shots in the game. |
| `to` | Int64 |  |
| `pf` | Int64 | Personal fouls committed in the game. |
| `pts` | Int64 | Points scored in the game. |
| `plus_minus` | Int64 | Points scored minus points allowed over the minutes the row covers. |

**TeamStats**

| col_name | type | description |
|---|---|---|
| `game_id` | String | NBA Stats game id: ten digits as text, leading zeros kept; G League ids start with 20. |
| `team_id` | Int64 | NBA Stats id of the team. |
| `team_name` | String | Team's name without the city, such as Skyhawks. |
| `team_abbreviation` | String | Team's three-letter abbreviation, such as OSC. |
| `team_city` | String | City or region in the team's name, such as College Park. |
| `min` | String | Minutes played by the team's players together, as MM:SS text. |
| `fgm` | Int64 | Field goals made in the game. |
| `fga` | Int64 | Field goals attempted in the game. |
| `fg_pct` | Float64 | Share of field goals made, 0 to 1. |
| `fg3_m` | Int64 | Three-point field goals made. |
| `fg3_a` | Int64 | Three-point field goal attempts. |
| `fg3_pct` | Float64 | Share of three-point field goals made, 0 to 1. |
| `ftm` | Int64 | Free throws made in the game. |
| `fta` | Int64 | Free throws attempted in the game. |
| `ft_pct` | Float64 | Share of free throws made, 0 to 1. |
| `oreb` | Int64 | Offensive rebounds in the game. |
| `dreb` | Int64 | Defensive rebounds in the game. |
| `reb` | Int64 | Total rebounds in the game. |
| `ast` | Int64 | Assists in the game. |
| `stl` | Int64 | Steals in the game. |
| `blk` | Int64 | Blocked shots in the game. |
| `to` | Int64 |  |
| `pf` | Int64 | Personal fouls committed in the game. |
| `pts` | Int64 | Points scored in the game. |
| `plus_minus` | Int64 | Points scored minus points allowed over the minutes the row covers. |

**TeamStarterBenchStats**

| col_name | type | description |
|---|---|---|
| `game_id` | String | NBA Stats game id: ten digits as text, leading zeros kept; G League ids start with 20. |
| `team_id` | Int64 | NBA Stats id of the team. |
| `team_name` | String | Team's name without the city, such as Skyhawks. |
| `team_abbreviation` | String | Team's three-letter abbreviation, such as OSC. |
| `team_city` | String | City or region in the team's name, such as College Park. |
| `starters_bench` | String | Which group of the team's players the row totals: "Starters" for those who started the game, otherwise the bench reserves. |
| `min` | String | Minutes played by the team's players together, as MM:SS text. |
| `fgm` | Int64 | Field goals made in the game. |
| `fga` | Int64 | Field goals attempted in the game. |
| `fg_pct` | Float64 | Share of field goals made, 0 to 1. |
| `fg3_m` | Int64 | Three-point field goals made. |
| `fg3_a` | Int64 | Three-point field goal attempts. |
| `fg3_pct` | Float64 | Share of three-point field goals made, 0 to 1. |
| `ftm` | Int64 | Free throws made in the game. |
| `fta` | Int64 | Free throws attempted in the game. |
| `ft_pct` | Float64 | Share of free throws made, 0 to 1. |
| `oreb` | Int64 | Offensive rebounds in the game. |
| `dreb` | Int64 | Defensive rebounds in the game. |
| `reb` | Int64 | Total rebounds in the game. |
| `ast` | Int64 | Assists in the game. |
| `stl` | Int64 | Steals in the game. |
| `blk` | Int64 | Blocked shots in the game. |
| `to` | Int64 |  |
| `pf` | Int64 | Personal fouls committed in the game. |
| `pts` | Int64 | Points scored in the game. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nbagl_stats_boxscoretraditionalv2-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |
| `ImportError` | `curl_cffi` is not installed -- stats.nba.com / stats.wnba.com block plain `requests`, so the transport needs it (`pip install curl_cffi` or `sportsdataverse[all]`). |

### Example {#nbagl_stats_boxscoretraditionalv2-example}

```python
nbagl_stats_boxscoretraditionalv2()
```

## nbagl_stats_boxscoretraditionalv3

Box score traditional v3.

**Endpoint URL:** `GET https://stats.nba.com/stats/boxscoretraditionalv3`

**Valid URL:** [https://stats.nba.com/stats/boxscoretraditionalv3?EndPeriod=14&EndRange=0&GameID=2022500137&RangeType=0&StartPeriod=0&StartRange=0](https://stats.nba.com/stats/boxscoretraditionalv3?EndPeriod=14&EndRange=0&GameID=2022500137&RangeType=0&StartPeriod=0&StartRange=0)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `EndPeriod` | `end_period` |  |  | `Y` |  |
| `EndRange` | `end_range` |  |  | `Y` |  |
| `GameID` | `game_id` |  |  | `Y` |  |
| `RangeType` | `range_type` |  |  | `Y` |  |
| `StartPeriod` | `start_period` |  |  | `Y` |  |
| `StartRange` | `start_range` |  |  | `Y` |  |

### Returns {#nbagl_stats_boxscoretraditionalv3-returns}

**`return_parsed=True`** (default) — A dict of DataFrames keyed by result-set name (`PlayerStats`, `TeamStats`) (one table per documented key below); pass `return_as_pandas=True` for a dict of `pandas.DataFrame`s (same keys).

**PlayerStats**

| col_name | type | description |
|---|---|---|
| `game_id` | String | Unique 10-character game identifier from the league's stats API. |
| `away_team_id` | Int64 | NBA Stats id of the away team. |
| `home_team_id` | Int64 | NBA Stats id of the home team. |
| `team_id` | Int64 | NBA Stats id of the team. |
| `team_city` | String | City or region in the team's name, such as College Park. |
| `team_name` | String | Team's name without the city, such as Skyhawks. |
| `team_tricode` | String | Three-letter team abbreviation. |
| `team_slug` | String | URL-friendly slug for the team name. |
| `person_id` | Int64 | Player identifier from the league's stats API. |
| `first_name` | String | Player's first name. |
| `family_name` | String | Player's family (last) name. |
| `name_i` | String | Abbreviated player name (first initial and last name). |
| `player_slug` | String | URL-friendly slug for the player's name. |
| `position` | String |  |
| `comment` | String | Why the player did not play, such as DNP - Coach's Decision; blank for a player who did. |
| `jersey_num` | String | Player's jersey number. |
| `minutes` | String | Minutes played, as MM:SS text. |
| `field_goals_made` | Int64 | Field goals made recorded in the game. |
| `field_goals_attempted` | Int64 | Field goal attempts recorded in the game. |
| `field_goals_percentage` | Float64 | Field goal percentage for the game, as a decimal. |
| `three_pointers_made` | Int64 | Three-pointers made recorded in the game. |
| `three_pointers_attempted` | Int64 | Three-point attempts recorded in the game. |
| `three_pointers_percentage` | Float64 | Three-point percentage for the game, as a decimal. |
| `free_throws_made` | Int64 | Free throws made recorded in the game. |
| `free_throws_attempted` | Int64 | Free throw attempts recorded in the game. |
| `free_throws_percentage` | Float64 | Free throw percentage for the game, as a decimal. |
| `rebounds_offensive` | Int64 | Offensive rebounds recorded in the game. |
| `rebounds_defensive` | Int64 | Defensive rebounds recorded in the game. |
| `rebounds_total` | Int64 | Total rebounds recorded in the game. |
| `assists` | Int64 |  |
| `steals` | Int64 |  |
| `blocks` | Int64 |  |
| `turnovers` | Int64 |  |
| `fouls_personal` | Int64 | Personal fouls recorded in the game. |
| `points` | Int64 |  |
| `plus_minus_points` | Float64 | Team point differential while the player was on the floor (plus-minus). |

**TeamStats**

| col_name | type | description |
|---|---|---|
| `game_id` | String | Unique 10-character game identifier from the league's stats API. |
| `away_team_id` | Int64 | NBA Stats id of the away team. |
| `home_team_id` | Int64 | NBA Stats id of the home team. |
| `team_id` | Int64 | NBA Stats id of the team. |
| `team_city` | String | City or region in the team's name, such as College Park. |
| `team_name` | String | Team's name without the city, such as Skyhawks. |
| `team_tricode` | String | Three-letter team abbreviation. |
| `team_slug` | String | URL-friendly slug for the team name. |
| `minutes` | String | Minutes played by the team's players together, as MM:SS text. |
| `field_goals_made` | Int64 | Field goals made recorded in the game. |
| `field_goals_attempted` | Int64 | Field goal attempts recorded in the game. |
| `field_goals_percentage` | Float64 | Field goal percentage for the game, as a decimal. |
| `three_pointers_made` | Int64 | Three-pointers made recorded in the game. |
| `three_pointers_attempted` | Int64 | Three-point attempts recorded in the game. |
| `three_pointers_percentage` | Float64 | Three-point percentage for the game, as a decimal. |
| `free_throws_made` | Int64 | Free throws made recorded in the game. |
| `free_throws_attempted` | Int64 | Free throw attempts recorded in the game. |
| `free_throws_percentage` | Float64 | Free throw percentage for the game, as a decimal. |
| `rebounds_offensive` | Int64 | Offensive rebounds recorded in the game. |
| `rebounds_defensive` | Int64 | Defensive rebounds recorded in the game. |
| `rebounds_total` | Int64 | Total rebounds recorded in the game. |
| `assists` | Int64 |  |
| `steals` | Int64 |  |
| `blocks` | Int64 |  |
| `turnovers` | Int64 |  |
| `fouls_personal` | Int64 | Personal fouls recorded in the game. |
| `points` | Int64 |  |
| `plus_minus_points` | Float64 | Team point differential while the player was on the floor (plus-minus). |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nbagl_stats_boxscoretraditionalv3-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |
| `ImportError` | `curl_cffi` is not installed -- stats.nba.com / stats.wnba.com block plain `requests`, so the transport needs it (`pip install curl_cffi` or `sportsdataverse[all]`). |

### Example {#nbagl_stats_boxscoretraditionalv3-example}

```python
nbagl_stats_boxscoretraditionalv3()
```

## nbagl_stats_boxscoreusagev2

Box score usage v2.

**Endpoint URL:** `GET https://stats.nba.com/stats/boxscoreusagev2`

**Valid URL:** [https://stats.nba.com/stats/boxscoreusagev2?EndPeriod=14&EndRange=0&GameID=2022500137&RangeType=0&StartPeriod=0&StartRange=0](https://stats.nba.com/stats/boxscoreusagev2?EndPeriod=14&EndRange=0&GameID=2022500137&RangeType=0&StartPeriod=0&StartRange=0)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `EndPeriod` | `end_period` |  |  | `Y` |  |
| `EndRange` | `end_range` |  |  | `Y` |  |
| `GameID` | `game_id` |  |  | `Y` |  |
| `RangeType` | `range_type` |  |  | `Y` |  |
| `StartPeriod` | `start_period` |  |  | `Y` |  |
| `StartRange` | `start_range` |  |  | `Y` |  |

### Returns {#nbagl_stats_boxscoreusagev2-returns}

**`return_parsed=True`** (default) — A dict of DataFrames keyed by result-set name (`sqlPlayersUsage`, `sqlTeamsUsage`) (one table per documented key below); pass `return_as_pandas=True` for a dict of `pandas.DataFrame`s (same keys).

**sqlPlayersUsage**

| col_name | type | description |
|---|---|---|
| `game_id` | String | NBA Stats game id: ten digits as text, leading zeros kept; G League ids start with 20. |
| `team_id` | Int64 | NBA Stats id of the team. |
| `team_abbreviation` | String | Team's three-letter abbreviation, such as OSC. |
| `team_city` | String | City or region in the team's name, such as College Park. |
| `player_id` | Int64 | NBA Stats id of the player. |
| `player_name` | String | Player's full name. |
| `nickname` | String | First name the player goes by, such as AJ. |
| `start_position` | String | Position the player started the game at ('F', 'C', or 'G'); empty for bench players. |
| `comment` | String | Why the player did not play, such as DNP - Coach's Decision; blank for a player who did. |
| `min` | String | Minutes played, as MM:SS text. |
| `usg_pct` | Float64 | Percentage of team plays used while on the floor. |
| `pct_fgm` | Float64 | Share of the team's field goals made accounted for while on the floor. |
| `pct_fga` | Float64 | Share of the team's field goal attempts accounted for while on the floor. |
| `pct_fg3_m` | Float64 | Share of the team's made three-pointers accounted for while on the floor. |
| `pct_fg3_a` | Float64 | Share of the team's three-point attempts accounted for while on the floor. |
| `pct_ftm` | Float64 | Share of the team's made free throws accounted for while on the floor. |
| `pct_fta` | Float64 | Share of the team's free throw attempts accounted for while on the floor. |
| `pct_oreb` | Float64 | Share of the team's offensive rebounds accounted for while on the floor. |
| `pct_dreb` | Float64 | Share of the team's defensive rebounds accounted for while on the floor. |
| `pct_reb` | Float64 | Share of the team's total rebounds accounted for while on the floor. |
| `pct_ast` | Float64 | Share of the team's assists accounted for while on the floor. |
| `pct_tov` | Float64 | Share of the team's turnovers accounted for while on the floor. |
| `pct_stl` | Float64 | Share of the team's steals accounted for while on the floor. |
| `pct_blk` | Float64 | Share of the team's blocks accounted for while on the floor. |
| `pct_blka` | Float64 | Share of the team's blocked own attempts accounted for while on the floor. |
| `pct_pf` | Float64 | Share of the team's personal fouls accounted for while on the floor. |
| `pct_pfd` | Float64 | Share of the team's personal fouls drawn accounted for while on the floor. |
| `pct_pts` | Float64 | Share of the team's points accounted for while on the floor. |

**sqlTeamsUsage**

| col_name | type | description |
|---|---|---|
| `game_id` | String | NBA Stats game id: ten digits as text, leading zeros kept; G League ids start with 20. |
| `team_id` | Int64 | NBA Stats id of the team. |
| `team_name` | String | Team's name without the city, such as Skyhawks. |
| `team_abbreviation` | String | Team's three-letter abbreviation, such as OSC. |
| `team_city` | String | City or region in the team's name, such as College Park. |
| `min` | String | Minutes played by the team's players together, as MM:SS text. |
| `usg_pct` | Float64 | Percentage of team plays used while on the floor. |
| `pct_fgm` | Float64 | Share of the team's field goals made accounted for while on the floor. |
| `pct_fga` | Float64 | Share of the team's field goal attempts accounted for while on the floor. |
| `pct_fg3_m` | Float64 | Share of the team's made three-pointers accounted for while on the floor. |
| `pct_fg3_a` | Float64 | Share of the team's three-point attempts accounted for while on the floor. |
| `pct_ftm` | Float64 | Share of the team's made free throws accounted for while on the floor. |
| `pct_fta` | Float64 | Share of the team's free throw attempts accounted for while on the floor. |
| `pct_oreb` | Float64 | Share of the team's offensive rebounds accounted for while on the floor. |
| `pct_dreb` | Float64 | Share of the team's defensive rebounds accounted for while on the floor. |
| `pct_reb` | Float64 | Share of the team's total rebounds accounted for while on the floor. |
| `pct_ast` | Float64 | Share of the team's assists accounted for while on the floor. |
| `pct_tov` | Float64 | Share of the team's turnovers accounted for while on the floor. |
| `pct_stl` | Float64 | Share of the team's steals accounted for while on the floor. |
| `pct_blk` | Float64 | Share of the team's blocks accounted for while on the floor. |
| `pct_blka` | Float64 | Share of the team's blocked own attempts accounted for while on the floor. |
| `pct_pf` | Float64 | Share of the team's personal fouls accounted for while on the floor. |
| `pct_pfd` | Float64 | Share of the team's personal fouls drawn accounted for while on the floor. |
| `pct_pts` | Float64 | Share of the team's points accounted for while on the floor. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nbagl_stats_boxscoreusagev2-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |
| `ImportError` | `curl_cffi` is not installed -- stats.nba.com / stats.wnba.com block plain `requests`, so the transport needs it (`pip install curl_cffi` or `sportsdataverse[all]`). |

### Example {#nbagl_stats_boxscoreusagev2-example}

```python
nbagl_stats_boxscoreusagev2()
```

## nbagl_stats_boxscoreusagev3

Box score usage v3.

**Endpoint URL:** `GET https://stats.nba.com/stats/boxscoreusagev3`

**Valid URL:** [https://stats.nba.com/stats/boxscoreusagev3?EndPeriod=14&EndRange=0&GameID=2022500137&RangeType=0&StartPeriod=0&StartRange=0](https://stats.nba.com/stats/boxscoreusagev3?EndPeriod=14&EndRange=0&GameID=2022500137&RangeType=0&StartPeriod=0&StartRange=0)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `EndPeriod` | `end_period` |  |  | `Y` |  |
| `EndRange` | `end_range` |  |  | `Y` |  |
| `GameID` | `game_id` |  |  | `Y` |  |
| `RangeType` | `range_type` |  |  | `Y` |  |
| `StartPeriod` | `start_period` |  |  | `Y` |  |
| `StartRange` | `start_range` |  |  | `Y` |  |

### Returns {#nbagl_stats_boxscoreusagev3-returns}

**`return_parsed=True`** (default) — A dict of DataFrames keyed by result-set name (`PlayerStats`, `TeamStats`) (one table per documented key below); pass `return_as_pandas=True` for a dict of `pandas.DataFrame`s (same keys).

**PlayerStats**

| col_name | type | description |
|---|---|---|
| `game_id` | String | Unique 10-character game identifier from the league's stats API. |
| `away_team_id` | Int64 | NBA Stats id of the away team. |
| `home_team_id` | Int64 | NBA Stats id of the home team. |
| `team_id` | Int64 | NBA Stats id of the team. |
| `team_city` | String | City or region in the team's name, such as College Park. |
| `team_name` | String | Team's name without the city, such as Skyhawks. |
| `team_tricode` | String | Three-letter team abbreviation. |
| `team_slug` | String | URL-friendly slug for the team name. |
| `person_id` | Int64 | Player identifier from the league's stats API. |
| `first_name` | String | Player's first name. |
| `family_name` | String | Player's family (last) name. |
| `name_i` | String | Abbreviated player name (first initial and last name). |
| `player_slug` | String | URL-friendly slug for the player's name. |
| `position` | String |  |
| `comment` | String | Why the player did not play, such as DNP - Coach's Decision; blank for a player who did. |
| `jersey_num` | String | Player's jersey number. |
| `minutes` | String | Minutes played, as MM:SS text. |
| `usage_percentage` | Float64 | Percentage of team plays used by the player while on the floor, as a decimal. |
| `percentage_field_goals_made` | Float64 | Share of the team's field goals made accounted for by the player while on the floor, as a decimal. |
| `percentage_field_goals_attempted` | Float64 | Share of the team's field goal attempts accounted for by the player while on the floor, as a decimal. |
| `percentage_three_pointers_made` | Float64 | Share of the team's three-pointers made accounted for by the player while on the floor, as a decimal. |
| `percentage_three_pointers_attempted` | Float64 | Share of the team's three-point attempts accounted for by the player while on the floor, as a decimal. |
| `percentage_free_throws_made` | Float64 | Share of the team's free throws made accounted for by the player while on the floor, as a decimal. |
| `percentage_free_throws_attempted` | Float64 | Share of the team's free throw attempts accounted for by the player while on the floor, as a decimal. |
| `percentage_rebounds_offensive` | Float64 | Share of the team's offensive rebounds accounted for by the player while on the floor, as a decimal. |
| `percentage_rebounds_defensive` | Float64 | Share of the team's defensive rebounds accounted for by the player while on the floor, as a decimal. |
| `percentage_rebounds_total` | Float64 | Share of the team's total rebounds accounted for by the player while on the floor, as a decimal. |
| `percentage_assists` | Float64 | Share of the team's assists accounted for by the player while on the floor, as a decimal. |
| `percentage_turnovers` | Float64 | Share of the team's turnovers accounted for by the player while on the floor, as a decimal. |
| `percentage_steals` | Float64 | Share of the team's steals accounted for by the player while on the floor, as a decimal. |
| `percentage_blocks` | Float64 | Share of the team's blocked shots accounted for by the player while on the floor, as a decimal. |
| `percentage_blocks_allowed` | Float64 | Share of the team's shot attempts blocked by opponents accounted for by the player while on the floor, as a decimal. |
| `percentage_personal_fouls` | Float64 | Share of the team's personal fouls accounted for by the player while on the floor, as a decimal. |
| `percentage_personal_fouls_drawn` | Float64 | Share of the team's personal fouls drawn accounted for by the player while on the floor, as a decimal. |
| `percentage_points` | Float64 | Share of the team's points accounted for by the player while on the floor, as a decimal. |

**TeamStats**

| col_name | type | description |
|---|---|---|
| `game_id` | String | Unique 10-character game identifier from the league's stats API. |
| `away_team_id` | Int64 | NBA Stats id of the away team. |
| `home_team_id` | Int64 | NBA Stats id of the home team. |
| `team_id` | Int64 | NBA Stats id of the team. |
| `team_city` | String | City or region in the team's name, such as College Park. |
| `team_name` | String | Team's name without the city, such as Skyhawks. |
| `team_tricode` | String | Three-letter team abbreviation. |
| `team_slug` | String | URL-friendly slug for the team name. |
| `minutes` | String | Minutes played by the team's players together, as MM:SS text. |
| `usage_percentage` | Float64 | Percentage of team plays used by the player while on the floor, as a decimal. |
| `percentage_field_goals_made` | Float64 | Share of the team's field goals made accounted for by the player while on the floor, as a decimal. |
| `percentage_field_goals_attempted` | Float64 | Share of the team's field goal attempts accounted for by the player while on the floor, as a decimal. |
| `percentage_three_pointers_made` | Float64 | Share of the team's three-pointers made accounted for by the player while on the floor, as a decimal. |
| `percentage_three_pointers_attempted` | Float64 | Share of the team's three-point attempts accounted for by the player while on the floor, as a decimal. |
| `percentage_free_throws_made` | Float64 | Share of the team's free throws made accounted for by the player while on the floor, as a decimal. |
| `percentage_free_throws_attempted` | Float64 | Share of the team's free throw attempts accounted for by the player while on the floor, as a decimal. |
| `percentage_rebounds_offensive` | Float64 | Share of the team's offensive rebounds accounted for by the player while on the floor, as a decimal. |
| `percentage_rebounds_defensive` | Float64 | Share of the team's defensive rebounds accounted for by the player while on the floor, as a decimal. |
| `percentage_rebounds_total` | Float64 | Share of the team's total rebounds accounted for by the player while on the floor, as a decimal. |
| `percentage_assists` | Float64 | Share of the team's assists accounted for by the player while on the floor, as a decimal. |
| `percentage_turnovers` | Float64 | Share of the team's turnovers accounted for by the player while on the floor, as a decimal. |
| `percentage_steals` | Float64 | Share of the team's steals accounted for by the player while on the floor, as a decimal. |
| `percentage_blocks` | Float64 | Share of the team's blocked shots accounted for by the player while on the floor, as a decimal. |
| `percentage_blocks_allowed` | Float64 | Share of the team's shot attempts blocked by opponents accounted for by the player while on the floor, as a decimal. |
| `percentage_personal_fouls` | Float64 | Share of the team's personal fouls accounted for by the player while on the floor, as a decimal. |
| `percentage_personal_fouls_drawn` | Float64 | Share of the team's personal fouls drawn accounted for by the player while on the floor, as a decimal. |
| `percentage_points` | Float64 | Share of the team's points accounted for by the player while on the floor, as a decimal. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nbagl_stats_boxscoreusagev3-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |
| `ImportError` | `curl_cffi` is not installed -- stats.nba.com / stats.wnba.com block plain `requests`, so the transport needs it (`pip install curl_cffi` or `sportsdataverse[all]`). |

### Example {#nbagl_stats_boxscoreusagev3-example}

```python
nbagl_stats_boxscoreusagev3()
```
