---
title: "NBA — additional Python functions — NBA.com Inside the Game"
sidebar_label: "NBA.com Inside the Game"
sidebar_position: 6
description: "NBA — additional Python functions — NBA.com Inside the Game — function reference in sdv-py, the SportsDataverse Python package."
---
# NBA — additional Python functions — NBA.com Inside the Game

### nba_game_report {#nba_game_report}

`nba_game_report(game_id: 'str | int', *, pregame: 'bool' = False, raw: 'bool' = False, return_as_pandas: 'bool' = False, proxy: 'dict[str, str] | None' = None) -> 'dict[str, Any]'`

Fetch and parse an NBA.com Inside the Game blueprint report for one game (2026-27 onward).

Retrieves `https://www.nba.com/inside-the-game/blueprint/{game_id}` (`.../pregame` with
`pregame=True`) through curl_cffi Chrome impersonation and parses the report in the page's
`__NEXT_DATA__` with `parse_nba_game_report`. The postgame report's `shots` frame is every
shot in the game with its closest defender, contest distance and height, shooter speed, release
time and expected FG%, with no qualifier; the spotlights carry one gravity, leverage and defensive
player per team. Reports exist for 2026-27 games (preseason included); any other well-formed game
id whose page has no report returns the empty frames. A pregame report is only served before tip-off.

Retries follow `SDV_PY_NBA_STATS_RETRIES` (attempts beyond the first, default 0) and
`SDV_PY_NBA_STATS_BACKOFF` (seconds, times the attempt number, default 1.5), as the other
curl_cffi NBA fetchers do; the per-request timeout is `SDV_PY_NBA_STATS_TIMEOUT` (default 30).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `game_id` | `str \| int` |  | NBA game id (int or str), zero-padded to 10 digits, e.g. `"0022600300"`. |
| `pregame` | `bool` | `False` | Fetch the pregame report instead of the postgame one. |
| `raw` | `bool` | `False` | Return the bare report dict (`{}` when the page has none) instead of DataFrames. |
| `return_as_pandas` | `bool` | `False` | Return pandas DataFrames instead of polars. |
| `proxy` | `dict[str, str] \| None` | `None` | Optional proxy dict in the `requests` `proxies=` shape; its `https` entry (falling back to `http`) is passed to curl_cffi. |

**Returns**

The report dict when `raw=True`; otherwise the dict of DataFrames described in `parse_nba_game_report` (postgame: `header`, `shots`, `moments`, `top_performers`, `spotlights`, `top_sets`; pregame: `header`, `starters`, `injuries`, `players_to_watch`, `team_matchup`, `team_leaders`, `keys_to_game`, `top_sets`).

`header`:

| col_name | type | description |
|---|---|---|
| `game_id` | String | 10-character NBA game id (zero-padded string), e.g. 0022600300. |
| `game_code` | String | Date and matchup code, YYYYMMDD/AWAYHOME, e.g. 20261128/OKCMIL. |
| `game_status` | Int64 | 1 scheduled, 2 in progress, 3 final. |
| `game_status_text` | String | Status as the page shows it, e.g. Final or 7:00 pm ET. |
| `season_year` | String | Season label, e.g. 2026-27. |
| `season_type` | String | Pre Season, Regular Season, Playoffs and so on. |
| `game_time_utc` | String | Scheduled tip-off, ISO 8601 UTC. |
| `game_et` | String | Scheduled tip-off in US Eastern time, ISO 8601 without an offset. |
| `actual_start_time_utc` | String | Actual tip-off, ISO 8601 UTC; null before the game. |
| `actual_end_time_utc` | String | Actual final buzzer, ISO 8601 UTC; null before the game. |
| `game_duration_seconds` | Int64 | Wall-clock length of the game in seconds; null before the game. |
| `regulation_periods` | Int64 | Regulation periods (4). |
| `period` | Int64 | Last period played (4 for a regulation game, 5 or more after overtime; 0 before the game). |
| `game_subtype` | String | NBA Cup and similar subtype label; empty for an ordinary game. |
| `game_label` | String | Special-game label (e.g. an NBA Cup or playoff round); empty for an ordinary game. |
| `is_neutral` | Boolean | Whether the game is played at a neutral site. |
| `arena_name` | String | Arena name; carried by the pregame report only, null on postgame pages. |
| `arena_city` | String | Arena city; pregame report only. |
| `arena_state` | String | Arena state or province; pregame report only. |
| `home_team_id` | Int64 | Home NBA team id. |
| `home_team_tricode` | String | Home team tricode. |
| `home_team_city` | String | Home team city. |
| `home_team_name` | String | Home team nickname. |
| `home_score` | Int64 | Home final (or current) score; 0 before the game. |
| `home_wins` | Int64 | Home wins after this game (before it, on a pregame page). |
| `home_losses` | Int64 | Home losses after this game (before it, on a pregame page). |
| `away_team_id` | Int64 | Away NBA team id. |
| `away_team_tricode` | String | Away team tricode. |
| `away_team_city` | String | Away team city. |
| `away_team_name` | String | Away team nickname. |
| `away_score` | Int64 | Away final (or current) score; 0 before the game. |
| `away_wins` | Int64 | Away wins after this game (before it, on a pregame page). |
| `away_losses` | Int64 | Away losses after this game (before it, on a pregame page). |
| `overview_title` | String | Headline of the postgame write-up; null on pregame and unplayed pages. |
| `overview_body` | String | Postgame write-up (generated text, several paragraphs); null on pregame and unplayed pages. |
| `home_shot_summary` | String | Shot-difficulty summary for the home team's featured shooter; null without a shot_difficulty module. |
| `away_shot_summary` | String | Shot-difficulty summary for the away team's featured shooter; null without a shot_difficulty module. |
| `data_as_of` | String | When the pregame modules' season-to-date numbers were computed, ISO 8601 UTC; null on postgame pages. |
| `report_modules` | String | Comma-separated module types the report lists, in page order. |
| `missing_modules` | String | Comma-separated modules not built for this game (all of them before tip-off, some for early preseason games); null when none is missing. |

`shots`:

| col_name | type | description |
|---|---|---|
| `game_id` | String | 10-character NBA game id. |
| `period` | Int64 | Period of the shot (5 and up are overtimes). |
| `game_clock` | String | Game clock at the shot, M:SS. |
| `shot_clock` | Float64 | Shot clock at the shot, seconds. |
| `shot_type` | String | Point value of the shot: `2pt` or `3pt`. |
| `home_score` | Int64 | Home team's score after the shot (a made shot is counted). |
| `away_score` | Int64 | Away team's score after the shot (a made shot is counted). |
| `shot_made` | Boolean | Whether the shot went in (the feed's success). |
| `featured` | Boolean | The feed's featured flag (true on every shot seen so far). |
| `shooter_player_id` | Int64 | NBA player id of the shooter. |
| `shooter_first_name` | String | First name of the shooter. |
| `shooter_last_name` | String | Last name of the shooter. |
| `shooter_name_i` | String | First initial and last name of the shooter. |
| `shooter_team_id` | Int64 | NBA team id of the shooter's team. |
| `shooter_team_city` | String | Team city of the shooter. |
| `shooter_team_name` | String | Team nickname of the shooter. |
| `shooter_team_abbreviation` | String | Team tricode of the shooter. |
| `defender_player_id` | Int64 | NBA player id of the closest defender at the release. |
| `defender_first_name` | String | First name of the closest defender at the release. |
| `defender_last_name` | String | Last name of the closest defender at the release. |
| `defender_name_i` | String | First initial and last name of the closest defender at the release. |
| `defender_team_id` | Int64 | NBA team id of the closest defender at the release's team. |
| `defender_team_city` | String | Team city of the closest defender at the release. |
| `defender_team_name` | String | Team nickname of the closest defender at the release. |
| `defender_team_abbreviation` | String | Team tricode of the closest defender at the release. |
| `contest_distance` | Float64 | Distance from the closest defender to the shooter at the release, as NBA tracking reports it (unit not stated on the page; tens, e.g. 15-70). |
| `contest_height` | Float64 | Height of the closest defender's contest at the release, as NBA tracking reports it (unit not stated on the page). |
| `shot_vertical` | Float64 | Shooter's vertical rise on the shot, as NBA tracking reports it (unit not stated on the page). |
| `shooter_speed` | Float64 | Shooter's speed going into the shot, as NBA tracking reports it (unit not stated on the page). |
| `shot_distance` | Float64 | Shot distance from the basket, as NBA tracking reports it (feet, by its magnitude). |
| `release_time` | Float64 | Release time of the shot, as NBA tracking reports it (seconds, by its magnitude: under about 2). |
| `shot_result` | String | Outcome of the shot: `MADE` or `MISS`. |
| `exp_fg_pct` | Float64 | NBA's expected field-goal percentage for the shot (0-1), from its shot-quality model. |
| `ngss_event_id` | Int64 | NBA tracking (NGSS) event id of the shot, unique within the game. |
| `x` | Float64 | Shot location x on NBA.com's shot-chart grid (the page's own units). |
| `y` | Float64 | Shot location y on NBA.com's shot-chart grid (the page's own units). |

`moments`:

| col_name | type | description |
|---|---|---|
| `game_id` | String | 10-character NBA game id. |
| `rank` | Int64 | Order of the moment on the page, from 1. |
| `guid` | String | NBA video id of the clip. |
| `title` | String | Headline of the moment. |
| `summary` | String | One-sentence description of the play. |
| `category` | String | Moment category, e.g. Scoring. |
| `event_num` | Int64 | Play-by-play event number of the play. |
| `player_id` | Int64 | NBA player id of the moment's player. |
| `play_list_url` | String | HLS playlist URL of the clip. |
| `large_url` | String | MP4 URL of the large rendition. |
| `large_hls` | String | HLS URL of the large rendition; often empty. |
| `large_thumbnail` | String | Thumbnail URL of the large rendition. |
| `large_duration` | Int64 | Clip length of the large rendition, milliseconds. |
| `medium_url` | String | MP4 URL of the medium rendition. |
| `medium_hls` | String | HLS URL of the medium rendition; often empty. |
| `medium_thumbnail` | String | Thumbnail URL of the medium rendition. |
| `medium_duration` | Int64 | Clip length of the medium rendition, milliseconds. |
| `small_url` | String | MP4 URL of the small rendition. |
| `small_hls` | String | HLS URL of the small rendition; often empty. |
| `small_thumbnail` | String | Thumbnail URL of the small rendition. |
| `small_duration` | Int64 | Clip length of the small rendition, milliseconds. |

`top_performers`:

| col_name | type | description |
|---|---|---|
| `game_id` | String | 10-character NBA game id. |
| `player_id` | Int64 | NBA player identifier (`PERSON_ID`). |
| `first_name` | String | Player's first name. |
| `last_name` | String | Player's last name. |
| `team_id` | Int64 | NBA team id of the player's team. |
| `team_city` | String | Team city or region, e.g. `Denver`. |
| `team_name` | String | Team nickname, e.g. `Nuggets`. |
| `team_abbreviation` | String | Team tricode, e.g. `DEN`. |
| `stat_category` | String | The stat the player led in, e.g. Points, Rebounds, Assists, 3PM. |
| `stat_value` | Float64 | The player's value of stat_category in the game. |
| `unit_type` | String | Unit of stat_value, e.g. int. |
| `summary` | String | One-sentence write-up. |

`spotlights`:

| col_name | type | description |
|---|---|---|
| `game_id` | String | 10-character NBA game id. |
| `module` | String | Spotlight module: gravity, leverage or defensive. |
| `side` | String | home or away: the team the spotlighted player plays for. |
| `team_id` | Int64 | NBA team id of the spotlighted player's team. |
| `player_id` | Int64 | NBA player id of the spotlighted player (the defender, on a defensive row). |
| `player_first_name` | String | Spotlighted player's first name. |
| `player_last_name` | String | Spotlighted player's last name. |
| `player_jersey` | String | Jersey number (gravity and leverage rows). |
| `player_position` | String | Position (gravity and leverage rows). |
| `summary` | String | Generated one-paragraph write-up of the spotlight. |
| `gravity_overall` | Float64 | Average Gravity in the game: defensive attention drawn beyond what NBA's model expects (gravity rows). |
| `gravity_on_ball_perimeter` | Float64 | Gravity drawn with the ball more than 20 feet from the basket. |
| `gravity_off_ball_perimeter` | Float64 | Gravity drawn without the ball more than 20 feet from the basket. |
| `gravity_on_ball_interior` | Float64 | Gravity drawn with the ball inside 20 feet. |
| `gravity_off_ball_interior` | Float64 | Gravity drawn without the ball inside 20 feet. |
| `gravity_frames_total` | Int64 | Tracking frames behind the player's gravity heat maps. |
| `gravity_frames_on_ball` | Int64 | Of gravity_frames_total, the frames with the ball. |
| `gravity_heat_maps` | String | JSON of the overall / onBall / offBall heat maps (grid, shape, extent, vmax) as the page ships them. |
| `leverage_overall` | Float64 | Total Leverage in the game (the page's write-up shows it times 10) (leverage rows). |
| `leverage_shooting` | Float64 | Leverage credited to shooting. |
| `leverage_creation` | Float64 | Leverage credited to creation: self-created shots, assists and potential assists. |
| `leverage_on_ball_defense` | Float64 | Leverage credited to on-ball defense. |
| `leverage_rebounding` | Float64 | Leverage credited to rebounding. |
| `leverage_turnovers` | Float64 | Leverage credited to turnovers (negative when they cost the team). |
| `matchup_player_id` | Int64 | NBA player id of the opponent the defender guarded (defensive rows). |
| `matchup_player_first_name` | String | Guarded opponent's first name. |
| `matchup_player_last_name` | String | Guarded opponent's last name. |
| `matchup_team_id` | Int64 | NBA team id of the guarded opponent. |
| `matchup_time` | String | Tracked matchup time of the defender on that opponent, M:SS. |
| `total_defense_time` | String | Defender's total tracked defensive time in the game, M:SS. |
| `matchup_player_points` | Int64 | Points the guarded opponent scored on field goals in the matchup. |
| `matchup_team_points` | Int64 | Points the opponent's team scored on field goals while the defender guarded that player. |
| `matchup_fgm` | Int64 | Opponent's field goals made in the matchup. |
| `matchup_fga` | Int64 | Opponent's field-goal attempts in the matchup. |
| `matchup_fg_pct` | Float64 | matchup_fgm / matchup_fga (0-1). |
| `matchup_fg3m` | Int64 | Opponent's three-pointers made in the matchup. |
| `matchup_fg3a` | Int64 | Opponent's three-point attempts in the matchup. |
| `matchup_fg3_pct` | Float64 | matchup_fg3m / matchup_fg3a (0-1). |
| `matchup_assists` | Int64 | Opponent's assists in the matchup. |

`top_sets`:

| col_name | type | description |
|---|---|---|
| `game_id` | String | 10-character NBA game id. |
| `side` | String | Which side of the game, `home` or `away`. |
| `team_id` | Int64 | NBA team identifier (`TEAM_ID`). |
| `team_abbreviation` | String | Team tricode, e.g. `DEN`. |
| `team_cluster_id` | Int64 | NBA's id of the team's play cluster (a set it runs). |
| `overall_cluster_size` | Int64 | Season to date: possessions that ran the set. The five outcome counts below need not sum to it (they overshoot by one on some pregame rows). |
| `overall_scoring_efficiency` | Float64 | Season to date: share of the set's possessions that ended in a made field goal. |
| `overall_shot_efficiency` | Float64 | Season to date: share of the set's possessions that ended in a shot. |
| `overall_shot_scoring_efficiency` | Float64 | Season to date: made field goals per shot out of the set. |
| `overall_2fgm` | Int64 | Season to date: possessions ending in a made two. |
| `overall_2fga` | Int64 | Season to date: possessions ending in a missed two (the feed's 2FGA counts misses only). |
| `overall_3fgm` | Int64 | Season to date: possessions ending in a made three. |
| `overall_3fga` | Int64 | Season to date: possessions ending in a missed three (misses only, like 2FGA). |
| `overall_no_shot` | Int64 | Season to date: possessions ending without a shot. |
| `game_cluster_size` | Int64 | This game: possessions that ran the set. Postgame only: on pregame rows it and `game_scoring_efficiency` repeat the season-to-date values and the other `game_*` columns are null. |
| `game_scoring_efficiency` | Float64 | This game (postgame; see `game_cluster_size`): share of the set's possessions that ended in a made field goal. |
| `game_shot_efficiency` | Float64 | This game (postgame; see `game_cluster_size`): share of the set's possessions that ended in a shot. |
| `game_shot_scoring_efficiency` | Float64 | This game (postgame; see `game_cluster_size`): made field goals per shot out of the set. |
| `game_2fgm` | Int64 | This game (postgame; see `game_cluster_size`): possessions ending in a made two. |
| `game_2fga` | Int64 | This game (postgame; see `game_cluster_size`): possessions ending in a missed two (the feed's 2FGA counts misses only). |
| `game_3fgm` | Int64 | This game (postgame; see `game_cluster_size`): possessions ending in a made three. |
| `game_3fga` | Int64 | This game (postgame; see `game_cluster_size`): possessions ending in a missed three (misses only, like 2FGA). |
| `game_no_shot` | Int64 | This game (postgame; see `game_cluster_size`): possessions ending without a shot. |
| `n_plays` | Int64 | Number of sample plays in plays. |
| `plays` | String | JSON list of sample plays in the cluster: ids, clock, end event and video renditions, as the page ships them. Postgame: plays from this game; pregame: season-to-date sample plays from earlier games (each play's `gameId` says which). |

`starters`:

| col_name | type | description |
|---|---|---|
| `game_id` | String | 10-character NBA game id. |
| `side` | String | Which side of the game, `home` or `away`. |
| `team_id` | Int64 | NBA team identifier (`TEAM_ID`). |
| `team_abbreviation` | String | Team tricode, e.g. `DEN`. |
| `player_id` | Int64 | NBA player identifier (`PERSON_ID`). |
| `first_name` | String | Player's first name. |
| `last_name` | String | Player's last name. |
| `name_i` | String | First initial and last name, e.g. P. Siakam. |
| `jersey_number` | String | Player's jersey number, as text. |
| `position` | String | Listed position, e.g. `G` or `F-C`. |
| `status` | String | Lineup status, e.g. Expected or Confirmed. |
| `games_played` | Int64 | Season games played before this game. |
| `points_per_game` | Float64 | Season points per game. |
| `rebounds_per_game` | Float64 | Season rebounds per game. |
| `assists_per_game` | Float64 | Season assists per game. |

`injuries`:

| col_name | type | description |
|---|---|---|
| `game_id` | String | 10-character NBA game id. |
| `side` | String | Which side of the game, `home` or `away`. |
| `team_id` | Int64 | NBA team identifier (`TEAM_ID`). |
| `team_abbreviation` | String | Team tricode, e.g. `DEN`. |
| `player_id` | Int64 | NBA player identifier (`PERSON_ID`). |
| `first_name` | String | Player's first name. |
| `last_name` | String | Player's last name. |
| `name_i` | String | First initial and last name, e.g. P. Siakam. |
| `jersey_number` | String | Player's jersey number, as text. |
| `position` | String | Listed position, e.g. `G` or `F-C`. |
| `status` | String | Injury status, e.g. OUT or GTD. |
| `reason` | String | Injury or absence reason. |

`players_to_watch`:

| col_name | type | description |
|---|---|---|
| `game_id` | String | 10-character NBA game id. |
| `side` | String | Which side of the game, `home` or `away`. |
| `team_id` | Int64 | NBA team identifier (`TEAM_ID`). |
| `team_abbreviation` | String | Team tricode, e.g. `DEN`. |
| `player_id` | Int64 | NBA player identifier (`PERSON_ID`). |
| `first_name` | String | Player's first name. |
| `last_name` | String | Player's last name. |
| `name_i` | String | First initial and last name, e.g. P. Siakam. |
| `jersey_number` | String | Player's jersey number, as text. |
| `position` | String | Listed position, e.g. `G` or `F-C`. |
| `headline` | String | Headline of the player's preview, e.g. per-game averages. |
| `summary` | String | Generated preview paragraph. |
| `fg_plus` | Float64 | Season FG% above expected (0-1 scale, e.g. 0.022 = 2.2 points). |
| `gravity` | Float64 | Season average Gravity. |
| `leverage` | Float64 | Season average Leverage on the page's x10 scale (the scale of `spotlights.leverage_overall` times 10). |

`team_matchup`:

| col_name | type | description |
|---|---|---|
| `game_id` | String | 10-character NBA game id. |
| `side` | String | Which side of the game, `home` or `away`. |
| `team_id` | Int64 | NBA team identifier (`TEAM_ID`). |
| `team_abbreviation` | String | Team tricode, e.g. `DEN`. |
| `stat_id` | String | Team stat, e.g. offensiveRating, effectiveFieldGoalPct, turnoversPer100. |
| `value` | Float64 | The team's season value of stat_id. |
| `rank` | Int64 | League rank of value (1 best; for a lower-is-better stat, the lowest). |

`team_leaders`:

| col_name | type | description |
|---|---|---|
| `game_id` | String | 10-character NBA game id. |
| `side` | String | Which side of the game, `home` or `away`. |
| `team_id` | Int64 | NBA team identifier (`TEAM_ID`). |
| `team_abbreviation` | String | Team tricode, e.g. `DEN`. |
| `stat_id` | String | Per-game stat the leaders are ranked on, e.g. pointsPerGame. |
| `team_value` | Float64 | The team's season per-game value of stat_id. |
| `rank` | Int64 | Player's rank on the team in stat_id, from 1. |
| `player_id` | Int64 | NBA player identifier (`PERSON_ID`). |
| `first_name` | String | Player's first name. |
| `last_name` | String | Player's last name. |
| `name_i` | String | First initial and last name, e.g. P. Siakam. |
| `jersey_number` | String | Player's jersey number, as text. |
| `position` | String | Listed position, e.g. `G` or `F-C`. |
| `value` | Float64 | Player's season value of stat_id. |

`keys_to_game`:

| col_name | type | description |
|---|---|---|
| `game_id` | String | 10-character NBA game id. |
| `side` | String | Which side of the game, `home` or `away`. |
| `team_id` | Int64 | NBA team identifier (`TEAM_ID`). |
| `team_abbreviation` | String | Team tricode, e.g. `DEN`. |
| `key_number` | Int64 | Order of the key within the team, from 1. |
| `headline` | String | Headline of the key. |
| `text` | String | Generated paragraph explaining the key. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | `game_id` is not one non-negative integer id of at most 10 digits (checked before any request), or the host answered HTTP 400 / 422. |
| `NoDataError` | The host answered HTTP 404. |
| `AssetFetchError` | The fetch failed: after the retries a transport error, a 408 / 429 / 500 / 502-504, or a 200 without a readable `__NEXT_DATA__` script; at once any other error status, such as a 403 (an Akamai block reads as 403). |
| `ImportError` | Curl_cffi is not installed (`pip install curl_cffi`). |

**Example**

```python
import polars as pl
from sportsdataverse.nba.nba_inside_the_game import nba_game_report

frames = nba_game_report("0022600300")
shots = frames["shots"]
print(shots.group_by("shooter_last_name").agg(pl.col("exp_fg_pct").mean()))

# The raw report, for a store

report = nba_game_report("0022600300", raw=True)
```

### nba_game_report_game_ids {#nba_game_report_game_ids}

`nba_game_report_game_ids(season: 'int', *, pregame: 'bool' = False) -> 'list[str]'`

The season's game ids worth a blueprint request, from stats.nba.com's schedule.

Reads `sportsdataverse.nba.nba_stats.nba_stats_scheduleleaguev2` (preseason, regular season
and NBA Cup games; stats.nba.com needs a residential connection) and keeps the finished games
(`game_status` 3) for postgame reports, or the scheduled ones (`game_status` 1) for pregame. A
pregame page is only served shortly before tip-off, so take the day's games (`game_date_est` in
`sportsdataverse.nba.nba_stats.nba_stats_scheduleleaguev2`) rather than the whole pregame list.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `season` | `int` |  | Season END year, 2027 (= 2026-27) or later. |
| `pregame` | `bool` | `False` | Return the games not yet played instead of the finished ones. |

**Returns**

The 10-character game ids, in schedule order.

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | `season` is before 2027; no earlier season has blueprint reports. |
| `AssetFetchError` | The schedule fetch failed (see `sportsdataverse.nba.nba_stats.nba_stats_scheduleleaguev2`). |
| `NoDataError` | The schedule request answered HTTP 404. |

**Example**

```python
from sportsdataverse.nba.nba_inside_the_game import nba_game_report_game_ids

ids = nba_game_report_game_ids(2027)
```

### nba_game_reports {#nba_game_reports}

`nba_game_reports(season: 'int | None' = None, *, game_ids: 'list[str | int] | None' = None, pregame: 'bool' = False, return_as_pandas: 'bool' = False, proxy: 'dict[str, str] | None' = None) -> 'dict[str, Any]'`

Fetch blueprint reports for many games and stack each frame (2026-27 onward).

One request per game, in order; a game without a report adds no rows. A failed fetch raises
(set `SDV_PY_NBA_STATS_RETRIES` for long runs). A raw capture that stores one file per game
should loop `nba_game_report` with `raw=True` over `nba_game_report_game_ids`
instead, so one failure does not cost the season.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `season` | `int \| None` | `None` | Season END year (2027 = 2026-27 or later). Used when `game_ids` is not given: the ids come from `nba_game_report_game_ids`. |
| `game_ids` | `list[str \| int] \| None` | `None` | The games to fetch; overrides `season`. |
| `pregame` | `bool` | `False` | Fetch pregame reports; needs `game_ids`, since a pregame page is only served shortly before tip-off and a season's unplayed games would be mostly empty requests. |
| `return_as_pandas` | `bool` | `False` | Return pandas DataFrames instead of polars. |
| `proxy` | `dict[str, str] \| None` | `None` | Optional proxy dict, as in `nba_game_report`. |

**Returns**

The same keys as `nba_game_report`, each frame stacked across the games.

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | Neither `season` nor `game_ids` was given, `pregame=True` without `game_ids`, `season` is before 2027, or a game id is malformed. |
| `NoDataError` | A game page answered HTTP 404. |
| `AssetFetchError` | A fetch failed after the retries (see `nba_game_report`). |
| `ImportError` | Curl_cffi is not installed (`pip install curl_cffi`). |

**Example**

```python
from sportsdataverse.nba.nba_inside_the_game import nba_game_reports

frames = nba_game_reports(game_ids=["0022600300", "0012600057"])
print(frames["shots"].height)

# A season so far (about 1,300 requests at the end of the season)

frames = nba_game_reports(2027)
```
