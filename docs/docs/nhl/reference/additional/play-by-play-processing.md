---
title: "NHL — additional Python functions — Play-by-play processing"
sidebar_label: "Play-by-play processing"
sidebar_position: 7
description: "NHL — additional Python functions — Play-by-play processing — function reference in sdv-py, the SportsDataverse Python package."
---
# NHL — additional Python functions — Play-by-play processing

### nhl_game_pbp {#nhl_game_pbp}

`nhl_game_pbp(game_ids: 'int | Iterable[int]', *, include_shifts: 'bool' = False, xg_model: 'str | None' = None, players: 'pl.DataFrame | None' = None, model_dir: 'str | Path | None' = None, sleep_seconds: 'float' = 0.25, include_source_event_id: 'bool' = False, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Fetch NHL games from the league's feed, during or after play, with expected goals on the unblocked shots.

One request a game, then the conversion of `nhl_web_pbp_to_full` and the shot model. The result has the shape
of `load_nhl_pbp_full`, which has the same plays from the morning after a game. The values do not depend on
`include_shifts`: neither shot model reads who is on the ice.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `game_ids` | `int \| Iterable[int]` |  | One NHL game id or an iterable of them, such as 2026020001. |
| `include_shifts` | `bool` | `False` | Add the line changes and the players on the ice. One more request a game, or three where the league's shift chart is empty and its two time-on-ice reports are read instead. In a game in progress they run behind the plays (see `nhl_web_pbp_to_full`). fastRhockey's `nhl_game_pbp()` does this unless told not to. |
| `xg_model` | `str \| None` | `None` | `"v2"` is `nhl_shot_quality`, one model for every strength that also reads the shooter's position and shooting side. `"v1"` is `nhl_xg`, the model of fastRhockey, which leaves out a shot right after the start of a period or a delayed penalty. `None` is the package's default for the NHL, `"v2"`. |
| `players` | `DataFrame \| None` | `None` | `player_id`, `position_code` and `shoots_catches` for the second model, such as `load_nhl_rosters`. `None` loads that season's rosters: pass them when you call this over and over during a game. A player they do not list is scored as a shooter whose side is unknown. |
| `model_dir` | `str \| Path \| None` | `None` | A directory with the model files; `None` reads the `nhl_xg_models` release through its cache. |
| `sleep_seconds` | `float` | `0.25` | Pause between games, in seconds. |
| `include_source_event_id` | `bool` | `False` | Keep the NHL's positive integer eventId in an extra source_event_id column, null for line changes. Missing, malformed or repeated IDs within a game raise ValueError. Use game_id with source_event_id and keep event_id and event_idx as ordinal row keys. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

The columns of `nhl_web_pbp_to_full` and `xg`. `xg` is null on rows that are not unblocked shots, in the shootout, and on a shot whose location the feed does not have yet. A game that has not started gives no rows.

| col_name | type | description |
|---|---|---|
| `event_type` | String | Normalized event type: GOAL, SHOT, MISSED_SHOT, BLOCKED_SHOT, FACEOFF, HIT, GIVEAWAY, TAKEAWAY, PENALTY, DELAYED_PENALTY, FAILED_SHOT_ATTEMPT, STOP, PERIOD_START, PERIOD_END, SHOOTOUT_COMPLETE, GAME_END, and CHANGE for a line change. |
| `event` | String | Event description label. |
| `secondary_type` | String | The kind of shot (wrist, snap, tip-in), or of a penalty (tripping, hooking). |
| `event_team_abbr` | String | Team credited with the play. A blocked shot belongs to the blocker's team here; event_owner_team_id has the feed's own choice, the shooter's. |
| `event_team_type` | String | Whether the event team is home or away. |
| `description` | String | Full text description of the event. |
| `period` | Int64 | Period number. |
| `period_type` | String | REGULAR, OVERTIME or SHOOTOUT, from the feed. |
| `period_time` | String | Elapsed time in the period (MM:SS). |
| `period_seconds` | Int64 | Elapsed seconds in the period. |
| `period_seconds_remaining` | Int64 | Seconds remaining in the period. |
| `period_time_remaining` | String | Time remaining in the period (MM:SS). |
| `game_seconds` | Int64 | Elapsed seconds in the game. |
| `game_seconds_remaining` | Int64 | Seconds left in regulation; in overtime, seconds left in the period. A line change in overtime counts on below 0 instead. |
| `home_score` | Int64 | Home goals after the play. The goal a shootout's winner is credited with in the final is on no row. |
| `away_score` | Int64 | Away goals after the play. The goal a shootout's winner is credited with in the final is on no row. |
| `event_player_1_name` | String | Name of the primary event player. |
| `event_player_1_type` | String | Role of the primary event player. |
| `event_player_1_id` | Int64 | Player id of the primary event player. |
| `event_player_2_name` | String | Name of the secondary event player. |
| `event_player_2_type` | String | Role of the secondary event player. |
| `event_player_2_id` | Int64 | Player id of the secondary event player. |
| `event_player_3_name` | String | Name of the tertiary event player. |
| `event_player_3_type` | String | Role of the tertiary event player. |
| `event_player_3_id` | Int64 | Player ID of the tertiary event player. |
| `event_goalie_name` | String | Name of the goalie on the event. |
| `event_goalie_id` | Int64 | Player id of the goalie on the event. |
| `penalty_severity` | String | Severity of the penalty. |
| `penalty_minutes` | Int64 | Penalty minutes. |
| `strength_state` | String | Skaters of the play's team against the other team's, such as 5v4; home against away on a play of no team. |
| `strength_code` | String | EV, PP or SH from the side of the play's team; null beside a line change or the start or end of a period. |
| `strength` | String | Strength label (Even, Power Play, Shorthanded). |
| `empty_net` | Boolean | Whether the net was empty. |
| `extra_attacker` | Boolean | Whether an extra attacker was on the ice. |
| `x` | Int64 | Raw x-coordinate of the event. |
| `y` | Int64 | Raw y-coordinate of the event. |
| `x_fixed` | Int64 | Normalized x coordinate (home shoots right). |
| `y_fixed` | Int64 | Normalized y coordinate (home shoots right). |
| `shot_distance` | Float64 | Feet from a shot to the net it was taken at, also for a blocked shot. |
| `shot_angle` | Float64 | Degrees between a shot and the line straight out from the net it was taken at; over 90 from behind the net. |
| `home_skaters` | Int64 | Home skaters on the ice by the feed's situation code. A line change has the count of the play before it. |
| `away_skaters` | Int64 | Away skaters on the ice by the feed's situation code. A line change has the count of the play before it. |
| `home_on_1` | String | Name of home skater 1 on the ice. |
| `home_on_2` | String | Name of home skater 2 on the ice. |
| `home_on_3` | String | Name of home skater 3 on the ice. |
| `home_on_4` | String | Name of home skater 4 on the ice. |
| `home_on_5` | String | Name of home skater 5 on the ice. |
| `home_on_6` | String | Name of home skater 6 on the ice. |
| `home_on_7` | String | Name of home skater 7 on the ice. |
| `away_on_1` | String | Name of away skater 1 on the ice. |
| `away_on_2` | String | Name of away skater 2 on the ice. |
| `away_on_3` | String | Name of away skater 3 on the ice. |
| `away_on_4` | String | Name of away skater 4 on the ice. |
| `away_on_5` | String | Name of away skater 5 on the ice. |
| `away_on_6` | String | Name of away skater 6 on the ice. |
| `away_on_7` | String | Name of away skater 7 on the ice. |
| `home_goalie` | String | Name of the home goalie on the ice. |
| `away_goalie` | String | Name of the away goalie on the ice. |
| `num_on` | Int64 | Number of players coming on (line change). |
| `players_on` | String | Names of players coming on. |
| `num_off` | Int64 | Number of players going off (line change). |
| `players_off` | String | Names of players going off. |
| `game_id` | Int64 | NHL game id, such as 2026020001. |
| `season` | String | Season as the feed writes it, such as 20262027. |
| `season_type` | String | R for a regular-season game, P playoffs, PR preseason, A All-Star. |
| `home_abbr` | String | Home team abbreviation. |
| `away_abbr` | String | Away team abbreviation. |
| `event_idx` | Int64 | Number of the row within its game, from 0. It can change while the game is being played. |
| `event_id` | Int64 | The same number as event_idx, under the name the shot models join on. Not the feed's own event id. |
| `pptReplayUrl` | String | URL to the play replay, if available. |
| `away_goalie_in` | Int64 | Whether the away goalie is on the ice (1/0). |
| `home_goalie_in` | Int64 | Whether the home goalie is on the ice (1/0). |
| `reason` | String | Reason for the event (e.g. stoppage reason). |
| `secondaryReason` | String | Secondary reason for a stoppage. |
| `ids_on` | String | Player ids coming on. |
| `ids_off` | String | Player ids going off. |
| `home_on_1_id` | Int64 | Player id of home skater 1 on the ice. |
| `home_on_2_id` | Int64 | Player id of home skater 2 on the ice. |
| `home_on_3_id` | Int64 | Player id of home skater 3 on the ice. |
| `home_on_4_id` | Int64 | Player id of home skater 4 on the ice. |
| `home_on_5_id` | Int64 | Player id of home skater 5 on the ice. |
| `home_on_6_id` | Int64 | Player id of home skater 6 on the ice. |
| `home_on_7_id` | Int64 | Player id of home skater 7 on the ice. |
| `away_on_1_id` | Int64 | Player id of away skater 1 on the ice. |
| `away_on_2_id` | Int64 | Player id of away skater 2 on the ice. |
| `away_on_3_id` | Int64 | Player id of away skater 3 on the ice. |
| `away_on_4_id` | Int64 | Player id of away skater 4 on the ice. |
| `away_on_5_id` | Int64 | Player id of away skater 5 on the ice. |
| `away_on_6_id` | Int64 | Player id of away skater 6 on the ice. |
| `away_on_7_id` | Int64 | Player id of away skater 7 on the ice. |
| `home_goalie_id` | Int64 | Player ID of the home goalie on the ice. |
| `away_goalie_id` | Int64 | Player ID of the away goalie on the ice. |
| `game_date` | String | Game date. |
| `zone_code` | String | Zone of the play as the feed gives it: O, D or N from the side of event_owner_team_id. On a blocked shot it is the blocking team's zone. |
| `situation_code` | String | The feed's four digits: away goalie in net, away skaters, home skaters, home goalie in net (1551 is five on five). |
| `event_owner_team_id` | Int64 | NHL team id the feed gives the play to; on a blocked shot the shooter's team. |
| `home_team_id` | Int64 | Home team identifier. |
| `away_team_id` | Int64 | Away team identifier. |
| `home_team_defending_side` | String | Side of the rink the home team defends, left or right. The feed has it from 2019-20. |
| `winning_player_id` | Int64 | Player id of the faceoff's winner. |
| `losing_player_id` | Int64 | Player id of the faceoff's loser. |
| `penalty_type_code` | String | The feed's code of a penalty: MIN, MAJ, BEN, MIS, GAM, MAT or PS. |
| `shot_type` | String | Type of shot taken (e.g. wrist, snap, backhand). |
| `sort_order` | Int64 | The feed's own order of its plays; null on a line change. The league can number plays anew during a game. |
| `xg` | Float64 | Chance the shot scores. Null on rows that are not unblocked shots, in the shootout, and on a shot the feed has no location for yet. Model v1 also leaves out a shot right after the start of a period or a delayed penalty. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | `xg_model` is not `"v1"` or `"v2"`. |
| `NoDataError` | The feed has no such game. |
| `AssetFetchError` | A request failed after its retries. |

**Example**

```python
import polars as pl
from sportsdataverse.nhl import nhl_game_pbp
pbp = nhl_game_pbp(2026020001)
print(pbp.group_by("event_team_abbr").agg(pl.col("xg").sum()))

# Following a game, with the rosters loaded once

from sportsdataverse.nhl import load_nhl_rosters
rosters = load_nhl_rosters([2027])
pbp = nhl_game_pbp(2026020001, players=rosters)

# Pipeline next step (one line)

pbp.filter(pl.col("event_type") == "GOAL").select("period", "period_time", "description", "xg")
```

### nhl_microstat_pbp {#nhl_microstat_pbp}

`nhl_microstat_pbp(game_ids: 'int | Iterable[int]', *, sleep_seconds: 'float' = 0.25, require_final: 'bool' = True, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Fetch NHL games from api-web and return their plays in the microstat pbp contract.

One request per game to `api-web.nhle.com/v1/gamecenter/{game_id}/play-by-play`,
made one at a time with `sleep_seconds` between them, then converted by
`nhl_web_pbp_to_microstat`. The result is the input that
`nhl_expected_assists`, `nhl_faceoff_value`, `nhl_penalty_value` and
`nhl_zone_transitions` take. A failed request raises (see Raises) rather
than dropping the game, and with `require_final` so does a game that is
not final. A game whose feed holds no plays (or, with
`require_final=False`, one not yet started) contributes no rows.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `game_ids` | `int \| Iterable[int]` |  | One NHL game id or an iterable of them (e.g. 2023020001). A season's ids come from `load_nhl_schedules([season])["game_id"]`. |
| `sleep_seconds` | `float` | `0.25` | Pause between requests, in seconds. |
| `require_final` | `bool` | `True` | Refuse a game that is not final (see `nhl_web_pbp_to_microstat`). `False` keeps a partial game's plays. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per play across the games, in order of first appearance of each game ID. Same columns as `nhl_web_pbp_to_microstat`.

| col_name | type | description |
|---|---|---|
| `game_id` | String | NHL game id as a string (e.g. "2023020001"), from the payload's id. |
| `season` | Int64 | Season's end year (2024 for 2023-24), as the loaders and release tags use it. |
| `event_idx` | Int64 | 0-based position of the play within its game, in the feed's order. |
| `period` | Int64 | Period number. 1-3 are regulation and 4 is overtime; in the playoffs 5 and up are further overtimes, while a regular-season shootout is logged as period 5. |
| `time_in_period` | String | Clock time elapsed in the period, as "MM:SS". |
| `type_desc_key` | String | api-web event type (e.g. "faceoff", "shot-on-goal", "goal", "penalty", "giveaway"). |
| `event_owner_team_id` | String | NHL team id of the team the event belongs to (the faceoff winner's team, the shooting team, the penalized team). |
| `zone_code` | String | Zone of the event from the owning team's point of view, "O" (offensive), "D" (defensive) or "N" (neutral). |
| `x_coord` | Float64 | Rink x coordinate of the event in feet, -100 to 100, from the feed (not normalized for direction). |
| `y_coord` | Float64 | Rink y coordinate of the event in feet, -42.5 to 42.5. |
| `situation_code` | String | Four digits, away goalie in net (1/0), away skaters, home skaters, home goalie in net (e.g. "1551" at five on five). |
| `home_team_id` | String | NHL team id of the home team, from the payload's homeTeam.id. |
| `home_team_defending_side` | String | Side of the rink the home team defends in this period, "left" or "right". |
| `winning_player_id` | String | NHL player id of the faceoff winner. |
| `losing_player_id` | String | NHL player id of the faceoff loser. |
| `scoring_player_id` | String | NHL player id of the goal scorer. |
| `assist1_player_id` | String | NHL player id of the primary assister on a goal. |
| `assist2_player_id` | String | NHL player id of the secondary assister on a goal. |
| `shooting_player_id` | String | NHL player id of the shooter on a shot, missed shot or blocked shot. |
| `committed_player_id` | String | NHL player id of the player who committed the penalty. |
| `drawn_player_id` | String | NHL player id of the player who drew the penalty. |
| `penalty_type_code` | String | api-web penalty class code (e.g. "MIN" minor, "MAJ" major, "BEN" bench minor, "PS" penalty shot). |
| `shot_type` | String | Shot type the feed records (e.g. "wrist", "snap", "slap", "backhand", "tip-in"). |

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | Api-web answered 404 for a game id. |
| `AssetFetchError` | A request failed after retries (e.g. 429 or 5xx). |
| `ValueError` | With `require_final`, a game is not final. |

**Example**

```python
import polars as pl
from sportsdataverse.nhl import load_nhl_schedules
from sportsdataverse.nhl.nhl_microstat_pbp import nhl_microstat_pbp
from sportsdataverse.nhl.nhl_penalty_value import nhl_penalty_value

ids = load_nhl_schedules([2024]).filter(pl.col("game_type") == "R")["game_id"]
pbp = nhl_microstat_pbp(ids.to_list()[:10])
print(nhl_penalty_value(pbp).head())
```

### nhl_pbp_disk {#nhl_pbp_disk}

`nhl_pbp_disk(game_id: 'int | str', path_to_json: 'str | os.PathLike[str]') -> 'dict'`

Read a saved ESPN NHL play-by-play payload from disk.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `game_id` | `int \| str` |  | The ESPN game id; the file read is `{game_id}.json`. |
| `path_to_json` | `str \| PathLike[str]` |  | The directory holding the saved payloads. |

**Returns**

The payload exactly as saved (the raw ESPN summary JSON), ready for `helper_nhl_pbp`.

**Raises**

| Exception | Description |
|---|---|
| `FileNotFoundError` | There is no `{game_id}.json` in `path_to_json`. |
| `ValueError` | The file is invalid JSON or its root is not an object. |

### nhl_web_pbp_to_full {#nhl_web_pbp_to_full}

`nhl_web_pbp_to_full(payloads: 'Mapping[str, Any] | Iterable[Mapping[str, Any]]', shifts: 'Iterable[Mapping[str, Any]] | None' = None, *, include_source_event_id: 'bool' = False, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Convert raw api-web play-by-play payloads to the shape of `load_nhl_pbp_full`, without a request.

The result feeds `nhl_shot_quality`, `nhl_xg`, `nhl_shot_value` and `nhl_in_game_win_prob` as the released
play-by-play does. `nhl_game_pbp` fetches a game, converts it with this and adds the expected goals.

Plays stand in the order of the released files: by the clock, and within a second shots before goals, stoppages,
penalties, line changes and faceoffs. `sort_order` has the feed's own order.

The league corrects a game while it is played: plays are withdrawn, moved and numbered anew. No column names a play
for good, so replace the whole game at each read instead of adding the new rows.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `payloads` | `Mapping[str, Any] \| Iterable[Mapping[str, Any]]` |  | One payload of `nhl_web_pbp(game_id, return_parsed=False)`, or an iterable of them. |
| `shifts` | `Iterable[Mapping[str, Any]] \| None` | `None` | The rows (`"data"`) of the games' shift charts, from `nhl_stats_rest_shiftcharts(cayenneExp="gameId=...", return_parsed=False)`. With them the frame has a `CHANGE` row for each line change and the players on the ice at every play. A shift the chart lists twice counts once. The chart of a game in progress has only the shifts that are over: after the last play it covers, the players on the ice are null and line changes are left out. |
| `include_source_event_id` | `bool` | `False` | Keep the NHL's positive integer eventId in an extra source_event_id column, null for line changes. Missing, malformed or repeated IDs within a game raise ValueError. Use game_id with source_event_id and keep event_id and event_idx as ordinal row keys. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per play and line change, with the columns of `load_nhl_pbp_full` except `xg`, `home_win_prob` and `away_win_prob`. `event_idx` and `event_id` number the rows of a game from 0. Games without plays give no rows, and of two payloads of one game the later one counts.

| col_name | type | description |
|---|---|---|
| `event_type` | String | Normalized event type: GOAL, SHOT, MISSED_SHOT, BLOCKED_SHOT, FACEOFF, HIT, GIVEAWAY, TAKEAWAY, PENALTY, DELAYED_PENALTY, FAILED_SHOT_ATTEMPT, STOP, PERIOD_START, PERIOD_END, SHOOTOUT_COMPLETE, GAME_END, and CHANGE for a line change. |
| `event` | String | Event description label. |
| `secondary_type` | String | The kind of shot (wrist, snap, tip-in), or of a penalty (tripping, hooking). |
| `event_team_abbr` | String | Team credited with the play. A blocked shot belongs to the blocker's team here; event_owner_team_id has the feed's own choice, the shooter's. |
| `event_team_type` | String | Whether the event team is home or away. |
| `description` | String | Full text description of the event. |
| `period` | Int64 | Period number. |
| `period_type` | String | REGULAR, OVERTIME or SHOOTOUT, from the feed. |
| `period_time` | String | Elapsed time in the period (MM:SS). |
| `period_seconds` | Int64 | Elapsed seconds in the period. |
| `period_seconds_remaining` | Int64 | Seconds remaining in the period. |
| `period_time_remaining` | String | Time remaining in the period (MM:SS). |
| `game_seconds` | Int64 | Elapsed seconds in the game. |
| `game_seconds_remaining` | Int64 | Seconds left in regulation; in overtime, seconds left in the period. A line change in overtime counts on below 0 instead. |
| `home_score` | Int64 | Home goals after the play. The goal a shootout's winner is credited with in the final is on no row. |
| `away_score` | Int64 | Away goals after the play. The goal a shootout's winner is credited with in the final is on no row. |
| `event_player_1_name` | String | Name of the primary event player. |
| `event_player_1_type` | String | Role of the primary event player. |
| `event_player_1_id` | Int64 | Player id of the primary event player. |
| `event_player_2_name` | String | Name of the secondary event player. |
| `event_player_2_type` | String | Role of the secondary event player. |
| `event_player_2_id` | Int64 | Player id of the secondary event player. |
| `event_player_3_name` | String | Name of the tertiary event player. |
| `event_player_3_type` | String | Role of the tertiary event player. |
| `event_player_3_id` | Int64 | Player ID of the tertiary event player. |
| `event_goalie_name` | String | Name of the goalie on the event. |
| `event_goalie_id` | Int64 | Player id of the goalie on the event. |
| `penalty_severity` | String | Severity of the penalty. |
| `penalty_minutes` | Int64 | Penalty minutes. |
| `strength_state` | String | Skaters of the play's team against the other team's, such as 5v4; home against away on a play of no team. |
| `strength_code` | String | EV, PP or SH from the side of the play's team; null beside a line change or the start or end of a period. |
| `strength` | String | Strength label (Even, Power Play, Shorthanded). |
| `empty_net` | Boolean | Whether the net was empty. |
| `extra_attacker` | Boolean | Whether an extra attacker was on the ice. |
| `x` | Int64 | Raw x-coordinate of the event. |
| `y` | Int64 | Raw y-coordinate of the event. |
| `x_fixed` | Int64 | Normalized x coordinate (home shoots right). |
| `y_fixed` | Int64 | Normalized y coordinate (home shoots right). |
| `shot_distance` | Float64 | Feet from a shot to the net it was taken at, also for a blocked shot. |
| `shot_angle` | Float64 | Degrees between a shot and the line straight out from the net it was taken at; over 90 from behind the net. |
| `home_skaters` | Int64 | Home skaters on the ice by the feed's situation code. A line change has the count of the play before it. |
| `away_skaters` | Int64 | Away skaters on the ice by the feed's situation code. A line change has the count of the play before it. |
| `home_on_1` | String | Name of home skater 1 on the ice. |
| `home_on_2` | String | Name of home skater 2 on the ice. |
| `home_on_3` | String | Name of home skater 3 on the ice. |
| `home_on_4` | String | Name of home skater 4 on the ice. |
| `home_on_5` | String | Name of home skater 5 on the ice. |
| `home_on_6` | String | Name of home skater 6 on the ice. |
| `home_on_7` | String | Name of home skater 7 on the ice. |
| `away_on_1` | String | Name of away skater 1 on the ice. |
| `away_on_2` | String | Name of away skater 2 on the ice. |
| `away_on_3` | String | Name of away skater 3 on the ice. |
| `away_on_4` | String | Name of away skater 4 on the ice. |
| `away_on_5` | String | Name of away skater 5 on the ice. |
| `away_on_6` | String | Name of away skater 6 on the ice. |
| `away_on_7` | String | Name of away skater 7 on the ice. |
| `home_goalie` | String | Name of the home goalie on the ice. |
| `away_goalie` | String | Name of the away goalie on the ice. |
| `num_on` | Int64 | Number of players coming on (line change). |
| `players_on` | String | Names of players coming on. |
| `num_off` | Int64 | Number of players going off (line change). |
| `players_off` | String | Names of players going off. |
| `game_id` | Int64 | NHL game id, such as 2026020001. |
| `season` | String | Season as the feed writes it, such as 20262027. |
| `season_type` | String | R for a regular-season game, P playoffs, PR preseason, A All-Star. |
| `home_abbr` | String | Home team abbreviation. |
| `away_abbr` | String | Away team abbreviation. |
| `event_idx` | Int64 | Number of the row within its game, from 0. It can change while the game is being played. |
| `event_id` | Int64 | The same number as event_idx, under the name the shot models join on. Not the feed's own event id. |
| `pptReplayUrl` | String | URL to the play replay, if available. |
| `away_goalie_in` | Int64 | Whether the away goalie is on the ice (1/0). |
| `home_goalie_in` | Int64 | Whether the home goalie is on the ice (1/0). |
| `reason` | String | Reason for the event (e.g. stoppage reason). |
| `secondaryReason` | String | Secondary reason for a stoppage. |
| `ids_on` | String | Player ids coming on. |
| `ids_off` | String | Player ids going off. |
| `home_on_1_id` | Int64 | Player id of home skater 1 on the ice. |
| `home_on_2_id` | Int64 | Player id of home skater 2 on the ice. |
| `home_on_3_id` | Int64 | Player id of home skater 3 on the ice. |
| `home_on_4_id` | Int64 | Player id of home skater 4 on the ice. |
| `home_on_5_id` | Int64 | Player id of home skater 5 on the ice. |
| `home_on_6_id` | Int64 | Player id of home skater 6 on the ice. |
| `home_on_7_id` | Int64 | Player id of home skater 7 on the ice. |
| `away_on_1_id` | Int64 | Player id of away skater 1 on the ice. |
| `away_on_2_id` | Int64 | Player id of away skater 2 on the ice. |
| `away_on_3_id` | Int64 | Player id of away skater 3 on the ice. |
| `away_on_4_id` | Int64 | Player id of away skater 4 on the ice. |
| `away_on_5_id` | Int64 | Player id of away skater 5 on the ice. |
| `away_on_6_id` | Int64 | Player id of away skater 6 on the ice. |
| `away_on_7_id` | Int64 | Player id of away skater 7 on the ice. |
| `home_goalie_id` | Int64 | Player ID of the home goalie on the ice. |
| `away_goalie_id` | Int64 | Player ID of the away goalie on the ice. |
| `game_date` | String | Game date. |
| `zone_code` | String | Zone of the play as the feed gives it: O, D or N from the side of event_owner_team_id. On a blocked shot it is the blocking team's zone. |
| `situation_code` | String | The feed's four digits: away goalie in net, away skaters, home skaters, home goalie in net (1551 is five on five). |
| `event_owner_team_id` | Int64 | NHL team id the feed gives the play to; on a blocked shot the shooter's team. |
| `home_team_id` | Int64 | Home team identifier. |
| `away_team_id` | Int64 | Away team identifier. |
| `home_team_defending_side` | String | Side of the rink the home team defends, left or right. The feed has it from 2019-20. |
| `winning_player_id` | Int64 | Player id of the faceoff's winner. |
| `losing_player_id` | Int64 | Player id of the faceoff's loser. |
| `penalty_type_code` | String | The feed's code of a penalty: MIN, MAJ, BEN, MIS, GAM, MAT or PS. |
| `shot_type` | String | Type of shot taken (e.g. wrist, snap, backhand). |
| `sort_order` | Int64 | The feed's own order of its plays; null on a line change. The league can number plays anew during a game. |

**Example**

```python
from sportsdataverse.nhl import nhl_web_pbp, nhl_web_pbp_to_full
raw = nhl_web_pbp(2026020001, return_parsed=False)
pbp = nhl_web_pbp_to_full(raw)

# With the players on the ice

from sportsdataverse.nhl import nhl_stats_rest_shiftcharts
chart = nhl_stats_rest_shiftcharts(cayenneExp="gameId=2026020001", return_parsed=False)
pbp = nhl_web_pbp_to_full(raw, chart["data"])
```

### nhl_web_pbp_to_microstat {#nhl_web_pbp_to_microstat}

`nhl_web_pbp_to_microstat(payloads: 'Mapping[str, Any] | Iterable[Mapping[str, Any]]', *, require_final: 'bool' = True, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Convert raw api-web play-by-play payloads to the microstat pbp contract.

No network access: pass payloads already fetched with
`nhl_web_pbp(game_id, return_parsed=False)` (or read from disk). Plays
keep the feed's order, and `event_idx` numbers them from 0 within each
game. `game_id` and `home_team_id` come from the payload's `id` and
`homeTeam.id`. `game_id` is a string, as in the fitting corpus (the
schedule loaders carry it as an integer: cast before joining). The models'
constants were fitted on regular-season games; the converter does not
filter by game type, so choose the games you pass.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `payloads` | `Mapping[str, Any] \| Iterable[Mapping[str, Any]]` |  | One raw `gamecenter/{game_id}/play-by-play` JSON payload, or an iterable of them. |
| `require_final` | `bool` | `True` | Refuse a payload whose `gameState` is not `"FINAL"` or `"OFF"` (a game not started or still in progress would give no plays or only some). `False` converts whatever plays it holds. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per play, in the column order below. Zero payloads, or payloads with no plays, return a zero-row frame with this schema.

| col_name | type | description |
|---|---|---|
| `game_id` | String | NHL game id as a string (e.g. "2023020001"), from the payload's id. |
| `season` | Int64 | Season's end year (2024 for 2023-24), as the loaders and release tags use it. |
| `event_idx` | Int64 | 0-based position of the play within its game, in the feed's order. |
| `period` | Int64 | Period number. 1-3 are regulation and 4 is overtime; in the playoffs 5 and up are further overtimes, while a regular-season shootout is logged as period 5. |
| `time_in_period` | String | Clock time elapsed in the period, as "MM:SS". |
| `type_desc_key` | String | api-web event type (e.g. "faceoff", "shot-on-goal", "goal", "penalty", "giveaway"). |
| `event_owner_team_id` | String | NHL team id of the team the event belongs to (the faceoff winner's team, the shooting team, the penalized team). |
| `zone_code` | String | Zone of the event from the owning team's point of view, "O" (offensive), "D" (defensive) or "N" (neutral). |
| `x_coord` | Float64 | Rink x coordinate of the event in feet, -100 to 100, from the feed (not normalized for direction). |
| `y_coord` | Float64 | Rink y coordinate of the event in feet, -42.5 to 42.5. |
| `situation_code` | String | Four digits, away goalie in net (1/0), away skaters, home skaters, home goalie in net (e.g. "1551" at five on five). |
| `home_team_id` | String | NHL team id of the home team, from the payload's homeTeam.id. |
| `home_team_defending_side` | String | Side of the rink the home team defends in this period, "left" or "right". |
| `winning_player_id` | String | NHL player id of the faceoff winner. |
| `losing_player_id` | String | NHL player id of the faceoff loser. |
| `scoring_player_id` | String | NHL player id of the goal scorer. |
| `assist1_player_id` | String | NHL player id of the primary assister on a goal. |
| `assist2_player_id` | String | NHL player id of the secondary assister on a goal. |
| `shooting_player_id` | String | NHL player id of the shooter on a shot, missed shot or blocked shot. |
| `committed_player_id` | String | NHL player id of the player who committed the penalty. |
| `drawn_player_id` | String | NHL player id of the player who drew the penalty. |
| `penalty_type_code` | String | api-web penalty class code (e.g. "MIN" minor, "MAJ" major, "BEN" bench minor, "PS" penalty shot). |
| `shot_type` | String | Shot type the feed records (e.g. "wrist", "snap", "slap", "backhand", "tip-in"). |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | With `require_final`, a payload's game is not final; or a payload's `id` is not an integer, or two nonempty payloads share a game ID. |

**Example**

```python
import polars as pl
from sportsdataverse.nhl.nhl_api_web import nhl_web_pbp
from sportsdataverse.nhl.nhl_microstat_pbp import nhl_web_pbp_to_microstat

raw = nhl_web_pbp(2023020001, return_parsed=False)
pbp = nhl_web_pbp_to_microstat(raw)
print(pbp.filter(pl.col("type_desc_key") == "faceoff").head())
```
