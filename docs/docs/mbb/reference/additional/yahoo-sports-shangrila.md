---
title: "Men's college basketball — additional Python functions — Yahoo Sports Shangrila"
sidebar_label: "Yahoo Sports Shangrila"
sidebar_position: 11
description: "Men's college basketball — additional Python functions — Yahoo Sports Shangrila — function reference in sdv-py, the SportsDataverse Python package."
---
# Men's college basketball — additional Python functions — Yahoo Sports Shangrila

### yahoo_mbb_pbp {#yahoo_mbb_pbp}

`yahoo_mbb_pbp(game_id: 'str', *, return_parsed: 'bool' = True, return_as_pandas: 'bool' = False, **kwargs: 'Any') -> 'pl.DataFrame | pd.DataFrame | dict[str, Any]'`

Yahoo men's college basketball play-by-play, one row per play, oldest first.

Yahoo leaves earlier versions of a play in its list, mostly fouls and turnovers. They are kept and
marked `is_repeat`: filter them out before counting anything.

From 2022-23 on, 88% to 99% of team totals match the box score, against 62% to 75% in earlier
seasons. Through November 2022 Yahoo names no assists or blocks, leaves many players as ids, and its score can
run out of order. Many games have no plays.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `game_id` | `str` |  | Dotted Yahoo game id (e.g. `"ncaab.g.202511150610"`). `load_mbb_schedule_crosswalk` has it by ESPN id. |
| `return_parsed` | `bool` | `True` | If `True` (default) read the plays into a DataFrame; if `False` return the raw JSON `dict`. |
| `return_as_pandas` | `bool` | `False` | If `True` return a pandas DataFrame; otherwise polars. Ignored when `return_parsed=False`. |

**Returns**

A polars DataFrame by default (pandas when `return_as_pandas=True`), with zero rows and the same columns when Yahoo has no plays for the game; the raw `playbookBoxscore` JSON `dict` when `return_parsed=False`.

| col_name | type | description |
|---|---|---|
| `game_id` | String | Dotted Yahoo game id ("ncaab.g.202511150610"). |
| `play_id` | Int64 | Yahoo's id of the play, unique within the game. In pro games since 2022-23 an id above 1,000,000 that doesn't end in 0 is a version entered live. |
| `play_number` | Int64 | Place of the row in Yahoo's list, oldest first, from 1. |
| `period` | Int64 | Period of the play; overtimes go on counting. |
| `clock` | String | Time left in the period as Yahoo writes it ("3:45", ":44.1"). |
| `clock_seconds` | Float64 | Time left in the period, in seconds. |
| `play_type` | String | Yahoo's play type: "SHOT" (free throws included), "REBOUND", "FOUL", "TURNOVER", "STEAL", "VIOLATION", "JUMPBALL", "SUBSTITUTION", "TIMEOUT" or "PERIOD". |
| `text` | String | Yahoo's description, with player names in place of its player ids. A player missing from the lineups keeps the id. |
| `is_repeat` | Boolean | True when another row is the same play, in its final or fuller version. Filter these rows out before counting. |
| `home_team_id` | String | Dotted Yahoo id of the home team ("ncaab.t.498"). |
| `away_team_id` | String | Dotted Yahoo id of the away team ("ncaab.t.498"). |
| `home_score` | Int64 | Home score after the play, as Yahoo sends it. |
| `away_score` | Int64 | Away score after the play, as Yahoo sends it. |
| `team_id` | String | Yahoo id of the team the play is charged to: the lineup player_id is in, else the team Yahoo files the play under, if any. On a steal it is the team that lost the ball. |
| `player_id` | String | Yahoo id of the player the play is about: the shooter, the rebounder, the player who fouled, the player who lost the ball, the player coming in on a substitution, or the first player named. Null for team plays. |
| `player_name` | String | Name of player_id. |
| `is_field_goal` | Boolean | True for a field goal attempt. |
| `is_free_throw` | Boolean | True for a free throw, including those whose text says "shot in the lane". |
| `is_made` | Boolean | True when the shot went in; null when the play is not a shot. |
| `shot_value` | Int64 | Points the shot is worth, made or missed (1, 2 or 3); null when the play is not a shot. |
| `shot_distance` | Int64 | Shot distance in feet, read from the text; null when the text gives none. |
| `assist_player_id` | String | Yahoo id of the player who assisted. |
| `assist_player_name` | String | Name of assist_player_id. |
| `block_player_id` | String | Yahoo id of the player who blocked the shot. He plays for the other team than team_id. |
| `block_player_name` | String | Name of block_player_id. |
| `rebound_type` | String | "offensive", "defensive", or "team" when Yahoo writes only "Team rebound". |
| `is_turnover` | Boolean | True when the row charges a turnover, steals included. |
| `turnover_type` | String | Kind of turnover as the text words it ("traveling", "bad pass", "offensive foul"); null for steals and when the text gives none. |
| `steal_player_id` | String | Yahoo id of the player who stole the ball. He plays for the other team than team_id. |
| `steal_player_name` | String | Name of steal_player_id. |
| `foul_type` | String | Kind of foul ("personal", "shooting", "offensive", "loose_ball", "technical", "flagrant_type_1"); null when the play is not a foul. |
| `is_technical` | Boolean | True for technical, delay of game and defensive three second fouls, which the box score does not count as personal fouls; null when the play is not a foul. |
| `fouled_player_id` | String | Yahoo id of the player who was fouled, where Yahoo names him. |
| `fouled_player_name` | String | Name of fouled_player_id. |
| `side_of_basket` | String | "left" or "right": the half of the floor Yahoo draws the shot on. |
| `sideline_offset` | Float64 | Shot place across the floor as a share of its width, as Yahoo sends it. |
| `baseline_offset` | Float64 | Shot place along the floor as a share of its length, as Yahoo sends it. |

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | Yahoo answered 404. |
| `AssetFetchError` | The fetch failed after retries, or the body was empty or unreadable. |

**Example**

```python
import polars as pl
from sportsdataverse.mbb import yahoo_mbb_pbp

plays = yahoo_mbb_pbp("ncaab.g.202511150610").filter(pl.col("is_repeat") == False)
fouls = plays.filter(pl.col("foul_type").is_not_null() & (pl.col("is_technical") == False))
fouls.group_by("player_name").len()
```
