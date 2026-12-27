---
title: "College baseball — additional Python functions — ESPN"
sidebar_label: "ESPN"
sidebar_position: 1
description: "College baseball — additional Python functions — ESPN — function reference in sdv-py, the SportsDataverse Python package."
---
# College baseball — additional Python functions — ESPN

### espn_college_baseball_game_all {#espn_college_baseball_game_all}

`espn_college_baseball_game_all(game_id: 'int | str', return_as_pandas: 'bool' = False, **kwargs: 'Any') -> 'dict[str, Any]'`

Pull one college baseball game's play-by-play, team box and player box from one ESPN request.

The baseballr table of the same name (`baseballr::espn_college_baseball_game_all`): a single
`summary` fetch, returned as the three frames `espn_college_baseball_pbp`,
`espn_college_baseball_team_box` and `espn_college_baseball_player_box` return.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `game_id` | `int \| str` |  | ESPN game (event) id, from `espn_college_baseball_scoreboard`. |
| `return_as_pandas` | `bool` | `False` | Return pandas frames instead of polars (pyarrow-backed columns, so the nullable ids stay integers). |

**Returns**

`"Plays"`, `"Team"` and `"Player"` frames, baseballr's list names. A part ESPN has no data for is a zero-row frame with its documented columns (baseballr gives `NULL`).

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | ESPN answered 404 for the game, or 400 saying it is not supported. |
| `ValueError` | ESPN rejected the request (any other HTTP 400, or 422). |
| `AssetFetchError` | The request failed (any other non-2xx answer, or a connection failure after retries). |

**Example**

```python
from sportsdataverse.baseball.college_baseball import espn_college_baseball_game_all
game = espn_college_baseball_game_all(game_id=401675653)
print(game["Plays"].shape, game["Team"].shape, game["Player"].shape)

# Pipeline next step (one line)

game["Player"].select("athlete_display_name", "stat_group", "h_ab")
```

### espn_college_baseball_game_player_box {#espn_college_baseball_game_player_box}

`espn_college_baseball_game_player_box(event_id: 'int | str', team_id: 'int | str', athlete_id: 'int | str', stat_type: 'int' = 0, return_as_pandas: 'bool' = False, **kwargs: 'Any') -> 'pl.DataFrame | pd.DataFrame'`

Pull every stat ESPN keeps for one player in one college baseball game, one row per stat.

The baseballr table of the same name (`baseballr::espn_college_baseball_game_player_box`), over ESPN's Core v2
route. `espn_college_baseball_player_box` has every player of the game in one request, with fewer stats.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `event_id` | `int \| str` |  | ESPN game (event) id, from `espn_college_baseball_scoreboard`. |
| `team_id` | `int \| str` |  | ESPN team id of one of the game's two teams. |
| `athlete_id` | `int \| str` |  | ESPN athlete id, from `espn_college_baseball_player_box`. |
| `stat_type` | `int` | `0` | ESPN statistics split; 0 is the game. |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars (pyarrow-backed columns, so the nullable ids stay integers). |

**Returns**

One row per stat, grouped by `category_name` (`"batting"`, `"pitching"`, `"fielding"`), the number in `value` and ESPN's text in `display_value`. Every id is `Int64`.

| col_name | type | description |
|---|---|---|
| `league` | String | ESPN league slug of the request: mlb or college-baseball. |
| `event_id` | Int64 | ESPN game (event) id. |
| `team_id` | Int64 | ESPN team id of the team asked for. |
| `athlete_id` | Int64 | ESPN athlete id of the player. |
| `stat_type` | Int32 | Statistics split asked for (stat_type); 0 is the game's own line. |
| `category_name` | String | Key of the stat's group: batting, pitching or fielding. |
| `category_display` | String | Display name of the stat's group, e.g. Batting. |
| `stat_name` | String | ESPN's key of the stat, e.g. hitByPitch. |
| `stat_abbrev` | String | Abbreviation of the stat, e.g. HBP. |
| `stat_display` | String | Display name of the stat, e.g. Hit By Pitch. |
| `value` | Float64 | The player's value of the stat in the game. |
| `display_value` | String | The same value as ESPN displays it, as text. |

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | ESPN answered 404 for the player and game, or 400 saying it is not supported. |
| `ValueError` | ESPN rejected the request (any other HTTP 400, or 422). |
| `AssetFetchError` | The request failed (any other non-2xx answer, or a connection failure after retries). |

**Example**

```python
from sportsdataverse.baseball.college_baseball import espn_college_baseball_game_player_box
box = espn_college_baseball_game_player_box(event_id=401675653, team_id=199, athlete_id=54809)
print(box.shape)

# Pipeline next step (one line)

box.filter(pl.col("category_name") == "batting").select("stat_display", "display_value")
```

### espn_college_baseball_game_team_records {#espn_college_baseball_game_team_records}

`espn_college_baseball_game_team_records(event_id: 'int | str', team_id: 'int | str', return_as_pandas: 'bool' = False, **kwargs: 'Any') -> 'pl.DataFrame | pd.DataFrame'`

Pull the win-loss records ESPN attaches to one team in one college baseball game.

The baseballr table of the same name (`baseballr::espn_college_baseball_game_team_records`), over ESPN's Core v2
route.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `event_id` | `int \| str` |  | ESPN game (event) id, from `espn_college_baseball_scoreboard`. |
| `team_id` | `int \| str` |  | ESPN team id of one of the game's two teams. |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars (pyarrow-backed columns, so the nullable ids stay integers). |

**Returns**

One row per record (ESPN keeps the overall one): its names, the `summary` (`"60-13"`) and the win percentage in `value`. Every id is `Int64`.

| col_name | type | description |
|---|---|---|
| `league` | String | ESPN league slug of the request: mlb or college-baseball. |
| `event_id` | Int64 | ESPN game (event) id. |
| `team_id` | Int64 | ESPN team id of the team asked for. |
| `record_id` | Int64 | ESPN's id of the record entry. |
| `name` | String | ESPN's name of the record, e.g. overall, Home or Road. |
| `abbreviation` | String | Abbreviation ESPN gives the record, when it has one. |
| `display_name` | String | Display name of the record, e.g. Record Year To Date. |
| `short_display_name` | String | Short display name of the record, e.g. YTD, HOME or AWAY. |
| `type` | String | Split the record covers: total, home or road. |
| `summary` | String | Win-loss record, e.g. 8-6. |
| `value` | Float64 | Winning percentage of the record, 0 to 1. |

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | ESPN answered 404 for the team and game, or 400 saying it is not supported. |
| `ValueError` | ESPN rejected the request (any other HTTP 400, or 422). |
| `AssetFetchError` | The request failed (any other non-2xx answer, or a connection failure after retries). |

**Example**

```python
from sportsdataverse.baseball.college_baseball import espn_college_baseball_game_team_records
records = espn_college_baseball_game_team_records(event_id=401675653, team_id=199)
print(records.shape)

# Pipeline next step (one line)

records.select("name", "summary", "value")
```

### espn_college_baseball_game_team_roster_entry {#espn_college_baseball_game_team_roster_entry}

`espn_college_baseball_game_team_roster_entry(event_id: 'int | str', team_id: 'int | str', athlete_id: 'int | str', return_as_pandas: 'bool' = False, **kwargs: 'Any') -> 'pl.DataFrame | pd.DataFrame'`

Pull one player's roster entry for one college baseball game: starter, active, period entered.

The baseballr table of the same name (`baseballr::espn_college_baseball_game_team_roster_entry`), over ESPN's
Core v2 route.
ESPN answered HTTP 500 for every college player tried in December 2026, which raises here;
baseballr reports it and returns nothing.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `event_id` | `int \| str` |  | ESPN game (event) id, from `espn_college_baseball_scoreboard`. |
| `team_id` | `int \| str` |  | ESPN team id of one of the game's two teams. |
| `athlete_id` | `int \| str` |  | ESPN athlete id, from `espn_college_baseball_player_box`. |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars (pyarrow-backed columns, so the nullable ids stay integers). |

**Returns**

One row: `active`, `starter`, `period` (the inning the player entered), `did_not_play` with its `reason`, `ejected`, `for_player_id` (the player replaced, 0 for a starter), the jersey and name, and ESPN's athlete and position links. A field ESPN does not send is null. Every id is `Int64`.

| col_name | type | description |
|---|---|---|
| `league` | String | ESPN league slug of the request: mlb or college-baseball. |
| `event_id` | Int64 | ESPN game (event) id. |
| `team_id` | Int64 | ESPN team id of the team asked for. |
| `athlete_id` | Int64 | ESPN athlete id asked for. |
| `player_id` | Int64 | ESPN id of the player on the roster entry (playerId). |
| `period` | Int32 | Inning ESPN lists for the entry (1 for a starter). |
| `active` | Boolean | True when ESPN lists the player as active for the game. |
| `starter` | Boolean | True when the player started the game. |
| `did_not_play` | Boolean | True when ESPN marks the player as not having played; null when it does not say. |
| `reason` | String | Reason ESPN gives for a player who did not play. |
| `ejected` | Boolean | True when the player was ejected; null when ESPN does not say. |
| `for_player_id` | Int64 | ESPN athlete id of the player this one replaced; 0 for a starter. |
| `jersey` | String | Jersey number on the roster entry, as text; often null. |
| `display_name` | String | Display name on the roster entry (a surname, e.g. Judge). |
| `athlete_ref` | String | ESPN Core v2 URL of the player's season page. |
| `position_ref` | String | ESPN Core v2 URL of the position the player held. |

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | ESPN answered 404 for the player and game, or 400 saying it is not supported. |
| `ValueError` | ESPN rejected the request (any other HTTP 400, or 422). |
| `AssetFetchError` | The request failed (any other non-2xx answer, or a connection failure after retries). |

**Example**

```python
from sportsdataverse.baseball.college_baseball import espn_college_baseball_game_team_roster_entry
entry = espn_college_baseball_game_team_roster_entry(event_id=401675653, team_id=199, athlete_id=54809)
print(entry.shape)

# Pipeline next step (one line)

entry.select("display_name", "starter", "period")
```

### espn_college_baseball_game_team_score {#espn_college_baseball_game_team_score}

`espn_college_baseball_game_team_score(event_id: 'int | str', team_id: 'int | str', return_as_pandas: 'bool' = False, **kwargs: 'Any') -> 'pl.DataFrame | pd.DataFrame'`

Pull one team's score in one college baseball game.

The baseballr table of the same name (`baseballr::espn_college_baseball_game_team_score`), over ESPN's Core v2
route.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `event_id` | `int \| str` |  | ESPN game (event) id, from `espn_college_baseball_scoreboard`. |
| `team_id` | `int \| str` |  | ESPN team id of one of the game's two teams. |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars (pyarrow-backed columns, so the nullable ids stay integers). |

**Returns**

One row: the score in `value` and `display_value`, `winner`, and the `source_id` and `source_description` of the feed ESPN took it from. Every id is `Int64`.

| col_name | type | description |
|---|---|---|
| `league` | String | ESPN league slug of the request: mlb or college-baseball. |
| `event_id` | Int64 | ESPN game (event) id. |
| `team_id` | Int64 | ESPN team id of the team asked for. |
| `value` | Float64 | Runs the team scored in the game. |
| `display_value` | String | The team's runs as ESPN displays them, as text. |
| `winner` | Boolean | True when the team won the game. |
| `source_id` | Int64 | ESPN's id of the source the score came from. |
| `source_description` | String | Name of the source the score came from, e.g. feed. |

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | ESPN answered 404 for the team and game, or 400 saying it is not supported. |
| `ValueError` | ESPN rejected the request (any other HTTP 400, or 422). |
| `AssetFetchError` | The request failed (any other non-2xx answer, or a connection failure after retries). |

**Example**

```python
from sportsdataverse.baseball.college_baseball import espn_college_baseball_game_team_score
score = espn_college_baseball_game_team_score(event_id=401675653, team_id=199)
print(score.shape)

# Pipeline next step (one line)

score.select("team_id", "value", "winner")
```

### espn_college_baseball_pbp {#espn_college_baseball_pbp}

`espn_college_baseball_pbp(game_id: 'int | str', return_as_pandas: 'bool' = False, **kwargs: 'Any') -> 'pl.DataFrame | pd.DataFrame'`

Pull one college baseball game's play-by-play from ESPN's `summary` endpoint.

The baseballr table of the same name (`baseballr::espn_college_baseball_pbp`): one row per
pitch and play event, with every play field ESPN sends flattened to a column, the home and
away teams and the game header. One request.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `game_id` | `int \| str` |  | ESPN game (event) id, from `espn_college_baseball_scoreboard`. |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars (pyarrow-backed columns, so the nullable ids stay integers). |

**Returns**

The columns of `sportsdataverse.mlb.espn_mlb_pbp`; ESPN sends fewer play fields for college games (no pitch velocity or pitch type, for one), so a college frame has fewer columns. A zero-row frame with the documented columns when ESPN keeps no plays for the game, as it does for many smaller games (baseballr returns `NULL` there).

| col_name | type | description |
|---|---|---|
| `id` | Int64 | ESPN play id: unique within the game, it orders the plays and joins alternative_play. |
| `sequence_number` | String | ESPN's sequence number of the play event in the game, as text. |
| `text` | String | ESPN's description of the play event, e.g. Strike 1 Looking or Goldschmidt singled to left. |
| `away_score` | Int32 | Away team's runs after the play event. |
| `home_score` | Int32 | Home team's runs after the play event. |
| `scoring_play` | Boolean | True when a run scored on the play event. |
| `score_value` | Int32 | Runs that scored on the play event. |
| `at_bat_id` | Int64 | ESPN id of the plate appearance the play event belongs to; every pitch of one at-bat shares it. |
| `summary_type` | String | ESPN's one-letter play summary code: P a pitch, A the start of an at-bat, I the start of an inning, S / N / C a play result; null on the end-of-at-bat and end-of-inning markers. |
| `outs` | Int32 | ESPN's outs value on the play event, as sent. Not a reliable running count, as it can fall within a half-inning. |
| `type` | List | Roles of the play's participants in ESPN's order (pitcher first, then batter, onFirst, onSecond, onThird); athlete_id_1 - athlete_id_5 are the first five of them. |
| `bat_order` | Int32 | Batting-order spot of the batter at the plate, 1-9. |
| `type_id` | Int64 | ESPN's id of the play-event type. |
| `type_text` | String | Play-event type as text, e.g. Strike Looking, Single, Start Inning. |
| `period_type` | String | Half of the inning: Top or Bottom. |
| `period_number` | Int32 | The inning (10 and up in extra innings). |
| `period_display_value` | String | Half-inning label, e.g. Top 1st or Bottom 12th. |
| `team_id` | Int64 | ESPN team id of the team at bat. |
| `pitch_count_balls` | Int32 | Balls in the count when the pitch was thrown. |
| `pitch_count_strikes` | Int32 | Strikes in the count when the pitch was thrown. |
| `result_count_balls` | Int32 | Balls in the count after the pitch. |
| `result_count_strikes` | Int32 | Strikes in the count after the pitch. |
| `bats_type` | String | Side the batter hit from: LEFT or RIGHT. |
| `bats_abbreviation` | String | Abbreviation of the side the batter hit from: L or R. |
| `bats_display_value` | String | Side the batter hit from, as displayed: Left or Right. |
| `on_first_athlete_id` | Int64 | ESPN athlete id of the runner on first base. |
| `on_second_athlete_id` | Int64 | ESPN athlete id of the runner on second base. |
| `alternative_type_id` | Int64 | ESPN's id of the event type of the alternative_play event. |
| `alternative_type_text` | String | Event type of the alternative_play event, as text. |
| `on_third_athlete_id` | Int64 | ESPN athlete id of the runner on third base. |
| `play_id` | Int64 | The play's ESPN id again (id), as baseballr carries it beside the participant ids. |
| `athlete_id_1` | Int64 | ESPN athlete id of the play's first participant: the pitcher. |
| `athlete_id_2` | Int64 | ESPN athlete id of the play's second participant: the batter, or a runner on a play with no batter listed. |
| `athlete_id_3` | Int64 | ESPN athlete id of the play's third participant, usually the first base runner listed (see type). |
| `athlete_id_4` | Int64 | ESPN athlete id of the play's fourth participant, usually the second base runner listed (see type). |
| `athlete_id_5` | Int64 | ESPN athlete id of the play's fifth participant, usually the third base runner listed (see type). |
| `home_team_id` | Int64 | ESPN team id of the home team. |
| `home_team_mascot` | String | Nickname of the home team, e.g. Cubs. |
| `home_team_name` | String | City or school of the home team, e.g. Chicago. |
| `home_team_abbrev` | String | Abbreviation of the home team, e.g. CHC. |
| `home_team_logo` | String | URL of the home team's logo. |
| `home_team_logo_dark` | String | URL of the home team's logo for dark backgrounds. |
| `home_team_full_name` | String | Full name of the home team, e.g. Chicago Cubs. |
| `home_team_color` | String | Primary color of the home team, hex without the leading #. |
| `home_team_alternate_color` | String | Alternate color of the home team, hex without the leading #. |
| `home_team_score` | Int32 | Runs of the home team in the game header, final once the game is over. |
| `home_team_winner` | Boolean | True when the home team won the game. |
| `home_team_record` | String | Overall win-loss record of the home team, as the summary header gives it (e.g. 34-37). |
| `away_team_id` | Int64 | ESPN team id of the away team. |
| `away_team_mascot` | String | Nickname of the away team, e.g. Cubs. |
| `away_team_name` | String | City or school of the away team, e.g. Chicago. |
| `away_team_abbrev` | String | Abbreviation of the away team, e.g. CHC. |
| `away_team_logo` | String | URL of the away team's logo. |
| `away_team_logo_dark` | String | URL of the away team's logo for dark backgrounds. |
| `away_team_full_name` | String | Full name of the away team, e.g. Chicago Cubs. |
| `away_team_color` | String | Primary color of the away team, hex without the leading #. |
| `away_team_alternate_color` | String | Alternate color of the away team, hex without the leading #. |
| `away_team_score` | Int32 | Runs of the away team in the game header, final once the game is over. |
| `away_team_winner` | Boolean | True when the away team won the game. |
| `away_team_record` | String | Overall win-loss record of the away team, as the summary header gives it (e.g. 34-37). |
| `game_id` | Int64 | ESPN game (event) id. |
| `season` | Int32 | Season (four-digit year) of the game, from the summary header. |
| `season_type` | Int32 | ESPN season type of the game: 1 preseason, 2 regular season, 3 postseason (MLB); ESPN files the college postseason under other types (the 2024 Men's College World Series final is 6). |
| `game_date` | Date | US/Eastern calendar date of the scheduled first pitch. |
| `game_date_time` | Datetime | Scheduled first pitch, US/Eastern. |
| `wallclock` | String | UTC time ESPN logged the play event, ISO 8601 text. |
| `at_bat_pitch_number` | Int32 | Pitch number within the at-bat. |
| `alternative_play` | String | ESPN play id of the related play event ESPN pairs with this one (the play result behind a pitch, or the reverse). |
| `type_abbreviation` | String | Play-event type abbreviation. |
| `pitch_coordinate_x` | Int32 | Horizontal position of the pitch in ESPN's strike-zone grid. |
| `pitch_coordinate_y` | Int32 | Vertical position of the pitch in ESPN's strike-zone grid. |
| `hit_coordinate_x` | Int32 | Horizontal position of the batted ball in ESPN's field grid. |
| `hit_coordinate_y` | Int32 | Vertical position of the batted ball in ESPN's field grid. |
| `alternative_type_abbreviation` | String | Event-type abbreviation of the alternative_play event. |
| `pitch_velocity` | Int32 | Pitch speed in miles per hour (MLB only). |
| `trajectory` | String | Batted-ball trajectory code on a ball in play (G ground ball, L line drive, F fly ball, P pop-up). |
| `type_type` | String | Play-event type slug, e.g. strike-looking, single, start-inning, play-result. |
| `type_alternative_text` | String | ESPN's alternative text for the play-event type. |
| `pitch_type_id` | Int64 | ESPN's id of the pitch type (MLB only). |
| `pitch_type_text` | String | Pitch type, e.g. Four-seam FB, Slider (MLB only). |
| `pitch_type_abbreviation` | String | Pitch type abbreviation, e.g. FF, SL (MLB only). |
| `alternative_type_alternative_text` | String | ESPN's alternative text for the alternative_play event's type. |
| `alternative_type_type` | String | Event-type slug of the alternative_play event, e.g. ball, strike-swinging. |

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | ESPN answered 404 for the game, or 400 saying it is not supported. |
| `ValueError` | ESPN rejected the request (any other HTTP 400, or 422). |
| `AssetFetchError` | The request failed (any other non-2xx answer, or a connection failure after retries). |

**Example**

```python
from sportsdataverse.baseball.college_baseball import espn_college_baseball_pbp
pbp = espn_college_baseball_pbp(game_id=401675653)
print(pbp.shape)

# Pipeline next step (one line)

import polars as pl
pbp.filter(pl.col("scoring_play") == True).select("period_display_value", "text")
```

### espn_college_baseball_player_box {#espn_college_baseball_player_box}

`espn_college_baseball_player_box(game_id: 'int | str', return_as_pandas: 'bool' = False, **kwargs: 'Any') -> 'pl.DataFrame | pd.DataFrame'`

Pull one college baseball game's player box score from ESPN's `summary` endpoint.

The baseballr table of the same name (`baseballr::espn_college_baseball_player_box`): one row
per athlete and side, batters then pitchers for the first team listed, then the second. One
request.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `game_id` | `int \| str` |  | ESPN game (event) id, from `espn_college_baseball_scoreboard`. |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars (pyarrow-backed columns, so the nullable ids stay integers). |

**Returns**

The columns of `sportsdataverse.mlb.espn_mlb_player_box`. A zero-row frame with those columns when ESPN lists no athletes for the game, as it does for many smaller games (baseballr returns `NULL` there).

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | ESPN game (event) id. |
| `season` | Int32 | Season (four-digit year) of the game, from the summary header. |
| `season_type` | Int32 | ESPN season type of the game: 1 preseason, 2 regular season, 3 postseason (MLB); ESPN files the college postseason under other types (the 2024 Men's College World Series final is 6). |
| `game_date` | Date | US/Eastern calendar date of the scheduled first pitch. |
| `game_date_time` | Datetime | Scheduled first pitch, US/Eastern. |
| `stat_group` | String | Which side of the box score the row reports: batting or pitching. A two-way player has one row for each. |
| `team_id` | Int64 | ESPN team id of the athlete's team. |
| `team_name` | String | Team nickname, e.g. Cardinals. |
| `team_abbreviation` | String | Team abbreviation, e.g. STL. |
| `team_display_name` | String | Full team name, e.g. St. Louis Cardinals. |
| `athlete_id` | Int64 | ESPN athlete id of the player the row reports. |
| `athlete_display_name` | String | Athlete's full name. |
| `athlete_short_name` | String | Athlete's short name, e.g. N. Arenado. |
| `athlete_position_name` | String | Position the athlete played in the game, e.g. Third Base or Pitcher. |
| `athlete_position_abbreviation` | String | Abbreviation of the position the athlete played, e.g. 3B or P. |
| `starter` | Boolean | True when the athlete started the game (on the batting side, was in the starting lineup). |
| `bat_order` | Int32 | Spot in the batting order, 1-9; a substitute takes the spot of the player they replaced. Null on pitching rows. |
| `active` | Boolean | ESPN's active flag for the athlete's box-score entry. |
| `h_ab` | String | Batting: hits and at-bats as text, e.g. 2-4. |
| `ab` | String | Batting: at-bats. |
| `r` | String | Runs: scored by the batter on a batting row, allowed by the pitcher on a pitching row. |
| `h` | String | Hits: by the batter on a batting row, allowed by the pitcher on a pitching row. |
| `rbi` | String | Batting: runs batted in. |
| `hr` | String | Home runs: hit by the batter on a batting row, allowed by the pitcher on a pitching row. |
| `bb` | String | Walks: drawn by the batter on a batting row, issued by the pitcher on a pitching row. |
| `k` | String | Strikeouts: by the batter on a batting row, by the pitcher on a pitching row. |
| `number_p` | String | Batting: pitches the batter saw (ESPN's #P). |
| `avg` | String | Batting: the batter's season batting average through the game, ESPN's display text (e.g. .286). |
| `obp` | String | Batting: the batter's season on-base percentage through the game. |
| `slg` | String | Batting: the batter's season slugging percentage through the game. |
| `ip` | String | Pitching: innings pitched, in ESPN's thirds notation (6.1 = six and one third). |
| `er` | String | Pitching: earned runs allowed. |
| `pc_st` | String | Pitching: pitches and strikes thrown, e.g. 95-58. |
| `era` | String | Pitching: the pitcher's season ERA through the game. |
| `pc` | String | Pitching: pitches thrown. |

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | ESPN answered 404 for the game, or 400 saying it is not supported. |
| `ValueError` | ESPN rejected the request (any other HTTP 400, or 422). |
| `AssetFetchError` | The request failed (any other non-2xx answer, or a connection failure after retries). |

**Example**

```python
from sportsdataverse.baseball.college_baseball import espn_college_baseball_player_box
player_box = espn_college_baseball_player_box(game_id=401675653)
print(player_box.shape)

# Pipeline next step (one line)

import polars as pl
player_box.filter(pl.col("stat_group") == "batting").select("athlete_display_name", "h_ab", "rbi")
```

### espn_college_baseball_season_ranking {#espn_college_baseball_season_ranking}

`espn_college_baseball_season_ranking(ranking_id: 'int | str', season: 'int | None' = None, return_as_pandas: 'bool' = False, **kwargs: 'Any') -> 'pl.DataFrame | pd.DataFrame'`

List the weekly editions of one college baseball ranking.

The baseballr table of the same name (`baseballr::espn_college_baseball_season_ranking`), over
ESPN's Core v2 route.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `ranking_id` | `int \| str` |  | ESPN ranking id, from `espn_college_baseball_season_rankings`. |
| `season` | `int \| None` | `None` | Season year, defaults to the most recent college baseball season. |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars (pyarrow-backed columns, so the nullable ids stay integers). |

**Returns**

One row per edition, with the `season_type` and `week` that `espn_college_baseball_week_ranking` takes. Every id is `Int64`. Zero rows with the documented columns when ESPN answers with none.

| col_name | type | description |
|---|---|---|
| `league` | String | ESPN league slug of the request: mlb or college-baseball. |
| `season` | Int64 | Season (four-digit year) asked for. |
| `ranking_id` | Int64 | ESPN's id of the ranking. |
| `name` | String | Name of the ranking, e.g. ESPN.com Power Rankings. |
| `short_name` | String | Short name of the ranking, e.g. Power Rankings. |
| `type` | String | ESPN's type of the ranking, e.g. power. |
| `season_type` | Int64 | ESPN season type of the edition: 2 for the regular season, 3 for the postseason. |
| `week` | Int64 | Week of the season type the edition is for. |
| `ref` | String | ESPN API link to the edition. |

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | ESPN answered 404, or 400 saying it is not supported. |
| `ValueError` | ESPN rejected the request (any other HTTP 400, or 422). |
| `AssetFetchError` | The request failed (any other non-2xx answer, or a connection failure after retries). |

**Example**

```python
from sportsdataverse.baseball.college_baseball import espn_college_baseball_season_ranking
editions = espn_college_baseball_season_ranking(ranking_id=10543, season=2025)
print(editions.shape)

# Pipeline next step (one line)

editions.select("season_type", "week")
```

### espn_college_baseball_season_rankings {#espn_college_baseball_season_rankings}

`espn_college_baseball_season_rankings(season: 'int | None' = None, return_as_pandas: 'bool' = False, **kwargs: 'Any') -> 'pl.DataFrame | pd.DataFrame'`

List the college baseball rankings ESPN keeps for one season.

The baseballr table of the same name (`baseballr::espn_college_baseball_season_rankings`),
over ESPN's Core v2 route.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `season` | `int \| None` | `None` | Season year, defaults to the most recent college baseball season. |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars (pyarrow-backed columns, so the nullable ids stay integers). |

**Returns**

One row per ranking: its `ranking_id` and link. Every id is `Int64`. Zero rows with the documented columns when ESPN answers with none.

| col_name | type | description |
|---|---|---|
| `league` | String | ESPN league slug of the request: mlb or college-baseball. |
| `season` | Int64 | Season (four-digit year) asked for. |
| `ranking_id` | Int64 | ESPN's id of the ranking. |
| `ref` | String | ESPN API link to the ranking. |

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | ESPN answered 404, or 400 saying it is not supported. |
| `ValueError` | ESPN rejected the request (any other HTTP 400, or 422). |
| `AssetFetchError` | The request failed (any other non-2xx answer, or a connection failure after retries). |

**Example**

```python
from sportsdataverse.baseball.college_baseball import espn_college_baseball_season_rankings
rankings = espn_college_baseball_season_rankings(season=2025)
print(rankings.shape)

# Pipeline next step (one line)

rankings["ranking_id"].to_list()
```

### espn_college_baseball_team_box {#espn_college_baseball_team_box}

`espn_college_baseball_team_box(game_id: 'int | str', return_as_pandas: 'bool' = False, **kwargs: 'Any') -> 'pl.DataFrame | pd.DataFrame'`

Pull one college baseball game's team box score from ESPN's `summary` endpoint.

The baseballr table of the same name (`baseballr::espn_college_baseball_team_box`): one row
per team with the game header, the team's identity, every batting, pitching and fielding stat
ESPN reports for the game, and the opponent's identity and score. One request.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `game_id` | `int \| str` |  | ESPN game (event) id, from `espn_college_baseball_scoreboard`. |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars (pyarrow-backed columns, so the nullable ids stay integers). |

**Returns**

Two rows, one per team, with the columns of `sportsdataverse.mlb.espn_mlb_team_box`. ESPN's college box carries fewer stats (about 70 `batting_*` / `pitching_*` / `fielding_*` columns) and none at all for many smaller games, which then have only the identity, score and opponent columns. A zero-row frame with the documented columns when ESPN has no box score for the game.

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | ESPN game (event) id. |
| `season` | Int32 | Season (four-digit year) of the game, from the summary header. |
| `season_type` | Int32 | ESPN season type of the game: 1 preseason, 2 regular season, 3 postseason (MLB); ESPN files the college postseason under other types (the 2024 Men's College World Series final is 6). |
| `game_date` | Date | US/Eastern calendar date of the scheduled first pitch. |
| `game_date_time` | Datetime | Scheduled first pitch, US/Eastern. |
| `team_id` | Int64 | ESPN team id of the team the row reports. |
| `team_uid` | String | ESPN universal team id (UID), e.g. s:1~l:10~t:24. |
| `team_slug` | String | URL slug of the team, e.g. st-louis-cardinals. |
| `team_location` | String | Team city or school, e.g. St. Louis. |
| `team_name` | String | Team nickname, e.g. Cardinals. |
| `team_abbreviation` | String | Team abbreviation, e.g. STL. |
| `team_display_name` | String | Full team name, e.g. St. Louis Cardinals. |
| `team_short_display_name` | String | Short team name, e.g. Cardinals. |
| `team_color` | String | Team primary color, hex without the leading #. |
| `team_alternate_color` | String | Team alternate color, hex without the leading #. |
| `team_logo` | String | URL of the team logo. |
| `batting_hit_by_pitch` | String | Team batting: Hit By Pitch (HBP). The number of times a player has been by a pitch. ESPN's display text. |
| `batting_strikeouts` | String | Team batting: Strikeouts (SO). The number of times a player strikes out. ESPN's display text. |
| `batting_rb_is` | String | Team batting: Runs Batted In (RBI). The number of runs scored by a batter's play. ESPN's display text. |
| `batting_sac_hits` | String | Team batting: Sacrifice Hit (SH). The number of sacrifice bunts that allow baserunners to advance. ESPN's display text. |
| `batting_hits` | String | Team batting: Hits (H). The number of hits. ESPN's display text. |
| `batting_stolen_bases` | String | Team batting: Stolen Bases (SB). The number of bases stolen. ESPN's display text. |
| `batting_walks` | String | Team batting: Walks (BB). The number of times a batter reaches base on four balls. ESPN's display text. |
| `batting_runs` | String | Team batting: Runs (R). The number of runs scored. ESPN's display text. |
| `batting_gid_ps` | String | Team batting: Ground Into Double Play (GIDP). The number of times a batter grounds into a double play. ESPN's display text. |
| `batting_sac_flies` | String | Team batting: Sacrifice Flies (SF). The number of fly outs on which a runner scored (a sacrifice fly). ESPN's display text. |
| `batting_at_bats` | String | Team batting: At Bats (AB). The number of times a batter comes up to bat not counting walks and sacrifices. ESPN's display text. |
| `batting_home_runs` | String | Team batting: Home Runs (HR). The number of hits that allowed the batter to round the bases and score without the aid of an error of the defense. ESPN's display text. |
| `batting_grand_slam_home_runs` | String | Team batting: Grand Slam Home Runs (GSHR). The number of hits that allowed the batter and 3 of their teammates to round the bases and score without the aid of an error of the defense. ESPN's display text. |
| `batting_runners_left_on_base` | String | Team batting: Runners Left On Base (LOB). The number runners remain on base after the batter makes an out at the plate. ESPN's display text. |
| `batting_triples` | String | Team batting: Triples (3B). The number of hits that result in the batter reaching 3rd base without the aid of an error. ESPN's display text. |
| `batting_doubles` | String | Team batting: Doubles (2B). The number of times that a batter reaches second base as the result of a hit without an error being committed. ESPN's display text. |
| `batting_caught_stealing` | String | Team batting: Caught Stealing (CS). The number of times that a baserunner attempts to steal a base but is thrown out. ESPN's display text. |
| `batting_pitches` | String | Team batting: Pitches (P). The number of pitches faced. ESPN's display text. |
| `batting_total_bases` | String | Team batting: Total Bases (TB). The number of bases calculated as 1 for a 1B, 2 for a 2B, 3 for a 3B and 4 for a HR. ESPN's display text. |
| `batting_extra_base_hits` | String | Team batting: Extra Base Hits (XBH). The number of hits that are greater than singles. ESPN's display text. |
| `batting_avg` | String | Team batting: Batting Average (AVG). The average number of times the batter reached successfully on base due to a hit: hits / atBats. ESPN's display text. |
| `batting_slug_avg` | String | Team batting: Slugging Percentage (SLG). Slugging percentage is a metric that is meant to measuring how many bases the hitter safely advances to after making contact with the ball: (totalBases / atBats). ESPN's display text. |
| `batting_on_base_pct` | String | Team batting: On Base Percentage (OBP): (hits + walks + hit by pitch) / (at bats + walks + hit by pitch + sacrifice flies). ESPN's display text. |
| `batting_bipa` | String | Team batting: Balls In Play Average (BIPA). The average of a batter when the ball is put in play or batting average without factoring at bats that result in a home run or a strikeout. ESPN's display text. |
| `batting_mlb_rating` | String | Team batting: MLB Rating (MLB). The MLB rating. ESPN's display text. |
| `pitching_saves` | String | Team pitching: Saves (SV). The number of times a pitcher enters and finishes the game without surrendering the lead in a save opportunity. ESPN's display text. |
| `pitching_strikeouts` | String | Team pitching: Strikeouts (K). The number of times the pitcher struck out a batter. ESPN's display text. |
| `pitching_sac_flies` | String | Team pitching: Sacrifice Flies (SF). The number of sacrifice flies surrendered. ESPN's display text. |
| `pitching_hits` | String | Team pitching: Hits (H). The number of hits surrendered by a pitcher. ESPN's display text. |
| `pitching_earned_runs` | String | Team pitching: Earned runs (ER). The number of earned runs surrendered by a pitcher. ESPN's display text. |
| `pitching_walks` | String | Team pitching: Walks (BB). The number of times a pitcher surrenders a base on balls. ESPN's display text. |
| `pitching_runs` | String | Team pitching: Runs (R). The number of runs allowed by a pitcher. ESPN's display text. |
| `pitching_stolen_bases` | String | Team pitching: Stolen Bases (SB). The number of times a pitcher allows a baserunner to steal a base. ESPN's display text. |
| `pitching_caught_stealing` | String | Team pitching: Caught Stealing (CS). The number of times a pitcher gets out a baserunner trying to steal a base. ESPN's display text. |
| `pitching_sac_bunts` | String | Team pitching: Sacrifice Bunts (SH). The number of times a sacrifce bunt is allowed by a pitcher. ESPN's display text. |
| `pitching_save_opportunities` | String | Team pitching: Save Opportunities (SVOP). The number of times a pitcher enters the game with a lead of fewer than 4 runs and pitches at least one inning; enters the game with the potentional tying run on base, at bat, or on deck; or pitches three or more innings with a lead. ESPN's display text. |
| `pitching_home_runs` | String | Team pitching: Home Runs (HR). The number of times a pitcher has allowed a home run. ESPN's display text. |
| `pitching_triples` | String | Team pitching: Triples (3B). The number of triples surrendered by the picher. ESPN's display text. |
| `pitching_doubles` | String | Team pitching: Doubles (2B). The number of doubles allowed by a pitcher. ESPN's display text. |
| `pitching_rb_is` | String | Team pitching: Runs Batted In (RBI). The number of runs scored due to the actions of the batter. ESPN's display text. |
| `pitching_third_innings` | String | Team pitching: Third Innings Pitched (TIP). The number of third innings pitched. ESPN's display text. |
| `pitching_pitches` | String | Team pitching: Pitches (P). The number of pitches a pitcher throws. ESPN's display text. |
| `pitching_at_bats` | String | Team pitching: At Bats (AB). The number of at bats. ESPN's display text. |
| `pitching_full_innings` | String | Team pitching: Full Innings (FI). The number of full innings pitched by a pitcher. ESPN's display text. |
| `pitching_part_innings` | String | Team pitching: Partial Innings (PI). The number of times a pitcher pitches a part of an inning. ESPN's display text. |
| `pitching_era` | String | Team pitching: Earned Run Average (ERA). The average number of runs a pitcher yields per 9 innings thrown. ESPN's display text. |
| `pitching_whip` | String | Team pitching: Walks Plus Hits Per Inning Pitched (WHIP). The number representing walks plus hits divided by innings pitched. ESPN's display text. |
| `pitching_opponent_avg` | String | Team pitching: Opponent Batting Average (OBA). The opponent's batting average for a pitcher. ESPN's display text. |
| `pitching_bipa` | String | Team pitching: Balls In Play Average (BIPA). The batter's batting average when facing the pitcher without taking into account home runs or strikeouts. ESPN's display text. |
| `pitching_total_bases` | String | Team pitching: Total Bases (TB). The number of bases allowed by a pitcher. ESPN's display text. |
| `pitching_pitch_count` | String | Team pitching: Pitch Count (PC). The number of pitches thrown. ESPN's display text. |
| `pitching_strikes` | String | Team pitching: Strikes (S). The number of strikes thrown. ESPN's display text. |
| `pitching_strike_pitch_ratio` | String | Team pitching: Strike To Pitch Ratio (S/P). The ratio of strikes thrown to pitches thrown. ESPN's display text. |
| `fielding_double_plays` | String | Team fielding: Double Plays (DP). The number of double plays a fielder has been a part of as either the assister or putouter. ESPN's display text. |
| `fielding_opportunities` | String | Team fielding: Opportunities (OPP). The number of opportunites. ESPN's display text. |
| `fielding_errors` | String | Team fielding: Errors (E). The number of times a fielder fails to make the play they are expected to make. ESPN's display text. |
| `fielding_passed_balls` | String | Team fielding: Passed Balls (PB). The number of times the ball is dropped or passes by the catcher. ESPN's display text. |
| `fielding_assists` | String | Team fielding: Assists (A). The number of times a fielder is involved in an out when the fielder is not the putouter. ESPN's display text. |
| `fielding_outfield_assists` | String | Team fielding: Outfield Assists (OA). The number of times an outfielder fielder is involved in an out when the fielder is not the putouter. ESPN's display text. |
| `fielding_pickoffs` | String | Team fielding: Pickoffs (PO). The number of times that a pitcher or catcher throws over and picks off a baserunner. ESPN's display text. |
| `fielding_putouts` | String | Team fielding: Putouts (PO). The number of times the fielder tags or forces the out of a baserunner. ESPN's display text. |
| `fielding_outs_on_field` | String | Team fielding: Outs On Field (OOF). The number of outs on field. ESPN's display text. |
| `fielding_triple_plays` | String | Team fielding: TP. The number of times that a fielder is involved in a triple play. ESPN's display text. |
| `fielding_balls_in_zone` | String | Team fielding: Balls In Zone (BIZ). The number of balls that were batted into a fielder's zone. ESPN's display text. |
| `fielding_outs_made` | String | Team fielding: Outs Made (OM). The number of outs made by a fielder. ESPN's display text. |
| `fielding_hits` | String | Team fielding: Hits (H). The number of hits surrendered. ESPN's display text. |
| `fielding_total_bases` | String | Team fielding: Total Bases (TB). The number of bases allowed. ESPN's display text. |
| `fielding_catcher_caught_stealing` | String | Team fielding: Caught Stealing (CS). The number of times a catcher throws a baserunner trying to steal a base. ESPN's display text. |
| `home_away` | String | Whether the team was the home or the away side (home / away). |
| `team_score` | Int32 | Runs the team scored in the game. |
| `team_winner` | Boolean | True when the team won the game. |
| `opponent_team_id` | Int64 | ESPN team id of the opponent. |
| `opponent_team_location` | String | Opponent city or school. |
| `opponent_team_name` | String | Opponent nickname. |
| `opponent_team_abbreviation` | String | Opponent abbreviation. |
| `opponent_team_display_name` | String | Full name of the opponent, e.g. Chicago Cubs. |
| `opponent_team_logo` | String | URL of the opponent's logo. |
| `opponent_team_color` | String | Opponent primary color, hex without the leading #. |
| `opponent_team_alternate_color` | String | Opponent alternate color, hex without the leading #. |
| `opponent_team_score` | Int32 | Runs the opponent scored in the game. |

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | ESPN answered 404 for the game, or 400 saying it is not supported. |
| `ValueError` | ESPN rejected the request (any other HTTP 400, or 422). |
| `AssetFetchError` | The request failed (any other non-2xx answer, or a connection failure after retries). |

**Example**

```python
from sportsdataverse.baseball.college_baseball import espn_college_baseball_team_box
team_box = espn_college_baseball_team_box(game_id=401675653)
print(team_box.shape)

# Pipeline next step (one line)

team_box.select("team_abbreviation", "batting_hits", "team_score", "team_winner")
```

### espn_college_baseball_team_record_detail {#espn_college_baseball_team_record_detail}

`espn_college_baseball_team_record_detail(team_id: 'int | str', season: 'int', record_id: 'int | str', season_type: 'int' = 2, return_as_pandas: 'bool' = False, **kwargs: 'Any') -> 'pl.DataFrame | pd.DataFrame'`

Pull every statistic of one college baseball team's record for one season.

The baseballr table of the same name (`baseballr::espn_college_baseball_team_record_detail`),
over ESPN's Core v2 route.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `team_id` | `int \| str` |  | ESPN team id, from `espn_college_baseball_teams`. |
| `season` | `int` |  | Season year. |
| `record_id` | `int \| str` |  | ESPN record id; 0 is the overall record. |
| `season_type` | `int` | `2` | 2 for the regular season, 3 for the postseason. |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars (pyarrow-backed columns, so the nullable ids stay integers). |

**Returns**

One row per statistic (wins, losses, streak, runs for and against, games behind, ...), with the record's `record_summary` on each. Every id is `Int64`. Zero rows with the documented columns when ESPN answers with none.

| col_name | type | description |
|---|---|---|
| `league` | String | ESPN league slug of the request: mlb or college-baseball. |
| `team_id` | Int64 | ESPN team id of the team asked for. |
| `season` | Int64 | Season (four-digit year) asked for. |
| `season_type` | Int64 | ESPN season type: 2 for the regular season, 3 for the postseason. |
| `record_id` | Int64 | ESPN's id of the record; 0 is the overall record. |
| `record_name` | String | ESPN's name of the record, e.g. overall. |
| `record_abbrev` | String | Abbreviation of the record, e.g. Total. |
| `record_display` | String | Display name of the record, e.g. Overall. |
| `record_type` | String | Split the record covers, e.g. total. |
| `record_summary` | String | Win-loss record, e.g. 94-68. |
| `stat_name` | String | ESPN's key of the statistic, e.g. gamesBehind. |
| `stat_abbrev` | String | Abbreviation of the statistic, e.g. GB. |
| `stat_display` | String | Name of the statistic, e.g. Games Behind. |
| `value` | Float64 | Value of the statistic. |
| `stat_display_value` | String | Value of the statistic as ESPN prints it. |

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | ESPN answered 404, or 400 saying it is not supported. |
| `ValueError` | ESPN rejected the request (any other HTTP 400, or 422). |
| `AssetFetchError` | The request failed (any other non-2xx answer, or a connection failure after retries). |

**Example**

```python
from sportsdataverse.baseball.college_baseball import espn_college_baseball_team_record_detail
record = espn_college_baseball_team_record_detail(team_id=199, season=2025, record_id=0)
print(record.shape)

# Pipeline next step (one line)

record.select("stat_name", "stat_display_value")
```

### espn_college_baseball_team_season_profile {#espn_college_baseball_team_season_profile}

`espn_college_baseball_team_season_profile(team_id: 'int | str', season: 'int | None' = None, return_as_pandas: 'bool' = False, **kwargs: 'Any') -> 'pl.DataFrame | pd.DataFrame'`

Pull one college baseball team as ESPN describes it for one season.

The baseballr table of the same name (`baseballr::espn_college_baseball_team_season_profile`),
over ESPN's Core v2 route.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `team_id` | `int \| str` |  | ESPN team id, from `espn_college_baseball_teams`. |
| `season` | `int \| None` | `None` | Season year, defaults to the most recent college baseball season. |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars (pyarrow-backed columns, so the nullable ids stay integers). |

**Returns**

One row: names, colors, logos and one `*_ref` link per resource ESPN keeps for the team. Every id is `Int64`. Zero rows with the documented columns when ESPN answers with none.

| col_name | type | description |
|---|---|---|
| `id` | Int64 | ESPN team id of the team asked for. |
| `guid` | String | ESPN's global id of the team, a UUID. |
| `uid` | String | ESPN's universal id of the team, e.g. s:1~l:10~t:10. |
| `slug` | String | ESPN's URL slug of the team, e.g. new-york-yankees. |
| `location` | String | City, state or school of the team, e.g. New York. |
| `name` | String | Nickname of the team, e.g. Yankees. |
| `nickname` | String | ESPN's nickname field, which can hold the location or school rather than the club name, e.g. Tennessee. |
| `abbreviation` | String | Abbreviation of the team, e.g. NYY. |
| `display_name` | String | Full name of the team, e.g. New York Yankees. |
| `short_display_name` | String | Short name of the team, e.g. Yankees. |
| `color` | String | Main team color, a hex code without the #. |
| `alternate_color` | String | Second team color, a hex code without the #. |
| `is_active` | Boolean | True when ESPN marks the team active. |
| `is_all_star` | Boolean | True for an all-star team. |
| `season` | Int64 | Season (four-digit year) asked for. |
| `logo` | String | URL of the team's logo. |
| `logo_dark` | String | URL of the team's logo for dark backgrounds. |
| `record_ref` | String | ESPN API link to the team's records; null when ESPN has none. |
| `venue_ref` | String | ESPN API link to the team's home park; null when ESPN has none. |
| `groups_ref` | String | ESPN API link to the team's division or conference; null when ESPN has none. |
| `ranks_ref` | String | ESPN API link to the team's rankings; null when ESPN has none. |
| `statistics_ref` | String | ESPN API link to the team's season statistics; null when ESPN has none. |
| `leaders_ref` | String | ESPN API link to the team's statistical leaders; null when ESPN has none. |
| `injuries_ref` | String | ESPN API link to the team's injuries; null when ESPN has none. |
| `notes_ref` | String | ESPN API link to the team's notes; null when ESPN has none. |
| `against_the_spread_records_ref` | String | ESPN API link to the team's records against the run line; null when ESPN has none. |
| `awards_ref` | String | ESPN API link to the team's awards; null when ESPN has none. |
| `franchise_ref` | String | ESPN API link to the franchise; null when ESPN has none. |
| `depth_charts_ref` | String | ESPN API link to the team's depth charts; null when ESPN has none. |
| `events_ref` | String | ESPN API link to the team's games; null when ESPN has none. |
| `transactions_ref` | String | ESPN API link to the team's transactions; null when ESPN has none. |
| `coaches_ref` | String | ESPN API link to the team's coaches; null when ESPN has none. |
| `athletes_ref` | String | ESPN API link to the team's athletes; null when ESPN has none. |
| `odds_records_ref` | String | ESPN API link to the team's betting records; null when ESPN has none. |
| `college_ref` | String | ESPN API link to the college; null when ESPN has none. |

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | ESPN answered 404, or 400 saying it is not supported. |
| `ValueError` | ESPN rejected the request (any other HTTP 400, or 422). |
| `AssetFetchError` | The request failed (any other non-2xx answer, or a connection failure after retries). |

**Example**

```python
from sportsdataverse.baseball.college_baseball import espn_college_baseball_team_season_profile
profile = espn_college_baseball_team_season_profile(team_id=199, season=2025)
print(profile.shape)

# Pipeline next step (one line)

profile.select("display_name", "color", "logo")
```

### espn_college_baseball_team_season_roster {#espn_college_baseball_team_season_roster}

`espn_college_baseball_team_season_roster(team_id: 'int | str', season: 'int | None' = None, return_as_pandas: 'bool' = False, **kwargs: 'Any') -> 'pl.DataFrame | pd.DataFrame'`

List the athletes ESPN keeps for one college baseball team in one season.

The baseballr table of the same name (`baseballr::espn_college_baseball_team_season_roster`),
over ESPN's Core v2 route.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `team_id` | `int \| str` |  | ESPN team id, from `espn_college_baseball_teams`. |
| `season` | `int \| None` | `None` | Season year, defaults to the most recent college baseball season. |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars (pyarrow-backed columns, so the nullable ids stay integers). |

**Returns**

One row per athlete: `athlete_id` and link, every page of ESPN's list. ESPN gives no names here. Every id is `Int64`. Zero rows with the documented columns when ESPN answers with none.

| col_name | type | description |
|---|---|---|
| `league` | String | ESPN league slug of the request: mlb or college-baseball. |
| `team_id` | Int64 | ESPN team id of the team asked for. |
| `season` | Int64 | Season (four-digit year) asked for. |
| `athlete_id` | Int64 | ESPN athlete id of the player. |
| `ref` | String | ESPN API link to the player's season. |

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | ESPN answered 404, or 400 saying it is not supported. |
| `ValueError` | ESPN rejected the request (any other HTTP 400, or 422). |
| `AssetFetchError` | The request failed (any other non-2xx answer, or a connection failure after retries). |

**Example**

```python
from sportsdataverse.baseball.college_baseball import espn_college_baseball_team_season_roster
roster = espn_college_baseball_team_season_roster(team_id=199, season=2025)
print(roster.shape)

# Pipeline next step (one line)

roster["athlete_id"].to_list()
```

### espn_college_baseball_team_season_statistics {#espn_college_baseball_team_season_statistics}

`espn_college_baseball_team_season_statistics(team_id: 'int | str', season: 'int | None' = None, season_type: 'int' = 2, return_as_pandas: 'bool' = False, **kwargs: 'Any') -> 'pl.DataFrame | pd.DataFrame'`

Pull one college baseball team's season statistics, one row per statistic.

The baseballr table of the same name
(`baseballr::espn_college_baseball_team_season_statistics`), over ESPN's Core v2 route.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `team_id` | `int \| str` |  | ESPN team id, from `espn_college_baseball_teams`. |
| `season` | `int \| None` | `None` | Season year, defaults to the most recent college baseball season. |
| `season_type` | `int` | `2` | 2 for the regular season, 3 for the postseason. |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars (pyarrow-backed columns, so the nullable ids stay integers). |

**Returns**

One row per batting, pitching and fielding statistic. ESPN gives no `rank` for college teams, and no statistics for many seasons (404). Every id is `Int64`. Zero rows with the documented columns when ESPN answers with none.

| col_name | type | description |
|---|---|---|
| `league` | String | ESPN league slug of the request: mlb or college-baseball. |
| `season` | Int64 | Season (four-digit year) asked for. |
| `season_type` | Int64 | ESPN season type: 2 for the regular season, 3 for the postseason. |
| `team_id` | Int64 | ESPN team id of the team asked for. |
| `category_name` | String | ESPN's key of the category: batting, pitching or fielding. |
| `category_display` | String | Name of the category: Batting, Pitching or Fielding. |
| `stat_name` | String | ESPN's key of the statistic, e.g. teamGamesPlayed. |
| `stat_abbrev` | String | Abbreviation of the statistic, e.g. G. |
| `stat_display` | String | Name of the statistic, e.g. Team Games Played. |
| `value` | Float64 | Value of the statistic. |
| `display_value` | String | Value of the statistic as ESPN prints it. |
| `rank` | Int64 | Rank of the team in the statistic; null where ESPN gives none. |
| `rank_display_value` | String | Rank of the team as ESPN prints it, e.g. Tied-1st. |

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | ESPN answered 404, or 400 saying it is not supported. |
| `ValueError` | ESPN rejected the request (any other HTTP 400, or 422). |
| `AssetFetchError` | The request failed (any other non-2xx answer, or a connection failure after retries). |

**Example**

```python
from sportsdataverse.baseball.college_baseball import espn_college_baseball_team_season_statistics
stats = espn_college_baseball_team_season_statistics(team_id=199, season=2016)
print(stats.shape)

# Pipeline next step (one line)

stats.select("category_name", "stat_name", "value", "rank")
```

### espn_college_baseball_teams {#espn_college_baseball_teams}

`espn_college_baseball_teams(return_as_pandas: 'bool' = False, **kwargs: 'Any') -> 'pl.DataFrame | pd.DataFrame'`

List every college baseball team in ESPN's directory.

The baseballr table of the same name (`baseballr::espn_college_baseball_teams`), over ESPN's
site route.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars (pyarrow-backed columns, so the nullable ids stay integers). |

**Returns**

One row per team: `team_id`, names, color and logos. ESPN's further logos are `logos_href_3`, `logos_href_4`, ... Every id is `Int64`. Zero rows with the documented columns when ESPN answers with none.

| col_name | type | description |
|---|---|---|
| `abbreviation` | String | Abbreviation of the team, e.g. TENN. |
| `color` | String | Main team color, a hex code without the #. |
| `display_name` | String | Full name of the team, e.g. Tennessee Volunteers. |
| `team_id` | Int64 | ESPN team id, the one the other college baseball functions take. |
| `team` | String | School name of the team, e.g. Tennessee. |
| `logo` | String | URL of the team's logo. |
| `logo_dark` | String | URL of the team's logo for dark backgrounds. |
| `mascot` | String | Nickname of the team, e.g. Volunteers. |
| `nickname` | String | ESPN's nickname field, which for a college is usually the school name. |
| `short_name` | String | Short name of the team, e.g. Tennessee. |

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | ESPN answered 404, or 400 saying it is not supported. |
| `ValueError` | ESPN rejected the request (any other HTTP 400, or 422). |
| `AssetFetchError` | The request failed (any other non-2xx answer, or a connection failure after retries). |

**Example**

```python
import polars as pl
from sportsdataverse.baseball.college_baseball import espn_college_baseball_teams
teams = espn_college_baseball_teams()
print(teams.shape)

# Pipeline next step (one line)

teams.filter(pl.col("team") == "LSU")["team_id"].item()
```

### espn_college_baseball_week_ranking {#espn_college_baseball_week_ranking}

`espn_college_baseball_week_ranking(ranking_id: 'int | str', week: 'int', season: 'int | None' = None, season_type: 'int' = 2, return_as_pandas: 'bool' = False, **kwargs: 'Any') -> 'pl.DataFrame | pd.DataFrame'`

Pull one weekly edition of one college baseball ranking: the teams in order.

The baseballr table of the same name (`baseballr::espn_college_baseball_week_ranking`), over
ESPN's Core v2 route.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `ranking_id` | `int \| str` |  | ESPN ranking id, from `espn_college_baseball_season_rankings`. |
| `week` | `int` |  | Week of the season type, from `espn_college_baseball_season_ranking`. |
| `season` | `int \| None` | `None` | Season year, defaults to the most recent college baseball season. |
| `season_type` | `int` | `2` | 2 for the regular season, 3 for the postseason. |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars (pyarrow-backed columns, so the nullable ids stay integers). |

**Returns**

One row per ranked team: `current` and `previous` rank, `points`, `first_place_votes`, `trend` and `record_summary`. Every id is `Int64`. Zero rows with the documented columns when ESPN answers with none.

| col_name | type | description |
|---|---|---|
| `league` | String | ESPN league slug of the request: mlb or college-baseball. |
| `season` | Int64 | Season (four-digit year) asked for. |
| `season_type` | Int64 | ESPN season type: 2 for the regular season, 3 for the postseason. |
| `week` | Int64 | Week of the season type asked for. |
| `ranking_id` | Int64 | ESPN's id of the ranking. |
| `name` | String | Name of the ranking, e.g. ESPN.com Power Rankings. |
| `short_name` | String | Short name of the ranking, e.g. Power Rankings. |
| `type` | String | ESPN's type of the ranking, e.g. power. |
| `headline` | String | Heading of the edition, e.g. 2013 ESPN.com Power Rankings: Week 5. |
| `date` | String | UTC date and time ESPN puts on the edition, ISO 8601 text. On an old edition it can be the day ESPN loaded it, not the week's. |
| `current` | Int64 | Rank of the team in this edition. |
| `previous` | Int64 | Rank of the team in the edition before. |
| `points` | Float64 | Points the voters gave the team; 0 in a ranking without votes. |
| `first_place_votes` | Int64 | First-place votes the team received; 0 in a ranking without votes. |
| `trend` | String | Places moved since the edition before, as ESPN's text, e.g. -1. |
| `record_summary` | String | Win-loss record of the team at the time, e.g. 15-9. |
| `team_id` | Int64 | ESPN team id of the ranked team. |
| `team_ref` | String | ESPN API link to the ranked team. |
| `last_updated` | String | UTC time ESPN last changed the edition, ISO 8601 text. |

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | ESPN answered 404, or 400 saying it is not supported. |
| `ValueError` | ESPN rejected the request (any other HTTP 400, or 422). |
| `AssetFetchError` | The request failed (any other non-2xx answer, or a connection failure after retries). |

**Example**

```python
from sportsdataverse.baseball.college_baseball import espn_college_baseball_week_ranking
poll = espn_college_baseball_week_ranking(ranking_id=10543, week=5, season=2025)
print(poll.shape)

# Pipeline next step (one line)

poll.select("current", "team_id", "record_summary")
```

### espn_college_baseball_week_rankings {#espn_college_baseball_week_rankings}

`espn_college_baseball_week_rankings(week: 'int', season: 'int | None' = None, season_type: 'int' = 2, return_as_pandas: 'bool' = False, **kwargs: 'Any') -> 'pl.DataFrame | pd.DataFrame'`

List the college baseball rankings ESPN keeps for one week.

The baseballr table of the same name (`baseballr::espn_college_baseball_week_rankings`), over
ESPN's Core v2 route.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `week` | `int` |  | Week of the season type, from `espn_college_baseball_season_ranking`. |
| `season` | `int \| None` | `None` | Season year, defaults to the most recent college baseball season. |
| `season_type` | `int` | `2` | 2 for the regular season, 3 for the postseason. |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars (pyarrow-backed columns, so the nullable ids stay integers). |

**Returns**

One row per ranking: its `ranking_id` and link. Every id is `Int64`. Zero rows with the documented columns when ESPN answers with none.

| col_name | type | description |
|---|---|---|
| `league` | String | ESPN league slug of the request: mlb or college-baseball. |
| `season` | Int64 | Season (four-digit year) asked for. |
| `season_type` | Int64 | ESPN season type: 2 for the regular season, 3 for the postseason. |
| `week` | Int64 | Week of the season type asked for. |
| `ranking_id` | Int64 | ESPN's id of the ranking. |
| `ref` | String | ESPN API link to the week's edition of the ranking. |

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | ESPN answered 404, or 400 saying it is not supported. |
| `ValueError` | ESPN rejected the request (any other HTTP 400, or 422). |
| `AssetFetchError` | The request failed (any other non-2xx answer, or a connection failure after retries). |

**Example**

```python
from sportsdataverse.baseball.college_baseball import espn_college_baseball_week_rankings
rankings = espn_college_baseball_week_rankings(week=5, season=2025)
print(rankings.shape)

# Pipeline next step (one line)

rankings["ranking_id"].to_list()
```
