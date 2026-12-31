---
title: "WNBA — WNBA Stats API (stats.wnba.com) — Other: playbyplayv2–videostatus"
sidebar_label: "Other: playbyplayv2–videostatus"
sidebar_position: 28
description: "WNBA — WNBA Stats API (stats.wnba.com) — Other: playbyplayv2–videostatus — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# WNBA — WNBA Stats API (stats.wnba.com) — Other: playbyplayv2–videostatus

## wnba_stats_playbyplayv2

Play by play v2.

**Endpoint URL:** `GET https://stats.wnba.com/stats/playbyplayv2`

**Valid URL:** [https://stats.wnba.com/stats/playbyplayv2?EndPeriod=0&GameID=1022200034&StartPeriod=0](https://stats.wnba.com/stats/playbyplayv2?EndPeriod=0&GameID=1022200034&StartPeriod=0)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `EndPeriod` | `end_period` |  |  | `Y` |  |
| `GameID` | `game_id` |  |  | `Y` |  |
| `StartPeriod` | `start_period` |  |  | `Y` |  |

### Returns {#wnba_stats_playbyplayv2-returns}

**`return_parsed=True`** (default) — A dict of DataFrames keyed by result-set name (`PlayByPlay`, `AvailableVideo`) (one table per documented key below); pass `return_as_pandas=True` for a dict of `pandas.DataFrame`s (same keys).

**PlayByPlay**

| col_name | type | description |
|---|---|---|
| `game_id` | String | Unique game identifier. |
| `eventnum` | Int64 | Sequential event number within the game's play-by-play feed. |
| `eventmsgtype` | Int64 | Numeric event type code (1 = made shot, 2 = missed shot, 3 = free throw, 4 = rebound, 5 = turnover, 6 = foul, ...). |
| `eventmsgactiontype` | Int64 | Numeric sub-type code refining eventmsgtype (e.g. the specific shot, foul, or turnover variety). |
| `period` | Int64 | Period of the game (1-4 quarters; 5+ for OT). |
| `wctimestring` | String | Wall-clock time of day when the event occurred. |
| `pctimestring` | String | Game clock remaining in the period when the event occurred (MM:SS). |
| `homedescription` | String | Text description of the event from the home team's perspective; empty when not a home-team action. |
| `neutraldescription` | String | Neutral text description of the event (e.g. period start/end); empty for team actions. |
| `visitordescription` | String | Text description of the event from the visiting team's perspective; empty when not a visitor action. |
| `score` | String | Final score. |
| `scoremargin` | String | Score margin after the event ('TIE' when tied); empty on non-scoring events. |
| `person1_type` | Int64 | Numeric code classifying the entity in the event's first participant slot (player1); 0 when no person or team is attached, as on period-start events. |
| `player1_id` | Int64 | V2 PBP primary player ID (e.g. shooter / fouler). |
| `player1_name` | String | V2 PBP primary player name. |
| `player1_team_id` | Int64 | Team ID of player1. |
| `player1_team_city` | String | Player1 team city. |
| `player1_team_nickname` | String | Player1 team nickname. |
| `player1_team_abbreviation` | String | Player1 team abbreviation. |
| `person2_type` | Int64 | Numeric code classifying the entity in the event's second participant slot (player2); 0 when the event has no second participant. |
| `player2_id` | Int64 | V2 PBP secondary player ID (e.g. assister / fouled-by). |
| `player2_name` | String | V2 PBP secondary player name. |
| `player2_team_id` | Int64 | Team ID of player2. |
| `player2_team_city` | String | Player2 team city. |
| `player2_team_nickname` | String | Player2 team nickname. |
| `player2_team_abbreviation` | String | Player2 team abbreviation. |
| `person3_type` | Int64 | Numeric code classifying the entity in the event's third participant slot (player3); 0 when the event has no third participant. |
| `player3_id` | Int64 | V2 PBP tertiary player ID (e.g. blocker). |
| `player3_name` | String | V2 PBP tertiary player name. |
| `player3_team_id` | Int64 | Team ID of player3. |
| `player3_team_city` | String | Player3 team city. |
| `player3_team_nickname` | String | Player3 team nickname. |
| `player3_team_abbreviation` | String | Player3 team abbreviation. |
| `video_available_flag` | Int64 | Video available flag. |

**AvailableVideo**

| col_name | type | description |
|---|---|---|
| `video_available_flag` | Int64 | Video available flag. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#wnba_stats_playbyplayv2-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |
| `ImportError` | `curl_cffi` is not installed -- stats.nba.com / stats.wnba.com block plain `requests`, so the transport needs it (`pip install curl_cffi` or `sportsdataverse[all]`). |

### Example {#wnba_stats_playbyplayv2-example}

```python
wnba_stats_playbyplayv2()
```

## wnba_stats_playbyplayv3

Play by play v3.

**Endpoint URL:** `GET https://stats.wnba.com/stats/playbyplayv3`

**Valid URL:** [https://stats.wnba.com/stats/playbyplayv3?EndPeriod=0&GameID=1022200034&StartPeriod=0](https://stats.wnba.com/stats/playbyplayv3?EndPeriod=0&GameID=1022200034&StartPeriod=0)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `EndPeriod` | `end_period` |  |  | `Y` |  |
| `GameID` | `game_id` |  |  | `Y` |  |
| `StartPeriod` | `start_period` |  |  | `Y` |  |

### Returns {#wnba_stats_playbyplayv3-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `game_id` | String | Ten-character stats API game id (e.g. "0022500100"), shared by every action in the game. |
| `video_available` | Int64 | 1 when the stats site has video of the action, else 0. |
| `action_number` | Int64 | Stats API action number of the event within the game; gaps mark actions the feed removed. |
| `clock` | String | Game clock remaining in the period as an ISO-8601 duration (e.g. PT11M42.00S). |
| `period` | Int64 | Period of the action (1-4 regulation, 5+ overtime). |
| `team_id` | Int64 | Stats API team id of the action's team; 0 for neutral actions. |
| `team_tricode` | String | Three-letter code of the action's team (e.g. GSW); empty for neutral actions. |
| `person_id` | Int64 | Stats API person id of the action's primary player; 0 for team and neutral actions. |
| `player_name` | String | Last name of the action's primary player; empty for team and neutral actions. |
| `player_name_i` | String | Initial-and-last-name form of the primary player (e.g. "S. Curry"). |
| `x_legacy` | Int64 | Shot x coordinate on the legacy stats court grid (tenths of a foot from the basket); 0 off shots. |
| `y_legacy` | Int64 | Shot y coordinate on the legacy stats court grid (tenths of a foot from the basket); 0 off shots. |
| `shot_distance` | Int64 | Shot distance in feet; 0 on non-shot actions. |
| `shot_result` | String | Made or Missed on a shot; empty otherwise. |
| `is_field_goal` | Int64 | 1 when the action is a field-goal attempt, else 0. |
| `score_home` | String | Home score after the action, as text; empty on non-scoring actions. |
| `score_away` | String | Visitor score after the action, as text; empty on non-scoring actions. |
| `points_total` | Int64 | Combined home + visitor score after the action (running game total). |
| `location` | String | Side of the action, h (home) or v (visitor); empty for neutral actions. |
| `description` | String | Text description of the action (e.g. "Curry 26' 3PT Jump Shot (3 PTS)"). |
| `action_type` | String | Action family (e.g. Made Shot, Missed Shot, Free Throw, Rebound, Turnover, Foul, Substitution, period). |
| `sub_type` | String | Action subtype (e.g. Jump Shot, Driving Layup, Personal, Bad Pass, start, end). |
| `shot_value` | Int64 | Points a field-goal attempt was worth (2 or 3); 0 on free throws and non-shot actions. |
| `action_id` | Int64 | Sequential id of the action in the feed's order (1-based); unlike action_number it has no gaps. |
| `assist_person_id` | Int64 | Stats API person id of the player who assisted a made shot; null on an unassisted shot, on other actions and where two teammates share the name the description gives. |
| `assist_player_name` | String | Name of the player who assisted a made shot, as the description writes it (e.g. "Collins" in "(Collins 1 AST)"); null when there is none. |
| `block_person_id` | Int64 | Stats API person id of the player who blocked a missed shot, from the block's own action. A block on a team heave names no player there, so its id comes from the name in the description. Null when there is no block and where that name fits no one player of the game. |
| `block_player_name` | String | Name of the player who blocked a missed shot; null when there is none. |
| `steal_person_id` | Int64 | Stats API person id of the player whose steal made a turnover, from the steal's own action; null when there is none. |
| `steal_player_name` | String | Name of the player whose steal made a turnover; null when there is none. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#wnba_stats_playbyplayv3-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |
| `ImportError` | `curl_cffi` is not installed -- stats.nba.com / stats.wnba.com block plain `requests`, so the transport needs it (`pip install curl_cffi` or `sportsdataverse[all]`). |

### Example {#wnba_stats_playbyplayv3-example}

```python
wnba_stats_playbyplayv3()
```

## wnba_stats_shotqualityleaders

Shot quality (shot difficulty) leaders, one row per qualified shooter; 2025 onward.

**Endpoint URL:** `GET https://stats.wnba.com/stats/shotqualityleaders`

**Valid URL:** [https://stats.wnba.com/stats/shotqualityleaders?LeagueID=10&Season=2025&SeasonType=Regular+Season&TeamID=0](https://stats.wnba.com/stats/shotqualityleaders?LeagueID=10&Season=2025&SeasonType=Regular+Season&TeamID=0)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `LeagueID` | `league_id` |  |  | `Y` |  |
| `Season` | `season` |  |  | `Y` | Season, a year, e.g. ``2025``. Defaults by a calendar cutoff, not by rows: the current year from June (before June the previous year); with ``Playoffs``, from October (so in September, the previous year). 2024 and earlier answer HTTP 500. |
| `SeasonType` | `season_type` |  |  | `Y` | Season type label, ``Regular Season`` (the default) or ``Playoffs``. |
| `TeamID` | `team_id_nullable` |  |  | `Y` | Team filter; ``0`` (the default) for every team. |

### Returns {#wnba_stats_shotqualityleaders-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | Unique player identifier (nba.com / wnba.com `PERSON_ID`). |
| `first_name` | String | Player's first name. |
| `last_name` | String | Player's last name. |
| `player_name` | String | Player's full name. |
| `jersey_num` | String | Player's jersey number. |
| `position` | String | Listed position (e.g. `G-F`). |
| `team_id` | Int64 | Unique team identifier of the player's team. |
| `team_city` | String | Team city or region (e.g. `Oklahoma City`; `Las Vegas` in the WNBA). |
| `team_name` | String | Team nickname (e.g. `Thunder`; `Aces` in the WNBA); the city is `team_city`. |
| `team_abbreviation` | String | Short team abbreviation (e.g. `OKC`; `LVA` in the WNBA). |
| `avgshotquality` | Float64 | Average shot quality of the player's field-goal attempts: nba.com's modeled make probability of each shot, 0-1. |
| `avgmadeshotquality` | Float64 | Average shot quality (modeled make probability, 0-1) of the player's made field goals. |
| `avgmissedshotquality` | Float64 | Average shot quality (modeled make probability, 0-1) of the player's missed field goals. |
| `minshotqualityonmake` | Float64 | Lowest shot quality (modeled make probability, 0-1) of any field goal the player made: their hardest make. |
| `avgshotquality2_pt` | Float64 | Average shot quality (modeled make probability, 0-1) of the player's two-point attempts. |
| `avgmadeshotquality2_pt` | Float64 | Average shot quality (modeled make probability, 0-1) of the player's made two-pointers. |
| `avgmissedshotquality2_pt` | Float64 | Average shot quality (modeled make probability, 0-1) of the player's missed two-pointers. |
| `avgshotquality3_pt` | Float64 | Average shot quality (modeled make probability, 0-1) of the player's three-point attempts. |
| `avgmadeshotquality3_pt` | Float64 | Average shot quality (modeled make probability, 0-1) of the player's made three-pointers. |
| `avgmissedshotquality3_pt` | Float64 | Average shot quality (modeled make probability, 0-1) of the player's missed three-pointers. |
| `fg2_m` | Int64 | Two-point field goals made. |
| `fg2_m_rank` | Int64 | Player's rank among the returned players on `fg2_m` (1 = the highest value), as nba.com ranks it. |
| `fg2_a` | Int64 | Two-point field goals attempted. |
| `fg2_a_rank` | Int64 | Player's rank among the returned players on `fg2_a` (1 = the highest value), as nba.com ranks it. |
| `fg3_m` | Int64 | Three-point field goals made. |
| `fg3_m_rank` | Int64 | Player's rank among the returned players on `fg3_m` (1 = the highest value), as nba.com ranks it. |
| `fg3_a` | Int64 | Three-point field goals attempted. |
| `fg3_a_rank` | Int64 | Player's rank among the returned players on `fg3_a` (1 = the highest value), as nba.com ranks it. |
| `fgm` | Int64 | Field goals made. |
| `fgm_rank` | Int64 | Player's rank among the returned players on `fgm` (1 = the highest value), as nba.com ranks it. |
| `fga` | Int64 | Field goals attempted. |
| `fga_rank` | Int64 | Player's rank among the returned players on `fga` (1 = the highest value), as nba.com ranks it. |
| `fgpct` | Float64 | Field-goal percentage (FGM / FGA), as a decimal. |
| `fgpctaboveexpected` | Float64 | Field-goal percentage minus the percentage the player's shot quality predicts, as a decimal (positive = made more than expected). |
| `fg3_pct` | Float64 | Three-point percentage (FG3M / FG3A), as a decimal. |
| `fg3_pctaboveexpected` | Float64 | Three-point percentage minus the percentage the shot quality of those threes predicts, as a decimal. |
| `avgdefensivehandheight` | Float64 | Average height of the closest defender's hand at the shot; nba.com does not publish the unit and it differs by league: NBA rows run about 75 to 95 (inches, by the size), WNBA rows about 6.5 (feet). |
| `avgdefenderballdistance` | Float64 | Average distance from the closest defender to the ball at the shot; nba.com does not publish the unit and it differs by league: NBA rows run about 27 to 50, WNBA rows about 3. |
| `avgshooterspeed` | Float64 | Average speed of the shooter at the shot (nba.com does not publish the unit); 2025-26 NBA rows run about 3 to 9. |
| `avgrotationdegrees` | Float64 | Average body rotation of the shooter at the shot, in degrees. Every 2025-26 NBA row reads 0.0; WNBA rows carry values. |
| `avgdefenderpressurescore` | Float64 | Average defender pressure score on the player's shots, nba.com's own composite (unpublished formula); 2025-26 NBA rows run about 0.77 to 0.88. |
| `avgshotquality_rank` | Int64 | Player's rank among the returned players on `avgshotquality` (1 = the highest value), as nba.com ranks it. |
| `avgmadeshotquality_rank` | Int64 | Player's rank among the returned players on `avgmadeshotquality` (1 = the highest value), as nba.com ranks it. |
| `avgmissedshotquality_rank` | Int64 | Player's rank among the returned players on `avgmissedshotquality` (1 = the highest value), as nba.com ranks it. |
| `minshotqualityonmake_rank` | Int64 | Player's rank among the returned players on `minshotqualityonmake` (1 = the lowest value), as nba.com ranks it. |
| `avgshotquality2_pt_rank` | Int64 | Player's rank among the returned players on `avgshotquality2_pt` (1 = the highest value), as nba.com ranks it. |
| `avgmadeshotquality2_pt_rank` | Int64 | Player's rank among the returned players on `avgmadeshotquality2_pt` (1 = the highest value), as nba.com ranks it. |
| `avgmissedshotquality2_pt_rank` | Int64 | Player's rank among the returned players on `avgmissedshotquality2_pt` (1 = the highest value), as nba.com ranks it. |
| `avgshotquality3_pt_rank` | Int64 | Player's rank among the returned players on `avgshotquality3_pt` (1 = the highest value), as nba.com ranks it. |
| `avgmadeshotquality3_pt_rank` | Int64 | Player's rank among the returned players on `avgmadeshotquality3_pt` (1 = the highest value), as nba.com ranks it. |
| `avgmissedshotquality3_pt_rank` | Int64 | Player's rank among the returned players on `avgmissedshotquality3_pt` (1 = the highest value), as nba.com ranks it. |
| `fgpct_rank` | Int64 | Player's rank among the returned players on `fgpct` (1 = the highest value), as nba.com ranks it. |
| `fgpctaboveexpected_rank` | Int64 | Player's rank among the returned players on `fgpctaboveexpected` (1 = the highest value), as nba.com ranks it. |
| `fg3_pct_rank` | Int64 | Player's rank among the returned players on `fg3_pct` (1 = the highest value), as nba.com ranks it. |
| `fg3_pctaboveexpected_rank` | Int64 | Player's rank among the returned players on `fg3_pctaboveexpected` (1 = the highest value), as nba.com ranks it. |
| `avgdefensivehandheight_rank` | Int64 | Player's rank among the returned players on `avgdefensivehandheight` (1 = the highest value), as nba.com ranks it. |
| `avgdefenderballdistance_rank` | Int64 | Player's rank among the returned players on `avgdefenderballdistance` (1 = the highest value), as nba.com ranks it. |
| `avgshooterspeed_rank` | Int64 | Player's rank among the returned players on `avgshooterspeed` (1 = the highest value), as nba.com ranks it. |
| `avgrotationdegrees_rank` | Int64 | Player's rank among the returned players on `avgrotationdegrees` (1 = the highest value), as nba.com ranks it. |
| `avgdefenderpressurescore_rank` | Int64 | Player's rank among the returned players on `avgdefenderpressurescore` (1 = the highest value), as nba.com ranks it. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#wnba_stats_shotqualityleaders-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |
| `ImportError` | `curl_cffi` is not installed -- stats.nba.com / stats.wnba.com block plain `requests`, so the transport needs it (`pip install curl_cffi` or `sportsdataverse[all]`). |

### Example {#wnba_stats_shotqualityleaders-example}

```python
wnba_stats_shotqualityleaders(league_id='10', season='2025')
```

## wnba_stats_videostatus

Video status.

**Endpoint URL:** `GET https://stats.wnba.com/stats/videostatus`

**Valid URL:** [https://stats.wnba.com/stats/videostatus?GameDate=2022-06-10&LeagueID=10](https://stats.wnba.com/stats/videostatus?GameDate=2022-06-10&LeagueID=10)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `GameDate` | `game_date` |  |  | `Y` |  |
| `LeagueID` | `league_id` |  |  | `Y` |  |

### Returns {#wnba_stats_videostatus-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `game_id` | String | Unique game identifier. |
| `game_date` | String | Game date (YYYY-MM-DD). |
| `visitor_team_id` | Int64 | Unique identifier for visitor team. |
| `visitor_team_city` | String | City name of the visiting team. |
| `visitor_team_name` | String | Nickname of the visiting team. |
| `visitor_team_abbreviation` | String | Abbreviation of the visiting team. |
| `home_team_id` | Int64 | Unique identifier for the home team. |
| `home_team_city` | String | Home team city / location. |
| `home_team_name` | String | Home team name. |
| `home_team_abbreviation` | String | Home team's three-letter tricode (e.g. 'PHI'). |
| `game_status` | Int64 | Game status label. |
| `game_status_text` | String | Game status display text (e.g. 'Final', '4:32 - 4th'). |
| `is_available` | Int64 | Flag indicating whether game video is available in the league's stats video system. |
| `pt_xyz_available` | Int64 | Pt xyz available. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#wnba_stats_videostatus-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |
| `ImportError` | `curl_cffi` is not installed -- stats.nba.com / stats.wnba.com block plain `requests`, so the transport needs it (`pip install curl_cffi` or `sportsdataverse[all]`). |

### Example {#wnba_stats_videostatus-example}

```python
wnba_stats_videostatus(league_id='10')
```
