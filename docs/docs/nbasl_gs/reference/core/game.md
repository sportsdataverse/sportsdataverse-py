---
title: "NBA Summer League (Golden State) — ESPN core API (v2) — Game: competition–play"
sidebar_label: "Game: competition–play"
sidebar_position: 1
description: "NBA Summer League (Golden State) — ESPN core API (v2) — Game: competition–play — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# NBA Summer League (Golden State) — ESPN core API (v2) — Game: competition–play

## espn_nbasl_gs_game_competition

Event competition.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/basketball/leagues/nba-summer-golden-state/events/{event_id}/competitions/{cid}`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/basketball/leagues/nba-summer-golden-state/events/401584793/competitions/401584793](https://sports.core.api.espn.com/v2/sports/basketball/leagues/nba-summer-golden-state/events/401584793/competitions/401584793)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `event_id` | `event_id` |  | `Y` |  | event_id path parameter. |
| `cid` | `cid` |  |  | `Y` | cid path parameter. |

### Returns {#espn_nbasl_gs_game_competition-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API resource for this competition (the event's competition record). |
| `attendance` | Int64 | Reported number of spectators at the game (e.g., 17341). |
| `boxscore_available` | Boolean | Whether a boxscore is available for the competition. |
| `bracket_available` | Boolean | Whether a tournament bracket is available for the competition. |
| `commentary_available` | Boolean | Whether text commentary is available for the competition. |
| `competitors` | String | JSON-encoded list of the competing teams, each with its id, uid, home/away designation, order, winner flag, and $ref links to its team, score, linescores, leaders, record, roster and statistics resources. |
| `conference_competition` | Boolean | Whether the game is played between teams in the same conference. |
| `conversation_available` | Boolean | Whether a fan conversation or chat feature is available for the competition. |
| `date` | String | Scheduled start date and time of the competition in UTC, ISO 8601 form (e.g., "2023-11-09T01:00Z"). |
| `division_competition` | Boolean | Whether the game is played between teams in the same division. |
| `gamecast_available` | Boolean | Whether the Gamecast live game tracker is available for the competition. |
| `guid` | String | Globally unique identifier (UUID) ESPN assigns to the competition. |
| `highlights_available` | Boolean | Whether video highlights are available for the competition. |
| `id` | Int64 | ESPN numeric identifier of the competition, which matches the event id (e.g., 401584793). |
| `lineup_available` | Boolean | Whether lineup information is available for the competition. |
| `links` | String | JSON-encoded list of web links for the competition, each with href, text, short text, language, relation types, and external and premium flags. |
| `live_available` | Boolean | Whether live coverage is available for the competition. |
| `necessary` | Boolean | ESPN flag indicating the competition is a necessary game. Its precise meaning is not documented. |
| `neutral_site` | Boolean | Whether the game is played at a neutral site rather than a team's home venue. |
| `notes` | String | JSON-encoded list of notes attached to the competition, such as special event headlines. |
| `on_watch_espn` | Boolean | Whether the game is available to watch on ESPN platforms. |
| `pickcenter_available` | Boolean | Whether betting odds and pick information (Pickcenter) are available for the competition. |
| `play_by_play_available` | Boolean | Whether play-by-play data is available for the competition. |
| `possession_arrow_available` | Boolean | Whether a possession arrow indicator is available for the competition. |
| `preview_available` | Boolean | Whether a game preview is available for the competition. |
| `recap_available` | Boolean | Whether a game recap is available for the competition. |
| `recent` | Boolean | ESPN flag indicating whether the competition is considered recent. |
| `series` | String | JSON-encoded list of series information for the matchup, including description, title, type, start date, summary (e.g., "MIL leads series 1-0"), total competitions, completion flag, competitor win/tie records, and linked events. |
| `shot_chart_available` | Boolean | Whether a shot chart is available for the competition. |
| `summary_available` | Boolean | Whether a game summary is available for the competition. |
| `tickets_available` | Boolean | Whether ticket information is available for the competition. |
| `time_valid` | Boolean | Whether the scheduled start time is confirmed as valid. |
| `timeouts_available` | Boolean | Whether timeout tracking data is available for the competition. |
| `uid` | String | ESPN universal identifier for the competition (e.g., "s:40~l:46~e:401584793~c:401584793"), encoding sport, league, event and competition. |
| `wallclock_available` | Boolean | Whether wall-clock time data is available for the competition. |
| `boxscore_source_description` | String | Description of the data source that supplies the boxscore (e.g., "scrubbed"). |
| `boxscore_source_id` | Int64 | Numeric identifier of the data source that supplies the boxscore. |
| `boxscore_source_state` | String | Coverage level of the boxscore data source (e.g., "full"). |
| `broadcasts_$ref` | String | URL of the ESPN Core API resource listing the broadcasts for this competition. |
| `details_$ref` | String | URL of the ESPN Core API resource with the play details for this competition. |
| `format_overtime_clock` | Float64 | Length of an overtime period in seconds (e.g., 300.0). |
| `format_overtime_display_name` | String | Display name for an overtime period unit (e.g., "Quarter"). |
| `format_overtime_slug` | String | Slug for the overtime period unit (e.g., "quarter"). |
| `format_regulation_clock` | Float64 | Length of a regulation period in seconds (e.g., 720.0). |
| `format_regulation_display_name` | String | Display name for a regulation period unit (e.g., "Quarter"). |
| `format_regulation_periods` | Int64 | Number of periods in regulation (e.g., 4). |
| `format_regulation_slug` | String | Slug for the regulation period unit (e.g., "quarter"). |
| `game_source_description` | String | Description of the data source for the game-level data (e.g., "basic/manual"). |
| `game_source_id` | Int64 | Numeric identifier of the data source for the game-level data. |
| `game_source_state` | String | Coverage level of the game data source (e.g., "basic"). |
| `linescore_source_description` | String | Description of the data source that supplies the linescores (e.g., "basic/manual"). |
| `linescore_source_id` | Int64 | Numeric identifier of the data source that supplies the linescores. |
| `linescore_source_state` | String | Coverage level of the linescore data source (e.g., "basic"). |
| `odds_$ref` | String | URL of the ESPN Core API resource with the betting odds for this competition. |
| `officials_$ref` | String | URL of the ESPN Core API resource listing the officials for this competition. |
| `play_by_play_source_description` | String | Description of the data source that supplies play-by-play data (e.g., "feed"). |
| `play_by_play_source_id` | Int64 | Numeric identifier of the data source that supplies play-by-play data. |
| `play_by_play_source_state` | String | Coverage level of the play-by-play data source (e.g., "full"). |
| `power_indexes_$ref` | String | URL of the ESPN Core API resource with the power index ratings for this competition. |
| `predictor_$ref` | String | URL of the ESPN Core API resource with the matchup predictor for this competition. |
| `probabilities_$ref` | String | URL of the ESPN Core API resource with the win probabilities for this competition. |
| `relevancy_$ref` | String | URL of the ESPN Core API resource with the relevancy data for this competition. |
| `situation_$ref` | String | URL of the ESPN Core API resource with the current game situation for this competition. |
| `stats_source_description` | String | Description of the data source that supplies statistics (e.g., "scrubbed"). |
| `stats_source_id` | Int64 | Numeric identifier of the data source that supplies statistics. |
| `stats_source_state` | String | Coverage level of the statistics data source (e.g., "full"). |
| `status_$ref` | String | URL of the ESPN Core API resource with the status (clock, period, completion state) of this competition. |
| `type_abbreviation` | String | Abbreviation of the competition type (e.g., "STD"). |
| `type_id` | Int64 | Numeric identifier of the competition type (e.g., 1 for standard). |
| `type_slug` | String | Slug of the competition type (e.g., "standard"). |
| `type_text` | String | Display label of the competition type (e.g., "Standard"). |
| `type_type` | String | Type code of the competition (e.g., "standard"). |
| `venue_$ref` | String | URL of the ESPN Core API resource for the venue hosting this competition. |
| `venue_address_city` | String | City where the venue is located (e.g., "Milwaukee"). |
| `venue_address_state` | String | State or region abbreviation where the venue is located (e.g., "WI"). |
| `venue_full_name` | String | Full name of the venue (e.g., "Fiserv Forum"). |
| `venue_grass` | Boolean | Whether the venue's playing surface is natural grass. |
| `venue_guid` | String | Globally unique identifier (UUID) ESPN assigns to the venue. |
| `venue_id` | Int64 | ESPN numeric identifier of the venue (e.g., 5777). |
| `venue_images` | String | JSON-encoded list of venue images, each with its URL, alt text, width, height, and relation. |
| `venue_indoor` | Boolean | Whether the venue is an indoor facility. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_nbasl_gs_game_competition-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_nbasl_gs_game_competition-example}

```python
espn_nbasl_gs_game_competition(event_id='401584793')
```

## espn_nbasl_gs_game_teams

Event competitors.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/basketball/leagues/nba-summer-golden-state/events/{event_id}/competitions/{cid}/competitors`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/basketball/leagues/nba-summer-golden-state/events/401584793/competitions/401584793/competitors](https://sports.core.api.espn.com/v2/sports/basketball/leagues/nba-summer-golden-state/events/401584793/competitions/401584793/competitors)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `event_id` | `event_id` |  | `Y` |  | event_id path parameter. |
| `cid` | `cid` |  |  | `Y` | cid path parameter. |

### Returns {#espn_nbasl_gs_game_teams-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API event competitor resource for this team in the event's competition. |
| `home_away` | String | Whether the competitor is the home or away side in this event ("home" or "away"). |
| `id` | Int64 | ESPN team identifier for the competitor, the same id used in the team resource (e.g., 15). |
| `order` | Int64 | Zero-based display order of the competitor within the event; the home team is typically 0 and the away team 1. |
| `type` | String | Kind of competitor entity, e.g. "team". |
| `uid` | String | ESPN universal identifier for the competitor team, composed of sport, league and team ids (e.g., "s:40~l:46~t:15"). |
| `winner` | Boolean | Whether this competitor won the event (true for the winner, false for the loser). |
| `leaders_$ref` | String | URL of the ESPN Core API resource listing this competitor's statistical leaders for the event. |
| `linescores_$ref` | String | URL of the ESPN Core API resource with this competitor's per-period line scores for the event. |
| `record_$ref` | String | URL of the ESPN Core API resource with this competitor's win-loss record in the event. |
| `roster_$ref` | String | URL of the ESPN Core API resource listing the players on this competitor's roster for the event. |
| `score_$ref` | String | URL of the ESPN Core API resource holding this competitor's final score for the event. |
| `statistics_$ref` | String | URL of the ESPN Core API resource with this competitor's team statistics for the event. |
| `team_$ref` | String | URL of the ESPN Core API team resource for this competitor in the given season. |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_nbasl_gs_game_teams-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_nbasl_gs_game_teams-example}

```python
espn_nbasl_gs_game_teams(event_id='401584793')
```

## espn_nbasl_gs_game_team

Event competitor.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/basketball/leagues/nba-summer-golden-state/events/{event_id}/competitions/{cid}/competitors/{team_id}`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/basketball/leagues/nba-summer-golden-state/events/401584793/competitions/401584793/competitors/4](https://sports.core.api.espn.com/v2/sports/basketball/leagues/nba-summer-golden-state/events/401584793/competitions/401584793/competitors/4)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `event_id` | `event_id` |  | `Y` |  | event_id path parameter. |
| `team_id` | `team_id` |  | `Y` |  | team_id path parameter. |
| `cid` | `cid` |  |  | `Y` | cid path parameter. |

### Returns {#espn_nbasl_gs_game_team-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API resource for this event competitor (one team's entry in the game), which the row was loaded from. |
| `home_away` | String | Whether the competitor is the home or the away side in the event (e.g., "home"). |
| `id` | Int64 | ESPN identifier of the competitor, which is the team's ID within the event. |
| `order` | Int64 | Display order of the competitor within the event's competitors list, starting at 0. |
| `type` | String | Kind of competitor entity, e.g. "team" for team sports. |
| `uid` | String | ESPN universal identifier string for the competitor, composed of sport, league, event and competitor segments. |
| `winner` | Boolean | True if this competitor won the event, false otherwise. |
| `leaders_$ref` | String | URL of the ESPN Core API resource listing this competitor's statistical leaders for the event. |
| `linescores_$ref` | String | URL of the ESPN Core API resource with this competitor's per-period linescores (points scored in each period) for the event. |
| `record_$ref` | String | URL of the ESPN Core API resource with this competitor's win-loss record entries. |
| `roster_$ref` | String | URL of the ESPN Core API resource listing this competitor's roster for the event. |
| `score_$ref` | String | URL of the ESPN Core API resource holding this competitor's score for the event. |
| `statistics_$ref` | String | URL of the ESPN Core API resource with this competitor's team statistics for the event. |
| `team_$ref` | String | URL of the ESPN Core API resource for the team this competitor represents. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_nbasl_gs_game_team-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_nbasl_gs_game_team-example}

```python
espn_nbasl_gs_game_team(event_id='401584793', team_id='4')
```

## espn_nbasl_gs_game_team_roster

Event competitor roster.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/basketball/leagues/nba-summer-golden-state/events/{event_id}/competitions/{cid}/competitors/{team_id}/roster`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/basketball/leagues/nba-summer-golden-state/events/401584793/competitions/401584793/competitors/4/roster](https://sports.core.api.espn.com/v2/sports/basketball/leagues/nba-summer-golden-state/events/401584793/competitions/401584793/competitors/4/roster)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `event_id` | `event_id` |  | `Y` |  | event_id path parameter. |
| `team_id` | `team_id` |  | `Y` |  | team_id path parameter. |
| `cid` | `cid` |  |  | `Y` | cid path parameter. |

### Returns {#espn_nbasl_gs_game_team_roster-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API resource for this team's event roster, the list of players listed for the team in the game. |
| `active` | Boolean | Whether the player is marked active for the game (true) or inactive (false). |
| `starter` | Boolean | Whether the player was in the starting lineup for the game (true) or came off the bench (false). |
| `did_not_play` | Boolean | Whether the player did not play in the game (true) or appeared in it (false); a reason such as a coach's decision may accompany it. |
| `ejected` | Boolean | Whether the player was ejected from the game (true) or not (false). |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_nbasl_gs_game_team_roster-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_nbasl_gs_game_team_roster-example}

```python
espn_nbasl_gs_game_team_roster(event_id='401584793', team_id='4')
```

## espn_nbasl_gs_game_team_linescores

Event competitor linescores.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/basketball/leagues/nba-summer-golden-state/events/{event_id}/competitions/{cid}/competitors/{team_id}/linescores`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/basketball/leagues/nba-summer-golden-state/events/401584793/competitions/401584793/competitors/4/linescores](https://sports.core.api.espn.com/v2/sports/basketball/leagues/nba-summer-golden-state/events/401584793/competitions/401584793/competitors/4/linescores)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `event_id` | `event_id` |  | `Y` |  | event_id path parameter. |
| `team_id` | `team_id` |  | `Y` |  | team_id path parameter. |
| `cid` | `cid` |  |  | `Y` | cid path parameter. |

### Returns {#espn_nbasl_gs_game_team_linescores-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `period` | Int64 | Period number as ESPN numbers it (quarter, half, inning or period, depending on the sport; later numbers are overtime or extra periods). When ESPN omits it, the item's position in the list (1 = first). |
| `$ref` | String | Core v2 URL of this period's linescore resource. |
| `value` | Float64 | Score the competitor recorded in the period (points, runs or goals, depending on the sport). |
| `display_value` | String | The period's score as ESPN displays it (a string, e.g., "24"). |
| `source_id` | Int64 | ESPN id of the linescore's data source (e.g., 1). |
| `source_description` | String | ESPN's name for the linescore's data source (e.g., "Basic/Manual"). |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_nbasl_gs_game_team_linescores-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_nbasl_gs_game_team_linescores-example}

```python
espn_nbasl_gs_game_team_linescores(event_id='401584793', team_id='4')
```

## espn_nbasl_gs_game_team_statistics

Event competitor statistics.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/basketball/leagues/nba-summer-golden-state/events/{event_id}/competitions/{cid}/competitors/{team_id}/statistics`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/basketball/leagues/nba-summer-golden-state/events/401584793/competitions/401584793/competitors/4/statistics](https://sports.core.api.espn.com/v2/sports/basketball/leagues/nba-summer-golden-state/events/401584793/competitions/401584793/competitors/4/statistics)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `event_id` | `event_id` |  | `Y` |  | event_id path parameter. |
| `team_id` | `team_id` |  | `Y` |  | team_id path parameter. |
| `cid` | `cid` |  |  | `Y` | cid path parameter. |

### Returns {#espn_nbasl_gs_game_team_statistics-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `split_name` | String | Name of the stat split (Core v2 answers one, "All Splits"). |
| `category_name` | String | ESPN stat category of the row (e.g., "defensive", "general", "offensive"). |
| `stat_name` | String | ESPN stat key in camelCase (e.g., "blocks", "defensiveRebounds"). |
| `stat_abbreviation` | String | Short label of the stat (e.g., "BLK"). |
| `stat_value` | Float64 | Numeric value of the team's stat in this game. |
| `stat_display_value` | String | The value as ESPN displays it (a string, e.g., "7"). |
| `stat_description` | String | ESPN's one-sentence definition of the stat. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_nbasl_gs_game_team_statistics-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_nbasl_gs_game_team_statistics-example}

```python
espn_nbasl_gs_game_team_statistics(event_id='401584793', team_id='4')
```

## espn_nbasl_gs_game_team_record

Event competitor record.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/basketball/leagues/nba-summer-golden-state/events/{event_id}/competitions/{cid}/competitors/{team_id}/record`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/basketball/leagues/nba-summer-golden-state/events/401584793/competitions/401584793/competitors/4/record](https://sports.core.api.espn.com/v2/sports/basketball/leagues/nba-summer-golden-state/events/401584793/competitions/401584793/competitors/4/record)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `event_id` | `event_id` |  | `Y` |  | event_id path parameter. |
| `team_id` | `team_id` |  | `Y` |  | team_id path parameter. |
| `cid` | `cid` |  |  | `Y` | cid path parameter. |

### Returns {#espn_nbasl_gs_game_team_record-returns}

**`return_parsed=True`** (default) — the output of `parse_single_entity`; pass `return_as_pandas=True` for a `pandas.DataFrame`.

No returns table is published for this endpoint: no capture: 404 in nba, nfl, mlb, nhl, wnba, cfb, mbb, wbb with the documented example arguments (2026-10-07).

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_nbasl_gs_game_team_record-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_nbasl_gs_game_team_record-example}

```python
espn_nbasl_gs_game_team_record(event_id='401584793', team_id='4')
```

## espn_nbasl_gs_game_team_leaders

Event competitor leaders.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/basketball/leagues/nba-summer-golden-state/events/{event_id}/competitions/{cid}/competitors/{team_id}/leaders`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/basketball/leagues/nba-summer-golden-state/events/401584793/competitions/401584793/competitors/4/leaders](https://sports.core.api.espn.com/v2/sports/basketball/leagues/nba-summer-golden-state/events/401584793/competitions/401584793/competitors/4/leaders)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `event_id` | `event_id` |  | `Y` |  | event_id path parameter. |
| `team_id` | `team_id` |  | `Y` |  | team_id path parameter. |
| `cid` | `cid` |  |  | `Y` | cid path parameter. |

### Returns {#espn_nbasl_gs_game_team_leaders-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Null on a game's leaders (its $ref names no season). |
| `season_type` | Int64 | Null on a game's leaders (its $ref names no season type). |
| `category_name` | String | ESPN stat key of the game leaderboard (e.g., "points", "passingYards"). |
| `category_display_name` | String | Full name of the game leaderboard (e.g., "Points"). |
| `category_short_display_name` | String | Short name of the game leaderboard (e.g., "PTS"). |
| `category_abbreviation` | String | Abbreviation of the leaderboard's stat (e.g., "PTS"). |
| `sort_order` | Int64 | Place of the athlete in the category's list for the team in that game, from 1; a position, not a rank. |
| `athlete_id` | Int64 | ESPN athlete id, read from the leader's athlete link. |
| `team_id` | Int64 | ESPN team id, read from the leader's team link. |
| `value` | Float64 | The athlete's value of the category's stat in the game. |
| `display_value` | String | The value as ESPN displays it. |
| `short_display_value` | String | Short form of the value; soccer only, null in these leagues. |
| `athlete_ref` | String | Core v2 URL of the athlete for that season. |
| `team_ref` | String | Core v2 URL of the team for that season. |
| `statistics_ref` | String | Core v2 URL of the athlete's box-score statistics for the game. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_nbasl_gs_game_team_leaders-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_nbasl_gs_game_team_leaders-example}

```python
espn_nbasl_gs_game_team_leaders(event_id='401584793', team_id='4')
```

## espn_nbasl_gs_game_odds

Event odds.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/basketball/leagues/nba-summer-golden-state/events/{event_id}/competitions/{cid}/odds`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/basketball/leagues/nba-summer-golden-state/events/401584793/competitions/401584793/odds](https://sports.core.api.espn.com/v2/sports/basketball/leagues/nba-summer-golden-state/events/401584793/competitions/401584793/odds)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `event_id` | `event_id` |  | `Y` |  | event_id path parameter. |
| `cid` | `cid` |  |  | `Y` | cid path parameter. |

### Returns {#espn_nbasl_gs_game_odds-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API odds resource for this event from a single betting provider. |
| `details` | String | Short text summary of the current point spread, giving the favored team's abbreviation and the line (e.g., "MIL -12"). |
| `moneyline_winner` | Boolean | Whether the moneyline bet is flagged as a winner in the provider's grading; false when the bet lost or has not been settled. |
| `over_odds` | Float64 | American odds price on the over side of the game total (e.g., -111). |
| `over_under` | Float64 | Game total points line the over/under bet is set against (e.g., 227). |
| `spread` | Float64 | Point spread line from the home team's perspective; negative means the home team is favored (e.g., -12.0). |
| `spread_winner` | Boolean | Whether the point-spread bet is flagged as a winner in the provider's grading; false when the bet lost or has not been settled. |
| `under_odds` | Float64 | American odds price on the under side of the game total (e.g., -111). |
| `away_team_odds_close_money_line_alternate_display_value` | String | Away team's closing moneyline in American-odds display form (e.g., "+450"). |
| `away_team_odds_close_money_line_american` | String | Away team's closing moneyline as an American-odds string (e.g., "+450"). |
| `away_team_odds_close_money_line_decimal` | Float64 | Away team's closing moneyline expressed as decimal odds (e.g., 5.5). |
| `away_team_odds_close_money_line_display_value` | String | Away team's closing moneyline in fractional-odds display form (e.g., "9/2"). |
| `away_team_odds_close_money_line_fraction` | String | Away team's closing moneyline as fractional odds (e.g., "9/2"). |
| `away_team_odds_close_money_line_value` | Float64 | Away team's closing moneyline as a numeric decimal-odds value (e.g., 5.5). |
| `away_team_odds_close_point_spread_alternate_display_value` | String | Away team's closing point-spread line in signed display form (e.g., "+12"). |
| `away_team_odds_close_point_spread_american` | String | Away team's closing point-spread line as a signed string (e.g., "+12"). |
| `away_team_odds_close_spread_alternate_display_value` | String | American-odds price on the away team's closing spread bet, in display form (e.g., "-111"). |
| `away_team_odds_close_spread_american` | String | American-odds price on the away team's closing spread bet (e.g., "-111"). |
| `away_team_odds_close_spread_decimal` | Float64 | Decimal-odds price on the away team's closing spread bet (e.g., 1.9). |
| `away_team_odds_close_spread_display_value` | String | Fractional-odds price on the away team's closing spread bet (e.g., "100/111"). |
| `away_team_odds_close_spread_fraction` | String | Fractional odds on the away team's closing spread bet (e.g., "100/111"). |
| `away_team_odds_close_spread_value` | Float64 | Numeric decimal-odds price on the away team's closing spread bet (e.g., 1.9). |
| `away_team_odds_current_money_line_alternate_display_value` | String | Away team's current moneyline in American-odds display form (e.g., "+450"). |
| `away_team_odds_current_money_line_american` | String | Away team's current moneyline as an American-odds string (e.g., "+450"). |
| `away_team_odds_current_money_line_decimal` | Float64 | Away team's current moneyline expressed as decimal odds (e.g., 5.5). |
| `away_team_odds_current_money_line_display_value` | String | Away team's current moneyline in fractional-odds display form (e.g., "9/2"). |
| `away_team_odds_current_money_line_fraction` | String | Away team's current moneyline as fractional odds (e.g., "9/2"). |
| `away_team_odds_current_money_line_value` | Float64 | Away team's current moneyline as a numeric decimal-odds value (e.g., 5.5). |
| `away_team_odds_current_point_spread_alternate_display_value` | String | Away team's current point-spread line in signed display form (e.g., "+12"). |
| `away_team_odds_current_point_spread_american` | String | Away team's current point-spread line as a signed string (e.g., "+12"). |
| `away_team_odds_current_spread_alternate_display_value` | String | American-odds price on the away team's current spread bet, in display form (e.g., "-111"). |
| `away_team_odds_current_spread_american` | String | American-odds price on the away team's current spread bet (e.g., "-111"). |
| `away_team_odds_current_spread_decimal` | Float64 | Decimal-odds price on the away team's current spread bet (e.g., 1.9). |
| `away_team_odds_current_spread_display_value` | String | Fractional-odds price on the away team's current spread bet (e.g., "100/111"). |
| `away_team_odds_current_spread_fraction` | String | Fractional odds on the away team's current spread bet (e.g., "100/111"). |
| `away_team_odds_current_spread_value` | Float64 | Numeric decimal-odds price on the away team's current spread bet (e.g., 1.9). |
| `away_team_odds_favorite` | Boolean | Whether the away team is the betting favorite for the game. |
| `away_team_odds_money_line` | Int64 | Away team's current moneyline as an integer in American odds (e.g., 450). |
| `away_team_odds_open_favorite` | Boolean | Whether the away team was the betting favorite at the opening line. |
| `away_team_odds_open_money_line_alternate_display_value` | String | Away team's opening moneyline in American-odds display form (e.g., "+550"). |
| `away_team_odds_open_money_line_american` | String | Away team's opening moneyline as an American-odds string (e.g., "+550"). |
| `away_team_odds_open_money_line_decimal` | Float64 | Away team's opening moneyline expressed as decimal odds (e.g., 6.5). |
| `away_team_odds_open_money_line_display_value` | String | Away team's opening moneyline in fractional-odds display form (e.g., "11/2"). |
| `away_team_odds_open_money_line_fraction` | String | Away team's opening moneyline as fractional odds (e.g., "11/2"). |
| `away_team_odds_open_money_line_value` | Float64 | Away team's opening moneyline as a numeric decimal-odds value (e.g., 6.5). |
| `away_team_odds_open_point_spread_alternate_display_value` | String | Away team's opening point-spread line in signed display form (e.g., "+12.5"). |
| `away_team_odds_open_point_spread_american` | String | Away team's opening point-spread line as a signed string (e.g., "+12.5"). |
| `away_team_odds_open_spread_alternate_display_value` | String | American-odds price on the away team's opening spread bet, in display form (e.g., "-120"). |
| `away_team_odds_open_spread_american` | String | American-odds price on the away team's opening spread bet (e.g., "-120"). |
| `away_team_odds_open_spread_decimal` | Float64 | Decimal-odds price on the away team's opening spread bet (e.g., 1.83). |
| `away_team_odds_open_spread_display_value` | String | Fractional-odds price on the away team's opening spread bet (e.g., "5/6"). |
| `away_team_odds_open_spread_fraction` | String | Fractional odds on the away team's opening spread bet (e.g., "5/6"). |
| `away_team_odds_open_spread_value` | Float64 | Numeric decimal-odds price on the away team's opening spread bet (e.g., 1.83). |
| `away_team_odds_spread_odds` | Float64 | American-odds price on the away team's spread bet (e.g., -111.0). |
| `away_team_odds_team_$ref` | String | URL of the ESPN Core API team resource (season-specific) for the away team. |
| `away_team_odds_underdog` | Boolean | Whether the away team is the betting underdog for the game. |
| `close_over_alternate_display_value` | String | Closing price on the over bet in American-odds display form (e.g., "-111"). |
| `close_over_american` | String | Closing price on the over bet as an American-odds string (e.g., "-111"). |
| `close_over_decimal` | Float64 | Closing price on the over bet as decimal odds (e.g., 1.9). |
| `close_over_display_value` | String | Closing price on the over bet in fractional-odds display form (e.g., "100/111"). |
| `close_over_fraction` | String | Closing price on the over bet as fractional odds (e.g., "100/111"). |
| `close_over_value` | Float64 | Closing price on the over bet as a numeric decimal-odds value (e.g., 1.9). |
| `close_total_alternate_display_value` | String | Closing game total points line in display form (e.g., "227"). |
| `close_total_american` | String | Closing game total points line as a string (e.g., "227"). |
| `close_total_decimal` | Float64 | Closing game total points line as a number (e.g., 227.0). |
| `close_total_display_value` | String | Closing game total points line in display form (e.g., "227"). |
| `close_total_fraction` | String | Closing game total points line as a string in the fraction field (e.g., "227"). |
| `close_total_value` | Float64 | Closing game total points line as a numeric value (e.g., 227.0). |
| `close_under_alternate_display_value` | String | Closing price on the under bet in American-odds display form (e.g., "-111"). |
| `close_under_american` | String | Closing price on the under bet as an American-odds string (e.g., "-111"). |
| `close_under_decimal` | Float64 | Closing price on the under bet as decimal odds (e.g., 1.9). |
| `close_under_display_value` | String | Closing price on the under bet in fractional-odds display form (e.g., "100/111"). |
| `close_under_fraction` | String | Closing price on the under bet as fractional odds (e.g., "100/111"). |
| `close_under_value` | Float64 | Closing price on the under bet as a numeric decimal-odds value (e.g., 1.9). |
| `current_over_alternate_display_value` | String | Current price on the over bet in American-odds display form (e.g., "-111"). |
| `current_over_american` | String | Current price on the over bet as an American-odds string (e.g., "-111"). |
| `current_over_decimal` | Float64 | Current price on the over bet as decimal odds (e.g., 1.9). |
| `current_over_display_value` | String | Current price on the over bet in fractional-odds display form (e.g., "100/111"). |
| `current_over_fraction` | String | Current price on the over bet as fractional odds (e.g., "100/111"). |
| `current_over_value` | Float64 | Current price on the over bet as a numeric decimal-odds value (e.g., 1.9). |
| `current_total_alternate_display_value` | String | Current game total points line in display form (e.g., "227"). |
| `current_total_american` | String | Current game total points line as a string (e.g., "227"). |
| `current_total_decimal` | Float64 | Current game total points line as a number (e.g., 227.0). |
| `current_total_display_value` | String | Current game total points line in display form (e.g., "227"). |
| `current_total_fraction` | String | Current game total points line as a string in the fraction field (e.g., "227"). |
| `current_total_value` | Float64 | Current game total points line as a numeric value (e.g., 227.0). |
| `current_under_alternate_display_value` | String | Current price on the under bet in American-odds display form (e.g., "-111"). |
| `current_under_american` | String | Current price on the under bet as an American-odds string (e.g., "-111"). |
| `current_under_decimal` | Float64 | Current price on the under bet as decimal odds (e.g., 1.9). |
| `current_under_display_value` | String | Current price on the under bet in fractional-odds display form (e.g., "100/111"). |
| `current_under_fraction` | String | Current price on the under bet as fractional odds (e.g., "100/111"). |
| `current_under_value` | Float64 | Current price on the under bet as a numeric decimal-odds value (e.g., 1.9). |
| `home_team_odds_close_money_line_alternate_display_value` | String | Home team's closing moneyline in American-odds display form (e.g., "-700"). |
| `home_team_odds_close_money_line_american` | String | Home team's closing moneyline as an American-odds string (e.g., "-700"). |
| `home_team_odds_close_money_line_decimal` | Float64 | Home team's closing moneyline expressed as decimal odds (e.g., 1.14). |
| `home_team_odds_close_money_line_display_value` | String | Home team's closing moneyline in fractional-odds display form (e.g., "1/7"). |
| `home_team_odds_close_money_line_fraction` | String | Home team's closing moneyline as fractional odds (e.g., "1/7"). |
| `home_team_odds_close_money_line_value` | Float64 | Home team's closing moneyline as a numeric decimal-odds value (e.g., 1.14). |
| `home_team_odds_close_point_spread_alternate_display_value` | String | Home team's closing point-spread line in signed display form (e.g., "-12"). |
| `home_team_odds_close_point_spread_american` | String | Home team's closing point-spread line as a signed string (e.g., "-12"). |
| `home_team_odds_close_point_spread_decimal` | Float64 | Home team's closing point-spread line as a number; negative means favored (e.g., -12.0). |
| `home_team_odds_close_point_spread_display_value` | String | Home team's closing point-spread line in display form (e.g., "-12"). |
| `home_team_odds_close_point_spread_fraction` | String | Home team's closing point-spread line as a string in the fraction field (e.g., "-12"). |
| `home_team_odds_close_point_spread_value` | Float64 | Home team's closing point-spread line as a numeric value; negative means favored (e.g., -12.0). |
| `home_team_odds_close_spread_alternate_display_value` | String | American-odds price on the home team's closing spread bet, in display form (e.g., "-111"). |
| `home_team_odds_close_spread_american` | String | American-odds price on the home team's closing spread bet (e.g., "-111"). |
| `home_team_odds_close_spread_decimal` | Float64 | Decimal-odds price on the home team's closing spread bet (e.g., 1.9). |
| `home_team_odds_close_spread_display_value` | String | Fractional-odds price on the home team's closing spread bet (e.g., "100/111"). |
| `home_team_odds_close_spread_fraction` | String | Fractional odds on the home team's closing spread bet (e.g., "100/111"). |
| `home_team_odds_close_spread_value` | Float64 | Numeric decimal-odds price on the home team's closing spread bet (e.g., 1.9). |
| `home_team_odds_current_money_line_alternate_display_value` | String | Home team's current moneyline in American-odds display form (e.g., "-700"). |
| `home_team_odds_current_money_line_american` | String | Home team's current moneyline as an American-odds string (e.g., "-700"). |
| `home_team_odds_current_money_line_decimal` | Float64 | Home team's current moneyline expressed as decimal odds (e.g., 1.14). |
| `home_team_odds_current_money_line_display_value` | String | Home team's current moneyline in fractional-odds display form (e.g., "1/7"). |
| `home_team_odds_current_money_line_fraction` | String | Home team's current moneyline as fractional odds (e.g., "1/7"). |
| `home_team_odds_current_money_line_value` | Float64 | Home team's current moneyline as a numeric decimal-odds value (e.g., 1.14). |
| `home_team_odds_current_point_spread_alternate_display_value` | String | Home team's current point-spread line in signed display form (e.g., "-12"). |
| `home_team_odds_current_point_spread_american` | String | Home team's current point-spread line as a signed string (e.g., "-12"). |
| `home_team_odds_current_point_spread_decimal` | Float64 | Home team's current point-spread line as a number; negative means favored (e.g., -12.0). |
| `home_team_odds_current_point_spread_display_value` | String | Home team's current point-spread line in display form (e.g., "-12"). |
| `home_team_odds_current_point_spread_fraction` | String | Home team's current point-spread line as a string in the fraction field (e.g., "-12"). |
| `home_team_odds_current_point_spread_value` | Float64 | Home team's current point-spread line as a numeric value; negative means favored (e.g., -12.0). |
| `home_team_odds_current_spread_alternate_display_value` | String | American-odds price on the home team's current spread bet, in display form (e.g., "-111"). |
| `home_team_odds_current_spread_american` | String | American-odds price on the home team's current spread bet (e.g., "-111"). |
| `home_team_odds_current_spread_decimal` | Float64 | Decimal-odds price on the home team's current spread bet (e.g., 1.9). |
| `home_team_odds_current_spread_display_value` | String | Fractional-odds price on the home team's current spread bet (e.g., "100/111"). |
| `home_team_odds_current_spread_fraction` | String | Fractional odds on the home team's current spread bet (e.g., "100/111"). |
| `home_team_odds_current_spread_value` | Float64 | Numeric decimal-odds price on the home team's current spread bet (e.g., 1.9). |
| `home_team_odds_favorite` | Boolean | Whether the home team is the betting favorite for the game. |
| `home_team_odds_money_line` | Int64 | Home team's current moneyline as an integer in American odds (e.g., -700). |
| `home_team_odds_open_favorite` | Boolean | Whether the home team was the betting favorite at the opening line. |
| `home_team_odds_open_money_line_alternate_display_value` | String | Home team's opening moneyline in American-odds display form (e.g., "-1000"). |
| `home_team_odds_open_money_line_american` | String | Home team's opening moneyline as an American-odds string (e.g., "-1000"). |
| `home_team_odds_open_money_line_decimal` | Float64 | Home team's opening moneyline expressed as decimal odds (e.g., 1.1). |
| `home_team_odds_open_money_line_display_value` | String | Home team's opening moneyline in fractional-odds display form (e.g., "1/10"). |
| `home_team_odds_open_money_line_fraction` | String | Home team's opening moneyline as fractional odds (e.g., "1/10"). |
| `home_team_odds_open_money_line_value` | Float64 | Home team's opening moneyline as a numeric decimal-odds value (e.g., 1.1). |
| `home_team_odds_open_point_spread_alternate_display_value` | String | Home team's opening point-spread line in signed display form (e.g., "-12.5"). |
| `home_team_odds_open_point_spread_american` | String | Home team's opening point-spread line as a signed string (e.g., "-12.5"). |
| `home_team_odds_open_point_spread_decimal` | Float64 | Home team's opening point-spread line as a number; negative means favored (e.g., -12.5). |
| `home_team_odds_open_point_spread_display_value` | String | Home team's opening point-spread line in display form (e.g., "-12.5"). |
| `home_team_odds_open_point_spread_fraction` | String | Home team's opening point-spread line as a string in the fraction field (e.g., "-12.5"). |
| `home_team_odds_open_point_spread_value` | Float64 | Home team's opening point-spread line as a numeric value; negative means favored (e.g., -12.5). |
| `home_team_odds_open_spread_alternate_display_value` | String | American-odds price on the home team's opening spread bet, in display form (e.g., "-120"). |
| `home_team_odds_open_spread_american` | String | American-odds price on the home team's opening spread bet (e.g., "-120"). |
| `home_team_odds_open_spread_decimal` | Float64 | Decimal-odds price on the home team's opening spread bet (e.g., 1.83). |
| `home_team_odds_open_spread_display_value` | String | Fractional-odds price on the home team's opening spread bet (e.g., "5/6"). |
| `home_team_odds_open_spread_fraction` | String | Fractional odds on the home team's opening spread bet (e.g., "5/6"). |
| `home_team_odds_open_spread_value` | Float64 | Numeric decimal-odds price on the home team's opening spread bet (e.g., 1.83). |
| `home_team_odds_spread_odds` | Float64 | American-odds price on the home team's spread bet (e.g., -111.0). |
| `home_team_odds_team_$ref` | String | URL of the ESPN Core API team resource (season-specific) for the home team. |
| `home_team_odds_underdog` | Boolean | Whether the home team is the betting underdog for the game. |
| `open_over_alternate_display_value` | String | Opening price on the over bet in American-odds display form (e.g., "-120"). |
| `open_over_american` | String | Opening price on the over bet as an American-odds string (e.g., "-120"). |
| `open_over_decimal` | Float64 | Opening price on the over bet as decimal odds (e.g., 1.83). |
| `open_over_display_value` | String | Opening price on the over bet in fractional-odds display form (e.g., "5/6"). |
| `open_over_fraction` | String | Opening price on the over bet as fractional odds (e.g., "5/6"). |
| `open_over_value` | Float64 | Opening price on the over bet as a numeric decimal-odds value (e.g., 1.83). |
| `open_total_alternate_display_value` | String | Opening game total points line in display form (e.g., "229"). |
| `open_total_american` | String | Opening game total points line as a string (e.g., "229"). |
| `open_total_decimal` | Float64 | Opening game total points line as a number (e.g., 229.0). |
| `open_total_display_value` | String | Opening game total points line in display form (e.g., "229"). |
| `open_total_fraction` | String | Opening game total points line as a string in the fraction field (e.g., "229"). |
| `open_total_value` | Float64 | Opening game total points line as a numeric value (e.g., 229.0). |
| `open_under_alternate_display_value` | String | Opening price on the under bet in American-odds display form (e.g., "-120"). |
| `open_under_american` | String | Opening price on the under bet as an American-odds string (e.g., "-120"). |
| `open_under_decimal` | Float64 | Opening price on the under bet as decimal odds (e.g., 1.83). |
| `open_under_display_value` | String | Opening price on the under bet in fractional-odds display form (e.g., "5/6"). |
| `open_under_fraction` | String | Opening price on the under bet as fractional odds (e.g., "5/6"). |
| `open_under_value` | Float64 | Opening price on the under bet as a numeric decimal-odds value (e.g., 1.83). |
| `provider_$ref` | String | URL of the ESPN Core API provider resource for the sportsbook that supplied these odds. |
| `provider_id` | Int64 | ESPN identifier of the odds provider (e.g., 50). |
| `provider_name` | String | Name of the sportsbook supplying the odds (e.g., "BetfairSportsbook"). |
| `provider_priority` | Int64 | Display priority rank of the odds provider; lower numbers are preferred (e.g., 0). |
| `prop_bets_$ref` | String | URL of the ESPN Core API prop-bets resource for this event and provider. |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_nbasl_gs_game_odds-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_nbasl_gs_game_odds-example}

```python
espn_nbasl_gs_game_odds(event_id='401584793')
```

## espn_nbasl_gs_game_probabilities

Event probabilities.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/basketball/leagues/nba-summer-golden-state/events/{event_id}/competitions/{cid}/probabilities`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/basketball/leagues/nba-summer-golden-state/events/401584793/competitions/401584793/probabilities?limit=300](https://sports.core.api.espn.com/v2/sports/basketball/leagues/nba-summer-golden-state/events/401584793/competitions/401584793/probabilities?limit=300)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `event_id` | `event_id` |  | `Y` |  | event_id path parameter. |
| `cid` | `cid` |  |  | `Y` | cid path parameter. |
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |

### Returns {#espn_nbasl_gs_game_probabilities-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API event probability resource for this play in the game, linking to the win-probability record itself. |
| `away_win_percentage` | Float64 | Away team's win probability at this point in the game, as a fraction from 0 to 1 (e.g., 0.165). |
| `home_win_percentage` | Float64 | Home team's win probability at this point in the game, as a fraction from 0 to 1 (e.g., 0.835). |
| `last_modified` | String | UTC timestamp of the last update to this probability record, in ISO 8601 form (e.g., "2023-11-09T04:10Z"). |
| `sequence_number` | String | Sequence number of the play this probability is tied to, stored as text (e.g., "4"); orders the probabilities through the game. |
| `spread_cover_prob_home` | Float64 | Probability that the home team covers the point spread, as a fraction from 0 to 1. Often 0.0 when the feed supplies no spread model. |
| `spread_push_prob` | Float64 | Probability that the game lands exactly on the point spread (a push), as a fraction from 0 to 1. Often 0.0 when the feed supplies no spread model. |
| `tie_percentage` | Float64 | Probability of a tie at this point in the game, as a fraction from 0 to 1. Typically 0.0 in sports where games cannot end tied. |
| `total_over_prob` | Float64 | Probability that the combined score goes over the game total, as a fraction from 0 to 1. Often 0.0 when the feed supplies no totals model. |
| `away_team_$ref` | String | URL of the ESPN Core API season team resource for the away team in this game. |
| `competition_$ref` | String | URL of the ESPN Core API competition (event) resource this probability belongs to. |
| `home_team_$ref` | String | URL of the ESPN Core API season team resource for the home team in this game. |
| `play_$ref` | String | URL of the ESPN Core API play resource this probability is calculated for. |
| `source_description` | String | Description of the data source that supplied the probability (e.g., "feed"). |
| `source_id` | Int64 | Identifier of the data source that supplied the probability (e.g., 2). |
| `source_state` | String | State of the data from the source (e.g., "full"), indicating how complete the feed is. |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_nbasl_gs_game_probabilities-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_nbasl_gs_game_probabilities-example}

```python
espn_nbasl_gs_game_probabilities(event_id='401584793')
```

## espn_nbasl_gs_game_plays

Event plays.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/basketball/leagues/nba-summer-golden-state/events/{event_id}/competitions/{cid}/plays`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/basketball/leagues/nba-summer-golden-state/events/401584793/competitions/401584793/plays?limit=1000](https://sports.core.api.espn.com/v2/sports/basketball/leagues/nba-summer-golden-state/events/401584793/competitions/401584793/plays?limit=1000)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `event_id` | `event_id` |  | `Y` |  | event_id path parameter. |
| `cid` | `cid` |  |  | `Y` | cid path parameter. |
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |

### Returns {#espn_nbasl_gs_game_plays-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API resource for this individual play within the event's plays collection. |
| `alternative_text` | String | Alternate full-sentence description of the play, often naming the players involved (e.g., "Jalen Duren vs. Brook Lopez (Cade Cunningham gains possession)"). |
| `away_score` | Int64 | Away team's score immediately after this play. |
| `clock_display_value` | String | Game clock remaining in the period when the play occurred, as a minutes:seconds string (e.g., "12:00"). |
| `clock_value` | Float64 | Game clock remaining in the period when the play occurred, in seconds (e.g., 720.0). |
| `coordinate_x` | Int64 | X coordinate of the play on the court shot-chart grid. Very large negative placeholder values (around -214748340) appear when no location is recorded. |
| `coordinate_y` | Int64 | Y coordinate of the play on the court shot-chart grid. Very large negative placeholder values (around -214748365) appear when no location is recorded. |
| `home_score` | Int64 | Home team's score immediately after this play. |
| `id` | Int64 | ESPN identifier for the play, built from the event id plus a play sequence suffix. |
| `modified` | String | UTC timestamp of the play's last modification, formatted to the minute (e.g., "2023-11-09T01:10Z"). |
| `period_display_value` | String | Label of the period in which the play occurred (e.g., "1st Quarter"). |
| `period_number` | Int64 | Number of the period in which the play occurred (e.g., 1 for the first quarter). |
| `points_attempted` | Int64 | Points the play attempted to score: 0 for non-shot plays, otherwise 1 for a free throw, 2 for a two-point shot or 3 for a three-point shot. |
| `priority` | Boolean | Whether ESPN flags the play as a priority (highlighted) play. |
| `probability_$ref` | String | URL of the ESPN Core API win probability resource tied to this play in the event. |
| `score_value` | Int64 | Points scored on the play; 0 when no points were scored. |
| `scoring_play` | Boolean | Whether the play resulted in points being scored. |
| `sequence_number` | String | Sequence number ordering the plays within the event, stored as text (e.g., "4"). |
| `shooting_play` | Boolean | Whether the play was a shot attempt. |
| `team_$ref` | String | URL of the ESPN Core API resource for the team the play is attributed to, for the season. |
| `text` | String | Full text description of the play (e.g., "Jalen Duren vs. Brook Lopez (Cade Cunningham gains possession)"). |
| `type_id` | Int64 | ESPN identifier of the play type (e.g., 615 for a jump ball). |
| `type_text` | String | Name of the play type (e.g., "Jumpball"). |
| `valid` | Boolean | Whether the play record is flagged as valid by ESPN. |
| `wallclock` | String | UTC wall-clock timestamp of when the play occurred, in ISO 8601 form (e.g., "2023-11-09T01:10:45Z"). |
| `short_alternative_text` | String | Abbreviated alternate description of the play using shortened player names (e.g., "B. Lopez blocks C. Cunningham 's 6-foot two point shot"). |
| `short_text` | String | Abbreviated description of the play using shortened player names (e.g., "B. Lopez blocks C. Cunningham 's 6-foot two point shot"). |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_nbasl_gs_game_plays-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_nbasl_gs_game_plays-example}

```python
espn_nbasl_gs_game_plays(event_id='401584793')
```

## espn_nbasl_gs_game_play

Event play.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/basketball/leagues/nba-summer-golden-state/events/{event_id}/competitions/{cid}/plays/{play_id}`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/basketball/leagues/nba-summer-golden-state/events/401584793/competitions/401584793/plays/1](https://sports.core.api.espn.com/v2/sports/basketball/leagues/nba-summer-golden-state/events/401584793/competitions/401584793/plays/1)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `event_id` | `event_id` |  | `Y` |  | event_id path parameter. |
| `play_id` | `play_id` |  | `Y` |  | play_id path parameter. |
| `cid` | `cid` |  |  | `Y` | cid path parameter. |

### Returns {#espn_nbasl_gs_game_play-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API resource for this play within its event. |
| `alternative_text` | String | Alternate play-by-play description of the play, often with extra context such as who gains possession (e.g., "Jalen Duren vs. Brook Lopez (Cade Cunningham gains possession)"). |
| `away_score` | Int64 | Away team's score immediately after this play. |
| `home_score` | Int64 | Home team's score immediately after this play. |
| `id` | Int64 | Unique ESPN identifier for the play, built from the event id plus a play suffix (e.g., 4015847934). |
| `modified` | String | UTC timestamp, to the minute, of the last modification to the play record (e.g., "2023-11-09T01:10Z"). |
| `participants` | String | JSON-encoded list of players involved in the play, each with an order and ESPN Core API links to the athlete, position and statistics resources. |
| `points_attempted` | Int64 | Number of points the play attempted (e.g., 2 or 3 for a field goal attempt, 1 for a free throw), 0 for non-shot plays. |
| `priority` | Boolean | Whether ESPN flags the play as a priority (highlighted) play. |
| `score_value` | Int64 | Points scored on the play (0 if no points were scored). |
| `scoring_play` | Boolean | Whether the play resulted in points being scored. |
| `sequence_number` | String | Ordering number of the play within the game, stored as text; sorts plays chronologically. |
| `shooting_play` | Boolean | Whether the play is a shot attempt (made or missed). |
| `text` | String | Play-by-play description of the play (e.g., "Jalen Duren vs. Brook Lopez (Cade Cunningham gains possession)"). |
| `valid` | Boolean | Whether the play record is valid (not voided or removed). |
| `wallclock` | String | UTC timestamp of when the play happened in real time (e.g., "2023-11-09T01:10:45Z"). |
| `clock_display_value` | String | Game clock remaining in the period when the play occurred, as displayed (e.g., "12:00"). |
| `clock_value` | Float64 | Game clock remaining in the period when the play occurred, in seconds (e.g., 720.0). |
| `coordinate_x` | Int64 | X coordinate of the play's location on the playing surface; a large negative placeholder value (e.g., -214748340) appears when no location is recorded. |
| `coordinate_y` | Int64 | Y coordinate of the play's location on the playing surface; a large negative placeholder value (e.g., -214748365) appears when no location is recorded. |
| `period_display_value` | String | Label of the period in which the play occurred (e.g., "1st Quarter"). |
| `period_number` | Int64 | Number of the period (quarter, half or period, by sport) in which the play occurred; overtime periods continue the count. |
| `probability_$ref` | String | URL of the ESPN Core API win probability resource tied to this play within the event. |
| `team_$ref` | String | URL of the ESPN Core API team resource (for the season) for the team the play is credited to. |
| `type_id` | Int64 | ESPN identifier for the play type (e.g., 615 for a jump ball). |
| `type_text` | String | Name of the play type (e.g., "Jumpball"). |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_nbasl_gs_game_play-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_nbasl_gs_game_play-example}

```python
espn_nbasl_gs_game_play(event_id='401584793', play_id='1')
```

## espn_nbasl_gs_game_play_personnel

Event play personnel.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/basketball/leagues/nba-summer-golden-state/events/{event_id}/competitions/{cid}/plays/{play_id}/personnel`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/basketball/leagues/nba-summer-golden-state/events/401584793/competitions/401584793/plays/1/personnel](https://sports.core.api.espn.com/v2/sports/basketball/leagues/nba-summer-golden-state/events/401584793/competitions/401584793/plays/1/personnel)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `event_id` | `event_id` |  | `Y` |  | event_id path parameter. |
| `play_id` | `play_id` |  | `Y` |  | play_id path parameter. |
| `cid` | `cid` |  |  | `Y` | cid path parameter. |

### Returns {#espn_nbasl_gs_game_play_personnel-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `event_id` | Int64 | ESPN event (game) id, read from the payload's $ref. |
| `competition_id` | Int64 | ESPN competition id, read from the payload's $ref (the event id for a single-competition game). |
| `play_id` | Int64 | ESPN play id, read from the payload's $ref. |
| `team_id` | Int64 | ESPN team id of the athlete's side, read from the competitor link. |
| `athlete_id` | Int64 | ESPN athlete id, read from the entry's athlete link. |
| `position_id` | Int64 | ESPN position id the athlete is listed at, read from the entry's position link. |
| `whereabouts_id` | Int64 | ESPN id of the athlete's whereabouts on the play (1 = in play). |
| `whereabouts_name` | String | ESPN key of the athlete's whereabouts (e.g., "ROSTER_WHEREABOUTS_IN_PLAY"). |
| `whereabouts_description` | String | The whereabouts as ESPN describes it (e.g., "In Play"). |
| `athlete_ref` | String | Core v2 URL of the athlete for that season. |
| `statistics_ref` | String | Core v2 URL of the athlete's statistics for the game. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_nbasl_gs_game_play_personnel-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_nbasl_gs_game_play_personnel-example}

```python
espn_nbasl_gs_game_play_personnel(event_id='401584793', play_id='1')
```
