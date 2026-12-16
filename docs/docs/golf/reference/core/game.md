---
title: "Golf — ESPN core API (v2) — Game"
sidebar_label: "Game"
sidebar_position: 1
description: "Golf — ESPN core API (v2) — Game — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# Golf — ESPN core API (v2) — Game

## espn_golf_game_competition

Event competition.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/golf/leagues/pga/events/{event_id}/competitions/{cid}`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/golf/leagues/pga/events/401584793/competitions/401584793](https://sports.core.api.espn.com/v2/sports/golf/leagues/pga/events/401584793/competitions/401584793)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `pga` (required; no default). One of `pga`, `lpga`, `liv`, `eur`, `champions-tour`, `ntw` (Korn Ferry), `tgl`, `wtgl`, `mens-olympics-golf` or `womens-olympics-golf`: the ten https://sports.core.api.espn.com/v2/sports/golf/leagues lists. |
| `event_id` | `event_id` |  | `Y` |  | event_id path parameter. |
| `cid` | `cid` |  |  | `Y` | cid path parameter. |

### Returns {#espn_golf_game_competition-returns}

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

### Raises {#espn_golf_game_competition-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_golf_game_competition-example}

```python
espn_golf_game_competition(league='pga', event_id='401584793')
```

## espn_golf_game_teams

Event competitors.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/golf/leagues/pga/events/{event_id}/competitions/{cid}/competitors`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/golf/leagues/pga/events/401584793/competitions/401584793/competitors](https://sports.core.api.espn.com/v2/sports/golf/leagues/pga/events/401584793/competitions/401584793/competitors)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `pga` (required; no default). One of `pga`, `lpga`, `liv`, `eur`, `champions-tour`, `ntw` (Korn Ferry), `tgl`, `wtgl`, `mens-olympics-golf` or `womens-olympics-golf`: the ten https://sports.core.api.espn.com/v2/sports/golf/leagues lists. |
| `event_id` | `event_id` |  | `Y` |  | event_id path parameter. |
| `cid` | `cid` |  |  | `Y` | cid path parameter. |

### Returns {#espn_golf_game_teams-returns}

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

### Raises {#espn_golf_game_teams-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_golf_game_teams-example}

```python
espn_golf_game_teams(league='pga', event_id='401584793')
```

## espn_golf_game_team

Event competitor.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/golf/leagues/pga/events/{event_id}/competitions/{cid}/competitors/{team_id}`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/golf/leagues/pga/events/401584793/competitions/401584793/competitors/4](https://sports.core.api.espn.com/v2/sports/golf/leagues/pga/events/401584793/competitions/401584793/competitors/4)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `pga` (required; no default). One of `pga`, `lpga`, `liv`, `eur`, `champions-tour`, `ntw` (Korn Ferry), `tgl`, `wtgl`, `mens-olympics-golf` or `womens-olympics-golf`: the ten https://sports.core.api.espn.com/v2/sports/golf/leagues lists. |
| `event_id` | `event_id` |  | `Y` |  | event_id path parameter. |
| `team_id` | `team_id` |  | `Y` |  | team_id path parameter. |
| `cid` | `cid` |  |  | `Y` | cid path parameter. |

### Returns {#espn_golf_game_team-returns}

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

### Raises {#espn_golf_game_team-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_golf_game_team-example}

```python
espn_golf_game_team(league='pga', event_id='401584793', team_id='4')
```

## espn_golf_game_team_linescores

Event competitor linescores.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/golf/leagues/pga/events/{event_id}/competitions/{cid}/competitors/{team_id}/linescores`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/golf/leagues/pga/events/401584793/competitions/401584793/competitors/4/linescores](https://sports.core.api.espn.com/v2/sports/golf/leagues/pga/events/401584793/competitions/401584793/competitors/4/linescores)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `pga` (required; no default). One of `pga`, `lpga`, `liv`, `eur`, `champions-tour`, `ntw` (Korn Ferry), `tgl`, `wtgl`, `mens-olympics-golf` or `womens-olympics-golf`: the ten https://sports.core.api.espn.com/v2/sports/golf/leagues lists. |
| `event_id` | `event_id` |  | `Y` |  | event_id path parameter. |
| `team_id` | `team_id` |  | `Y` |  | team_id path parameter. |
| `cid` | `cid` |  |  | `Y` | cid path parameter. |

### Returns {#espn_golf_game_team_linescores-returns}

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

### Raises {#espn_golf_game_team_linescores-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_golf_game_team_linescores-example}

```python
espn_golf_game_team_linescores(league='pga', event_id='401584793', team_id='4')
```

## espn_golf_game_team_statistics

Event competitor statistics.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/golf/leagues/pga/events/{event_id}/competitions/{cid}/competitors/{team_id}/statistics`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/golf/leagues/pga/events/401584793/competitions/401584793/competitors/4/statistics](https://sports.core.api.espn.com/v2/sports/golf/leagues/pga/events/401584793/competitions/401584793/competitors/4/statistics)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `pga` (required; no default). One of `pga`, `lpga`, `liv`, `eur`, `champions-tour`, `ntw` (Korn Ferry), `tgl`, `wtgl`, `mens-olympics-golf` or `womens-olympics-golf`: the ten https://sports.core.api.espn.com/v2/sports/golf/leagues lists. |
| `event_id` | `event_id` |  | `Y` |  | event_id path parameter. |
| `team_id` | `team_id` |  | `Y` |  | team_id path parameter. |
| `cid` | `cid` |  |  | `Y` | cid path parameter. |

### Returns {#espn_golf_game_team_statistics-returns}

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

### Raises {#espn_golf_game_team_statistics-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_golf_game_team_statistics-example}

```python
espn_golf_game_team_statistics(league='pga', event_id='401584793', team_id='4')
```

## espn_golf_game_status

Event status.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/golf/leagues/pga/events/{event_id}/competitions/{cid}/status`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/golf/leagues/pga/events/401584793/competitions/401584793/status](https://sports.core.api.espn.com/v2/sports/golf/leagues/pga/events/401584793/competitions/401584793/status)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `pga` (required; no default). One of `pga`, `lpga`, `liv`, `eur`, `champions-tour`, `ntw` (Korn Ferry), `tgl`, `wtgl`, `mens-olympics-golf` or `womens-olympics-golf`: the ten https://sports.core.api.espn.com/v2/sports/golf/leagues lists. |
| `event_id` | `event_id` |  | `Y` |  | event_id path parameter. |
| `cid` | `cid` |  |  | `Y` | cid path parameter. |

### Returns {#espn_golf_game_status-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API event status resource for this event (the status of one game). |
| `clock` | Float64 | Seconds remaining on the game clock in the current period, as a number (e.g., 0.0 when a period has ended). |
| `display_clock` | String | Game clock formatted for display (e.g., "0.0"). |
| `period` | Int64 | Number of the period the game is in or ended in (e.g., 4 for the fourth quarter). |
| `type_completed` | Boolean | Whether the game has finished (true once the status is final). |
| `type_description` | String | Short description of the event status (e.g., "Final"). |
| `type_detail` | String | Detailed status text shown for the event (e.g., "Final"). |
| `type_id` | Int64 | ESPN numeric identifier of the status type (e.g., 3 for a final game). |
| `type_name` | String | ESPN constant name of the status type (e.g., "STATUS_FINAL"). |
| `type_short_detail` | String | Abbreviated status text for compact display (e.g., "Final"). |
| `type_state` | String | Coarse game state: "pre" for not started, "in" for in progress, "post" for finished (e.g., "post"). |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_golf_game_status-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_golf_game_status-example}

```python
espn_golf_game_status(league='pga', event_id='401584793')
```

## espn_golf_game_broadcasts

Event broadcasts.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/golf/leagues/pga/events/{event_id}/competitions/{cid}/broadcasts`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/golf/leagues/pga/events/401584793/competitions/401584793/broadcasts](https://sports.core.api.espn.com/v2/sports/golf/leagues/pga/events/401584793/competitions/401584793/broadcasts)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `pga` (required; no default). One of `pga`, `lpga`, `liv`, `eur`, `champions-tour`, `ntw` (Korn Ferry), `tgl`, `wtgl`, `mens-olympics-golf` or `womens-olympics-golf`: the ten https://sports.core.api.espn.com/v2/sports/golf/leagues lists. |
| `event_id` | `event_id` |  | `Y` |  | event_id path parameter. |
| `cid` | `cid` |  |  | `Y` | cid path parameter. |

### Returns {#espn_golf_game_broadcasts-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `channel` | Int64 | ESPN numeric channel identifier for the broadcast outlet carrying the event (e.g., 846). |
| `lang` | String | Language code of the broadcast (e.g., "en"). |
| `partnered` | Boolean | Whether the broadcast outlet is flagged as an ESPN partner (true/false). |
| `priority` | Int64 | Display priority of this broadcast among the event's listings; lower numbers rank first (e.g., 1). |
| `region` | String | Region code where the broadcast is available (e.g., "us"). |
| `slug` | String | URL-style slug for this broadcast listing (e.g., "fanduel-sn-wi"). |
| `station` | String | Station or network label the broadcast airs on (e.g., "FanDuel SN WI"). |
| `competition_$ref` | String | URL of the ESPN Core API competition resource for the event these broadcasts belong to. |
| `market_id` | Int64 | ESPN identifier of the broadcast market (e.g., 2). |
| `market_type` | String | Market the broadcast serves, such as "Home" or "Away" (e.g., "Home"). |
| `media_$ref` | String | URL of the ESPN Core API media resource describing the broadcasting outlet. |
| `media_call_letters` | String | Call letters or short station label of the media outlet (e.g., "FanDuel SN WI"). |
| `media_id` | Int64 | ESPN identifier of the media outlet (e.g., 846). |
| `media_logos` | String | JSON-encoded list of logo image nodes for the media outlet, each with href, alt, width, height, rel and lastUpdated. |
| `media_name` | String | Full name of the media outlet (e.g., "FanDuel Sports Network Wisconsin"). |
| `media_short_name` | String | Abbreviated name of the media outlet (e.g., "FanDuel SN WI"). |
| `media_slug` | String | URL-style slug for the media outlet (e.g., "fanduel-sports-network-wisconsin"). |
| `type_id` | Int64 | ESPN identifier of the broadcast type (e.g., 1 for television). |
| `type_long_name` | String | Full name of the broadcast type (e.g., "Television"). |
| `type_short_name` | String | Abbreviated name of the broadcast type (e.g., "TV"). |
| `type_slug` | String | URL-style slug for the broadcast type (e.g., "tv"). |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_golf_game_broadcasts-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_golf_game_broadcasts-example}

```python
espn_golf_game_broadcasts(league='pga', event_id='401584793')
```

## espn_golf_game_leaders

One game's statistical leaders by category (passing, rushing, ...): one row per category and leader.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/golf/leagues/pga/events/{event_id}/competitions/{cid}/leaders`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/golf/leagues/pga/events/401873098/competitions/401873098/leaders](https://sports.core.api.espn.com/v2/sports/golf/leagues/pga/events/401873098/competitions/401873098/leaders)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `pga` (required; no default). One of `pga`, `lpga`, `liv`, `eur`, `champions-tour`, `ntw` (Korn Ferry), `tgl`, `wtgl`, `mens-olympics-golf` or `womens-olympics-golf`: the ten https://sports.core.api.espn.com/v2/sports/golf/leagues lists. |
| `event_id` | `event_id` |  | `Y` |  | event_id path parameter. |
| `cid` | `cid` |  |  | `Y` | cid path parameter. |

### Returns {#espn_golf_game_leaders-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season of the leaderboard when the payload's $ref names one; null for a game's leaders. |
| `season_type` | Int64 | Season type when the payload's $ref names one; null for a game's leaders. |
| `event_id` | Int64 | ESPN event (game) id, read from the payload's $ref. |
| `category_name` | String | ESPN stat key of the category (e.g., "passingYards", "totalTackles"). |
| `category_display_name` | String | Full name of the category (e.g., "Passing Yards"). |
| `category_short_display_name` | String | Short name of the category (e.g., "PASS"). |
| `category_abbreviation` | String | Abbreviation of the category's stat (e.g., "PYDS"). |
| `sort_order` | Int64 | Place of the leader in the category's list, from 1; a position, not a rank. |
| `athlete_id` | Int64 | ESPN athlete id, read from the leader's athlete link. |
| `team_id` | Int64 | ESPN team id, read from the leader's team link. |
| `value` | Float64 | The leader's value of the category's stat in the game. |
| `display_value` | String | The leader's line as ESPN displays it (e.g., "19/29, 258 YDS, 1 TD"). |
| `short_display_value` | String | Short form of the display value; null where ESPN gives none. |
| `active` | Boolean | Null on a game's leaders (only the all-time leaders carry the flag). |
| `athlete_ref` | String | Core v2 URL of the athlete for that season. |
| `team_ref` | String | Core v2 URL of the athlete's team for that season. |
| `statistics_ref` | String | Core v2 URL of the athlete's box-score statistics for the game. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_golf_game_leaders-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_golf_game_leaders-example}

```python
espn_golf_game_leaders(league='pga', event_id='401873098')
```
