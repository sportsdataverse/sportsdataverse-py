---
title: "Volleyball — ESPN core API (v2) — Game"
sidebar_label: "Game"
sidebar_position: 1
description: "Volleyball — ESPN core API (v2) — Game — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# Volleyball — ESPN core API (v2) — Game

## espn_volleyball_game_competition

Event competition.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/volleyball/leagues/womens-college-volleyball/events/{event_id}/competitions/{cid}`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/volleyball/leagues/womens-college-volleyball/events/401933362/competitions/401933362](https://sports.core.api.espn.com/v2/sports/volleyball/leagues/womens-college-volleyball/events/401933362/competitions/401933362)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `womens-college-volleyball` (required; no default). `womens-college-volleyball` or `mens-college-volleyball`. https://sports.core.api.espn.com/v2/sports/volleyball/leagues also lists four leagues outside college. |
| `event_id` | `event_id` |  | `Y` |  | event_id path parameter. |
| `cid` | `cid` |  |  | `Y` | cid path parameter. |

### Returns {#espn_volleyball_game_competition-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API resource for this competition (the event's competition record). |
| `id` | Int64 | ESPN numeric identifier of the competition, which matches the event id (e.g., 401584793). |
| `guid` | String | Globally unique identifier (UUID) ESPN assigns to the competition. |
| `uid` | String | ESPN universal identifier for the competition (e.g., "s:40~l:46~e:401584793~c:401584793"), encoding sport, league, event and competition. |
| `date` | String | Scheduled start date and time of the competition in UTC, ISO 8601 form (e.g., "2023-11-09T01:00Z"). |
| `attendance` | Int64 | Reported number of spectators at the game (e.g., 17341). |
| `time_valid` | Boolean | Whether the scheduled start time is confirmed as valid. |
| `neutral_site` | Boolean | Whether the game is played at a neutral site rather than a team's home venue. |
| `division_competition` | Boolean | Whether the game is played between teams in the same division. |
| `conference_competition` | Boolean | Whether the game is played between teams in the same conference. |
| `preview_available` | Boolean | Whether a game preview is available for the competition. |
| `recap_available` | Boolean | Whether a game recap is available for the competition. |
| `boxscore_available` | Boolean | Whether a boxscore is available for the competition. |
| `lineup_available` | Boolean | Whether lineup information is available for the competition. |
| `gamecast_available` | Boolean | Whether the Gamecast live game tracker is available for the competition. |
| `play_by_play_available` | Boolean | Whether play-by-play data is available for the competition. |
| `conversation_available` | Boolean | Whether a fan conversation or chat feature is available for the competition. |
| `commentary_available` | Boolean | Whether text commentary is available for the competition. |
| `pickcenter_available` | Boolean | Whether betting odds and pick information (Pickcenter) are available for the competition. |
| `summary_available` | Boolean | Whether a game summary is available for the competition. |
| `live_available` | Boolean | Whether live coverage is available for the competition. |
| `tickets_available` | Boolean | Whether ticket information is available for the competition. |
| `shot_chart_available` | Boolean | Whether a shot chart is available for the competition. |
| `timeouts_available` | Boolean | Whether timeout tracking data is available for the competition. |
| `possession_arrow_available` | Boolean | Whether a possession arrow indicator is available for the competition. |
| `on_watch_espn` | Boolean | Whether the game is available to watch on ESPN platforms. |
| `recent` | Boolean | ESPN flag indicating whether the competition is considered recent. |
| `bracket_available` | Boolean | Whether a tournament bracket is available for the competition. |
| `wallclock_available` | Boolean | Whether wall-clock time data is available for the competition. |
| `highlights_available` | Boolean | Whether video highlights are available for the competition. |
| `marquee` | Boolean | ESPN's flag for a marquee game. |
| `competitors` | String | JSON-encoded list of the competing teams, each with its id, uid, home/away designation, order, winner flag, and $ref links to its team, score, linescores, leaders, record, roster and statistics resources. |
| `notes` | String | JSON-encoded list of notes attached to the competition, such as special event headlines. |
| `links` | String | JSON-encoded list of web links for the competition, each with href, text, short text, language, relation types, and external and premium flags. |
| `type_id` | Int64 | Numeric identifier of the competition type (e.g., 1 for standard). |
| `type_text` | String | Display label of the competition type (e.g., "Standard"). |
| `type_abbreviation` | String | Abbreviation of the competition type (e.g., "STD"). |
| `type_slug` | String | Slug of the competition type (e.g., "standard"). |
| `type_type` | String | Type code of the competition (e.g., "standard"). |
| `game_source_id` | Int64 | Numeric identifier of the data source for the game-level data. |
| `game_source_description` | String | Description of the data source for the game-level data (e.g., "basic/manual"). |
| `game_source_state` | String | Coverage level of the game data source (e.g., "basic"). |
| `boxscore_source_id` | Int64 | Numeric identifier of the data source that supplies the boxscore. |
| `boxscore_source_description` | String | Description of the data source that supplies the boxscore (e.g., "scrubbed"). |
| `boxscore_source_state` | String | Coverage level of the boxscore data source (e.g., "full"). |
| `play_by_play_source_id` | Int64 | Numeric identifier of the data source that supplies play-by-play data. |
| `play_by_play_source_description` | String | Description of the data source that supplies play-by-play data (e.g., "feed"). |
| `play_by_play_source_state` | String | Coverage level of the play-by-play data source (e.g., "full"). |
| `linescore_source_id` | Int64 | Numeric identifier of the data source that supplies the linescores. |
| `linescore_source_description` | String | Description of the data source that supplies the linescores (e.g., "basic/manual"). |
| `linescore_source_state` | String | Coverage level of the linescore data source (e.g., "basic"). |
| `stats_source_id` | Int64 | Numeric identifier of the data source that supplies statistics. |
| `stats_source_description` | String | Description of the data source that supplies statistics (e.g., "scrubbed"). |
| `stats_source_state` | String | Coverage level of the statistics data source (e.g., "full"). |
| `venue_$ref` | String | URL of the ESPN Core API resource for the venue hosting this competition. |
| `venue_id` | Int64 | ESPN numeric identifier of the venue (e.g., 5777). |
| `venue_guid` | String | Globally unique identifier (UUID) ESPN assigns to the venue. |
| `venue_full_name` | String | Full name of the venue (e.g., "Fiserv Forum"). |
| `venue_address_city` | String | City where the venue is located (e.g., "Milwaukee"). |
| `venue_address_state` | String | State or region abbreviation where the venue is located (e.g., "WI"). |
| `venue_address_zip_code` | String | Postal code of the venue. |
| `venue_grass` | Boolean | Whether the venue's playing surface is natural grass. |
| `venue_indoor` | Boolean | Whether the venue is an indoor facility. |
| `venue_images` | String | JSON-encoded list of venue images, each with its URL, alt text, width, height, and relation. |
| `situation_$ref` | String | URL of the ESPN Core API resource with the current game situation for this competition. |
| `status_$ref` | String | URL of the ESPN Core API resource with the status (clock, period, completion state) of this competition. |
| `broadcasts_$ref` | String | URL of the ESPN Core API resource listing the broadcasts for this competition. |
| `details_$ref` | String | URL of the ESPN Core API resource with the play details for this competition. |
| `format_regulation_periods` | Int64 | Number of periods in regulation (e.g., 4). |
| `format_regulation_display_name` | String | Display name for a regulation period unit (e.g., "Quarter"). |
| `format_regulation_slug` | String | Slug for the regulation period unit (e.g., "quarter"). |
| `format_regulation_details` | String | JSON-encoded list of the regulation sets, with the type of each. |
| `relevancy_$ref` | String | URL of the ESPN Core API resource with the relevancy data for this competition. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_volleyball_game_competition-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_volleyball_game_competition-example}

```python
espn_volleyball_game_competition(league='womens-college-volleyball', event_id='401933362')
```

## espn_volleyball_game_teams

Event competitors.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/volleyball/leagues/womens-college-volleyball/events/{event_id}/competitions/{cid}/competitors`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/volleyball/leagues/womens-college-volleyball/events/401933362/competitions/401933362/competitors](https://sports.core.api.espn.com/v2/sports/volleyball/leagues/womens-college-volleyball/events/401933362/competitions/401933362/competitors)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `womens-college-volleyball` (required; no default). `womens-college-volleyball` or `mens-college-volleyball`. https://sports.core.api.espn.com/v2/sports/volleyball/leagues also lists four leagues outside college. |
| `event_id` | `event_id` |  | `Y` |  | event_id path parameter. |
| `cid` | `cid` |  |  | `Y` | cid path parameter. |

### Returns {#espn_volleyball_game_teams-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API event competitor resource for this team in the event's competition. |
| `id` | Int64 | ESPN team identifier for the competitor, the same id used in the team resource (e.g., 15). |
| `uid` | String | ESPN universal identifier for the competitor team, composed of sport, league and team ids (e.g., "s:40~l:46~t:15"). |
| `type` | String | Kind of competitor entity, e.g. "team". |
| `order` | Int64 | Zero-based display order of the competitor within the event; the home team is typically 0 and the away team 1. |
| `home_away` | String | Whether the competitor is the home or away side in this event ("home" or "away"). |
| `winner` | Boolean | Whether this competitor won the event (true for the winner, false for the loser). |
| `team_$ref` | String | URL of the ESPN Core API team resource for this competitor in the given season. |
| `score_$ref` | String | URL of the ESPN Core API resource holding this competitor's final score for the event. |
| `linescores_$ref` | String | URL of the ESPN Core API resource with this competitor's per-period line scores for the event. |
| `roster_$ref` | String | URL of the ESPN Core API resource listing the players on this competitor's roster for the event. |
| `statistics_$ref` | String | URL of the ESPN Core API resource with this competitor's team statistics for the event. |
| `leaders_$ref` | String | URL of the ESPN Core API resource listing this competitor's statistical leaders for the event. |
| `record_$ref` | String | URL of the ESPN Core API resource with this competitor's win-loss record in the event. |
| `curated_rank_current` | Int64 | Place in the poll; 99 means unranked. |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |
| `ranks_$ref` | String | URL of the ESPN Core API team's poll places. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_volleyball_game_teams-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_volleyball_game_teams-example}

```python
espn_volleyball_game_teams(league='womens-college-volleyball', event_id='401933362')
```

## espn_volleyball_game_team

Event competitor.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/volleyball/leagues/womens-college-volleyball/events/{event_id}/competitions/{cid}/competitors/{team_id}`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/volleyball/leagues/womens-college-volleyball/events/401933362/competitions/401933362/competitors/221](https://sports.core.api.espn.com/v2/sports/volleyball/leagues/womens-college-volleyball/events/401933362/competitions/401933362/competitors/221)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `womens-college-volleyball` (required; no default). `womens-college-volleyball` or `mens-college-volleyball`. https://sports.core.api.espn.com/v2/sports/volleyball/leagues also lists four leagues outside college. |
| `event_id` | `event_id` |  | `Y` |  | event_id path parameter. |
| `team_id` | `team_id` |  | `Y` |  | team_id path parameter. |
| `cid` | `cid` |  |  | `Y` | cid path parameter. |

### Returns {#espn_volleyball_game_team-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API resource for this event competitor (one team's entry in the game), which the row was loaded from. |
| `id` | Int64 | ESPN identifier of the competitor, which is the team's ID within the event. |
| `uid` | String | ESPN universal identifier string for the competitor, composed of sport, league, event and competitor segments. |
| `type` | String | Kind of competitor entity, e.g. "team" for team sports. |
| `order` | Int64 | Display order of the competitor within the event's competitors list, starting at 0. |
| `home_away` | String | Whether the competitor is the home or the away side in the event (e.g., "home"). |
| `winner` | Boolean | True if this competitor won the event, false otherwise. |
| `team_$ref` | String | URL of the ESPN Core API resource for the team this competitor represents. |
| `score_$ref` | String | URL of the ESPN Core API resource holding this competitor's score for the event. |
| `linescores_$ref` | String | URL of the ESPN Core API resource with this competitor's per-period linescores (points scored in each period) for the event. |
| `roster_$ref` | String | URL of the ESPN Core API resource listing this competitor's roster for the event. |
| `statistics_$ref` | String | URL of the ESPN Core API resource with this competitor's team statistics for the event. |
| `leaders_$ref` | String | URL of the ESPN Core API resource listing this competitor's statistical leaders for the event. |
| `record_$ref` | String | URL of the ESPN Core API resource with this competitor's win-loss record entries. |
| `curated_rank_current` | Int64 | Place in the poll; 99 means unranked. |
| `ranks_$ref` | String | URL of the ESPN Core API team's poll places. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_volleyball_game_team-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_volleyball_game_team-example}

```python
espn_volleyball_game_team(league='womens-college-volleyball', event_id='401933362', team_id='221')
```

## espn_volleyball_game_team_roster

Event competitor roster.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/volleyball/leagues/womens-college-volleyball/events/{event_id}/competitions/{cid}/competitors/{team_id}/roster`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/volleyball/leagues/womens-college-volleyball/events/401933362/competitions/401933362/competitors/221/roster](https://sports.core.api.espn.com/v2/sports/volleyball/leagues/womens-college-volleyball/events/401933362/competitions/401933362/competitors/221/roster)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `womens-college-volleyball` (required; no default). `womens-college-volleyball` or `mens-college-volleyball`. https://sports.core.api.espn.com/v2/sports/volleyball/leagues also lists four leagues outside college. |
| `event_id` | `event_id` |  | `Y` |  | event_id path parameter. |
| `team_id` | `team_id` |  | `Y` |  | team_id path parameter. |
| `cid` | `cid` |  |  | `Y` | cid path parameter. |

### Returns {#espn_volleyball_game_team_roster-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API resource for this team's event roster, the list of players listed for the team in the game. |
| `active` | Boolean | Whether the player is marked active for the game (true) or inactive (false). |
| `starter` | Boolean | Whether the player was in the starting lineup for the game (true) or came off the bench (false). |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_volleyball_game_team_roster-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_volleyball_game_team_roster-example}

```python
espn_volleyball_game_team_roster(league='womens-college-volleyball', event_id='401933362', team_id='221')
```

## espn_volleyball_game_team_linescores

Event competitor linescores.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/volleyball/leagues/womens-college-volleyball/events/{event_id}/competitions/{cid}/competitors/{team_id}/linescores`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/volleyball/leagues/womens-college-volleyball/events/401933362/competitions/401933362/competitors/221/linescores](https://sports.core.api.espn.com/v2/sports/volleyball/leagues/womens-college-volleyball/events/401933362/competitions/401933362/competitors/221/linescores)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `womens-college-volleyball` (required; no default). `womens-college-volleyball` or `mens-college-volleyball`. https://sports.core.api.espn.com/v2/sports/volleyball/leagues also lists four leagues outside college. |
| `event_id` | `event_id` |  | `Y` |  | event_id path parameter. |
| `team_id` | `team_id` |  | `Y` |  | team_id path parameter. |
| `cid` | `cid` |  |  | `Y` | cid path parameter. |

### Returns {#espn_volleyball_game_team_linescores-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `period` | Int64 | Period number as ESPN numbers it (quarter, half, inning or period, depending on the sport; later numbers are overtime or extra periods). When ESPN omits it, the item's position in the list (1 = first). |
| `$ref` | String | Core v2 URL of this period's linescore resource. |
| `value` | Float64 | Score the competitor recorded in the period (points, runs or goals, depending on the sport). |
| `display_value` | String | The period's score as ESPN displays it (a string, e.g., "24"). |
| `winner` | Boolean | True for the team that won the set. |
| `source_id` | Int64 | ESPN id of the linescore's data source (e.g., 1). |
| `source_description` | String | ESPN's name for the linescore's data source (e.g., "Basic/Manual"). |
| `source_state` | String | How much detail ESPN's source sends ("full" or "basic"). |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_volleyball_game_team_linescores-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_volleyball_game_team_linescores-example}

```python
espn_volleyball_game_team_linescores(league='womens-college-volleyball', event_id='401933362', team_id='221')
```

## espn_volleyball_game_team_statistics

Event competitor statistics.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/volleyball/leagues/womens-college-volleyball/events/{event_id}/competitions/{cid}/competitors/{team_id}/statistics`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/volleyball/leagues/womens-college-volleyball/events/401933362/competitions/401933362/competitors/221/statistics](https://sports.core.api.espn.com/v2/sports/volleyball/leagues/womens-college-volleyball/events/401933362/competitions/401933362/competitors/221/statistics)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `womens-college-volleyball` (required; no default). `womens-college-volleyball` or `mens-college-volleyball`. https://sports.core.api.espn.com/v2/sports/volleyball/leagues also lists four leagues outside college. |
| `event_id` | `event_id` |  | `Y` |  | event_id path parameter. |
| `team_id` | `team_id` |  | `Y` |  | team_id path parameter. |
| `cid` | `cid` |  |  | `Y` | cid path parameter. |

### Returns {#espn_volleyball_game_team_statistics-returns}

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

### Raises {#espn_volleyball_game_team_statistics-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_volleyball_game_team_statistics-example}

```python
espn_volleyball_game_team_statistics(league='womens-college-volleyball', event_id='401933362', team_id='221')
```

## espn_volleyball_game_team_leaders

Event competitor leaders.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/volleyball/leagues/womens-college-volleyball/events/{event_id}/competitions/{cid}/competitors/{team_id}/leaders`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/volleyball/leagues/womens-college-volleyball/events/401933362/competitions/401933362/competitors/221/leaders](https://sports.core.api.espn.com/v2/sports/volleyball/leagues/womens-college-volleyball/events/401933362/competitions/401933362/competitors/221/leaders)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `womens-college-volleyball` (required; no default). `womens-college-volleyball` or `mens-college-volleyball`. https://sports.core.api.espn.com/v2/sports/volleyball/leagues also lists four leagues outside college. |
| `event_id` | `event_id` |  | `Y` |  | event_id path parameter. |
| `team_id` | `team_id` |  | `Y` |  | team_id path parameter. |
| `cid` | `cid` |  |  | `Y` | cid path parameter. |

### Returns {#espn_volleyball_game_team_leaders-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Null on a game's leaders (its $ref names no season). |
| `season_type` | Int64 | Null on a game's leaders (its $ref names no season type). |
| `event_id` | Int64 | ESPN event (game) id, read from the payload's $ref. |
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
| `active` | Boolean | Null on a game's leaders (only the all-time leaders carry the flag). |
| `athlete_ref` | String | Core v2 URL of the athlete for that season. |
| `team_ref` | String | Core v2 URL of the team for that season. |
| `statistics_ref` | String | Core v2 URL of the athlete's box-score statistics for the game. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_volleyball_game_team_leaders-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_volleyball_game_team_leaders-example}

```python
espn_volleyball_game_team_leaders(league='womens-college-volleyball', event_id='401933362', team_id='221')
```

## espn_volleyball_game_plays

Event plays.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/volleyball/leagues/womens-college-volleyball/events/{event_id}/competitions/{cid}/plays`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/volleyball/leagues/womens-college-volleyball/events/401933362/competitions/401933362/plays?limit=1000&page=1](https://sports.core.api.espn.com/v2/sports/volleyball/leagues/womens-college-volleyball/events/401933362/competitions/401933362/plays?limit=1000&page=1)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `womens-college-volleyball` (required; no default). `womens-college-volleyball` or `mens-college-volleyball`. https://sports.core.api.espn.com/v2/sports/volleyball/leagues also lists four leagues outside college. |
| `event_id` | `event_id` |  | `Y` |  | event_id path parameter. |
| `cid` | `cid` |  |  | `Y` | cid path parameter. |
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |
| `page` | `page` |  |  | `Y` | page query parameter. |

### Returns {#espn_volleyball_game_plays-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API resource for this individual play within the event's plays collection. |
| `id` | Int64 | ESPN identifier for the play, built from the event id plus a play sequence suffix. |
| `sequence_number` | String | Sequence number ordering the plays within the event, stored as text (e.g., "4"). |
| `type_id` | Int64 | ESPN identifier of the play type (e.g., 615 for a jump ball). |
| `text` | String | Full text description of the play (e.g., "Jalen Duren vs. Brook Lopez (Cade Cunningham gains possession)"). |
| `short_text` | String | Abbreviated description of the play using shortened player names (e.g., "B. Lopez blocks C. Cunningham 's 6-foot two point shot"). |
| `alternative_text` | String | Alternate full-sentence description of the play, often naming the players involved (e.g., "Jalen Duren vs. Brook Lopez (Cade Cunningham gains possession)"). |
| `short_alternative_text` | String | Abbreviated alternate description of the play using shortened player names (e.g., "B. Lopez blocks C. Cunningham 's 6-foot two point shot"). |
| `away_score` | Int64 | Away team's score immediately after this play. |
| `home_score` | Int64 | Home team's score immediately after this play. |
| `period_number` | Int64 | Number of the period in which the play occurred (e.g., 1 for the first quarter). |
| `clock_value` | Float64 | Game clock remaining in the period when the play occurred, in seconds (e.g., 720.0). |
| `clock_display_value` | String | Game clock remaining in the period when the play occurred, as a minutes:seconds string (e.g., "12:00"). |
| `valid` | Boolean | Whether the play record is flagged as valid by ESPN. |
| `scoring_play` | Boolean | Whether the play resulted in points being scored. |
| `priority` | Boolean | Whether ESPN flags the play as a priority (highlighted) play. |
| `score_value` | Int64 | Points scored on the play; 0 when no points were scored. |
| `team_$ref` | String | URL of the ESPN Core API resource for the team the play is attributed to, for the season. |
| `team_id` | Int64 | ESPN id of the team making the play, read from the play's team link. |
| `athlete_id` | Int64 | ESPN id of the first player ESPN lists on the play. The order is ESPN's and differs by sport and play type. First come the passer, rusher or kicker (football), the shooter or the player coming in (basketball), the shooter or faceoff winner (hockey), the pitcher (baseball), the scorer, fouler or player coming on (soccer). |
| `athlete2_id` | Int64 | ESPN id of the second player ESPN lists on the play, if any. For example the receiver or tackler (football), the player who assisted, blocked or went out (basketball), the goalkeeper on a save (hockey), the batter (baseball), the player who assisted, was fouled or went off (soccer). |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_volleyball_game_plays-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_volleyball_game_plays-example}

```python
espn_volleyball_game_plays(league='womens-college-volleyball', event_id='401933362')
```

## espn_volleyball_game_play

Event play.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/volleyball/leagues/womens-college-volleyball/events/{event_id}/competitions/{cid}/plays/{play_id}`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/volleyball/leagues/womens-college-volleyball/events/401933362/competitions/401933362/plays/401933362000045](https://sports.core.api.espn.com/v2/sports/volleyball/leagues/womens-college-volleyball/events/401933362/competitions/401933362/plays/401933362000045)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `womens-college-volleyball` (required; no default). `womens-college-volleyball` or `mens-college-volleyball`. https://sports.core.api.espn.com/v2/sports/volleyball/leagues also lists four leagues outside college. |
| `event_id` | `event_id` |  | `Y` |  | event_id path parameter. |
| `play_id` | `play_id` |  | `Y` |  | play_id path parameter. |
| `cid` | `cid` |  |  | `Y` | cid path parameter. |

### Returns {#espn_volleyball_game_play-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API resource for this play within its event. |
| `id` | Int64 | Unique ESPN identifier for the play, built from the event id plus a play suffix (e.g., 4015847934). |
| `sequence_number` | String | Ordering number of the play within the game, stored as text; sorts plays chronologically. |
| `text` | String | Play-by-play description of the play (e.g., "Jalen Duren vs. Brook Lopez (Cade Cunningham gains possession)"). |
| `short_text` | String | Short play text. |
| `alternative_text` | String | Alternate play-by-play description of the play, often with extra context such as who gains possession (e.g., "Jalen Duren vs. Brook Lopez (Cade Cunningham gains possession)"). |
| `short_alternative_text` | String | Second short play text. |
| `away_score` | Int64 | Away team's score immediately after this play. |
| `home_score` | Int64 | Home team's score immediately after this play. |
| `valid` | Boolean | Whether the play record is valid (not voided or removed). |
| `scoring_play` | Boolean | Whether the play resulted in points being scored. |
| `priority` | Boolean | Whether ESPN flags the play as a priority (highlighted) play. |
| `score_value` | Int64 | Points scored on the play (0 if no points were scored). |
| `type_id` | Int64 | ESPN identifier for the play type (e.g., 615 for a jump ball). |
| `period_number` | Int64 | Number of the period (quarter, half or period, by sport) in which the play occurred; overtime periods continue the count. |
| `clock_value` | Float64 | Game clock remaining in the period when the play occurred, in seconds (e.g., 720.0). |
| `clock_display_value` | String | Game clock remaining in the period when the play occurred, as displayed (e.g., "12:00"). |
| `team_$ref` | String | URL of the ESPN Core API team resource (for the season) for the team the play is credited to. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_volleyball_game_play-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_volleyball_game_play-example}

```python
espn_volleyball_game_play(league='womens-college-volleyball', event_id='401933362', play_id='401933362000045')
```

## espn_volleyball_game_situation

Event situation.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/volleyball/leagues/womens-college-volleyball/events/{event_id}/competitions/{cid}/situation`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/volleyball/leagues/womens-college-volleyball/events/401933362/competitions/401933362/situation](https://sports.core.api.espn.com/v2/sports/volleyball/leagues/womens-college-volleyball/events/401933362/competitions/401933362/situation)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `womens-college-volleyball` (required; no default). `womens-college-volleyball` or `mens-college-volleyball`. https://sports.core.api.espn.com/v2/sports/volleyball/leagues also lists four leagues outside college. |
| `event_id` | `event_id` |  | `Y` |  | event_id path parameter. |
| `cid` | `cid` |  |  | `Y` | cid path parameter. |

### Returns {#espn_volleyball_game_situation-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API event situation resource for this game, which holds the live foul, timeout and last-play state. |
| `last_play_$ref` | String | URL of the ESPN Core API play resource for the most recent play in the game. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_volleyball_game_situation-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_volleyball_game_situation-example}

```python
espn_volleyball_game_situation(league='womens-college-volleyball', event_id='401933362')
```

## espn_volleyball_game_status

Event status.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/volleyball/leagues/womens-college-volleyball/events/{event_id}/competitions/{cid}/status`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/volleyball/leagues/womens-college-volleyball/events/401933362/competitions/401933362/status](https://sports.core.api.espn.com/v2/sports/volleyball/leagues/womens-college-volleyball/events/401933362/competitions/401933362/status)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `womens-college-volleyball` (required; no default). `womens-college-volleyball` or `mens-college-volleyball`. https://sports.core.api.espn.com/v2/sports/volleyball/leagues also lists four leagues outside college. |
| `event_id` | `event_id` |  | `Y` |  | event_id path parameter. |
| `cid` | `cid` |  |  | `Y` | cid path parameter. |

### Returns {#espn_volleyball_game_status-returns}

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

### Raises {#espn_volleyball_game_status-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_volleyball_game_status-example}

```python
espn_volleyball_game_status(league='womens-college-volleyball', event_id='401933362')
```

## espn_volleyball_game_broadcasts

Event broadcasts.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/volleyball/leagues/womens-college-volleyball/events/{event_id}/competitions/{cid}/broadcasts`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/volleyball/leagues/womens-college-volleyball/events/401933362/competitions/401933362/broadcasts](https://sports.core.api.espn.com/v2/sports/volleyball/leagues/womens-college-volleyball/events/401933362/competitions/401933362/broadcasts)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `womens-college-volleyball` (required; no default). `womens-college-volleyball` or `mens-college-volleyball`. https://sports.core.api.espn.com/v2/sports/volleyball/leagues also lists four leagues outside college. |
| `event_id` | `event_id` |  | `Y` |  | event_id path parameter. |
| `cid` | `cid` |  |  | `Y` | cid path parameter. |

### Returns {#espn_volleyball_game_broadcasts-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `channel` | Int64 | ESPN numeric channel identifier for the broadcast outlet carrying the event (e.g., 846). |
| `station` | String | Station or network label the broadcast airs on (e.g., "FanDuel SN WI"). |
| `slug` | String | URL-style slug for this broadcast listing (e.g., "fanduel-sn-wi"). |
| `priority` | Int64 | Display priority of this broadcast among the event's listings; lower numbers rank first (e.g., 1). |
| `lang` | String | Language code of the broadcast (e.g., "en"). |
| `region` | String | Region code where the broadcast is available (e.g., "us"). |
| `partnered` | Boolean | Whether the broadcast outlet is flagged as an ESPN partner (true/false). |
| `type_id` | Int64 | ESPN identifier of the broadcast type (e.g., 1 for television). |
| `type_short_name` | String | Abbreviated name of the broadcast type (e.g., "TV"). |
| `type_long_name` | String | Full name of the broadcast type (e.g., "Television"). |
| `type_slug` | String | URL-style slug for the broadcast type (e.g., "tv"). |
| `market_id` | Int64 | ESPN identifier of the broadcast market (e.g., 2). |
| `market_type` | String | Market the broadcast serves, such as "Home" or "Away" (e.g., "Home"). |
| `media_$ref` | String | URL of the ESPN Core API media resource describing the broadcasting outlet. |
| `media_id` | Int64 | ESPN identifier of the media outlet (e.g., 846). |
| `media_call_letters` | String | Call letters or short station label of the media outlet (e.g., "FanDuel SN WI"). |
| `media_name` | String | Full name of the media outlet (e.g., "FanDuel Sports Network Wisconsin"). |
| `media_short_name` | String | Abbreviated name of the media outlet (e.g., "FanDuel SN WI"). |
| `media_slug` | String | URL-style slug for the media outlet (e.g., "fanduel-sports-network-wisconsin"). |
| `media_logos` | String | JSON-encoded list of logo image nodes for the media outlet, each with href, alt, width, height, rel and lastUpdated. |
| `media_group_id` | Int64 | ESPN id of the media group that owns the broadcaster. |
| `media_group_name` | String | Media group (e.g. "Disney"). |
| `media_group_slug` | String | URL slug of the media group. |
| `competition_$ref` | String | URL of the ESPN Core API competition resource for the event these broadcasts belong to. |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_volleyball_game_broadcasts-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_volleyball_game_broadcasts-example}

```python
espn_volleyball_game_broadcasts(league='womens-college-volleyball', event_id='401933362')
```
