---
title: "Rugby union — ESPN core API (v2) — Game"
sidebar_label: "Game"
sidebar_position: 1
description: "Rugby union — ESPN core API (v2) — Game — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# Rugby union — ESPN core API (v2) — Game

## espn_rugby_game_competition

Event competition.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/rugby/leagues/180659/events/{event_id}/competitions/{cid}`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/rugby/leagues/180659/events/602514/competitions/602514](https://sports.core.api.espn.com/v2/sports/rugby/leagues/180659/events/602514/competitions/602514)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `180659` (required; no default). ESPN's league number, as text: `180659` Six Nations, `271937` Champions Cup, `289262` Major League Rugby, `164205` Rugby World Cup, `242041` Super Rugby Pacific, `267979` Premiership, `270557` United Rugby Championship, `270559` Top 14, `244293` Rugby Championship. https://sports.core.api.espn.com/v2/sports/rugby/leagues lists all 25. |
| `event_id` | `event_id` |  | `Y` |  | event_id path parameter. |
| `cid` | `cid` |  |  | `Y` | cid path parameter. |

### Returns {#espn_rugby_game_competition-returns}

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
| `venue_short_name` | String | Venue name shortened for narrow tables. |
| `venue_address_city` | String | City where the venue is located (e.g., "Milwaukee"). |
| `venue_address_state` | String | State or region abbreviation where the venue is located (e.g., "WI"). |
| `venue_grass` | Boolean | Whether the venue's playing surface is natural grass. |
| `venue_indoor` | Boolean | Whether the venue is an indoor facility. |
| `venue_images` | String | JSON-encoded list of venue images, each with its URL, alt text, width, height, and relation. |
| `situation_$ref` | String | URL of the ESPN Core API resource with the current game situation for this competition. |
| `status_$ref` | String | URL of the ESPN Core API resource with the status (clock, period, completion state) of this competition. |
| `odds_$ref` | String | URL of the ESPN Core API resource with the betting odds for this competition. |
| `broadcasts_$ref` | String | URL of the ESPN Core API resource listing the broadcasts for this competition. |
| `details_$ref` | String | URL of the ESPN Core API resource with the play details for this competition. |
| `format_regulation_periods` | Int64 | Number of periods in regulation (e.g., 4). |
| `format_regulation_display_name` | String | Display name for a regulation period unit (e.g., "Quarter"). |
| `format_regulation_slug` | String | Slug for the regulation period unit (e.g., "quarter"). |
| `format_regulation_clock` | Float64 | Length of a regulation period in seconds (e.g., 720.0). |
| `relevancy_$ref` | String | URL of the ESPN Core API resource with the relevancy data for this competition. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_rugby_game_competition-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_rugby_game_competition-example}

```python
espn_rugby_game_competition(league='180659', event_id='602514')
```

## espn_rugby_game_teams

Event competitors.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/rugby/leagues/180659/events/{event_id}/competitions/{cid}/competitors`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/rugby/leagues/180659/events/602514/competitions/602514/competitors](https://sports.core.api.espn.com/v2/sports/rugby/leagues/180659/events/602514/competitions/602514/competitors)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `180659` (required; no default). ESPN's league number, as text: `180659` Six Nations, `271937` Champions Cup, `289262` Major League Rugby, `164205` Rugby World Cup, `242041` Super Rugby Pacific, `267979` Premiership, `270557` United Rugby Championship, `270559` Top 14, `244293` Rugby Championship. https://sports.core.api.espn.com/v2/sports/rugby/leagues lists all 25. |
| `event_id` | `event_id` |  | `Y` |  | event_id path parameter. |
| `cid` | `cid` |  |  | `Y` | cid path parameter. |

### Returns {#espn_rugby_game_teams-returns}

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

### Raises {#espn_rugby_game_teams-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_rugby_game_teams-example}

```python
espn_rugby_game_teams(league='180659', event_id='602514')
```

## espn_rugby_game_team

Event competitor.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/rugby/leagues/180659/events/{event_id}/competitions/{cid}/competitors/{team_id}`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/rugby/leagues/180659/events/602514/competitions/602514/competitors/3](https://sports.core.api.espn.com/v2/sports/rugby/leagues/180659/events/602514/competitions/602514/competitors/3)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `180659` (required; no default). ESPN's league number, as text: `180659` Six Nations, `271937` Champions Cup, `289262` Major League Rugby, `164205` Rugby World Cup, `242041` Super Rugby Pacific, `267979` Premiership, `270557` United Rugby Championship, `270559` Top 14, `244293` Rugby Championship. https://sports.core.api.espn.com/v2/sports/rugby/leagues lists all 25. |
| `event_id` | `event_id` |  | `Y` |  | event_id path parameter. |
| `team_id` | `team_id` |  | `Y` |  | team_id path parameter. |
| `cid` | `cid` |  |  | `Y` | cid path parameter. |

### Returns {#espn_rugby_game_team-returns}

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

### Raises {#espn_rugby_game_team-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_rugby_game_team-example}

```python
espn_rugby_game_team(league='180659', event_id='602514', team_id='3')
```

## espn_rugby_game_team_roster

Event competitor roster.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/rugby/leagues/180659/events/{event_id}/competitions/{cid}/competitors/{team_id}/roster`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/rugby/leagues/180659/events/602514/competitions/602514/competitors/3/roster](https://sports.core.api.espn.com/v2/sports/rugby/leagues/180659/events/602514/competitions/602514/competitors/3/roster)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `180659` (required; no default). ESPN's league number, as text: `180659` Six Nations, `271937` Champions Cup, `289262` Major League Rugby, `164205` Rugby World Cup, `242041` Super Rugby Pacific, `267979` Premiership, `270557` United Rugby Championship, `270559` Top 14, `244293` Rugby Championship. https://sports.core.api.espn.com/v2/sports/rugby/leagues lists all 25. |
| `event_id` | `event_id` |  | `Y` |  | event_id path parameter. |
| `team_id` | `team_id` |  | `Y` |  | team_id path parameter. |
| `cid` | `cid` |  |  | `Y` | cid path parameter. |

### Returns {#espn_rugby_game_team_roster-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API resource for this team's event roster, the list of players listed for the team in the game. |
| `active` | Boolean | Whether the player is marked active for the game (true) or inactive (false). |
| `starter` | Boolean | Whether the player was in the starting lineup for the game (true) or came off the bench (false). |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_rugby_game_team_roster-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_rugby_game_team_roster-example}

```python
espn_rugby_game_team_roster(league='180659', event_id='602514', team_id='3')
```

## espn_rugby_game_team_linescores

Event competitor linescores.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/rugby/leagues/180659/events/{event_id}/competitions/{cid}/competitors/{team_id}/linescores`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/rugby/leagues/180659/events/602514/competitions/602514/competitors/3/linescores](https://sports.core.api.espn.com/v2/sports/rugby/leagues/180659/events/602514/competitions/602514/competitors/3/linescores)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `180659` (required; no default). ESPN's league number, as text: `180659` Six Nations, `271937` Champions Cup, `289262` Major League Rugby, `164205` Rugby World Cup, `242041` Super Rugby Pacific, `267979` Premiership, `270557` United Rugby Championship, `270559` Top 14, `244293` Rugby Championship. https://sports.core.api.espn.com/v2/sports/rugby/leagues lists all 25. |
| `event_id` | `event_id` |  | `Y` |  | event_id path parameter. |
| `team_id` | `team_id` |  | `Y` |  | team_id path parameter. |
| `cid` | `cid` |  |  | `Y` | cid path parameter. |

### Returns {#espn_rugby_game_team_linescores-returns}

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

### Raises {#espn_rugby_game_team_linescores-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_rugby_game_team_linescores-example}

```python
espn_rugby_game_team_linescores(league='180659', event_id='602514', team_id='3')
```

## espn_rugby_game_team_statistics

Event competitor statistics.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/rugby/leagues/180659/events/{event_id}/competitions/{cid}/competitors/{team_id}/statistics`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/rugby/leagues/180659/events/602514/competitions/602514/competitors/3/statistics](https://sports.core.api.espn.com/v2/sports/rugby/leagues/180659/events/602514/competitions/602514/competitors/3/statistics)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `180659` (required; no default). ESPN's league number, as text: `180659` Six Nations, `271937` Champions Cup, `289262` Major League Rugby, `164205` Rugby World Cup, `242041` Super Rugby Pacific, `267979` Premiership, `270557` United Rugby Championship, `270559` Top 14, `244293` Rugby Championship. https://sports.core.api.espn.com/v2/sports/rugby/leagues lists all 25. |
| `event_id` | `event_id` |  | `Y` |  | event_id path parameter. |
| `team_id` | `team_id` |  | `Y` |  | team_id path parameter. |
| `cid` | `cid` |  |  | `Y` | cid path parameter. |

### Returns {#espn_rugby_game_team_statistics-returns}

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

### Raises {#espn_rugby_game_team_statistics-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_rugby_game_team_statistics-example}

```python
espn_rugby_game_team_statistics(league='180659', event_id='602514', team_id='3')
```

## espn_rugby_game_plays

Event plays.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/rugby/leagues/180659/events/{event_id}/competitions/{cid}/plays`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/rugby/leagues/180659/events/602514/competitions/602514/plays?limit=1000&page=1](https://sports.core.api.espn.com/v2/sports/rugby/leagues/180659/events/602514/competitions/602514/plays?limit=1000&page=1)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `180659` (required; no default). ESPN's league number, as text: `180659` Six Nations, `271937` Champions Cup, `289262` Major League Rugby, `164205` Rugby World Cup, `242041` Super Rugby Pacific, `267979` Premiership, `270557` United Rugby Championship, `270559` Top 14, `244293` Rugby Championship. https://sports.core.api.espn.com/v2/sports/rugby/leagues lists all 25. |
| `event_id` | `event_id` |  | `Y` |  | event_id path parameter. |
| `cid` | `cid` |  |  | `Y` | cid path parameter. |
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |
| `page` | `page` |  |  | `Y` | page query parameter. |

### Returns {#espn_rugby_game_plays-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API resource for this individual play within the event's plays collection. |
| `id` | Int64 | ESPN identifier for the play, built from the event id plus a play sequence suffix. |
| `sequence_number` | String | Sequence number ordering the plays within the event, stored as text (e.g., "4"). |
| `type_id` | Int64 | ESPN identifier of the play type (e.g., 615 for a jump ball). |
| `type_text` | String | Name of the play type (e.g., "Jumpball"). |
| `away_score` | Int64 | Away team's score immediately after this play. |
| `home_score` | Int64 | Home team's score immediately after this play. |
| `period_number` | Int64 | Number of the period in which the play occurred (e.g., 1 for the first quarter). |
| `clock_value` | Float64 | Game clock remaining in the period when the play occurred, in seconds (e.g., 720.0). |
| `clock_display_value` | String | Game clock remaining in the period when the play occurred, as a minutes:seconds string (e.g., "12:00"). |
| `priority` | Boolean | Whether ESPN flags the play as a priority (highlighted) play. |
| `modified` | String | UTC timestamp of the play's last modification, formatted to the minute (e.g., "2023-11-09T01:10Z"). |
| `team_$ref` | String | URL of the ESPN Core API resource for the team the play is attributed to, for the season. |
| `added_clock_value` | Float64 | Stoppage time in seconds. |
| `added_clock_display_value` | String | Match minute as ESPN shows it, stoppage time included. |
| `team_id` | Int64 | ESPN id of the team making the play, read from the play's team link. |
| `athlete_id` | Int64 | ESPN id of the first player ESPN lists on the play. The order is ESPN's and differs by sport and play type. First come the passer, rusher or kicker (football), the shooter or the player coming in (basketball), the shooter or faceoff winner (hockey), the pitcher (baseball), the scorer, fouler or player coming on (soccer). |
| `athlete2_id` | Int64 | ESPN id of the second player ESPN lists on the play, if any. For example the receiver or tackler (football), the player who assisted, blocked or went out (basketball), the goalkeeper on a save (hockey), the batter (baseball), the player who assisted, was fouled or went off (soccer). |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_rugby_game_plays-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_rugby_game_plays-example}

```python
espn_rugby_game_plays(league='180659', event_id='602514')
```

## espn_rugby_game_play

Event play.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/rugby/leagues/180659/events/{event_id}/competitions/{cid}/plays/{play_id}`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/rugby/leagues/180659/events/602514/competitions/602514/plays/1833146](https://sports.core.api.espn.com/v2/sports/rugby/leagues/180659/events/602514/competitions/602514/plays/1833146)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `180659` (required; no default). ESPN's league number, as text: `180659` Six Nations, `271937` Champions Cup, `289262` Major League Rugby, `164205` Rugby World Cup, `242041` Super Rugby Pacific, `267979` Premiership, `270557` United Rugby Championship, `270559` Top 14, `244293` Rugby Championship. https://sports.core.api.espn.com/v2/sports/rugby/leagues lists all 25. |
| `event_id` | `event_id` |  | `Y` |  | event_id path parameter. |
| `play_id` | `play_id` |  | `Y` |  | play_id path parameter. |
| `cid` | `cid` |  |  | `Y` | cid path parameter. |

### Returns {#espn_rugby_game_play-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API resource for this play within its event. |
| `id` | Int64 | Unique ESPN identifier for the play, built from the event id plus a play suffix (e.g., 4015847934). |
| `sequence_number` | String | Ordering number of the play within the game, stored as text; sorts plays chronologically. |
| `away_score` | Int64 | Away team's score immediately after this play. |
| `home_score` | Int64 | Home team's score immediately after this play. |
| `priority` | Boolean | Whether ESPN flags the play as a priority (highlighted) play. |
| `modified` | String | UTC timestamp, to the minute, of the last modification to the play record (e.g., "2023-11-09T01:10Z"). |
| `participants` | String | JSON-encoded list of players involved in the play, each with an order and ESPN Core API links to the athlete, position and statistics resources. |
| `type_id` | Int64 | ESPN identifier for the play type (e.g., 615 for a jump ball). |
| `type_text` | String | Name of the play type (e.g., "Jumpball"). |
| `period_number` | Int64 | Number of the period (quarter, half or period, by sport) in which the play occurred; overtime periods continue the count. |
| `clock_value` | Float64 | Game clock remaining in the period when the play occurred, in seconds (e.g., 720.0). |
| `clock_display_value` | String | Game clock remaining in the period when the play occurred, as displayed (e.g., "12:00"). |
| `team_$ref` | String | URL of the ESPN Core API team resource (for the season) for the team the play is credited to. |
| `added_clock_value` | Float64 | Stoppage time in seconds. |
| `added_clock_display_value` | String | Match minute as ESPN shows it, stoppage time included. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_rugby_game_play-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_rugby_game_play-example}

```python
espn_rugby_game_play(league='180659', event_id='602514', play_id='1833146')
```

## espn_rugby_game_situation

Event situation.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/rugby/leagues/180659/events/{event_id}/competitions/{cid}/situation`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/rugby/leagues/180659/events/602514/competitions/602514/situation](https://sports.core.api.espn.com/v2/sports/rugby/leagues/180659/events/602514/competitions/602514/situation)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `180659` (required; no default). ESPN's league number, as text: `180659` Six Nations, `271937` Champions Cup, `289262` Major League Rugby, `164205` Rugby World Cup, `242041` Super Rugby Pacific, `267979` Premiership, `270557` United Rugby Championship, `270559` Top 14, `244293` Rugby Championship. https://sports.core.api.espn.com/v2/sports/rugby/leagues lists all 25. |
| `event_id` | `event_id` |  | `Y` |  | event_id path parameter. |
| `cid` | `cid` |  |  | `Y` | cid path parameter. |

### Returns {#espn_rugby_game_situation-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API event situation resource for this game, which holds the live foul, timeout and last-play state. |
| `last_play_$ref` | String | URL of the ESPN Core API play resource for the most recent play in the game. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_rugby_game_situation-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_rugby_game_situation-example}

```python
espn_rugby_game_situation(league='180659', event_id='602514')
```

## espn_rugby_game_status

Event status.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/rugby/leagues/180659/events/{event_id}/competitions/{cid}/status`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/rugby/leagues/180659/events/602514/competitions/602514/status](https://sports.core.api.espn.com/v2/sports/rugby/leagues/180659/events/602514/competitions/602514/status)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `180659` (required; no default). ESPN's league number, as text: `180659` Six Nations, `271937` Champions Cup, `289262` Major League Rugby, `164205` Rugby World Cup, `242041` Super Rugby Pacific, `267979` Premiership, `270557` United Rugby Championship, `270559` Top 14, `244293` Rugby Championship. https://sports.core.api.espn.com/v2/sports/rugby/leagues lists all 25. |
| `event_id` | `event_id` |  | `Y` |  | event_id path parameter. |
| `cid` | `cid` |  |  | `Y` | cid path parameter. |

### Returns {#espn_rugby_game_status-returns}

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

### Raises {#espn_rugby_game_status-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_rugby_game_status-example}

```python
espn_rugby_game_status(league='180659', event_id='602514')
```
