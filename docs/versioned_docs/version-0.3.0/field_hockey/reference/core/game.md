---
title: "Field hockey — ESPN core API (v2) — Game"
sidebar_label: "Game"
sidebar_position: 1
description: "Field hockey — ESPN core API (v2) — Game — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# Field hockey — ESPN core API (v2) — Game

## espn_field_hockey_game_competition

Event competition.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/field-hockey/leagues/womens-college-field-hockey/events/{event_id}/competitions/{cid}`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/field-hockey/leagues/womens-college-field-hockey/events/401920142/competitions/401920142](https://sports.core.api.espn.com/v2/sports/field-hockey/leagues/womens-college-field-hockey/events/401920142/competitions/401920142)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `womens-college-field-hockey` (required; no default). `womens-college-field-hockey`, the only league https://sports.core.api.espn.com/v2/sports/field-hockey/leagues lists. |
| `event_id` | `event_id` |  | `Y` |  | event_id path parameter. |
| `cid` | `cid` |  |  | `Y` | cid path parameter. |

### Returns {#espn_field_hockey_game_competition-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API resource for this competition (the event's competition record). |
| `id` | Int64 | ESPN numeric identifier of the competition, which matches the event id (e.g., 401584793). |
| `guid` | String | Globally unique identifier (UUID) ESPN assigns to the competition. |
| `uid` | String | ESPN universal identifier for the competition (e.g., "s:40~l:46~e:401584793~c:401584793"), encoding sport, league, event and competition. |
| `date` | String | Scheduled start date and time of the competition in UTC, ISO 8601 form (e.g., "2023-11-09T01:00Z"). |
| `last_updated` | String | Last change to the record as ESPN sends it (ISO 8601, UTC). |
| `attendance` | Int64 | Reported number of spectators at the game (e.g., 17341). |
| `necessary` | Boolean | ESPN flag indicating the competition is a necessary game. Its precise meaning is not documented. |
| `time_valid` | Boolean | Whether the scheduled start time is confirmed as valid. |
| `neutral_site` | Boolean | Whether the game is played at a neutral site rather than a team's home venue. |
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
| `game_source_id` | Int64 | Numeric identifier of the data source for the game-level data. |
| `game_source_description` | String | Description of the data source for the game-level data (e.g., "basic/manual"). |
| `game_source_state` | String | Coverage level of the game data source (e.g., "basic"). |
| `linescore_source_id` | Int64 | Numeric identifier of the data source that supplies the linescores. |
| `linescore_source_description` | String | Description of the data source that supplies the linescores (e.g., "basic/manual"). |
| `linescore_source_state` | String | Coverage level of the linescore data source (e.g., "basic"). |
| `status_$ref` | String | URL of the ESPN Core API resource with the status (clock, period, completion state) of this competition. |
| `broadcasts_$ref` | String | URL of the ESPN Core API resource listing the broadcasts for this competition. |
| `format_regulation_periods` | Int64 | Number of periods in regulation (e.g., 4). |
| `format_regulation_display_name` | String | Display name for a regulation period unit (e.g., "Quarter"). |
| `format_regulation_slug` | String | Slug for the regulation period unit (e.g., "quarter"). |
| `format_regulation_clock` | Float64 | Length of a regulation period in seconds (e.g., 720.0). |
| `format_overtime_periods` | Int64 | Overtime periods the rules allow. |
| `format_overtime_display_name` | String | Display name for an overtime period unit (e.g., "Quarter"). |
| `format_overtime_slug` | String | Slug for the overtime period unit (e.g., "quarter"). |
| `format_overtime_clock` | Float64 | Length of an overtime period in seconds (e.g., 300.0). |
| `format_sudden_death_periods` | Int64 | Sudden-death periods the rules allow. |
| `format_sudden_death_clock` | Float64 | Length of a sudden-death period in seconds. |
| `format_shootout_periods` | Int64 | Shootout rounds the rules allow. |
| `format_shootout_display_name` | String | Shootout name (e.g. "Penalty Stroke"). |
| `format_shootout_slug` | String | URL slug of the shootout. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_field_hockey_game_competition-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_field_hockey_game_competition-example}

```python
espn_field_hockey_game_competition(league='womens-college-field-hockey', event_id='401920142')
```

## espn_field_hockey_game_teams

Event competitors.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/field-hockey/leagues/womens-college-field-hockey/events/{event_id}/competitions/{cid}/competitors`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/field-hockey/leagues/womens-college-field-hockey/events/401920142/competitions/401920142/competitors](https://sports.core.api.espn.com/v2/sports/field-hockey/leagues/womens-college-field-hockey/events/401920142/competitions/401920142/competitors)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `womens-college-field-hockey` (required; no default). `womens-college-field-hockey`, the only league https://sports.core.api.espn.com/v2/sports/field-hockey/leagues lists. |
| `event_id` | `event_id` |  | `Y` |  | event_id path parameter. |
| `cid` | `cid` |  |  | `Y` | cid path parameter. |

### Returns {#espn_field_hockey_game_teams-returns}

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
| `record_$ref` | String | URL of the ESPN Core API resource with this competitor's win-loss record in the event. |
| `curated_rank_current` | Int64 | Place in the poll; 99 means unranked. |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_field_hockey_game_teams-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_field_hockey_game_teams-example}

```python
espn_field_hockey_game_teams(league='womens-college-field-hockey', event_id='401920142')
```

## espn_field_hockey_game_team

Event competitor.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/field-hockey/leagues/womens-college-field-hockey/events/{event_id}/competitions/{cid}/competitors/{team_id}`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/field-hockey/leagues/womens-college-field-hockey/events/401920142/competitions/401920142/competitors/77](https://sports.core.api.espn.com/v2/sports/field-hockey/leagues/womens-college-field-hockey/events/401920142/competitions/401920142/competitors/77)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `womens-college-field-hockey` (required; no default). `womens-college-field-hockey`, the only league https://sports.core.api.espn.com/v2/sports/field-hockey/leagues lists. |
| `event_id` | `event_id` |  | `Y` |  | event_id path parameter. |
| `team_id` | `team_id` |  | `Y` |  | team_id path parameter. |
| `cid` | `cid` |  |  | `Y` | cid path parameter. |

### Returns {#espn_field_hockey_game_team-returns}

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
| `record_$ref` | String | URL of the ESPN Core API resource with this competitor's win-loss record entries. |
| `curated_rank_current` | Int64 | Place in the poll; 99 means unranked. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_field_hockey_game_team-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_field_hockey_game_team-example}

```python
espn_field_hockey_game_team(league='womens-college-field-hockey', event_id='401920142', team_id='77')
```

## espn_field_hockey_game_team_linescores

Event competitor linescores.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/field-hockey/leagues/womens-college-field-hockey/events/{event_id}/competitions/{cid}/competitors/{team_id}/linescores`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/field-hockey/leagues/womens-college-field-hockey/events/401920142/competitions/401920142/competitors/77/linescores](https://sports.core.api.espn.com/v2/sports/field-hockey/leagues/womens-college-field-hockey/events/401920142/competitions/401920142/competitors/77/linescores)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `womens-college-field-hockey` (required; no default). `womens-college-field-hockey`, the only league https://sports.core.api.espn.com/v2/sports/field-hockey/leagues lists. |
| `event_id` | `event_id` |  | `Y` |  | event_id path parameter. |
| `team_id` | `team_id` |  | `Y` |  | team_id path parameter. |
| `cid` | `cid` |  |  | `Y` | cid path parameter. |

### Returns {#espn_field_hockey_game_team_linescores-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `period` | Int64 | Period number as ESPN numbers it (quarter, half, inning or period, depending on the sport; later numbers are overtime or extra periods). When ESPN omits it, the item's position in the list (1 = first). |
| `$ref` | String | Core v2 URL of this period's linescore resource. |
| `value` | Float64 | Score the competitor recorded in the period (points, runs or goals, depending on the sport). |
| `display_value` | String | The period's score as ESPN displays it (a string, e.g., "24"). |
| `source_id` | Int64 | ESPN id of the linescore's data source (e.g., 1). |
| `source_description` | String | ESPN's name for the linescore's data source (e.g., "Basic/Manual"). |
| `source_state` | String | How much detail ESPN's source sends ("full" or "basic"). |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_field_hockey_game_team_linescores-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_field_hockey_game_team_linescores-example}

```python
espn_field_hockey_game_team_linescores(league='womens-college-field-hockey', event_id='401920142', team_id='77')
```

## espn_field_hockey_game_status

Event status.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/field-hockey/leagues/womens-college-field-hockey/events/{event_id}/competitions/{cid}/status`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/field-hockey/leagues/womens-college-field-hockey/events/401920142/competitions/401920142/status](https://sports.core.api.espn.com/v2/sports/field-hockey/leagues/womens-college-field-hockey/events/401920142/competitions/401920142/status)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `womens-college-field-hockey` (required; no default). `womens-college-field-hockey`, the only league https://sports.core.api.espn.com/v2/sports/field-hockey/leagues lists. |
| `event_id` | `event_id` |  | `Y` |  | event_id path parameter. |
| `cid` | `cid` |  |  | `Y` | cid path parameter. |

### Returns {#espn_field_hockey_game_status-returns}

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

### Raises {#espn_field_hockey_game_status-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_field_hockey_game_status-example}

```python
espn_field_hockey_game_status(league='womens-college-field-hockey', event_id='401920142')
```

## espn_field_hockey_game_broadcasts

Event broadcasts.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/field-hockey/leagues/womens-college-field-hockey/events/{event_id}/competitions/{cid}/broadcasts`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/field-hockey/leagues/womens-college-field-hockey/events/401920142/competitions/401920142/broadcasts](https://sports.core.api.espn.com/v2/sports/field-hockey/leagues/womens-college-field-hockey/events/401920142/competitions/401920142/broadcasts)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `womens-college-field-hockey` (required; no default). `womens-college-field-hockey`, the only league https://sports.core.api.espn.com/v2/sports/field-hockey/leagues lists. |
| `event_id` | `event_id` |  | `Y` |  | event_id path parameter. |
| `cid` | `cid` |  |  | `Y` | cid path parameter. |

### Returns {#espn_field_hockey_game_broadcasts-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `channel` | Int64 | ESPN numeric channel identifier for the broadcast outlet carrying the event (e.g., 846). |
| `station` | String | Station or network label the broadcast airs on (e.g., "FanDuel SN WI"). |
| `slug` | String | URL-style slug for this broadcast listing (e.g., "fanduel-sn-wi"). |
| `priority` | Int64 | Display priority of this broadcast among the event's listings; lower numbers rank first (e.g., 1). |
| `lang` | String | Language code of the broadcast (e.g., "en"). |
| `region` | String | Region code where the broadcast is available (e.g., "us"). |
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

### Raises {#espn_field_hockey_game_broadcasts-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_field_hockey_game_broadcasts-example}

```python
espn_field_hockey_game_broadcasts(league='womens-college-field-hockey', event_id='401920142')
```
