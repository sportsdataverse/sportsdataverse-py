---
title: "Racing (F1, IndyCar, NASCAR) — ESPN core API (v2) — Game"
sidebar_label: "Game"
sidebar_position: 1
description: "Racing (F1, IndyCar, NASCAR) — ESPN core API (v2) — Game — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# Racing (F1, IndyCar, NASCAR) — ESPN core API (v2) — Game

## espn_racing_game_competition

Event competition.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/racing/leagues/f1/events/{event_id}/competitions/{cid}`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/racing/leagues/f1/events/600057451/competitions/401839147](https://sports.core.api.espn.com/v2/sports/racing/leagues/f1/events/600057451/competitions/401839147)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `f1` (required; no default). `f1` (Formula 1), `irl` (IndyCar), `nascar-premier` (Cup Series), `nascar-secondary` (O'Reilly Series, formerly Xfinity) or `nascar-truck` (Truck Series). |
| `event_id` | `event_id` |  | `Y` |  | ESPN event id: one race weekend, from the scoreboard's ``event_id``. |
| `cid` | `cid` |  |  | `Y` | Session (competition) id, from the scoreboard's ``session_id``. The default, ``event_id``, is right for NASCAR and IndyCar; Formula 1 needs it. |

### Returns {#espn_racing_game_competition-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `event_id` | Int64 | ESPN event id of the race weekend; the wrappers' event_id argument. |
| `session_id` | Int64 | ESPN competition id of the session; the wrappers' cid argument. NASCAR and IndyCar reuse the event id. |
| `session` | String | Session as ESPN codes it (e.g. "Race", "Qual", "FP1"); null when ESPN names none, as for NASCAR and IndyCar. |
| `session_date` | String | Scheduled start of the session as ESPN sends it (ISO 8601, UTC). |
| `position` | Int64 | Place in the session's order, 1 the best; null when ESPN gives none. |
| `start_position` | Int64 | Place on the starting grid; null for practice and qualifying. |
| `athlete_id` | Int64 | ESPN athlete id of the driver. |
| `winner` | Boolean | True for the driver ESPN flags as the winner. Null when ESPN flags nobody, as in several 2026 NASCAR races. |
| `vehicle_number` | String | Car number, as text. |
| `manufacturer` | String | Manufacturer or constructor (e.g. "Chevrolet", "McLaren"). |
| `team` | String | Team that entered the car; null when ESPN names none. |
| `sponsor` | String | Main sponsor on the car. |
| `owner` | String | Owner of the car. |
| `crew_chief` | String | Crew chief; ESPN lists one for NASCAR. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_racing_game_competition-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_racing_game_competition-example}

```python
espn_racing_game_competition(league='f1', event_id='600057451', cid='401839147')
```

## espn_racing_game_teams

Event competitors.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/racing/leagues/f1/events/{event_id}/competitions/{cid}/competitors`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/racing/leagues/f1/events/600057451/competitions/401839147/competitors](https://sports.core.api.espn.com/v2/sports/racing/leagues/f1/events/600057451/competitions/401839147/competitors)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `f1` (required; no default). `f1` (Formula 1), `irl` (IndyCar), `nascar-premier` (Cup Series), `nascar-secondary` (O'Reilly Series, formerly Xfinity) or `nascar-truck` (Truck Series). |
| `event_id` | `event_id` |  | `Y` |  | ESPN event id: one race weekend, from the scoreboard's ``event_id``. |
| `cid` | `cid` |  |  | `Y` | Session (competition) id, from the scoreboard's ``session_id``. The default, ``event_id``, is right for NASCAR and IndyCar; Formula 1 needs it. |

### Returns {#espn_racing_game_teams-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `event_id` | Int64 | ESPN event id of the race weekend; the wrappers' event_id argument. |
| `session_id` | Int64 | ESPN competition id of the session; the wrappers' cid argument. NASCAR and IndyCar reuse the event id. |
| `session` | String | Session as ESPN codes it (e.g. "Race", "Qual", "FP1"); null when ESPN names none, as for NASCAR and IndyCar. |
| `session_date` | String | Scheduled start of the session as ESPN sends it (ISO 8601, UTC). |
| `position` | Int64 | Place in the session's order, 1 the best; null when ESPN gives none. |
| `start_position` | Int64 | Place on the starting grid; null for practice and qualifying. |
| `athlete_id` | Int64 | ESPN athlete id of the driver. |
| `winner` | Boolean | Whether this competitor won the event (true for the winner, false for the loser). |
| `vehicle_number` | String | Car number, as text. |
| `manufacturer` | String | Manufacturer or constructor (e.g. "Chevrolet", "McLaren"). |
| `team` | String | Team that entered the car; null when ESPN names none. |
| `sponsor` | String | Main sponsor on the car. |
| `owner` | String | Owner of the car. |
| `crew_chief` | String | Crew chief; ESPN lists one for NASCAR. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_racing_game_teams-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_racing_game_teams-example}

```python
espn_racing_game_teams(league='f1', event_id='600057451', cid='401839147')
```

## espn_racing_game_team

Event competitor.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/racing/leagues/f1/events/{event_id}/competitions/{cid}/competitors/{team_id}`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/racing/leagues/f1/events/600057451/competitions/401839147/competitors/4665](https://sports.core.api.espn.com/v2/sports/racing/leagues/f1/events/600057451/competitions/401839147/competitors/4665)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `f1` (required; no default). `f1` (Formula 1), `irl` (IndyCar), `nascar-premier` (Cup Series), `nascar-secondary` (O'Reilly Series, formerly Xfinity) or `nascar-truck` (Truck Series). |
| `event_id` | `event_id` |  | `Y` |  | ESPN event id: one race weekend, from the scoreboard's ``event_id``. |
| `team_id` | `team_id` |  | `Y` |  | Driver id, the same number as ``athlete_id``. |
| `cid` | `cid` |  |  | `Y` | Session (competition) id, from the scoreboard's ``session_id``. The default, ``event_id``, is right for NASCAR and IndyCar; Formula 1 needs it. |

### Returns {#espn_racing_game_team-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `event_id` | Int64 | ESPN event id of the race weekend; the wrappers' event_id argument. |
| `session_id` | Int64 | ESPN competition id of the session; the wrappers' cid argument. NASCAR and IndyCar reuse the event id. |
| `session` | String | Session as ESPN codes it (e.g. "Race", "Qual", "FP1"); null when ESPN names none, as for NASCAR and IndyCar. |
| `session_date` | String | Scheduled start of the session as ESPN sends it (ISO 8601, UTC). |
| `position` | Int64 | Place in the session's order, 1 the best; null when ESPN gives none. |
| `start_position` | Int64 | Place on the starting grid; null for practice and qualifying. |
| `athlete_id` | Int64 | ESPN athlete id of the driver. |
| `winner` | Boolean | True if this competitor won the event, false otherwise. |
| `vehicle_number` | String | Car number, as text. |
| `manufacturer` | String | Manufacturer or constructor (e.g. "Chevrolet", "McLaren"). |
| `team` | String | Team that entered the car; null when ESPN names none. |
| `sponsor` | String | Main sponsor on the car. |
| `owner` | String | Owner of the car. |
| `crew_chief` | String | Crew chief; ESPN lists one for NASCAR. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_racing_game_team-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_racing_game_team-example}

```python
espn_racing_game_team(league='f1', event_id='600057451', team_id='4665', cid='401839147')
```

## espn_racing_game_team_statistics

Event competitor statistics.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/racing/leagues/f1/events/{event_id}/competitions/{cid}/competitors/{team_id}/statistics`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/racing/leagues/f1/events/600057451/competitions/401839147/competitors/4665/statistics](https://sports.core.api.espn.com/v2/sports/racing/leagues/f1/events/600057451/competitions/401839147/competitors/4665/statistics)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `f1` (required; no default). `f1` (Formula 1), `irl` (IndyCar), `nascar-premier` (Cup Series), `nascar-secondary` (O'Reilly Series, formerly Xfinity) or `nascar-truck` (Truck Series). |
| `event_id` | `event_id` |  | `Y` |  | ESPN event id: one race weekend, from the scoreboard's ``event_id``. |
| `team_id` | `team_id` |  | `Y` |  | Driver id, the same number as ``athlete_id``. |
| `cid` | `cid` |  |  | `Y` | Session (competition) id, from the scoreboard's ``session_id``. The default, ``event_id``, is right for NASCAR and IndyCar; Formula 1 needs it. |

### Returns {#espn_racing_game_team_statistics-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `split_name` | String | Name of the stat split; null when ESPN names none. |
| `category_name` | String | Stat category; racing has one, "general". |
| `stat_name` | String | Statistic name (e.g. "avgSpeed", "poleSpeed"). |
| `stat_abbreviation` | String | Statistic abbreviation. |
| `stat_value` | Float64 | Value as a number. |
| `stat_display_value` | String | Value as ESPN shows it. |
| `stat_description` | String | What the statistic measures (e.g. "Average car speed"). |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_racing_game_team_statistics-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_racing_game_team_statistics-example}

```python
espn_racing_game_team_statistics(league='f1', event_id='600057451', team_id='4665', cid='401839147')
```

## espn_racing_game_status

Event status.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/racing/leagues/f1/events/{event_id}/competitions/{cid}/status`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/racing/leagues/f1/events/600057451/competitions/401839147/status](https://sports.core.api.espn.com/v2/sports/racing/leagues/f1/events/600057451/competitions/401839147/status)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `f1` (required; no default). `f1` (Formula 1), `irl` (IndyCar), `nascar-premier` (Cup Series), `nascar-secondary` (O'Reilly Series, formerly Xfinity) or `nascar-truck` (Truck Series). |
| `event_id` | `event_id` |  | `Y` |  | ESPN event id: one race weekend, from the scoreboard's ``event_id``. |
| `cid` | `cid` |  |  | `Y` | Session (competition) id, from the scoreboard's ``session_id``. The default, ``event_id``, is right for NASCAR and IndyCar; Formula 1 needs it. |

### Returns {#espn_racing_game_status-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API event status resource for this event (the status of one game). |
| `clock` | Float64 | Seconds remaining on the game clock in the current period, as a number (e.g., 0.0 when a period has ended). |
| `display_clock` | String | Game clock formatted for display (e.g., "0.0"). |
| `period` | Int64 | Number of the period the game is in or ended in (e.g., 4 for the fourth quarter). |
| `flag` | String | Flag being shown (e.g. "CHECKER", "GREEN", "YELLOW"). |
| `type_id` | Int64 | ESPN numeric identifier of the status type (e.g., 3 for a final game). |
| `type_name` | String | ESPN constant name of the status type (e.g., "STATUS_FINAL"). |
| `type_state` | String | Coarse game state: "pre" for not started, "in" for in progress, "post" for finished (e.g., "post"). |
| `type_completed` | Boolean | Whether the game has finished (true once the status is final). |
| `type_description` | String | Short description of the event status (e.g., "Final"). |
| `type_detail` | String | Detailed status text shown for the event (e.g., "Final"). |
| `type_short_detail` | String | Abbreviated status text for compact display (e.g., "Final"). |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_racing_game_status-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_racing_game_status-example}

```python
espn_racing_game_status(league='f1', event_id='600057451', cid='401839147')
```

## espn_racing_game_broadcasts

Event broadcasts.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/racing/leagues/f1/events/{event_id}/competitions/{cid}/broadcasts`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/racing/leagues/f1/events/600057451/competitions/401839147/broadcasts](https://sports.core.api.espn.com/v2/sports/racing/leagues/f1/events/600057451/competitions/401839147/broadcasts)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `f1` (required; no default). `f1` (Formula 1), `irl` (IndyCar), `nascar-premier` (Cup Series), `nascar-secondary` (O'Reilly Series, formerly Xfinity) or `nascar-truck` (Truck Series). |
| `event_id` | `event_id` |  | `Y` |  | ESPN event id: one race weekend, from the scoreboard's ``event_id``. |
| `cid` | `cid` |  |  | `Y` | Session (competition) id, from the scoreboard's ``session_id``. The default, ``event_id``, is right for NASCAR and IndyCar; Formula 1 needs it. |

### Returns {#espn_racing_game_broadcasts-returns}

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
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_racing_game_broadcasts-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_racing_game_broadcasts-example}

```python
espn_racing_game_broadcasts(league='f1', event_id='600057451', cid='401839147')
```

## espn_racing_game_competitions

The competitions of one event: tennis matches, the bouts of a fight card or racing sessions.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/racing/leagues/f1/events/{event_id}/competitions`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/racing/leagues/f1/events/600057451/competitions?limit=1000&page=1](https://sports.core.api.espn.com/v2/sports/racing/leagues/f1/events/600057451/competitions?limit=1000&page=1)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `f1` (required; no default). `f1` (Formula 1), `irl` (IndyCar), `nascar-premier` (Cup Series), `nascar-secondary` (O'Reilly Series, formerly Xfinity) or `nascar-truck` (Truck Series). |
| `event_id` | `event_id` |  | `Y` |  | ESPN event id: one race weekend, from the scoreboard's ``event_id``. |
| `limit` | `limit` |  |  | `Y` | Competitions per page. |
| `page` | `page` |  |  | `Y` | Page of the competitions, from 1. |

### Returns {#espn_racing_game_competitions-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `event_id` | Int64 | ESPN event id of the race weekend; the wrappers' event_id argument. |
| `session_id` | Int64 | ESPN competition id of the session; the wrappers' cid argument. NASCAR and IndyCar reuse the event id. |
| `session` | String | Session as ESPN codes it (e.g. "Race", "Qual", "FP1"); null when ESPN names none, as for NASCAR and IndyCar. |
| `session_date` | String | Scheduled start of the session as ESPN sends it (ISO 8601, UTC). |
| `position` | Int64 | Place in the session's order, 1 the best; null when ESPN gives none. |
| `start_position` | Int64 | Place on the starting grid; null for practice and qualifying. |
| `athlete_id` | Int64 | ESPN athlete id of the driver. |
| `winner` | Boolean | True for the driver ESPN flags as the winner. Null when ESPN flags nobody, as in several 2026 NASCAR races. |
| `vehicle_number` | String | Car number, as text. |
| `manufacturer` | String | Manufacturer or constructor (e.g. "Chevrolet", "McLaren"). |
| `team` | String | Team that entered the car; null when ESPN names none. |
| `sponsor` | String | Main sponsor on the car. |
| `owner` | String | Owner of the car. |
| `crew_chief` | String | Crew chief; ESPN lists one for NASCAR. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_racing_game_competitions-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_racing_game_competitions-example}

```python
espn_racing_game_competitions(league='f1', event_id='600057451')
```

## espn_racing_game_statistics

Totals of one race or session, such as lead changes and cautions.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/racing/leagues/f1/events/{event_id}/competitions/{cid}/statistics`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/racing/leagues/f1/events/600057451/competitions/401839147/statistics](https://sports.core.api.espn.com/v2/sports/racing/leagues/f1/events/600057451/competitions/401839147/statistics)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `f1` (required; no default). `f1` (Formula 1), `irl` (IndyCar), `nascar-premier` (Cup Series), `nascar-secondary` (O'Reilly Series, formerly Xfinity) or `nascar-truck` (Truck Series). |
| `event_id` | `event_id` |  | `Y` |  | ESPN event id: one race weekend, from the scoreboard's ``event_id``. |
| `cid` | `cid` |  |  | `Y` | Session (competition) id, from the scoreboard's ``session_id``. The default, ``event_id``, is right for NASCAR and IndyCar; Formula 1 needs it. |

### Returns {#espn_racing_game_statistics-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `split_name` | String | Name of the stat split; null when ESPN names none. |
| `category_name` | String | Stat category; racing has one, "general". |
| `stat_name` | String | Statistic name (e.g. "avgSpeed", "poleSpeed"). |
| `stat_abbreviation` | String | Statistic abbreviation. |
| `stat_value` | Float64 | Value as a number. |
| `stat_display_value` | String | Value as ESPN shows it. |
| `stat_description` | String | What the statistic measures (e.g. "Average car speed"). |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_racing_game_statistics-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_racing_game_statistics-example}

```python
espn_racing_game_statistics(league='f1', event_id='600057451', cid='401839147')
```

## espn_racing_game_team_status

A driver's status in one session (running, retired, laps down); Formula 1 only.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/racing/leagues/f1/events/{event_id}/competitions/{cid}/competitors/{team_id}/status`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/racing/leagues/f1/events/600057451/competitions/401839147/competitors/4665/status](https://sports.core.api.espn.com/v2/sports/racing/leagues/f1/events/600057451/competitions/401839147/competitors/4665/status)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `f1` (required; no default). `f1` (Formula 1), `irl` (IndyCar), `nascar-premier` (Cup Series), `nascar-secondary` (O'Reilly Series, formerly Xfinity) or `nascar-truck` (Truck Series). |
| `event_id` | `event_id` |  | `Y` |  | ESPN event id: one race weekend, from the scoreboard's ``event_id``. |
| `team_id` | `team_id` |  | `Y` |  | Driver id, the same number as ``athlete_id``. |
| `cid` | `cid` |  |  | `Y` | Session (competition) id, from the scoreboard's ``session_id``. The default, ``event_id``, is right for NASCAR and IndyCar; Formula 1 needs it. |

### Returns {#espn_racing_game_team_status-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API driver's status. |
| `period` | Int64 | Laps completed, which ESPN keeps in the period field. |
| `display_value` | String | Status as ESPN shows it (e.g. "Classified"). |
| `type_id` | Int64 | ESPN id of the status. |
| `type_name` | String | Status name (e.g. "STATUS_CLASSIFIED"). |
| `type_state` | String | State of the session: "pre", "in" or "post". |
| `type_completed` | Boolean | True once the driver's session is over. |
| `type_description` | String | Status in words. |
| `type_detail` | String | ESPN's longer text for the status, e.g. how the result came about. |
| `type_short_detail` | String | Short status detail. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_racing_game_team_status-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_racing_game_team_status-example}

```python
espn_racing_game_team_status(league='f1', event_id='600057451', cid='401839147', team_id='4665')
```
