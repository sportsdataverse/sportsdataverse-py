---
title: "Tennis — ESPN core API (v2) — Game"
sidebar_label: "Game"
sidebar_position: 1
description: "Tennis — ESPN core API (v2) — Game — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# Tennis — ESPN core API (v2) — Game

## espn_tennis_game_competition

Event competition.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/tennis/leagues/atp/events/{event_id}/competitions/{cid}`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/tennis/leagues/atp/events/189-2026/competitions/182677](https://sports.core.api.espn.com/v2/sports/tennis/leagues/atp/events/189-2026/competitions/182677)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `atp` (required; no default). `atp` (men) or `wta` (women): the two https://sports.core.api.espn.com/v2/sports/tennis/leagues lists. For a tournament both tours play, the scoreboard returns every draw under either; the `espn_tennis_game*` functions return the asked tour's draws and mixed doubles. |
| `event_id` | `event_id` |  | `Y` |  | ESPN event id, ``<tournament id>-<season>`` (``189-2026`` is the 2026 US Open). |
| `cid` | `cid` |  |  | `Y` | Match (competition) id, from ``espn_tennis_game_competitions`` or the scoreboard's ``match_id``. Always pass it: the default, ``event_id``, is no match. |

### Returns {#espn_tennis_game_competition-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `event_id` | String | ESPN event id, the tournament in one season, as text: "<tournament id>-<season>" (e.g. "189-2026"). |
| `tournament_id` | Int64 | ESPN tournament id, the same every season (e.g. 189, the US Open); the number event_id starts with. |
| `match_id` | Int64 | ESPN competition id of the match; the wrappers' cid argument. |
| `match_date` | String | Scheduled start of the match as ESPN sends it (ISO 8601, UTC). |
| `time_valid` | Boolean | False when match_date is a placeholder because the start time is not set. |
| `draw` | String | Draw the match belongs to: "mens-singles", "womens-singles", "mens-doubles", "womens-doubles" or "mixed-doubles". Majors through the 2010s also have junior and senior draws (e.g. "boys-singles"). |
| `round_id` | Int64 | ESPN's number for the round (e.g. 11 for the first qualifying round). |
| `round` | String | Round name (e.g. "Round of 16", "Qualifying Final"). |
| `venue` | String | City and country of the tournament, as ESPN writes them (e.g. "New York, USA"). |
| `court` | String | Court the match is assigned to (e.g. "Court 5"); null when ESPN names none. |
| `winner` | Int64 | Side that won: 1 for the player_1 columns, 2 for player_2. Null before a result, and for the few walkovers ESPN completes without flagging a winner (score names one). |
| `score` | String | Result in one line, winner first (e.g. "Aneta Kucmova (CZE) bt Min Liu (CHN) 6-2 6-4"); it ends "ret" for a retirement and "w/o" for a walkover. Null before a result. A few finished matches from the 2010s keep a mid-match line ("leads 6-1 5-1"). |
| `player_1_id` | Int64 | ESPN athlete id of the first side's player (the first of a doubles pair). Null while the side is undecided, and for a bye. |
| `player_1_partner_id` | Int64 | ESPN athlete id of the first side's second player in doubles; null in singles. |
| `player_1_name` | String | Name of the first side's player, or of the pair in doubles. "TBD" while undecided, "Bye" for a bye. |
| `player_1_seed` | Int64 | Seed of the first side in this draw; null when unseeded. |
| `player_2_id` | Int64 | ESPN athlete id of the second side's player (the first of a doubles pair). Null while the side is undecided, and for a bye. |
| `player_2_partner_id` | Int64 | ESPN athlete id of the second side's second player in doubles; null in singles. |
| `player_2_name` | String | Name of the second side's player, or of the pair in doubles. "TBD" while undecided, "Bye" for a bye. |
| `player_2_seed` | Int64 | Seed of the second side in this draw; null when unseeded. |
| `count` | Int64 | Matches ESPN holds for the request across every page, the same on every row; more than the row count means this is one page of several. Null for a single match. |
| `page_count` | Int64 | Pages the matches span at the requested limit, the same on every row; above 1 means rows are missing from this frame. Null for a single match. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_tennis_game_competition-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_tennis_game_competition-example}

```python
espn_tennis_game_competition(league='atp', event_id='189-2026', cid='182677')
```

## espn_tennis_game_teams

Event competitors.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/tennis/leagues/atp/events/{event_id}/competitions/{cid}/competitors`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/tennis/leagues/atp/events/189-2026/competitions/182677/competitors](https://sports.core.api.espn.com/v2/sports/tennis/leagues/atp/events/189-2026/competitions/182677/competitors)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `atp` (required; no default). `atp` (men) or `wta` (women): the two https://sports.core.api.espn.com/v2/sports/tennis/leagues lists. For a tournament both tours play, the scoreboard returns every draw under either; the `espn_tennis_game*` functions return the asked tour's draws and mixed doubles. |
| `event_id` | `event_id` |  | `Y` |  | ESPN event id, ``<tournament id>-<season>`` (``189-2026`` is the 2026 US Open). |
| `cid` | `cid` |  |  | `Y` | Match (competition) id, from ``espn_tennis_game_competitions`` or the scoreboard's ``match_id``. Always pass it: the default, ``event_id``, is no match. |

### Returns {#espn_tennis_game_teams-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `event_id` | String | ESPN event id, the tournament in one season, as text: "<tournament id>-<season>" (e.g. "189-2026"). |
| `tournament_id` | Int64 | ESPN tournament id, the same every season (e.g. 189, the US Open); the number event_id starts with. |
| `match_id` | Int64 | ESPN competition id of the match; the wrappers' cid argument. |
| `competitor_id` | String | ESPN competitor id as text, the wrappers' team_id argument: the player's id, or both ids joined for a doubles pair ("1627-2695"). |
| `player_id` | Int64 | ESPN athlete id of the player (the first of a doubles pair). |
| `partner_id` | Int64 | ESPN athlete id of the second player of a doubles pair; null in singles. |
| `order` | Int64 | Side of the match, 1 or 2; the scoreboard's player_1 and player_2. |
| `name` | String | Name of the player, or of the pair in doubles. |
| `seed` | Int64 | Seed in this draw; null when unseeded. |
| `winner` | Boolean | True for the side that won the match. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_tennis_game_teams-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_tennis_game_teams-example}

```python
espn_tennis_game_teams(league='atp', event_id='189-2026', cid='182677')
```

## espn_tennis_game_team

Event competitor.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/tennis/leagues/atp/events/{event_id}/competitions/{cid}/competitors/{team_id}`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/tennis/leagues/atp/events/189-2026/competitions/182677/competitors/9250](https://sports.core.api.espn.com/v2/sports/tennis/leagues/atp/events/189-2026/competitions/182677/competitors/9250)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `atp` (required; no default). `atp` (men) or `wta` (women): the two https://sports.core.api.espn.com/v2/sports/tennis/leagues lists. For a tournament both tours play, the scoreboard returns every draw under either; the `espn_tennis_game*` functions return the asked tour's draws and mixed doubles. |
| `event_id` | `event_id` |  | `Y` |  | ESPN event id, ``<tournament id>-<season>`` (``189-2026`` is the 2026 US Open). |
| `team_id` | `team_id` |  | `Y` |  | Competitor id: a player's id, or a doubles pair's joined ids (``1627-2695``), as ``competitor_id`` gives it. |
| `cid` | `cid` |  |  | `Y` | Match (competition) id, from ``espn_tennis_game_competitions`` or the scoreboard's ``match_id``. Always pass it: the default, ``event_id``, is no match. |

### Returns {#espn_tennis_game_team-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `event_id` | String | ESPN event id, the tournament in one season, as text: "<tournament id>-<season>" (e.g. "189-2026"). |
| `tournament_id` | Int64 | ESPN tournament id, the same every season (e.g. 189, the US Open); the number event_id starts with. |
| `match_id` | Int64 | ESPN competition id of the match; the wrappers' cid argument. |
| `competitor_id` | String | ESPN competitor id as text, the wrappers' team_id argument: the player's id, or both ids joined for a doubles pair ("1627-2695"). |
| `player_id` | Int64 | ESPN athlete id of the player (the first of a doubles pair). |
| `partner_id` | Int64 | ESPN athlete id of the second player of a doubles pair; null in singles. |
| `order` | Int64 | Side of the match, 1 or 2; the scoreboard's player_1 and player_2. |
| `name` | String | Name of the player, or of the pair in doubles. |
| `seed` | Int64 | Seed in this draw; null when unseeded. |
| `winner` | Boolean | True for the side that won the match. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_tennis_game_team-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_tennis_game_team-example}

```python
espn_tennis_game_team(league='atp', event_id='189-2026', cid='182677', team_id='9250')
```

## espn_tennis_game_team_roster

Event competitor roster.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/tennis/leagues/atp/events/{event_id}/competitions/{cid}/competitors/{team_id}/roster`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/tennis/leagues/atp/events/189-2026/competitions/182906/competitors/1627-2695/roster](https://sports.core.api.espn.com/v2/sports/tennis/leagues/atp/events/189-2026/competitions/182906/competitors/1627-2695/roster)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `atp` (required; no default). `atp` (men) or `wta` (women): the two https://sports.core.api.espn.com/v2/sports/tennis/leagues lists. For a tournament both tours play, the scoreboard returns every draw under either; the `espn_tennis_game*` functions return the asked tour's draws and mixed doubles. |
| `event_id` | `event_id` |  | `Y` |  | ESPN event id, ``<tournament id>-<season>`` (``189-2026`` is the 2026 US Open). |
| `team_id` | `team_id` |  | `Y` |  | Competitor id: a player's id, or a doubles pair's joined ids (``1627-2695``), as ``competitor_id`` gives it. |
| `cid` | `cid` |  |  | `Y` | Match (competition) id, from ``espn_tennis_game_competitions`` or the scoreboard's ``match_id``. Always pass it: the default, ``event_id``, is no match. |

### Returns {#espn_tennis_game_team_roster-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `event_id` | String | ESPN event id, the tournament in one season, as text: "<tournament id>-<season>" (e.g. "189-2026"). |
| `tournament_id` | Int64 | ESPN tournament id, the same every season (e.g. 189, the US Open); the number event_id starts with. |
| `match_id` | Int64 | ESPN competition id of the match; the wrappers' cid argument. |
| `competitor_id` | String | ESPN competitor id as text, the wrappers' team_id argument: the player's id, or both ids joined for a doubles pair ("1627-2695"). |
| `player_id` | Int64 | ESPN athlete id of the player. |
| `active` | Boolean | ESPN's flag for whether the player is active in the match. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_tennis_game_team_roster-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_tennis_game_team_roster-example}

```python
espn_tennis_game_team_roster(league='atp', event_id='189-2026', cid='182906', team_id='1627-2695')
```

## espn_tennis_game_team_linescores

Event competitor linescores.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/tennis/leagues/atp/events/{event_id}/competitions/{cid}/competitors/{team_id}/linescores`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/tennis/leagues/atp/events/189-2026/competitions/182677/competitors/9250/linescores](https://sports.core.api.espn.com/v2/sports/tennis/leagues/atp/events/189-2026/competitions/182677/competitors/9250/linescores)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `atp` (required; no default). `atp` (men) or `wta` (women): the two https://sports.core.api.espn.com/v2/sports/tennis/leagues lists. For a tournament both tours play, the scoreboard returns every draw under either; the `espn_tennis_game*` functions return the asked tour's draws and mixed doubles. |
| `event_id` | `event_id` |  | `Y` |  | ESPN event id, ``<tournament id>-<season>`` (``189-2026`` is the 2026 US Open). |
| `team_id` | `team_id` |  | `Y` |  | Competitor id: a player's id, or a doubles pair's joined ids (``1627-2695``), as ``competitor_id`` gives it. |
| `cid` | `cid` |  |  | `Y` | Match (competition) id, from ``espn_tennis_game_competitions`` or the scoreboard's ``match_id``. Always pass it: the default, ``event_id``, is no match. |

### Returns {#espn_tennis_game_team_linescores-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `period` | Int64 | Set number, from 1. |
| `$ref` | String | Core v2 URL of this period's linescore resource. |
| `value` | Float64 | Games won in the set. |
| `display_value` | String | Games won in the set, as text. |
| `tiebreak` | Float64 | Points won in the set's tiebreak; null when the set had none. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_tennis_game_team_linescores-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_tennis_game_team_linescores-example}

```python
espn_tennis_game_team_linescores(league='atp', event_id='189-2026', cid='182677', team_id='9250')
```

## espn_tennis_game_status

Event status.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/tennis/leagues/atp/events/{event_id}/competitions/{cid}/status`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/tennis/leagues/atp/events/189-2026/competitions/182677/status](https://sports.core.api.espn.com/v2/sports/tennis/leagues/atp/events/189-2026/competitions/182677/status)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `atp` (required; no default). `atp` (men) or `wta` (women): the two https://sports.core.api.espn.com/v2/sports/tennis/leagues lists. For a tournament both tours play, the scoreboard returns every draw under either; the `espn_tennis_game*` functions return the asked tour's draws and mixed doubles. |
| `event_id` | `event_id` |  | `Y` |  | ESPN event id, ``<tournament id>-<season>`` (``189-2026`` is the 2026 US Open). |
| `cid` | `cid` |  |  | `Y` | Match (competition) id, from ``espn_tennis_game_competitions`` or the scoreboard's ``match_id``. Always pass it: the default, ``event_id``, is no match. |

### Returns {#espn_tennis_game_status-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API event status resource for this event (the status of one game). |
| `period` | Int64 | Sets played (e.g. 4 for a match won in four), or the set in progress. |
| `type_completed` | Boolean | True once the match is over, a retirement or walkover included. |
| `type_description` | String | Status text (e.g. "Final", "Retired", "Walkover"). |
| `type_detail` | String | Status text with any detail ESPN adds (e.g. "Final"). |
| `type_id` | Int64 | ESPN id of the status type (e.g. 3 for a final match). |
| `type_name` | String | ESPN constant name of the status type (e.g., "STATUS_FINAL"). |
| `type_short_detail` | String | Abbreviated status text for compact display (e.g., "Final"). |
| `type_state` | String | "pre" before the match, "in" during it, "post" after it. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_tennis_game_status-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_tennis_game_status-example}

```python
espn_tennis_game_status(league='atp', event_id='189-2026', cid='182677')
```

## espn_tennis_game_broadcasts

Event broadcasts.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/tennis/leagues/atp/events/{event_id}/competitions/{cid}/broadcasts`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/tennis/leagues/atp/events/189-2026/competitions/182677/broadcasts](https://sports.core.api.espn.com/v2/sports/tennis/leagues/atp/events/189-2026/competitions/182677/broadcasts)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `atp` (required; no default). `atp` (men) or `wta` (women): the two https://sports.core.api.espn.com/v2/sports/tennis/leagues lists. For a tournament both tours play, the scoreboard returns every draw under either; the `espn_tennis_game*` functions return the asked tour's draws and mixed doubles. |
| `event_id` | `event_id` |  | `Y` |  | ESPN event id, ``<tournament id>-<season>`` (``189-2026`` is the 2026 US Open). |
| `cid` | `cid` |  |  | `Y` | Match (competition) id, from ``espn_tennis_game_competitions`` or the scoreboard's ``match_id``. Always pass it: the default, ``event_id``, is no match. |

### Returns {#espn_tennis_game_broadcasts-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `channel` | Int64 | ESPN numeric channel identifier for the broadcast outlet carrying the event (e.g., 846). |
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
| `media_group_id` | Int64 | ESPN id of the media group the broadcaster belongs to. |
| `media_group_name` | String | Media group name (e.g. "Disney"). |
| `media_group_slug` | String | Media group slug (e.g. "disney"). |
| `competition_$ref` | String | URL of the ESPN Core API competition resource for the event these broadcasts belong to. |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_tennis_game_broadcasts-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_tennis_game_broadcasts-example}

```python
espn_tennis_game_broadcasts(league='atp', event_id='189-2026', cid='182677')
```

## espn_tennis_game_competitions

The competitions of one event: tennis matches, the bouts of a fight card or racing sessions.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/tennis/leagues/atp/events/{event_id}/competitions`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/tennis/leagues/atp/events/189-2026/competitions?limit=1000&page=1](https://sports.core.api.espn.com/v2/sports/tennis/leagues/atp/events/189-2026/competitions?limit=1000&page=1)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `atp` (required; no default). `atp` (men) or `wta` (women): the two https://sports.core.api.espn.com/v2/sports/tennis/leagues lists. For a tournament both tours play, the scoreboard returns every draw under either; the `espn_tennis_game*` functions return the asked tour's draws and mixed doubles. |
| `event_id` | `event_id` |  | `Y` |  | ESPN event id, ``<tournament id>-<season>`` (``189-2026`` is the 2026 US Open). |
| `limit` | `limit` |  |  | `Y` | Matches per page; a major has about 325 per tour. |
| `page` | `page` |  |  | `Y` | Page of the matches, from 1. |

### Returns {#espn_tennis_game_competitions-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `event_id` | String | ESPN event id, the tournament in one season, as text: "<tournament id>-<season>" (e.g. "189-2026"). |
| `tournament_id` | Int64 | ESPN tournament id, the same every season (e.g. 189, the US Open); the number event_id starts with. |
| `match_id` | Int64 | ESPN competition id of the match; the wrappers' cid argument. |
| `match_date` | String | Scheduled start of the match as ESPN sends it (ISO 8601, UTC). |
| `time_valid` | Boolean | False when match_date is a placeholder because the start time is not set. |
| `draw` | String | Draw the match belongs to: "mens-singles", "womens-singles", "mens-doubles", "womens-doubles" or "mixed-doubles". Majors through the 2010s also have junior and senior draws (e.g. "boys-singles"). |
| `round_id` | Int64 | ESPN's number for the round (e.g. 11 for the first qualifying round). |
| `round` | String | Round name (e.g. "Round of 16", "Qualifying Final"). |
| `venue` | String | City and country of the tournament, as ESPN writes them (e.g. "New York, USA"). |
| `court` | String | Court the match is assigned to (e.g. "Court 5"); null when ESPN names none. |
| `winner` | Int64 | Side that won: 1 for the player_1 columns, 2 for player_2. Null before a result, and for the few walkovers ESPN completes without flagging a winner (score names one). |
| `score` | String | Result in one line, winner first (e.g. "Aneta Kucmova (CZE) bt Min Liu (CHN) 6-2 6-4"); it ends "ret" for a retirement and "w/o" for a walkover. Null before a result. A few finished matches from the 2010s keep a mid-match line ("leads 6-1 5-1"). |
| `player_1_id` | Int64 | ESPN athlete id of the first side's player (the first of a doubles pair). Null while the side is undecided, and for a bye. |
| `player_1_partner_id` | Int64 | ESPN athlete id of the first side's second player in doubles; null in singles. |
| `player_1_name` | String | Name of the first side's player, or of the pair in doubles. "TBD" while undecided, "Bye" for a bye. |
| `player_1_seed` | Int64 | Seed of the first side in this draw; null when unseeded. |
| `player_2_id` | Int64 | ESPN athlete id of the second side's player (the first of a doubles pair). Null while the side is undecided, and for a bye. |
| `player_2_partner_id` | Int64 | ESPN athlete id of the second side's second player in doubles; null in singles. |
| `player_2_name` | String | Name of the second side's player, or of the pair in doubles. "TBD" while undecided, "Bye" for a bye. |
| `player_2_seed` | Int64 | Seed of the second side in this draw; null when unseeded. |
| `count` | Int64 | Matches ESPN holds for the request across every page, the same on every row; more than the row count means this is one page of several. Null for a single match. |
| `page_count` | Int64 | Pages the matches span at the requested limit, the same on every row; above 1 means rows are missing from this frame. Null for a single match. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_tennis_game_competitions-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_tennis_game_competitions-example}

```python
espn_tennis_game_competitions(league='atp', event_id='189-2026')
```
