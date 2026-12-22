---
title: "Tennis — ESPN core API (v2) — Player"
sidebar_label: "Player"
sidebar_position: 2
description: "Tennis — ESPN core API (v2) — Player — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# Tennis — ESPN core API (v2) — Player

## espn_tennis_players_index

Athletes index.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/tennis/leagues/atp/athletes`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/tennis/leagues/atp/athletes?active=true&limit=100&page=1](https://sports.core.api.espn.com/v2/sports/tennis/leagues/atp/athletes?active=true&limit=100&page=1)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `atp` (required; no default). `atp` (men) or `wta` (women): the two https://sports.core.api.espn.com/v2/sports/tennis/leagues lists. A combined tournament returns both tours' draws under either. |
| `active` | `active` |  |  | `Y` | True for active athletes only, False for inactive ones, None to send no filter (every athlete). The NBA, NFL, MLB, NHL, men's and women's college basketball and hockey, college football and golf take it and default to True. Soccer, the CFL, UFL, XFL, the WNBA, the G League, the NBL, FIBA, Olympic and summer-league basketball, and college baseball and softball answer HTTP 400 for it, so they default to None. Core v2 serves no cricket at all (those wrappers are deprecated). |
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |
| `page` | `page` |  |  | `Y` | page query parameter. |

### Returns {#espn_tennis_players_index-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API athlete resource that this row links to, one entry per athlete in the league's athletes index (e.g., "http://sports.core.api.espn.com/v2/sports/basketball/leagues/nba/athletes/44316"). |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_tennis_players_index-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_tennis_players_index-example}

```python
espn_tennis_players_index(league='atp')
```

## espn_tennis_player_core

Athlete core.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/tennis/leagues/atp/athletes/{athlete_id}`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/tennis/leagues/atp/athletes/9250](https://sports.core.api.espn.com/v2/sports/tennis/leagues/atp/athletes/9250)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `atp` (required; no default). `atp` (men) or `wta` (women): the two https://sports.core.api.espn.com/v2/sports/tennis/leagues lists. A combined tournament returns both tours' draws under either. |
| `athlete_id` | `athlete_id` |  | `Y` |  | athlete_id path parameter. |

### Returns {#espn_tennis_player_core-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API resource for this athlete (the athlete record in the league's athletes collection). |
| `id` | Int64 | ESPN numeric athlete identifier (e.g., 4239). |
| `uid` | String | ESPN universal identifier string encoding sport, league and athlete ids (e.g., "s:40~l:46~a:4239"). |
| `type` | String | Sport type of the athlete record (e.g., "basketball"). |
| `first_name` | String | Athlete's given name (e.g., "Evan"). |
| `last_name` | String | Athlete's family name (e.g., "Turner"). |
| `full_name` | String | Athlete's complete name, first and last (e.g., "Evan Turner"). |
| `display_name` | String | Athlete's full name as shown on ESPN (e.g., "Evan Turner"). |
| `short_name` | String | Abbreviated athlete name, first initial plus last name (e.g., "E. Turner"). |
| `weight` | Float64 | Athlete's weight in pounds (e.g., 220.0). |
| `display_weight` | String | Weight formatted for display in pounds (e.g., "220 lbs"). |
| `height` | Float64 | Athlete's height in inches (e.g., 78.0). |
| `display_height` | String | Height formatted for display in feet and inches (e.g., 6' 6"). |
| `age` | Int64 | Athlete's age in years as of the payload's capture date. |
| `date_of_birth` | String | Athlete's birth date and time as an ISO 8601 UTC timestamp (e.g., "1988-10-27T07:00Z"). |
| `debut_year` | Int64 | Four-digit year of the athlete's professional debut season in the league (e.g., 2010). |
| `links` | String | JSON-encoded list of ESPN web link nodes for the athlete (e.g., the player card), each with href, rel, text, language and premium/external flags. |
| `linked` | Boolean | Whether the athlete record is linked to related ESPN entities or pages (true/false). |
| `active` | Boolean | Whether the athlete is currently active on a roster (true) or not (false). |
| `birth_place_summary` | String | Place of birth, as city and country. |
| `hand_type` | String | Uppercase code for the athlete's dominant hand (e.g., "LEFT"). |
| `hand_abbreviation` | String | Abbreviation of the athlete's dominant hand (e.g., "L" or "R"). |
| `hand_display_value` | String | Display label for the athlete's dominant hand (e.g., "Left"). |
| `statistics_$ref` | String | URL of the ESPN Core API statistics resource for this athlete. |
| `experience_years` | Int64 | Number of professional seasons of experience the athlete has accumulated (e.g., 10). |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_tennis_player_core-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_tennis_player_core-example}

```python
espn_tennis_player_core(league='atp', athlete_id='9250')
```

## espn_tennis_player_career_stats

Athlete career stats.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/tennis/leagues/atp/athletes/{athlete_id}/statistics[/{stat_type}]`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/tennis/leagues/atp/athletes/9250/statistics](https://sports.core.api.espn.com/v2/sports/tennis/leagues/atp/athletes/9250/statistics)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `atp` (required; no default). `atp` (men) or `wta` (women): the two https://sports.core.api.espn.com/v2/sports/tennis/leagues lists. A combined tournament returns both tours' draws under either. |
| `athlete_id` | `athlete_id` |  | `Y` |  | athlete_id path parameter. |
| `stat_type` | `stat_type` |  |  | `Y` | stat_type path parameter. |

### Returns {#espn_tennis_player_career_stats-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `athlete_id` | Int64 | ESPN athlete id, read from the payload's athlete link; the same on every row. |
| `split_name` | String | Name of the stat split (Core v2 answers one, "All Splits"). |
| `category_name` | String | ESPN stat category of the row (e.g., "defensive", "general", "offensive"). |
| `stat_name` | String | ESPN stat key in camelCase (e.g., "blocks", "defensiveRebounds"). |
| `stat_abbreviation` | String | Short label of the stat (e.g., "BLK"). |
| `stat_value` | Float64 | Numeric value of the athlete's stat; without a stat_type, a career total (or per-game rate, for the per-game stats). Null where ESPN sends no number (NHL rpi comes as value null with displayValue "0"), and for any non-number value. |
| `stat_display_value` | String | The value as ESPN displays it (a string, e.g., "249"). |
| `stat_description` | String | ESPN's one-sentence definition of the stat. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_tennis_player_career_stats-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_tennis_player_career_stats-example}

```python
espn_tennis_player_career_stats(league='atp', athlete_id='9250')
```

## espn_tennis_player_eventlog

Athlete eventlog.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/tennis/leagues/atp/athletes/{athlete_id}/eventlog`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/tennis/leagues/atp/athletes/9250/eventlog](https://sports.core.api.espn.com/v2/sports/tennis/leagues/atp/athletes/9250/eventlog)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `atp` (required; no default). `atp` (men) or `wta` (women): the two https://sports.core.api.espn.com/v2/sports/tennis/leagues lists. A combined tournament returns both tours' draws under either. |
| `athlete_id` | `athlete_id` |  | `Y` |  | athlete_id path parameter. |

### Returns {#espn_tennis_player_eventlog-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season of the log, read from the payload's link. |
| `event_id` | String | ESPN event id, the tournament in one season, as text: "<tournament id>-<season>" (e.g. "189-2026"). |
| `tournament_id` | Int64 | ESPN tournament id, the same every season (e.g. 189, the US Open); the number event_id starts with. |
| `match_id` | Int64 | ESPN competition id of the match; the wrappers' cid argument. |
| `competitor_id` | String | ESPN competitor id as text, the wrappers' team_id argument: the player's id, or both ids joined for a doubles pair ("1627-2695"). |
| `player_id` | Int64 | ESPN athlete id of the player the log belongs to. |
| `partner_id` | Int64 | ESPN athlete id of the doubles partner; null for a singles match. |
| `played` | Boolean | True when ESPN records the player as having played the match. |
| `count` | Int64 | Matches in the log across every page, the same on every row; ESPN sends 25 a page. |
| `page_count` | Int64 | Pages the log spans, the same on every row; above 1 means rows are missing from this frame (pass params={'page': 2}). |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_tennis_player_eventlog-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_tennis_player_eventlog-example}

```python
espn_tennis_player_eventlog(league='atp', athlete_id='9250')
```
