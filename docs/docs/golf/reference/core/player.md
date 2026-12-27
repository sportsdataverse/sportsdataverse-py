---
title: "Golf — ESPN core API (v2) — Player"
sidebar_label: "Player"
sidebar_position: 2
description: "Golf — ESPN core API (v2) — Player — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# Golf — ESPN core API (v2) — Player

## espn_golf_players_index

Athletes index.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/golf/leagues/pga/athletes`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/golf/leagues/pga/athletes?active=true&limit=100&page=1](https://sports.core.api.espn.com/v2/sports/golf/leagues/pga/athletes?active=true&limit=100&page=1)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `pga` (required; no default). One of `pga`, `lpga`, `liv`, `eur`, `champions-tour`, `ntw` (Korn Ferry), `tgl`, `wtgl`, `mens-olympics-golf` or `womens-olympics-golf`: the ten https://sports.core.api.espn.com/v2/sports/golf/leagues lists. |
| `active` | `active` |  |  | `Y` | True for active athletes only, False for inactive ones, None to send no filter (every athlete). The NBA, NFL, MLB, NHL, men's and women's college basketball and hockey, college football and golf take it and default to True. Soccer, the CFL, UFL, XFL, the WNBA, the G League, the NBL, FIBA, Olympic and summer-league basketball, and college baseball and softball answer HTTP 400 for it, so they default to None. Core v2 serves no cricket at all (those wrappers are deprecated). |
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |
| `page` | `page` |  |  | `Y` | page query parameter. |

### Returns {#espn_golf_players_index-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API athlete resource that this row links to, one entry per athlete in the league's athletes index (e.g., "http://sports.core.api.espn.com/v2/sports/basketball/leagues/nba/athletes/44316"). |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`follow_links=True`** — ESPN answers this list with links only. Pass True to fetch what each link points to and return its fields as columns beside the link: one more request per row, ten at a time.

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_golf_players_index-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_golf_players_index-example}

```python
espn_golf_players_index(league='pga')
```

## espn_golf_player_core

Athlete core.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/golf/leagues/pga/athletes/{athlete_id}`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/golf/leagues/pga/athletes/4239](https://sports.core.api.espn.com/v2/sports/golf/leagues/pga/athletes/4239)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `pga` (required; no default). One of `pga`, `lpga`, `liv`, `eur`, `champions-tour`, `ntw` (Korn Ferry), `tgl`, `wtgl`, `mens-olympics-golf` or `womens-olympics-golf`: the ten https://sports.core.api.espn.com/v2/sports/golf/leagues lists. |
| `athlete_id` | `athlete_id` |  | `Y` |  | athlete_id path parameter. |

### Returns {#espn_golf_player_core-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API resource for this athlete (the athlete record in the league's athletes collection). |
| `active` | Boolean | Whether the athlete is currently active on a roster (true) or not (false). |
| `age` | Int64 | Athlete's age in years as of the payload's capture date. |
| `date_of_birth` | String | Athlete's birth date and time as an ISO 8601 UTC timestamp (e.g., "1988-10-27T07:00Z"). |
| `debut_year` | Int64 | Four-digit year of the athlete's professional debut season in the league (e.g., 2010). |
| `display_height` | String | Height formatted for display in feet and inches (e.g., 6' 6"). |
| `display_name` | String | Athlete's full name as shown on ESPN (e.g., "Evan Turner"). |
| `display_weight` | String | Weight formatted for display in pounds (e.g., "220 lbs"). |
| `first_name` | String | Athlete's given name (e.g., "Evan"). |
| `full_name` | String | Athlete's complete name, first and last (e.g., "Evan Turner"). |
| `guid` | String | ESPN globally unique identifier (UUID string) for the athlete. |
| `height` | Float64 | Athlete's height in inches (e.g., 78.0). |
| `id` | Int64 | ESPN numeric athlete identifier (e.g., 4239). |
| `jersey` | String | Jersey number the athlete wears, stored as text (e.g., "1"). |
| `last_name` | String | Athlete's family name (e.g., "Turner"). |
| `linked` | Boolean | Whether the athlete record is linked to related ESPN entities or pages (true/false). |
| `links` | String | JSON-encoded list of ESPN web link nodes for the athlete (e.g., the player card), each with href, rel, text, language and premium/external flags. |
| `short_name` | String | Abbreviated athlete name, first initial plus last name (e.g., "E. Turner"). |
| `slug` | String | URL-friendly lowercase hyphenated athlete name used in ESPN links (e.g., "evan-turner"). |
| `type` | String | Sport type of the athlete record (e.g., "basketball"). |
| `uid` | String | ESPN universal identifier string encoding sport, league and athlete ids (e.g., "s:40~l:46~a:4239"). |
| `weight` | Float64 | Athlete's weight in pounds (e.g., 220.0). |
| `alternate_ids_sdr` | String | Athlete's alternate identifier from the SDR data provider, stored as text (e.g., "2282752"). |
| `birth_place_city` | String | City where the athlete was born (e.g., "Chicago"). |
| `birth_place_state` | String | State or region abbreviation where the athlete was born (e.g., "IL"). |
| `college_$ref` | String | URL of the ESPN Core API college resource for the school the athlete attended. |
| `college_athlete_$ref` | String | URL of the ESPN Core API college athlete resource linking this player to their college-league athlete record. |
| `contracts_$ref` | String | URL of the ESPN Core API contracts resource for this athlete. |
| `draft_display_text` | String | Human-readable draft summary with year, round and pick (e.g., "Year: 2010 Round: 1 Pick: 2"). |
| `draft_pick_$ref` | String | URL of the ESPN Core API draft pick resource for the pick used on this athlete. |
| `draft_round` | Int64 | Round of the league draft in which the athlete was selected (e.g., 1). |
| `draft_selection` | Int64 | Overall pick number at which the athlete was selected in the draft (e.g., 2). |
| `draft_team_$ref` | String | URL of the ESPN Core API team resource for the team that drafted the athlete, scoped to the draft season. |
| `draft_year` | Int64 | Four-digit year of the draft in which the athlete was selected (e.g., 2010). |
| `experience_years` | Int64 | Number of professional seasons of experience the athlete has accumulated (e.g., 10). |
| `hand_abbreviation` | String | Abbreviation of the athlete's dominant hand (e.g., "L" or "R"). |
| `hand_display_value` | String | Display label for the athlete's dominant hand (e.g., "Left"). |
| `hand_type` | String | Uppercase code for the athlete's dominant hand (e.g., "LEFT"). |
| `headshot_alt` | String | Alt text for the athlete's headshot image, typically the athlete's name. |
| `headshot_href` | String | URL of the athlete's headshot image on the ESPN CDN. |
| `position_$ref` | String | URL of the ESPN Core API position resource for the athlete's position. |
| `position_abbreviation` | String | Abbreviation of the athlete's position (e.g., "G"). |
| `position_display_name` | String | Full display label of the athlete's position (e.g., "Guard"). |
| `position_id` | Int64 | ESPN numeric identifier of the athlete's position (e.g., 3). |
| `position_leaf` | Boolean | Whether the position is a leaf node in ESPN's position hierarchy, i.e., has no sub-positions (true/false). |
| `position_name` | String | Name of the athlete's position (e.g., "Guard"). |
| `seasons_$ref` | String | URL of the ESPN Core API resource listing the seasons the athlete has played. |
| `statistics_$ref` | String | URL of the ESPN Core API statistics resource for this athlete. |
| `statisticslog_$ref` | String | URL of the ESPN Core API statistics log resource listing the athlete's statistics by season and team. |
| `status_abbreviation` | String | Short label for the athlete's roster status (e.g., "Inactive"). |
| `status_id` | Int64 | ESPN numeric identifier of the athlete's roster status (e.g., 2). |
| `status_name` | String | Name of the athlete's roster status (e.g., "Inactive"). |
| `status_type` | String | Lowercase code for the athlete's roster status type (e.g., "inactive"). |
| `team_$ref` | String | URL of the ESPN Core API team resource for the athlete's team, scoped to a season. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_golf_player_core-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_golf_player_core-example}

```python
espn_golf_player_core(league='pga', athlete_id='4239')
```

## espn_golf_player_statisticslog

Athlete statistics log.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/golf/leagues/pga/athletes/{athlete_id}/statisticslog`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/golf/leagues/pga/athletes/4239/statisticslog](https://sports.core.api.espn.com/v2/sports/golf/leagues/pga/athletes/4239/statisticslog)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `pga` (required; no default). One of `pga`, `lpga`, `liv`, `eur`, `champions-tour`, `ntw` (Korn Ferry), `tgl`, `wtgl`, `mens-olympics-golf` or `womens-olympics-golf`: the ten https://sports.core.api.espn.com/v2/sports/golf/leagues lists. |
| `athlete_id` | `athlete_id` |  | `Y` |  | athlete_id path parameter. |

### Returns {#espn_golf_player_statisticslog-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `statistics` | String | JSON-encoded list of the athlete's statistics entries for the season, each holding a type (e.g., "total"), a team reference and a link to the ESPN Core API statistics resource. |
| `season_$ref` | String | URL of the ESPN Core API season resource that the statistics log entry belongs to (e.g., the NBA 2020 season). |
| `count` | Int64 | Always null, since the statisticslog payload ships its rows under entries with no page envelope. |
| `page_count` | Int64 | Always null, since the statisticslog payload ships its rows under entries with no page envelope. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_golf_player_statisticslog-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_golf_player_statisticslog-example}

```python
espn_golf_player_statisticslog(league='pga', athlete_id='4239')
```

## espn_golf_player_seasons

Athlete seasons.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/golf/leagues/pga/athletes/{athlete_id}/seasons`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/golf/leagues/pga/athletes/4239/seasons](https://sports.core.api.espn.com/v2/sports/golf/leagues/pga/athletes/4239/seasons)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `pga` (required; no default). One of `pga`, `lpga`, `liv`, `eur`, `champions-tour`, `ntw` (Korn Ferry), `tgl`, `wtgl`, `mens-olympics-golf` or `womens-olympics-golf`: the ten https://sports.core.api.espn.com/v2/sports/golf/leagues lists. |
| `athlete_id` | `athlete_id` |  | `Y` |  | athlete_id path parameter. |

### Returns {#espn_golf_player_seasons-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API season resource (e.g., .../leagues/nba/seasons/2020) that the athlete has a record in; one row per listed season. |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`follow_links=True`** — ESPN answers this list with links only. Pass True to fetch what each link points to and return its fields as columns beside the link: one more request per row, ten at a time.

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_golf_player_seasons-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_golf_player_seasons-example}

```python
espn_golf_player_seasons(league='pga', athlete_id='4239')
```
