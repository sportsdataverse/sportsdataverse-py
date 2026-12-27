---
title: "Cricket — ESPN core API (v2) — Player"
sidebar_label: "Player"
sidebar_position: 4
description: "Cricket — ESPN core API (v2) — Player — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# Cricket — ESPN core API (v2) — Player

## espn_cricket_players_index

Deprecated, removed in 0.4.0. Athletes index.

:::warning[Deprecated]

`espn_cricket_players_index` warns when called and is removed in 0.4.0. ESPN Core v2 serves no cricket: /v2/sports/cricket/leagues lists no leagues, and /v2/sports/cricket/leagues/8048 answers HTTP 400 "Invalid sport/league combination" for every route (checked 2026-12-03). Use the Site v2 cricket wrappers instead (espn_cricket_scoreboard, espn_cricket_summary, espn_cricket_standings, espn_cricket_news).

:::

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/athletes`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/athletes?active=true&limit=100&page=1](https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/athletes?active=true&limit=100&page=1)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `8048` (required; no default). ESPN names cricket leagues by number (`'8048'`, the IPL, is the one this family's Site v2 routes are verified on). No ESPN route lists them all; https://site.api.espn.com/apis/site/v2/sports/cricket/scorepanel lists those in play, each with its numeric `slug` (when that is empty, its `id`, which works the same). |
| `active` | `active` |  |  | `Y` | True for active athletes only, False for inactive ones, None to send no filter (every athlete). The NBA, NFL, MLB, NHL, men's and women's college basketball and hockey, college football and golf take it and default to True. Soccer, the CFL, UFL, XFL, the WNBA, the G League, the NBL, FIBA, Olympic and summer-league basketball, and college baseball and softball answer HTTP 400 for it, so they default to None. Core v2 serves no cricket at all (those wrappers are deprecated). |
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |
| `page` | `page` |  |  | `Y` | page query parameter. |

### Returns {#espn_cricket_players_index-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API athlete resource that this row links to, one entry per athlete in the league's athletes index (e.g., "http://sports.core.api.espn.com/v2/sports/basketball/leagues/nba/athletes/44316"). |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`follow_links=True`** — ESPN answers this list with links only. Pass True to fetch what each link points to and return its fields as columns beside the link: one more request per row, ten at a time.

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_cricket_players_index-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_cricket_players_index-example}

```python
espn_cricket_players_index(league='8048')
```

## espn_cricket_player_core

Deprecated, removed in 0.4.0. Athlete core.

:::warning[Deprecated]

`espn_cricket_player_core` warns when called and is removed in 0.4.0. ESPN Core v2 serves no cricket: /v2/sports/cricket/leagues lists no leagues, and /v2/sports/cricket/leagues/8048 answers HTTP 400 "Invalid sport/league combination" for every route (checked 2026-12-03). Use the Site v2 cricket wrappers instead (espn_cricket_scoreboard, espn_cricket_summary, espn_cricket_standings, espn_cricket_news).

:::

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/athletes/{athlete_id}`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/athletes/4239](https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/athletes/4239)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `8048` (required; no default). ESPN names cricket leagues by number (`'8048'`, the IPL, is the one this family's Site v2 routes are verified on). No ESPN route lists them all; https://site.api.espn.com/apis/site/v2/sports/cricket/scorepanel lists those in play, each with its numeric `slug` (when that is empty, its `id`, which works the same). |
| `athlete_id` | `athlete_id` |  | `Y` |  | athlete_id path parameter. |

### Returns {#espn_cricket_player_core-returns}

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

### Raises {#espn_cricket_player_core-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_cricket_player_core-example}

```python
espn_cricket_player_core(league='8048', athlete_id='4239')
```

## espn_cricket_player_career_stats

Deprecated, removed in 0.4.0. Athlete career stats.

:::warning[Deprecated]

`espn_cricket_player_career_stats` warns when called and is removed in 0.4.0. ESPN Core v2 serves no cricket: /v2/sports/cricket/leagues lists no leagues, and /v2/sports/cricket/leagues/8048 answers HTTP 400 "Invalid sport/league combination" for every route (checked 2026-12-03). Use the Site v2 cricket wrappers instead (espn_cricket_scoreboard, espn_cricket_summary, espn_cricket_standings, espn_cricket_news).

:::

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/athletes/{athlete_id}/statistics[/{stat_type}]`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/athletes/4239/statistics](https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/athletes/4239/statistics)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `8048` (required; no default). ESPN names cricket leagues by number (`'8048'`, the IPL, is the one this family's Site v2 routes are verified on). No ESPN route lists them all; https://site.api.espn.com/apis/site/v2/sports/cricket/scorepanel lists those in play, each with its numeric `slug` (when that is empty, its `id`, which works the same). |
| `athlete_id` | `athlete_id` |  | `Y` |  | athlete_id path parameter. |
| `stat_type` | `stat_type` |  |  | `Y` | stat_type path parameter. |

### Returns {#espn_cricket_player_career_stats-returns}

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

### Raises {#espn_cricket_player_career_stats-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_cricket_player_career_stats-example}

```python
espn_cricket_player_career_stats(league='8048', athlete_id='4239')
```

## espn_cricket_player_statisticslog

Deprecated, removed in 0.4.0. Athlete statistics log.

:::warning[Deprecated]

`espn_cricket_player_statisticslog` warns when called and is removed in 0.4.0. ESPN Core v2 serves no cricket: /v2/sports/cricket/leagues lists no leagues, and /v2/sports/cricket/leagues/8048 answers HTTP 400 "Invalid sport/league combination" for every route (checked 2026-12-03). Use the Site v2 cricket wrappers instead (espn_cricket_scoreboard, espn_cricket_summary, espn_cricket_standings, espn_cricket_news).

:::

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/athletes/{athlete_id}/statisticslog`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/athletes/4239/statisticslog](https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/athletes/4239/statisticslog)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `8048` (required; no default). ESPN names cricket leagues by number (`'8048'`, the IPL, is the one this family's Site v2 routes are verified on). No ESPN route lists them all; https://site.api.espn.com/apis/site/v2/sports/cricket/scorepanel lists those in play, each with its numeric `slug` (when that is empty, its `id`, which works the same). |
| `athlete_id` | `athlete_id` |  | `Y` |  | athlete_id path parameter. |

### Returns {#espn_cricket_player_statisticslog-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `statistics` | String | JSON-encoded list of the athlete's statistics entries for the season, each holding a type (e.g., "total"), a team reference and a link to the ESPN Core API statistics resource. |
| `season_$ref` | String | URL of the ESPN Core API season resource that the statistics log entry belongs to (e.g., the NBA 2020 season). |
| `count` | Int64 | Always null, since the statisticslog payload ships its rows under entries with no page envelope. |
| `page_count` | Int64 | Always null, since the statisticslog payload ships its rows under entries with no page envelope. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_cricket_player_statisticslog-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_cricket_player_statisticslog-example}

```python
espn_cricket_player_statisticslog(league='8048', athlete_id='4239')
```

## espn_cricket_player_eventlog

Deprecated, removed in 0.4.0. Athlete eventlog.

:::warning[Deprecated]

`espn_cricket_player_eventlog` warns when called and is removed in 0.4.0. ESPN Core v2 serves no cricket: /v2/sports/cricket/leagues lists no leagues, and /v2/sports/cricket/leagues/8048 answers HTTP 400 "Invalid sport/league combination" for every route (checked 2026-12-03). Use the Site v2 cricket wrappers instead (espn_cricket_scoreboard, espn_cricket_summary, espn_cricket_standings, espn_cricket_news).

:::

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/athletes/{athlete_id}/eventlog`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/athletes/3945274/eventlog](https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/athletes/3945274/eventlog)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `8048` (required; no default). ESPN names cricket leagues by number (`'8048'`, the IPL, is the one this family's Site v2 routes are verified on). No ESPN route lists them all; https://site.api.espn.com/apis/site/v2/sports/cricket/scorepanel lists those in play, each with its numeric `slug` (when that is empty, its `id`, which works the same). |
| `athlete_id` | `athlete_id` |  | `Y` |  | athlete_id path parameter. |

### Returns {#espn_cricket_player_eventlog-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season of the log, read from the payload's $ref (/seasons/<year>/); ESPN serves the athlete's current season. |
| `event_id` | Int64 | ESPN event (game) id, read from the item's event link. |
| `competition_id` | Int64 | ESPN competition id, read from the item's competition link (the event id for a one-game event). |
| `team_id` | Int64 | ESPN id of the team the athlete played for in that game. |
| `played` | Boolean | True when the athlete appeared in the game. |
| `event_ref` | String | Core v2 URL of the event. |
| `competition_ref` | String | Core v2 URL of the competition. |
| `statistics_ref` | String | Core v2 URL of the athlete's statistics for that game (one more request reads them). |
| `count` | Int64 | Games in the athlete's log across every page (the events envelope's count), the same on every row; more than the row count means this is one page of several (pass params={'page': n}). |
| `page_count` | Int64 | Pages the log spans (the events envelope's pageCount, 25 games a page), the same on every row; above 1 means rows are missing from this frame. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_cricket_player_eventlog-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_cricket_player_eventlog-example}

```python
espn_cricket_player_eventlog(league='8048', athlete_id='3945274')
```

## espn_cricket_player_contracts

Deprecated, removed in 0.4.0. Athlete contracts.

:::warning[Deprecated]

`espn_cricket_player_contracts` warns when called and is removed in 0.4.0. ESPN Core v2 serves no cricket: /v2/sports/cricket/leagues lists no leagues, and /v2/sports/cricket/leagues/8048 answers HTTP 400 "Invalid sport/league combination" for every route (checked 2026-12-03). Use the Site v2 cricket wrappers instead (espn_cricket_scoreboard, espn_cricket_summary, espn_cricket_standings, espn_cricket_news).

:::

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/athletes/{athlete_id}/contracts`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/athletes/4239/contracts](https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/athletes/4239/contracts)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `8048` (required; no default). ESPN names cricket leagues by number (`'8048'`, the IPL, is the one this family's Site v2 routes are verified on). No ESPN route lists them all; https://site.api.espn.com/apis/site/v2/sports/cricket/scorepanel lists those in play, each with its numeric `slug` (when that is empty, its `id`, which works the same). |
| `athlete_id` | `athlete_id` |  | `Y` |  | athlete_id path parameter. |

### Returns {#espn_cricket_player_contracts-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API athlete resource (the athlete's contract listing entry) that this row links to, e.g. "http://sports.core.api.espn.com/v2/sports/basketball/leagues/nba/athletes/4239/". |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`follow_links=True`** — ESPN answers this list with links only. Pass True to fetch what each link points to and return its fields as columns beside the link: one more request per row, ten at a time.

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_cricket_player_contracts-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_cricket_player_contracts-example}

```python
espn_cricket_player_contracts(league='8048', athlete_id='4239')
```

## espn_cricket_player_awards

Deprecated, removed in 0.4.0. Athlete awards.

:::warning[Deprecated]

`espn_cricket_player_awards` warns when called and is removed in 0.4.0. ESPN Core v2 serves no cricket: /v2/sports/cricket/leagues lists no leagues, and /v2/sports/cricket/leagues/8048 answers HTTP 400 "Invalid sport/league combination" for every route (checked 2026-12-03). Use the Site v2 cricket wrappers instead (espn_cricket_scoreboard, espn_cricket_summary, espn_cricket_standings, espn_cricket_news).

:::

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/athletes/{athlete_id}/awards`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/athletes/1966/awards?limit=500](https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/athletes/1966/awards?limit=500)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `8048` (required; no default). ESPN names cricket leagues by number (`'8048'`, the IPL, is the one this family's Site v2 routes are verified on). No ESPN route lists them all; https://site.api.espn.com/apis/site/v2/sports/cricket/scorepanel lists those in play, each with its numeric `slug` (when that is empty, its `id`, which works the same). |
| `athlete_id` | `athlete_id` |  | `Y` |  | athlete_id path parameter. |
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |

### Returns {#espn_cricket_player_awards-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | Core v2 URL of one award the athlete won (season and award id in the path). |
| `count` | Int64 | Number of awards ESPN lists for the athlete, across every page. |
| `page_count` | Int64 | Number of pages at the requested page size. |

**`follow_links=True`** — ESPN answers this list with links only. Pass True to fetch what each link points to and return its fields as columns beside the link: one more request per row, ten at a time.

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_cricket_player_awards-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_cricket_player_awards-example}

```python
espn_cricket_player_awards(league='8048', athlete_id='1966')
```

## espn_cricket_player_seasons

Deprecated, removed in 0.4.0. Athlete seasons.

:::warning[Deprecated]

`espn_cricket_player_seasons` warns when called and is removed in 0.4.0. ESPN Core v2 serves no cricket: /v2/sports/cricket/leagues lists no leagues, and /v2/sports/cricket/leagues/8048 answers HTTP 400 "Invalid sport/league combination" for every route (checked 2026-12-03). Use the Site v2 cricket wrappers instead (espn_cricket_scoreboard, espn_cricket_summary, espn_cricket_standings, espn_cricket_news).

:::

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/athletes/{athlete_id}/seasons`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/athletes/4239/seasons](https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/athletes/4239/seasons)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `8048` (required; no default). ESPN names cricket leagues by number (`'8048'`, the IPL, is the one this family's Site v2 routes are verified on). No ESPN route lists them all; https://site.api.espn.com/apis/site/v2/sports/cricket/scorepanel lists those in play, each with its numeric `slug` (when that is empty, its `id`, which works the same). |
| `athlete_id` | `athlete_id` |  | `Y` |  | athlete_id path parameter. |

### Returns {#espn_cricket_player_seasons-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API season resource (e.g., .../leagues/nba/seasons/2020) that the athlete has a record in; one row per listed season. |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`follow_links=True`** — ESPN answers this list with links only. Pass True to fetch what each link points to and return its fields as columns beside the link: one more request per row, ten at a time.

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_cricket_player_seasons-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_cricket_player_seasons-example}

```python
espn_cricket_player_seasons(league='8048', athlete_id='4239')
```

## espn_cricket_player_records

Deprecated, removed in 0.4.0. ESPN answers this athlete route with no records.

:::warning[Deprecated]

`espn_cricket_player_records` warns when called and is removed in 0.4.0. ESPN Core v2 serves no cricket: /v2/sports/cricket/leagues lists no leagues, and /v2/sports/cricket/leagues/8048 answers HTTP 400 "Invalid sport/league combination" for every route (checked 2026-12-03). Use the Site v2 cricket wrappers instead (espn_cricket_scoreboard, espn_cricket_summary, espn_cricket_standings, espn_cricket_news).

:::

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/athletes/{athlete_id}/records`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/athletes/4239/records](https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/athletes/4239/records)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `8048` (required; no default). ESPN names cricket leagues by number (`'8048'`, the IPL, is the one this family's Site v2 routes are verified on). No ESPN route lists them all; https://site.api.espn.com/apis/site/v2/sports/cricket/scorepanel lists those in play, each with its numeric `slug` (when that is empty, its `id`, which works the same). |
| `athlete_id` | `athlete_id` |  | `Y` |  | athlete_id path parameter. |

### Returns {#espn_cricket_player_records-returns}

**`return_parsed=True`** (default) — the output of `parse_items`; pass `return_as_pandas=True` for a `pandas.DataFrame`.

No returns table is published for this endpoint: deprecated: zero items in nba, wnba, mbb, wbb, nfl, cfb, mlb and nhl, star athletes included (2026-12-15); no rows to capture.

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_cricket_player_records-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_cricket_player_records-example}

```python
espn_cricket_player_records(league='8048', athlete_id='4239')
```

## espn_cricket_player_injuries

Deprecated, removed in 0.4.0. The injury reports ESPN currently lists for an athlete under one season, one row per report. It is not a history: ESPN normally lists only the latest report (an NHL athlete's Day-To-Day report dated 2026-12-02 left the list on the evening of 2026-12-04 ET, when an Out report replaced it), so snapshot the league's injuries feed to keep one. Only ESPN's current season lists reports: an earlier season answered count 0 for every NHL athlete tried (2026-12-04). An athlete with none gets an empty page (count 0, nba and nfl, 2026-12-03) and a zero-row frame with its documented columns. The optional keys differ by league, so the columns do too: the NBA, NFL, MLB and NHL tables are each league's own capture (2026-12-03; MLB had no comments or details_location, NFL and MLB add details_detail, NHL had no details_location or details_side), and every other league shows the NBA record. Concatenate frames from several leagues with `how="diagonal"`. MLS, Liga MX, the Champions League, the Europa League, NWSL, the World Cup, the Women's World Cup, college baseball and college softball answered HTTP 500 for every athlete tried (2026-12-04/05), and Core v2 lists no CFL athletes to ask about, so those leagues get no wrapper. `espn_soccer_player_injuries` with `league=` `usa.1`, `mex.1`, `uefa.champions`, `uefa.europa`, `usa.nwsl`, `fifa.world` or `fifa.wwc` raises `AssetFetchError` (HTTP 500).

:::warning[Deprecated]

`espn_cricket_player_injuries` warns when called and is removed in 0.4.0. ESPN Core v2 serves no cricket: /v2/sports/cricket/leagues lists no leagues, and /v2/sports/cricket/leagues/8048 answers HTTP 400 "Invalid sport/league combination" for every route (checked 2026-12-03). Use the Site v2 cricket wrappers instead (espn_cricket_scoreboard, espn_cricket_summary, espn_cricket_standings, espn_cricket_news).

:::

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/seasons/{season}/athletes/{athlete_id}/injuries`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/seasons/2026/athletes/253802/injuries?limit=1000&page=1](https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/seasons/2026/athletes/253802/injuries?limit=1000&page=1)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `8048` (required; no default). ESPN names cricket leagues by number (`'8048'`, the IPL, is the one this family's Site v2 routes are verified on). No ESPN route lists them all; https://site.api.espn.com/apis/site/v2/sports/cricket/scorepanel lists those in play, each with its numeric `slug` (when that is empty, its `id`, which works the same). |
| `athlete_id` | `athlete_id` |  | `Y` |  | athlete_id path parameter. |
| `season` | `season` |  | `Y` |  | The year in the league's Core v2 seasons/{year} paths: the year the season ends for the NBA and NHL (2027 for 2026-27), the year it starts for soccer (2026 for 2026-27), and the calendar year for the NFL, MLB and college football. |
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |
| `page` | `page` |  |  | `Y` | page query parameter. |

### Returns {#espn_cricket_player_injuries-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | Core v2 URL of this injury record (.../seasons/{season}/athletes/{athlete_id}/injuries/{id}). |
| `id` | Int64 | ESPN identifier of the injury record; can be negative. |
| `long_comment` | String | Longer news note on the injury; absent in leagues that carry no notes (MLB when captured). |
| `short_comment` | String | Short news note on the injury; absent in leagues that carry no notes (MLB when captured). |
| `status` | String | Injury status as displayed (e.g. Out, Questionable, Day-To-Day). |
| `date` | String | Date and time of the injury record, ISO 8601 in UTC (e.g. 2026-11-17T21:16Z). |
| `athlete_$ref` | String | Core v2 URL of the injured athlete for the requested season. |
| `team_$ref` | String | Core v2 URL of the athlete's team for the requested season. |
| `source_id` | Int64 | ESPN identifier of the injury record's source. |
| `source_description` | String | Where ESPN's injury record came from (e.g. basic/manual). |
| `source_state` | String | State of the injury record's source (e.g. basic). |
| `type_id` | Int64 | ESPN identifier of the injury status type. |
| `type_name` | String | ESPN constant naming the injury status (e.g. INJURY_STATUS_OUT). |
| `type_description` | String | Injury status in lower case (e.g. out, questionable, day-to-day). |
| `type_abbreviation` | String | Injury status abbreviation (e.g. O, Q, DD). |
| `details_fantasy_status_description` | String | Fantasy-game status for the injury (e.g. OUT, Day-To-Day). |
| `details_fantasy_status_abbreviation` | String | Fantasy-game status abbreviation for the injury (e.g. OUT, QUESTIONABLE). |
| `details_type` | String | Body part or kind of injury (e.g. Foot, Illness, Undisclosed). |
| `details_location` | String | Body region of the injury (e.g. Leg); absent when ESPN does not record one. |
| `details_side` | String | Side of the body injured (Left, Right or Not Specified). |
| `details_return_date` | String | Expected return date, YYYY-MM-DD; absent when ESPN gives no estimate. |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_cricket_player_injuries-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_cricket_player_injuries-example}

```python
espn_cricket_player_injuries(league='8048', athlete_id='253802', season=2026)
```

## espn_cricket_player_notes

Deprecated, removed in 0.4.0. ESPN answers this athlete route with HTTP 404.

:::warning[Deprecated]

`espn_cricket_player_notes` warns when called and is removed in 0.4.0. ESPN Core v2 serves no cricket: /v2/sports/cricket/leagues lists no leagues, and /v2/sports/cricket/leagues/8048 answers HTTP 400 "Invalid sport/league combination" for every route (checked 2026-12-03). Use the Site v2 cricket wrappers instead (espn_cricket_scoreboard, espn_cricket_summary, espn_cricket_standings, espn_cricket_news).

:::

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/athletes/{athlete_id}/notes`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/athletes/4239/notes](https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/athletes/4239/notes)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `8048` (required; no default). ESPN names cricket leagues by number (`'8048'`, the IPL, is the one this family's Site v2 routes are verified on). No ESPN route lists them all; https://site.api.espn.com/apis/site/v2/sports/cricket/scorepanel lists those in play, each with its numeric `slug` (when that is empty, its `id`, which works the same). |
| `athlete_id` | `athlete_id` |  | `Y` |  | athlete_id path parameter. |

### Returns {#espn_cricket_player_notes-returns}

**`return_parsed=True`** (default) — the output of `parse_items`; pass `return_as_pandas=True` for a `pandas.DataFrame`.

No returns table is published for this endpoint: deprecated: HTTP 404 for active athletes in nba, wnba, mbb, wbb, nfl, cfb, mlb and nhl (2026-12-15); no capture is possible.

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_cricket_player_notes-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_cricket_player_notes-example}

```python
espn_cricket_player_notes(league='8048', athlete_id='4239')
```

## espn_cricket_player_vs_player

Deprecated, removed in 0.4.0. Athlete vs athlete.

:::warning[Deprecated]

`espn_cricket_player_vs_player` warns when called and is removed in 0.4.0. ESPN Core v2 serves no cricket: /v2/sports/cricket/leagues lists no leagues, and /v2/sports/cricket/leagues/8048 answers HTTP 400 "Invalid sport/league combination" for every route (checked 2026-12-03). Use the Site v2 cricket wrappers instead (espn_cricket_scoreboard, espn_cricket_summary, espn_cricket_standings, espn_cricket_news).

:::

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/athletes/{athlete_id}/vsathlete/{opp_id}`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/athletes/39832/vsathlete/32081](https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/athletes/39832/vsathlete/32081)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `8048` (required; no default). ESPN names cricket leagues by number (`'8048'`, the IPL, is the one this family's Site v2 routes are verified on). No ESPN route lists them all; https://site.api.espn.com/apis/site/v2/sports/cricket/scorepanel lists those in play, each with its numeric `slug` (when that is empty, its `id`, which works the same). |
| `athlete_id` | `athlete_id` |  | `Y` |  | athlete_id path parameter. |
| `opp_id` | `opp_id` |  | `Y` |  | opp_id path parameter. |

### Returns {#espn_cricket_player_vs_player-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `athlete_id` | Int64 | ESPN athlete id of the batter, read from the payload's athlete link. |
| `opposing_athlete_id` | Int64 | ESPN athlete id of the opposing pitcher, read from the payload's opposingAthlete link. |
| `split_name` | String | Name of the head-to-head split ("bvpCareer": the batter's career against the pitcher). |
| `category_name` | String | ESPN stat category of the row ("batting"). |
| `stat_name` | String | ESPN stat key in camelCase. |
| `stat_abbreviation` | String | Short label of the stat. |
| `stat_value` | Float64 | Numeric value of the stat; null where ESPN sends no number. |
| `stat_display_value` | String | The value as ESPN displays it (a string). |
| `stat_description` | String | ESPN's one-sentence definition of the stat. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_cricket_player_vs_player-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_cricket_player_vs_player-example}

```python
espn_cricket_player_vs_player(league='8048', athlete_id='39832', opp_id='32081')
```
