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
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `atp` (required; no default). `atp` (men) or `wta` (women): the two https://sports.core.api.espn.com/v2/sports/tennis/leagues lists. For a tournament both tours play, the scoreboard returns every draw under either; the `espn_tennis_game*` functions return the asked tour's draws and mixed doubles. |
| `active` | `active` |  |  | `Y` | True for the players ESPN marks active; None for every player. ESPN answers False with the active list too. |
| `limit` | `limit` |  |  | `Y` | Players per page. |
| `page` | `page` |  |  | `Y` | Page of the results, from 1. ESPN keeps one list for both tours, so ``atp`` and ``wta`` return the same players. |

### Returns {#espn_tennis_players_index-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API athlete resource that this row links to, one entry per athlete in the league's athletes index (e.g., "http://sports.core.api.espn.com/v2/sports/basketball/leagues/nba/athletes/44316"). |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`follow_links=True`** — ESPN answers this list with links only. Pass True to fetch what each link points to and return its fields as columns beside the link: one more request per row, ten at a time.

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
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `atp` (required; no default). `atp` (men) or `wta` (women): the two https://sports.core.api.espn.com/v2/sports/tennis/leagues lists. For a tournament both tours play, the scoreboard returns every draw under either; the `espn_tennis_game*` functions return the asked tour's draws and mixed doubles. |
| `athlete_id` | `athlete_id` |  | `Y` |  | ESPN athlete id, e.g. from the rankings. |

### Returns {#espn_tennis_player_core-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API resource for this athlete (the athlete record in the league's athletes collection). |
| `id` | Int64 | ESPN athlete id (e.g. 9250). |
| `uid` | String | ESPN universal identifier with the sport, tour and athlete ids (e.g. "s:850~l:851~a:9250"). |
| `type` | String | Sport type of the record: "tennis". |
| `first_name` | String | Player's given name (e.g. "Ben"). |
| `last_name` | String | Player's family name (e.g. "Shelton"). |
| `full_name` | String | Player's first and last name (e.g. "Ben Shelton"). |
| `display_name` | String | Player's name as ESPN shows it (e.g. "Ben Shelton"). |
| `short_name` | String | First initial and family name (e.g. "B. Shelton"). |
| `weight` | Float64 | Athlete's weight in pounds (e.g., 220.0). |
| `display_weight` | String | Weight formatted for display in pounds (e.g., "220 lbs"). |
| `height` | Float64 | Athlete's height in inches (e.g., 78.0). |
| `display_height` | String | Height formatted for display in feet and inches (e.g., 6' 6"). |
| `age` | Int64 | Athlete's age in years as of the payload's capture date. |
| `date_of_birth` | String | Athlete's birth date and time as an ISO 8601 UTC timestamp (e.g., "1988-10-27T07:00Z"). |
| `debut_year` | Int64 | Four-digit year of the athlete's professional debut season in the league (e.g., 2010). |
| `links` | String | JSON-encoded list of ESPN web link nodes for the athlete (e.g., the player card), each with href, rel, text, language and premium/external flags. |
| `linked` | Boolean | Whether the athlete record is linked to related ESPN entities or pages (true/false). |
| `active` | Boolean | ESPN's flag for an active player. |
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
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `atp` (required; no default). `atp` (men) or `wta` (women): the two https://sports.core.api.espn.com/v2/sports/tennis/leagues lists. For a tournament both tours play, the scoreboard returns every draw under either; the `espn_tennis_game*` functions return the asked tour's draws and mixed doubles. |
| `athlete_id` | `athlete_id` |  | `Y` |  | ESPN athlete id, e.g. from the rankings. |
| `stat_type` | `stat_type` |  |  | `Y` | Not a tennis filter; every value returns the career totals. |

### Returns {#espn_tennis_player_career_stats-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `athlete_id` | Int64 | ESPN athlete id, read from the payload's athlete link; the same on every row. |
| `split_name` | String | Name of the stat split; tennis has one, "All Splits". |
| `category_name` | String | Stat category; tennis has one, "general". |
| `stat_name` | String | ESPN stat key: "singlesWon", "singlesLost", "singlesTitles", "doublesTitles" or "prize". |
| `stat_abbreviation` | String | Short label of the stat (e.g. "SW" for singles won). |
| `stat_value` | Float64 | Career value of the stat: matches, titles, or prize money. |
| `stat_display_value` | String | The value as text (e.g. "158"). |
| `stat_description` | String | ESPN's label for the stat (e.g. "Singles Won"). |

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
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `atp` (required; no default). `atp` (men) or `wta` (women): the two https://sports.core.api.espn.com/v2/sports/tennis/leagues lists. For a tournament both tours play, the scoreboard returns every draw under either; the `espn_tennis_game*` functions return the asked tour's draws and mixed doubles. |
| `athlete_id` | `athlete_id` |  | `Y` |  | ESPN athlete id, e.g. from the rankings. |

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
