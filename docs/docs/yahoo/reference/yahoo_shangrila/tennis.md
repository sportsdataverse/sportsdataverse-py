---
title: "Yahoo Sports — Yahoo Sports Shangrila (graphite-secure.sports.yahoo.com) — Tennis"
sidebar_label: "Tennis"
sidebar_position: 8
description: "Yahoo Sports — Yahoo Sports Shangrila (graphite-secure.sports.yahoo.com) — Tennis — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# Yahoo Sports — Yahoo Sports Shangrila (graphite-secure.sports.yahoo.com) — Tennis

**See also** (this API family):

- [cfbfastR](https://cfbfastR.sportsdataverse.org) — R sister package for college football
- [Yahoo Sports](https://sports.yahoo.com) — data origin (unofficial, undocumented endpoints)

## yahoo_tennis_matches_by_date

Yahoo shangrila persisted query `tennisMatchesByDate` -> one row per `tennisTournaments` entry

**Endpoint URL:** `GET https://graphite-secure.sports.yahoo.com/v1/query/shangrila/tennisMatchesByDate`

**Valid URL:** [https://graphite-secure.sports.yahoo.com/v1/query/shangrila/tennisMatchesByDate](https://graphite-secure.sports.yahoo.com/v1/query/shangrila/tennisMatchesByDate)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `tournamentId` | `tournament_id` |  |  | `Y` | tournamentId query parameter. |
| `season` | `season` |  |  | `Y` | Season year (e.g. 2024). |
| `date` | `date` |  |  | `Y` | date query parameter. |

### Returns {#yahoo_tennis_matches_by_date-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `display_name` | String | Name of the tournament, such as `Wimbledon`. |
| `tournament_status` | String | State of the tournament, distinguishing scheduled, in-progress and completed events. |
| `start_time` | String | Start time, with its UTC offset, such as `2025-06-30T19:05:00-05:00`. |
| `end_time` | String | End time, with its UTC offset, such as `2026-07-12T07:00:00-05:00`. |
| `events` | String | JSON-encoded list of the tournament's events, such as men's singles and women's doubles. |
| `champions` | String | JSON-encoded list of the current champions of the tennis event, one entry per draw. |
| `previous_champions` | String | JSON-encoded list of the champions of the previous edition of the tennis event. |
| `venue_country` | String | Country the venue is located in. |
| `venue_city` | String | City of the venue. |
| `venue_state` | String | State of the venue; null when Yahoo has none. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#yahoo_tennis_matches_by_date-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#yahoo_tennis_matches_by_date-example}

```python
yahoo_tennis_matches_by_date()
```

## yahoo_tennis_tournament

Yahoo shangrila persisted query `tennisTournament` -> one row per `tennisTournaments` entry

**Endpoint URL:** `GET https://graphite-secure.sports.yahoo.com/v1/query/shangrila/tennisTournament`

**Valid URL:** [https://graphite-secure.sports.yahoo.com/v1/query/shangrila/tennisTournament](https://graphite-secure.sports.yahoo.com/v1/query/shangrila/tennisTournament)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `tournamentId` | `tournament_id` |  |  | `Y` | tournamentId query parameter. |
| `season` | `season` |  |  | `Y` | Season year (e.g. 2024). |

### Returns {#yahoo_tennis_tournament-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `display_name` | String | Name of the tournament, such as `Wimbledon`. |
| `tournament_status` | String | State of the tournament, distinguishing scheduled, in-progress and completed events. |
| `start_time` | String | Start time, with its UTC offset, such as `2025-06-30T19:05:00-05:00`. |
| `end_time` | String | End time, with its UTC offset, such as `2026-07-12T07:00:00-05:00`. |
| `events` | String | JSON-encoded list of the tournament's events, such as men's singles and women's doubles. |
| `champions` | String | JSON-encoded list of the current champions of the tennis event, one entry per draw. |
| `previous_champions` | String | JSON-encoded list of the champions of the previous edition of the tennis event. |
| `venue_country` | String | Country the venue is located in. |
| `venue_city` | String | City of the venue. |
| `venue_state` | String | State of the venue; null when Yahoo has none. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#yahoo_tennis_tournament-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#yahoo_tennis_tournament-example}

```python
yahoo_tennis_tournament()
```

## yahoo_tennis_tournaments

Yahoo shangrila persisted query `tennisTournaments` -> one row per `tennisTournaments` entry

**Endpoint URL:** `GET https://graphite-secure.sports.yahoo.com/v1/query/shangrila/tennisTournaments`

**Valid URL:** [https://graphite-secure.sports.yahoo.com/v1/query/shangrila/tennisTournaments](https://graphite-secure.sports.yahoo.com/v1/query/shangrila/tennisTournaments)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `leagueId` | `league_id` |  |  | `Y` | leagueId query parameter. |
| `matchType` | `match_type` |  |  | `Y` | matchType query parameter. |
| `season` | `season` |  |  | `Y` | Season year (e.g. 2024). |

### Returns {#yahoo_tennis_tournaments-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `gender` | String | Whether the tournament is for `WOMEN` or `MEN`. |
| `event_group_id` | String | Yahoo event id shared by the editions of one event, such as `golf.e.792`, `ten.e.2041` or `combat.e.2144`. |
| `display_name` | String | Name of the tournament, such as `Wimbledon`. |
| `match_type` | String | Format of the matches in the tennis draw (e.g., "SINGLES", "DOUBLES"). |
| `surface` | String | Court surface of the tournament, such as `Hard`. |
| `start_time` | String | Start time, with its UTC offset, such as `2025-06-30T19:05:00-05:00`. |
| `end_time` | String | End time, with its UTC offset, such as `2026-07-12T07:00:00-05:00`. |
| `tournament_status` | String | State of the tournament, distinguishing scheduled, in-progress and completed events. |
| `champions` | String | JSON-encoded list of the current champions of the tennis event, one entry per draw. |
| `previous_champions` | String | JSON-encoded list of the champions of the previous edition of the tennis event. |
| `alias_path` | String | Site-relative path portion of the entity's Yahoo alias (e.g., "/ncaaf/teams/tcu/"). |
| `alias_lang` | String | Language/locale tag attached to the entity's Yahoo alias (e.g., "en-US"). |
| `alias_url` | String | Absolute sports.yahoo.com URL of the entity's page (e.g., "https://sports.yahoo.com/ncaaf/players/464024/"). |
| `alias_domain` | String | Host the entity's Yahoo alias resolves against (e.g., "sports.yahoo.com"). |
| `venue_country` | String | Country the venue is located in. |
| `venue_city` | String | City of the venue. |
| `venue_state` | String | State of the venue; null when Yahoo has none. |
| `alias` | String | JSON-encoded Yahoo alias object for the entity, carrying the site URL, path and subpage routing used to build links to its page. |
| `venue` | String | Venue of the tournament; null where Yahoo sends only the city and country. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#yahoo_tennis_tournaments-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#yahoo_tennis_tournaments-example}

```python
yahoo_tennis_tournaments()
```

## yahoo_tennis_tournaments_by_date

Yahoo shangrila persisted query `tennisTournamentsByDate` -> one row per `tennisTournaments` entry

**Endpoint URL:** `GET https://graphite-secure.sports.yahoo.com/v1/query/shangrila/tennisTournamentsByDate`

**Valid URL:** [https://graphite-secure.sports.yahoo.com/v1/query/shangrila/tennisTournamentsByDate](https://graphite-secure.sports.yahoo.com/v1/query/shangrila/tennisTournamentsByDate)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  |  | `Y` | Season year (e.g. 2024). |
| `date` | `date` |  |  | `Y` | date query parameter. |

### Returns {#yahoo_tennis_tournaments_by_date-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `event_group_id` | String | Yahoo event id shared by the editions of one event, such as `golf.e.792`, `ten.e.2041` or `combat.e.2144`. |
| `tournament_id` | String | Yahoo's number for the tournament, such as 65. |
| `display_name` | String | Name of the tournament, such as `Wimbledon`. |
| `match_type` | String | Format of the matches in the tennis draw (e.g., "SINGLES", "DOUBLES"). |
| `tournament_status` | String | State of the tournament, distinguishing scheduled, in-progress and completed events. |
| `gender` | String | Whether the tournament is for `WOMEN` or `MEN`. |
| `events` | String | JSON-encoded list of the tournament's events, such as men's singles and women's doubles. |
| `league_short_name` | String | Short name of the tour, such as `ATP`. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#yahoo_tennis_tournaments_by_date-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#yahoo_tennis_tournaments_by_date-example}

```python
yahoo_tennis_tournaments_by_date()
```
