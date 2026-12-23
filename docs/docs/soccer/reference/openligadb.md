---
title: Soccer (all) — OpenLigaDB (api.openligadb.de, community German football)
sidebar_label: OpenLigaDB (api.openligadb.de, community German football)
description: "Soccer (all) — OpenLigaDB (api.openligadb.de, community German football) — endpoint reference in sdv-py, the SportsDataverse Python package."
sidebar_position: 15
toc_max_heading_level: 2
---
# Soccer (all) — OpenLigaDB (api.openligadb.de, community German football)

`sportsdataverse.soccer` — 11 endpoints.

**See also** (this API family):

- [OpenLigaDB](https://api.openligadb.de/index.html) — keyless community API for German football; no query parameters, everything is a path segment

## openligadb_current_group

Current matchday.

**Endpoint URL:** `GET https://api.openligadb.de/getcurrentgroup/{league_slug}`

**Valid URL:** [https://api.openligadb.de/getcurrentgroup/bl1](https://api.openligadb.de/getcurrentgroup/bl1)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league_slug` | `league_slug` |  | `Y` |  | League shortcut from /getavailableleagues, e.g. bl1 (Bundesliga). |

### Returns {#openligadb_current_group-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `group_name` | String | Display name of the current matchday group as given by the provider, in German (e.g., "5. Spieltag"). |
| `group_order_id` | String | Ordinal position of the current matchday group within the season (e.g., 5 for the fifth matchday). |
| `group_id` | String | Provider-assigned unique identifier of the current matchday group (e.g., "50637"). |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#openligadb_current_group-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. OpenLigaDB answered 404 (unknown league, season, matchday or match id -- /getnextmatchbyleagueteam 404s once the season is over). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#openligadb_current_group-example}

```python
openligadb_current_group(league_slug='bl1')
```

## openligadb_goalgetters

Top scorers.

**Endpoint URL:** `GET https://api.openligadb.de/getgoalgetters/{league_slug}/{season}`

**Valid URL:** [https://api.openligadb.de/getgoalgetters/bl1/2025](https://api.openligadb.de/getgoalgetters/bl1/2025)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league_slug` | `league_slug` |  | `Y` |  | League shortcut from /getavailableleagues, e.g. bl1 (Bundesliga). |
| `season` | `season` |  | `Y` |  | Season start year, e.g. 2025 for 2025/26. |

### Returns {#openligadb_goalgetters-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `goal_getter_id` | String | OpenLigaDB identifier of the goal scorer listed on the league-season scoring leaderboard. |
| `goal_getter_name` | String | Name of the goal scorer as provided by OpenLigaDB, for example "H. Kane". |
| `goal_count` | Int64 | Number of goals credited to the scorer in the requested league season. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#openligadb_goalgetters-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. OpenLigaDB answered 404 (unknown league, season, matchday or match id -- /getnextmatchbyleagueteam 404s once the season is over). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#openligadb_goalgetters-example}

```python
openligadb_goalgetters(league_slug='bl1', season='2025')
```

## openligadb_group_matches

Matches of one matchday.

**Endpoint URL:** `GET https://api.openligadb.de/getmatchdata/{league_slug}/{season}/{group}`

**Valid URL:** [https://api.openligadb.de/getmatchdata/bl1/2025/1](https://api.openligadb.de/getmatchdata/bl1/2025/1)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league_slug` | `league_slug` |  | `Y` |  | League shortcut from /getavailableleagues, e.g. bl1 (Bundesliga). |
| `season` | `season` |  | `Y` |  | Season start year, e.g. 2025 for 2025/26. |
| `group` | `group` |  | `Y` |  | Matchday number (groupOrderID from /getavailablegroups), e.g. 1. |

### Returns {#openligadb_group_matches-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `match_id` | String | OpenLigaDB identifier of the match (e.g., "77264"). |
| `match_date_time` | String | Scheduled kickoff in local time as an ISO-8601 timestamp without offset (e.g., "2025-08-23T15:30:00"); the zone is given in time_zone_id. |
| `time_zone_id` | String | Windows time-zone name that applies to match_date_time (e.g., "W. Europe Standard Time"). |
| `league_id` | String | OpenLigaDB identifier of the league season the match belongs to (e.g., "4821"). |
| `league_name` | String | Display name of the league season (e.g., "1. Fußball-Bundesliga 2025/2026"). |
| `league_season` | Int64 | Year in which the league season starts (e.g., 2025 for the 2025/2026 season). |
| `league_shortcut` | String | OpenLigaDB short code of the league (e.g., "bl1"). |
| `match_date_time_utc` | String | Scheduled kickoff in UTC as an ISO-8601 timestamp with a Z suffix (e.g., "2025-08-23T13:30:00Z"). |
| `last_update_date_time` | String | Timestamp of the provider's last update to the match record, as an ISO-8601 string without an offset (e.g., "2025-08-23T22:58:40.453"). |
| `match_is_finished` | Boolean | Whether the match has been completed. |
| `match_results` | String | JSON-encoded list of result snapshots for the match (e.g., half-time and final), each with result id, name, type kind, description, order and the points (goals) for team1 and team2. |
| `goals` | String | JSON-encoded list of goals in the match, each with fields such as the goal id, the score for team1 and team2, and the match minute. |
| `location` | String |  |
| `number_of_viewers` | String |  |
| `group_group_name` | String | Name of the matchday or round grouping the match belongs to (e.g., "1. Spieltag"). |
| `group_group_order_id` | String | Ordinal position of the matchday or round within the season (e.g., "1"). |
| `group_group_id` | String | OpenLigaDB identifier of the matchday or round grouping (e.g., "47611"). |
| `team1_team_id` | String | OpenLigaDB identifier of the first-listed team (e.g., "199"). |
| `team1_team_name` | String | Full name of the first-listed team (e.g., "1. FC Heidenheim 1846"). |
| `team1_short_name` | String | Short display name of the first-listed team (e.g., "Heidenheim"). |
| `team1_team_icon_url` | String | URL of the first-listed team's crest image. |
| `team1_team_group_name` | String |  |
| `team2_team_id` | String | OpenLigaDB identifier of the second-listed team (e.g., "131"). |
| `team2_team_name` | String | Full name of the second-listed team (e.g., "VfL Wolfsburg"). |
| `team2_short_name` | String | Short display name of the second-listed team (e.g., "Wolfsburg"). |
| `team2_team_icon_url` | String | URL of the second-listed team's crest image. |
| `team2_team_group_name` | String |  |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#openligadb_group_matches-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. OpenLigaDB answered 404 (unknown league, season, matchday or match id -- /getnextmatchbyleagueteam 404s once the season is over). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#openligadb_group_matches-example}

```python
openligadb_group_matches(group='1', league_slug='bl1', season='2025')
```

## openligadb_groups

Matchdays of a league-season.

**Endpoint URL:** `GET https://api.openligadb.de/getavailablegroups/{league_slug}/{season}`

**Valid URL:** [https://api.openligadb.de/getavailablegroups/bl1/2025](https://api.openligadb.de/getavailablegroups/bl1/2025)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league_slug` | `league_slug` |  | `Y` |  | League shortcut from /getavailableleagues, e.g. bl1 (Bundesliga). |
| `season` | `season` |  | `Y` |  | Season start year, e.g. 2025 for 2025/26. |

### Returns {#openligadb_groups-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `group_name` | String | Display name of the group (matchday or round) within the league season, as given by the provider (e.g., "1. Spieltag"). |
| `group_order_id` | String | Sequence number of the group within the season, giving the matchday or round order (e.g., 1 for the first matchday). |
| `group_id` | String | Provider-assigned unique identifier of the group (matchday or round) within the league season, e.g. 47611. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#openligadb_groups-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. OpenLigaDB answered 404 (unknown league, season, matchday or match id -- /getnextmatchbyleagueteam 404s once the season is over). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#openligadb_groups-example}

```python
openligadb_groups(league_slug='bl1', season='2025')
```

## openligadb_last_change_date

Last change timestamp (bare ISO string).

**Endpoint URL:** `GET https://api.openligadb.de/getlastchangedate/{league_slug}/{season}/{group}`

**Valid URL:** [https://api.openligadb.de/getlastchangedate/bl1/2025/1](https://api.openligadb.de/getlastchangedate/bl1/2025/1)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league_slug` | `league_slug` |  | `Y` |  | League shortcut from /getavailableleagues, e.g. bl1 (Bundesliga). |
| `season` | `season` |  | `Y` |  | Season start year, e.g. 2025 for 2025/26. |
| `group` | `group` |  | `Y` |  | Matchday number (groupOrderID from /getavailablegroups), e.g. 1. |

### Returns {#openligadb_last_change_date-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `value` | String | Date and time of the last change to the OpenLigaDB data for the requested league, season and group, as an ISO 8601 string with no time zone offset. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#openligadb_last_change_date-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. OpenLigaDB answered 404 (unknown league, season, matchday or match id -- /getnextmatchbyleagueteam 404s once the season is over). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#openligadb_last_change_date-example}

```python
openligadb_last_change_date(group='1', league_slug='bl1', season='2025')
```

## openligadb_leagues

All leagues (shortcut, season, sport).

**Endpoint URL:** `GET https://api.openligadb.de/getavailableleagues`

**Valid URL:** [https://api.openligadb.de/getavailableleagues](https://api.openligadb.de/getavailableleagues)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|

### Returns {#openligadb_leagues-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `league_id` | String | Numeric identifier the source assigns to the league season entry. |
| `league_name` | String | Display name of the league. |
| `league_shortcut` | String | Short code OpenLigaDB uses for the league, such as `bl1`. |
| `league_season` | String | Season of the league entry as a four-digit year, the starting year when the season spans two years, such as `2007` for 2007/2008. |
| `sport_sport_id` | String | Yahoo identifier of the sport the league belongs to. |
| `sport_sport_name` | String | Name of the sport the league belongs to, in German, such as `Fußball`. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#openligadb_leagues-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. OpenLigaDB answered 404 (unknown league, season, matchday or match id -- /getnextmatchbyleagueteam 404s once the season is over). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#openligadb_leagues-example}

```python
openligadb_leagues()
```

## openligadb_match

One match.

**Endpoint URL:** `GET https://api.openligadb.de/getmatchdata/{match_id}`

**Valid URL:** [https://api.openligadb.de/getmatchdata/77264](https://api.openligadb.de/getmatchdata/77264)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `match_id` | `match_id` |  | `Y` |  | Match id (matchID from any getmatchdata list), e.g. 77264. |

### Returns {#openligadb_match-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `match_id` | String | Numeric identifier of the match in the provider feed, stored as text (e.g., "77264"). |
| `match_date_time` | String | Scheduled kickoff as a local ISO-8601 timestamp with no offset (e.g., "2025-08-23T15:30:00"); the zone is given in time_zone_id. |
| `time_zone_id` | String | Windows-style time-zone identifier for the local kickoff time (e.g., "W. Europe Standard Time"). |
| `league_id` | String | Provider identifier of the league season the match belongs to, stored as text. |
| `league_name` | String | Full name of the league season (e.g., "1. Fußball-Bundesliga 2025/2026"). |
| `league_season` | Int64 | Starting year of the league season (e.g., 2025 for 2025/2026). |
| `league_shortcut` | String | Short code the provider uses for the league the match belongs to, such as `bl1` for the 1. Fußball-Bundesliga. |
| `match_date_time_utc` | String | Scheduled kickoff as an ISO-8601 UTC timestamp with a trailing Z (e.g., "2025-08-23T13:30:00Z"). |
| `last_update_date_time` | String | Timestamp of the provider's most recent update to the match record, as a local ISO-8601 string with fractional seconds. |
| `match_is_finished` | Boolean | Whether the match has been completed. |
| `match_results` | String | JSON-encoded list of result entries (e.g., half-time and final), each with the points of team 1 and team 2, a result type kind such as "HalfTime", an order id, a result type id and a result name. |
| `goals` | String | JSON-encoded list of goals in the match, each with fields including a goal id, the score of team 1 and team 2, and the match minute. |
| `location` | String | Venue of the match as supplied by the provider; null when no venue is recorded. |
| `number_of_viewers` | String | Reported attendance for the match; null when not recorded. |
| `group_group_name` | String | Label of the matchday or round the match belongs to (e.g., "1. Spieltag"). |
| `group_group_order_id` | String | Ordinal position of the matchday or round within the season (e.g., 1 for the first matchday). |
| `group_group_id` | String | Provider identifier of the matchday or round group, stored as text. |
| `team1_team_id` | String | Provider identifier of the first-listed team, stored as text. |
| `team1_team_name` | String | Full name of the first-listed team (e.g., "1. FC Heidenheim 1846"). |
| `team1_short_name` | String | Short display name of the first-listed team (e.g., "Heidenheim"). |
| `team1_team_icon_url` | String | URL of the first-listed team's icon image. |
| `team1_team_group_name` | String | Group name assigned to the first-listed team within the competition; often null. |
| `team2_team_id` | String | Provider identifier of the second-listed team, stored as text. |
| `team2_team_name` | String | Full name of the second-listed team (e.g., "VfL Wolfsburg"). |
| `team2_short_name` | String | Short display name of the second-listed team (e.g., "Wolfsburg"). |
| `team2_team_icon_url` | String | URL of the second-listed team's icon image. |
| `team2_team_group_name` | String | Group name assigned to the second-listed team within the competition; often null. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#openligadb_match-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. OpenLigaDB answered 404 (unknown league, season, matchday or match id -- /getnextmatchbyleagueteam 404s once the season is over). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#openligadb_match-example}

```python
openligadb_match(match_id='77264')
```

## openligadb_next_match

Next match of a team (404 text once the season is over).

**Endpoint URL:** `GET https://api.openligadb.de/getnextmatchbyleagueteam/{league_id}/{team_id}`

**Valid URL:** [https://api.openligadb.de/getnextmatchbyleagueteam/4937/40](https://api.openligadb.de/getnextmatchbyleagueteam/4937/40)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league_id` | `league_id` |  | `Y` |  | Numeric leagueId from /getavailableleagues of a season still in progress, e.g. 4937 (bl1 2026); a finished season answers 404 text. |
| `team_id` | `team_id` |  | `Y` |  | Team id (teamId from /getavailableteams), e.g. 40 (FC Bayern München). |

### Returns {#openligadb_next_match-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `match_id` | String | OpenLigaDB identifier of the match (e.g., "83196"). |
| `match_date_time` | String | Scheduled kickoff in local time as an ISO 8601 string without offset (e.g., "2026-10-10T15:30:00"); the zone is given by time_zone_id. |
| `time_zone_id` | String | Windows time-zone name that match_date_time is expressed in (e.g., "W. Europe Standard Time"). |
| `league_id` | String | OpenLigaDB identifier of the league season the match belongs to (e.g., "4937"). |
| `league_name` | String | Display name of the league including its season span (e.g., "1. Fußball-Bundesliga 2026/2027"). |
| `league_season` | Int64 | Starting year of the league season (e.g., 2026). |
| `league_shortcut` | String | OpenLigaDB short code for the league (e.g., "bl1"). |
| `match_date_time_utc` | String | Scheduled kickoff in UTC as an ISO 8601 string with a trailing Z (e.g., "2026-10-10T13:30:00Z"). |
| `last_update_date_time` | String | Timestamp of the provider's most recent update to this match record, as an ISO 8601 local-time string with fractional seconds. |
| `match_is_finished` | Boolean | Whether the match has been completed; false for a fixture that has not yet been played. |
| `match_results` | String | List of result entries for the match, stored as text; `[]` when no results are recorded, as for a fixture not yet played. |
| `goals` | String | List of goals recorded for the match, stored as text; `[]` when none are recorded, as for a fixture not yet played. |
| `location` | String | Venue information for the match when the provider supplies it; null when no venue is recorded. |
| `number_of_viewers` | String | Reported attendance for the match; null when not recorded, as is typical before kickoff. |
| `group_group_name` | String | Label of the matchday or round the match belongs to (e.g., "5. Spieltag"). |
| `group_group_order_id` | String | Sequential number of the matchday or round within the season (e.g., "5"). |
| `group_group_id` | String | OpenLigaDB identifier of the matchday or round grouping (e.g., "50637"). |
| `team1_team_id` | String | OpenLigaDB identifier of the first-listed team (e.g., "95"). |
| `team1_team_name` | String | Full name of the first-listed team (e.g., "FC Augsburg"). |
| `team1_short_name` | String | Short display name of the first-listed team (e.g., "Augsburg"). |
| `team1_team_icon_url` | String | URL of the first-listed team's crest image. |
| `team1_team_group_name` | String | Group label attached to the first-listed team in grouped competitions; null when the competition does not group teams. |
| `team2_team_id` | String | OpenLigaDB identifier of the second-listed team (e.g., "40"). |
| `team2_team_name` | String | Full name of the second-listed team (e.g., "FC Bayern München"). |
| `team2_short_name` | String | Short display name of the second-listed team (e.g., "Bayern"). |
| `team2_team_icon_url` | String | URL of the second-listed team's crest image. |
| `team2_team_group_name` | String | Group label attached to the second-listed team in grouped competitions; null when the competition does not group teams. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#openligadb_next_match-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. OpenLigaDB answered 404 (unknown league, season, matchday or match id -- /getnextmatchbyleagueteam 404s once the season is over). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#openligadb_next_match-example}

```python
openligadb_next_match(league_id='4937', team_id='40')
```

## openligadb_season_matches

All matches of a season.

**Endpoint URL:** `GET https://api.openligadb.de/getmatchdata/{league_slug}/{season}`

**Valid URL:** [https://api.openligadb.de/getmatchdata/bl1/2025](https://api.openligadb.de/getmatchdata/bl1/2025)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league_slug` | `league_slug` |  | `Y` |  | League shortcut from /getavailableleagues, e.g. bl1 (Bundesliga). |
| `season` | `season` |  | `Y` |  | Season start year, e.g. 2025 for 2025/26. |

### Returns {#openligadb_season_matches-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `match_id` | String | Provider identifier of the match (e.g., "77264"). |
| `match_date_time` | String | Scheduled kickoff in the match's local time zone, as an ISO 8601 timestamp without offset (e.g., "2025-08-23T15:30:00"). |
| `time_zone_id` | String | Name of the time zone that match_date_time is expressed in (e.g., "W. Europe Standard Time"). |
| `league_id` | String | Provider identifier of the league-season the match belongs to (e.g., "4821"). |
| `league_name` | String | Display name of the league-season (e.g., "1. Fußball-Bundesliga 2025/2026"). |
| `league_season` | Int64 | Starting year of the season the match belongs to (e.g., 2025). |
| `league_shortcut` | String | Short code of the league used in provider URLs (e.g., "bl1"). |
| `match_date_time_utc` | String | Scheduled kickoff in UTC, as an ISO 8601 timestamp with a trailing Z (e.g., "2025-08-23T13:30:00Z"). |
| `last_update_date_time` | String | Timestamp of the provider's most recent update to the match record (e.g., "2025-08-23T22:58:40.453"). |
| `match_is_finished` | Boolean | Whether the match has been completed. |
| `match_results` | String | JSON-encoded list of result entries (e.g., half-time and final), each with result id, name, type, order, description and the points or goals for each team. |
| `goals` | String | JSON-encoded list of goals in the match, each with goal id, the score for each team and the match minute, among other fields. |
| `location` | String |  |
| `number_of_viewers` | String |  |
| `group_group_name` | String | Name of the round or matchday the match belongs to (e.g., "1. Spieltag"). |
| `group_group_order_id` | String | Ordinal position of the round or matchday within the season (e.g., "1"). |
| `group_group_id` | String | Provider identifier of the round or matchday the match belongs to. |
| `team1_team_id` | String | Provider identifier of the first-listed team in the match. |
| `team1_team_name` | String | Full name of the first-listed team (e.g., "1. FC Heidenheim 1846"). |
| `team1_short_name` | String | Short display name of the first-listed team (e.g., "Heidenheim"). |
| `team1_team_icon_url` | String | URL of the first-listed team's logo image. |
| `team1_team_group_name` | String |  |
| `team2_team_id` | String | Provider identifier of the second-listed team in the match. |
| `team2_team_name` | String | Full name of the second-listed team (e.g., "VfL Wolfsburg"). |
| `team2_short_name` | String | Short display name of the second-listed team (e.g., "Wolfsburg"). |
| `team2_team_icon_url` | String | URL of the second-listed team's logo image. |
| `team2_team_group_name` | String |  |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#openligadb_season_matches-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. OpenLigaDB answered 404 (unknown league, season, matchday or match id -- /getnextmatchbyleagueteam 404s once the season is over). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#openligadb_season_matches-example}

```python
openligadb_season_matches(league_slug='bl1', season='2025')
```

## openligadb_table

League table.

**Endpoint URL:** `GET https://api.openligadb.de/getbltable/{league_slug}/{season}`

**Valid URL:** [https://api.openligadb.de/getbltable/bl1/2025](https://api.openligadb.de/getbltable/bl1/2025)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league_slug` | `league_slug` |  | `Y` |  | League shortcut from /getavailableleagues, e.g. bl1 (Bundesliga). |
| `season` | `season` |  | `Y` |  | Season start year, e.g. 2025 for 2025/26. |

### Returns {#openligadb_table-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `team_info_id` | String | OpenLigaDB id of the team, as a string. |
| `team_name` | String | Full name of the team, such as FC Bayern München. |
| `short_name` | String | Short name of the team, such as Bayern. |
| `team_icon_url` | String | URL of the team's logo image. |
| `points` | Int64 | League points the team has in the table, with three for a win and one for a draw. |
| `opponent_goals` | Int64 | Goals the team conceded across its league matches. |
| `goals` | Int64 | Goals the team scored across its league matches. |
| `matches` | Int64 | League matches the team has played. |
| `won` | Int64 | League matches the team won. |
| `lost` | Int64 | League matches the team lost. |
| `draw` | Int64 | League matches the team drew. |
| `goal_diff` | Int64 | Goal difference, as goals scored minus goals conceded; positive when the team scored more than it conceded. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#openligadb_table-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. OpenLigaDB answered 404 (unknown league, season, matchday or match id -- /getnextmatchbyleagueteam 404s once the season is over). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#openligadb_table-example}

```python
openligadb_table(league_slug='bl1', season='2025')
```

## openligadb_teams

Teams of a league-season.

**Endpoint URL:** `GET https://api.openligadb.de/getavailableteams/{league_slug}/{season}`

**Valid URL:** [https://api.openligadb.de/getavailableteams/bl1/2025](https://api.openligadb.de/getavailableteams/bl1/2025)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league_slug` | `league_slug` |  | `Y` |  | League shortcut from /getavailableleagues, e.g. bl1 (Bundesliga). |
| `season` | `season` |  | `Y` |  | Season start year, e.g. 2025 for 2025/26. |

### Returns {#openligadb_teams-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `team_id` | String | ESPN numeric identifier for the team. |
| `team_name` | String | Full name of the team, such as 1. FC Köln. |
| `short_name` | String | Shortened name of the team. |
| `team_icon_url` | String | URL of the team's logo image. |
| `team_group_name` | String |  |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#openligadb_teams-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. OpenLigaDB answered 404 (unknown league, season, matchday or match id -- /getnextmatchbyleagueteam 404s once the season is over). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#openligadb_teams-example}

```python
openligadb_teams(league_slug='bl1', season='2025')
```
