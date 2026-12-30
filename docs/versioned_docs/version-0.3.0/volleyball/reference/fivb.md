---
title: Volleyball — FIVB VIS web service (www.fivb.org; runtime only, no key)
sidebar_label: FIVB VIS web service (www.fivb.org; runtime only, no key)
description: "Volleyball — FIVB VIS web service (www.fivb.org; runtime only, no key) — endpoint reference in sdv-py, the SportsDataverse Python package."
sidebar_position: 10
toc_max_heading_level: 2
---
# Volleyball — FIVB VIS web service (www.fivb.org; runtime only, no key)

`sportsdataverse.volleyball` — 4 endpoints.

> **Note:** Runtime only: each call sends one request to the FIVB's Volleyball Information System when you run a function. sdv-py publishes no data from it and ships no bulk tooling. Requests from one process are spaced at least half a second apart. No key.

> **Note:** Volleyball and beach volleyball number their tournaments and matches separately: the same id in the two families is two different things.

**See also** (this API family):

- [FIVB VIS web service](https://www.fivb.org/VisSDK/VisWebService/) — the federation's documentation of the service
- [espn_volleyball_scoreboard](https://py.sportsdataverse.org/docs/volleyball/) — ESPN's college volleyball scoreboards

## fivb_volleyball_tournaments

International volleyball tournaments of a season.

**Endpoint URL:** `POST https://www.fivb.org/vis2009/XmlRequest.asmx`

**Example request:** `curl -X POST 'https://www.fivb.org/vis2009/XmlRequest.asmx' -d 'Request=%3CRequests%3E%3CRequest+Type%3D%22GetVolleyTournamentList%22+Fields%3D%22No+Name+Season+Gender+StartDate+EndDate+Type%22%3E%3CFilter+Seasons%3D%222026%22%2F%3E%3C%2FRequest%3E%3C%2FRequests%3E'`

| API Parameter | Python | In | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|:---:|---|
| `Seasons` | `season` | body |  | `Y` |  | Season (YYYY). |

### Returns {#fivb_volleyball_tournaments-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `tournament_id` | Int64 | FIVB tournament number, separate for volleyball and beach. |
| `tournament_name` | String | Name of the tournament. |
| `season` | Int64 | Season year, such as 2026. |
| `gender` | String | men, women or mixed tournament. |
| `start_date` | Date | First day of the tournament. |
| `end_date` | Date | Last day of the tournament. |
| `tournament_type` | Int64 | FIVB code of the kind of tournament. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#fivb_volleyball_tournaments-raises}

| Exception | Description |
|---|---|
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. No tournament and no date was given. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. The service reported an error inside an HTTP 200. |
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |

### Example {#fivb_volleyball_tournaments-example}

```python
fivb_volleyball_tournaments(season=2026)
```

## fivb_volleyball_matches

Volleyball matches with set scores, of one tournament or between two dates. One of the arguments is required.

**Endpoint URL:** `POST https://www.fivb.org/vis2009/XmlRequest.asmx`

**Example request:** `curl -X POST 'https://www.fivb.org/vis2009/XmlRequest.asmx' -d 'Request=%3CRequests%3E%3CRequest+Type%3D%22GetVolleyMatchList%22+Fields%3D%22No+NoInTournament+NoTournament+TeamAName+TeamBName+MatchPointsA+MatchPointsB+Status+DateLocal+TimeLocal+City+Hall+TeamACode+TeamBCode+PointsTeamASet1+PointsTeamBSet1+PointsTeamASet2+PointsTeamBSet2+PointsTeamASet3+PointsTeamBSet3+PointsTeamASet4+PointsTeamBSet4+PointsTeamASet5+PointsTeamBSet5%22%3E%3CFilter+NoTournament%3D%221670%22%2F%3E%3C%2FRequest%3E%3C%2FRequests%3E'`

| API Parameter | Python | In | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|:---:|---|
| `NoTournament` | `tournament_id` | body |  |  | `Y` | Tournament id, from ``fivb_volleyball_tournaments``. |
| `FirstDate` | `first_date` | body |  |  | `Y` | First day (YYYY-MM-DD). |
| `LastDate` | `last_date` | body |  |  | `Y` | Last day (YYYY-MM-DD). |

### Returns {#fivb_volleyball_matches-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `match_id` | Int64 | FIVB match number across all tournaments. |
| `tournament_id` | Int64 | FIVB tournament number, separate for volleyball and beach. |
| `match_number` | Int64 | Number of the match in the tournament. |
| `local_date` | Date | Date of the match at the venue. |
| `local_time` | String | Start of the match at the venue, HH:MM:SS. |
| `city` | String | City the match is played in. |
| `hall` | String | Name of the hall. |
| `team_a_code` | String | Three-letter code of team A. |
| `team_a_name` | String | Name of team A. |
| `team_b_code` | String | Three-letter code of team B. |
| `team_b_name` | String | Name of team B. |
| `team_a_sets` | Int64 | Sets won by team A. |
| `team_b_sets` | Int64 | Sets won by team B. |
| `team_a_set_1` | Int64 | Points of team A in set 1; null when not played. |
| `team_b_set_1` | Int64 | Points of team B in set 1; null when not played. |
| `team_a_set_2` | Int64 | Points of team A in set 2; null when not played. |
| `team_b_set_2` | Int64 | Points of team B in set 2; null when not played. |
| `team_a_set_3` | Int64 | Points of team A in set 3; null when not played. |
| `team_b_set_3` | Int64 | Points of team B in set 3; null when not played. |
| `team_a_set_4` | Int64 | Points of team A in set 4; null when not played. |
| `team_b_set_4` | Int64 | Points of team B in set 4; null when not played. |
| `team_a_set_5` | Int64 | Points of team A in set 5; null when not played. |
| `team_b_set_5` | Int64 | Points of team B in set 5; null when not played. |
| `status` | Int64 | FIVB status code; finished matches carry 25 in volleyball and 15 on the beach. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#fivb_volleyball_matches-raises}

| Exception | Description |
|---|---|
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. No tournament and no date was given. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. The service reported an error inside an HTTP 200. |
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |

### Example {#fivb_volleyball_matches-example}

```python
fivb_volleyball_matches(tournament_id=1670)
```

## fivb_beach_tournaments

Beach volleyball tournaments of a season.

**Endpoint URL:** `POST https://www.fivb.org/vis2009/XmlRequest.asmx`

**Example request:** `curl -X POST 'https://www.fivb.org/vis2009/XmlRequest.asmx' -d 'Request=%3CRequests%3E%3CRequest+Type%3D%22GetBeachTournamentList%22+Fields%3D%22No+Code+Name+Season+Gender+StartDateMainDraw+EndDateMainDraw+CountryCode+Type%22%3E%3CFilter+Season%3D%222026%22%2F%3E%3C%2FRequest%3E%3C%2FRequests%3E'`

| API Parameter | Python | In | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|:---:|---|
| `Season` | `season` | body |  | `Y` |  | Season (YYYY). |

### Returns {#fivb_beach_tournaments-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `tournament_id` | Int64 | FIVB tournament number, separate for volleyball and beach. |
| `code` | String | FIVB code of the tournament. |
| `tournament_name` | String | Name of the tournament. |
| `season` | Int64 | Season year, such as 2026. |
| `gender` | String | men, women or mixed tournament. |
| `main_draw_start` | Date | First day of the main draw. |
| `main_draw_end` | Date | Last day of the main draw. |
| `country_code` | String | Host country, two-letter code. |
| `tournament_type` | Int64 | FIVB code of the kind of tournament. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#fivb_beach_tournaments-raises}

| Exception | Description |
|---|---|
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. No tournament and no date was given. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. The service reported an error inside an HTTP 200. |
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |

### Example {#fivb_beach_tournaments-example}

```python
fivb_beach_tournaments(season=2026)
```

## fivb_beach_matches

Beach volleyball matches of one tournament with set scores.

**Endpoint URL:** `POST https://www.fivb.org/vis2009/XmlRequest.asmx`

**Example request:** `curl -X POST 'https://www.fivb.org/vis2009/XmlRequest.asmx' -d 'Request=%3CRequests%3E%3CRequest+Type%3D%22GetBeachMatchList%22+Fields%3D%22No+NoInTournament+NoTournament+TeamAName+TeamBName+MatchPointsA+MatchPointsB+Status+LocalDate+LocalTime+Court+RoundName+PointsTeamASet1+PointsTeamBSet1+PointsTeamASet2+PointsTeamBSet2+PointsTeamASet3+PointsTeamBSet3%22%3E%3CFilter+NoTournament%3D%228938%22%2F%3E%3C%2FRequest%3E%3C%2FRequests%3E'`

| API Parameter | Python | In | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|:---:|---|
| `NoTournament` | `tournament_id` | body |  | `Y` |  | Tournament id, from ``fivb_beach_tournaments``. |

### Returns {#fivb_beach_matches-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `match_id` | Int64 | FIVB match number across all tournaments. |
| `tournament_id` | Int64 | FIVB tournament number, separate for volleyball and beach. |
| `match_number` | Int64 | Number of the match in the tournament. |
| `round_name` | String | Round or pool of the match. |
| `local_date` | Date | Date of the match at the venue. |
| `local_time` | String | Start of the match at the venue, HH:MM:SS. |
| `court` | String | Court the match is played on. |
| `team_a_name` | String | Names of the pair, team A. |
| `team_b_name` | String | Names of the pair, team B. |
| `team_a_sets` | Int64 | Sets won by team A. |
| `team_b_sets` | Int64 | Sets won by team B. |
| `team_a_set_1` | Int64 | Points of team A in set 1; null when not played. |
| `team_b_set_1` | Int64 | Points of team B in set 1; null when not played. |
| `team_a_set_2` | Int64 | Points of team A in set 2; null when not played. |
| `team_b_set_2` | Int64 | Points of team B in set 2; null when not played. |
| `team_a_set_3` | Int64 | Points of team A in set 3; null when not played. |
| `team_b_set_3` | Int64 | Points of team B in set 3; null when not played. |
| `status` | Int64 | FIVB status code; finished matches carry 25 in volleyball and 15 on the beach. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#fivb_beach_matches-raises}

| Exception | Description |
|---|---|
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. No tournament and no date was given. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. The service reported an error inside an HTTP 200. |
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |

### Example {#fivb_beach_matches-example}

```python
fivb_beach_matches(tournament_id=8938)
```
