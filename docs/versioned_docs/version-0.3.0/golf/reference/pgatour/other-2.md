---
title: "Golf — PGA TOUR GraphQL API (orchestrator.pgatour.com; runtime only, public frontend key or $PGA_API_KEY) — Other: university_ranking–university_points"
sidebar_label: "Other: university_ranking–university_points"
sidebar_position: 3
description: "Golf — PGA TOUR GraphQL API (orchestrator.pgatour.com; runtime only, public frontend key or $PGA_API_KEY) — Other: university_ranking–university_points — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# Golf — PGA TOUR GraphQL API (orchestrator.pgatour.com; runtime only, public frontend key or $PGA_API_KEY) — Other: university_ranking–university_points

**See also** (this API family):

- [PGA TOUR](https://www.pgatour.com/) — the site whose own GraphQL API these wrappers read
- [espn_golf_leaderboard](https://py.sportsdataverse.org/docs/golf/) — ESPN's leaderboard for the PGA TOUR, LPGA, LIV, DP World Tour and Champions

## pgatour_university_ranking

The PGA TOUR University Ranking: one row per college player, with the points average, events, wins and top tens behind it.

**Endpoint URL:** `POST https://orchestrator.pgatour.com/graphql`

**Example request:** `curl -X POST 'https://orchestrator.pgatour.com/graphql' -H 'Content-Type: application/json' -d '{"operationName": "UniversityRankings", "query": "query UniversityRankings($year: Int, $week: Int) {\n  universityRankings(year: $year, week: $week) {\n    title\n    year\n    weekNum\n    description\n    throughText\n    players {\n      playerId\n      displayName\n      country\n      schoolName\n      rank\n      rankingMovement\n      rankingMovementAmount\n      avg\n      events\n      wins\n      top10\n      tournaments {\n        name\n        playedYear\n        week\n        finishPosition\n        points\n      }\n    }\n  }\n}\n", "variables": {"year": 2026}}'`

| API Parameter | Python | In | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|:---:|---|
| `year` | `year` | body |  |  | `Y` | Graduating class, e.g. 2027 (from 2021); omitted, the current class. |
| `week` | `week` | body |  |  | `Y` | Week number of the list, as the tour counts them; omitted, the latest. |

### Returns {#pgatour_university_ranking-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `class_year` | Int64 | Graduating class the list is for. |
| `week` | Int64 | Week of the list. |
| `rank` | Int64 | Position in the ranking. |
| `player_id` | String | PGA TOUR player id. |
| `display_name` | String | Player's name as the site shows it. |
| `country` | String | Player's country. |
| `school` | String | College the player plays for. |
| `points_average` | Float64 | Average points an event, which orders the ranking. |
| `events` | Int64 | Events counted in the average. |
| `wins` | Int64 | College events won. |
| `top_10` | Int64 | Top-ten finishes. |
| `rank_movement` | String | Direction of the move since the previous list: UP, DOWN or CONSTANT. |
| `rank_change` | Int64 | Places gained since the previous list; negative is places lost. |

**`return_parsed=False`** — the operation's answer (`dict`), its compressed `payload` decoded; `pgatour_past_champions` adds the `tournamentId` it was asked for, which the answer does not repeat.

### Raises {#pgatour_university_ranking-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The API answered null for the request (an unknown tournament, player or stat id), or `pgatour_past_results` was asked for a season the tournament has no edition in. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. The API rejected the query variables, or a variable is not of its type (a year that is not a season). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other GraphQL error, or a compressed payload that does not decode. |

### Example {#pgatour_university_ranking-example}

```python
pgatour_university_ranking(year=2026)
```

## pgatour_university_results

Event results of the players in the PGA TOUR University Ranking: one row per event (college events and the tour events they played), with finish and points.

**Endpoint URL:** `POST https://orchestrator.pgatour.com/graphql`

**Example request:** `curl -X POST 'https://orchestrator.pgatour.com/graphql' -H 'Content-Type: application/json' -d '{"operationName": "UniversityRankings", "query": "query UniversityRankings($year: Int, $week: Int) {\n  universityRankings(year: $year, week: $week) {\n    title\n    year\n    weekNum\n    description\n    throughText\n    players {\n      playerId\n      displayName\n      country\n      schoolName\n      rank\n      rankingMovement\n      rankingMovementAmount\n      avg\n      events\n      wins\n      top10\n      tournaments {\n        name\n        playedYear\n        week\n        finishPosition\n        points\n      }\n    }\n  }\n}\n", "variables": {"year": 2026}}'`

| API Parameter | Python | In | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|:---:|---|
| `year` | `year` | body |  |  | `Y` | Graduating class, e.g. 2027 (from 2021); omitted, the current class. |
| `week` | `week` | body |  |  | `Y` | Week number of the list, as the tour counts them; omitted, the latest. |

### Returns {#pgatour_university_results-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `class_year` | Int64 | Graduating class the list is for. |
| `player_id` | String | PGA TOUR player id. |
| `display_name` | String | Player's name as the site shows it. |
| `school` | String | College the player plays for. |
| `tournament_name` | String | Name of the event. |
| `season` | Int64 | Year the event was played. |
| `week` | Int64 | Week of the year the event was played. |
| `position` | String | Finishing position; ties are written with a T. |
| `points` | Float64 | Ranking points the finish earned. |

**`return_parsed=False`** — the operation's answer (`dict`), its compressed `payload` decoded; `pgatour_past_champions` adds the `tournamentId` it was asked for, which the answer does not repeat.

### Raises {#pgatour_university_results-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The API answered null for the request (an unknown tournament, player or stat id), or `pgatour_past_results` was asked for a season the tournament has no edition in. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. The API rejected the query variables, or a variable is not of its type (a year that is not a season). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other GraphQL error, or a compressed payload that does not decode. |

### Example {#pgatour_university_results-example}

```python
pgatour_university_results(year=2026)
```

## pgatour_university_points

The summer points list of a PGA TOUR University class: FedExCup and Korn Ferry Tour points each graduate earned.

**Endpoint URL:** `POST https://orchestrator.pgatour.com/graphql`

**Example request:** `curl -X POST 'https://orchestrator.pgatour.com/graphql' -H 'Content-Type: application/json' -d '{"operationName": "UniversityTotalPoints", "query": "query UniversityTotalPoints($season: Int, $week: Int) {\n  universityTotalPoints(season: $season, week: $week) {\n    title\n    season\n    week\n    description\n    headers\n    players {\n      playerId\n      playerName\n      rank\n      rankingMovement\n      rankingMovementAmount\n      data\n    }\n  }\n}\n", "variables": {"season": 2026}}'`

| API Parameter | Python | In | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|:---:|---|
| `season` | `season` | body |  |  | `Y` | Graduating class, e.g. 2026 (from 2024); omitted, the latest class. |
| `week` | `week` | body |  |  | `Y` | Week number of the list, as the tour counts them; omitted, the latest. |

### Returns {#pgatour_university_points-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `class_year` | Int64 | Graduating class the list is for. |
| `week` | Int64 | Week of the list. |
| `rank` | String | Position in the list; ties are written with a T. |
| `player_id` | String | PGA TOUR player id. |
| `display_name` | String | Player's name as the site shows it. |
| `rank_movement` | String | Direction of the move since the previous list: UP, DOWN or CONSTANT. |
| `rank_change` | Int64 | Places gained since the previous list; negative is places lost. |
| `fedexcup_points` | Float64 | FedExCup points the graduate has in the list. |
| `korn_ferry_points` | Float64 | Korn Ferry Tour points the graduate has in the list. |
| `combined_points` | Float64 | FedExCup and Korn Ferry Tour points together, which order the list. |

**`return_parsed=False`** — the operation's answer (`dict`), its compressed `payload` decoded; `pgatour_past_champions` adds the `tournamentId` it was asked for, which the answer does not repeat.

### Raises {#pgatour_university_points-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The API answered null for the request (an unknown tournament, player or stat id), or `pgatour_past_results` was asked for a season the tournament has no edition in. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. The API rejected the query variables, or a variable is not of its type (a year that is not a season). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other GraphQL error, or a compressed payload that does not decode. |

### Example {#pgatour_university_points-example}

```python
pgatour_university_points(season=2026)
```
