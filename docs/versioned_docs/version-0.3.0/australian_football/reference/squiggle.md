---
title: Australian football — Squiggle API (api.squiggle.com.au; tips, ladders and models)
sidebar_label: Squiggle API (api.squiggle.com.au; tips, ladders and models)
description: "Australian football — Squiggle API (api.squiggle.com.au; tips, ladders and models) — endpoint reference in sdv-py, the SportsDataverse Python package."
sidebar_position: 11
toc_max_heading_level: 2
---
# Australian football — Squiggle API (api.squiggle.com.au; tips, ladders and models)

`sportsdataverse.australian_football` — 7 endpoints.

> **Note:** Data from Squiggle (https://squiggle.com.au), a documented public API. No key.

> **Note:** Squiggle asks callers to identify themselves: when you call often, pass `headers={'User-Agent': 'your app, your contact'}`, fetch a round or a season once, and keep it.

**See also** (this API family):

- [Squiggle](https://api.squiggle.com.au/) — the source, with its API documentation

## squiggle_teams

AFL teams with abbreviation and debut year.

**Endpoint URL:** `GET https://api.squiggle.com.au/`

**Valid URL:** [https://api.squiggle.com.au/?q=teams](https://api.squiggle.com.au/?q=teams)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|

### Returns {#squiggle_teams-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `team_id` | Int64 | Squiggle id of the team. |
| `team_name` | String | Name of the team. |
| `abbreviation` | String | Three-letter code of the team. |
| `debut_year` | Int64 | First season of the team. |
| `retirement_year` | Int64 | Last season of the team; null for a current one. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#squiggle_teams-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#squiggle_teams-example}

```python
squiggle_teams()
```

## squiggle_games

AFL games: goals, behinds, score, venue, start time, percent complete and winner.

**Endpoint URL:** `GET https://api.squiggle.com.au/`

**Valid URL:** [https://api.squiggle.com.au/?q=games&year=2026&round=1](https://api.squiggle.com.au/?q=games&year=2026&round=1)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `year` | `season` |  | `Y` |  | Season (YYYY). |
| `round` | `round` |  |  | `Y` | Round number; omitted, the whole season. |

### Returns {#squiggle_games-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | Squiggle id of the game. |
| `season` | Int64 | Season year, such as 2026. |
| `round` | Int64 | Round number of the game. |
| `round_name` | String | Name of the round. |
| `start_time` | Datetime | Start of the game, UTC. |
| `local_start_time` | Datetime | Start of the game at the ground, without a time zone. |
| `venue` | String | Name of the ground. |
| `home_team_id` | Int64 | Squiggle id of the home team. |
| `home_team` | String | Name of the home team. |
| `home_goals` | Int64 | Goals (six points) by the home team. |
| `home_behinds` | Int64 | Behinds (one point) by the home team. |
| `home_score` | Int64 | Points scored by the home team. |
| `away_team_id` | Int64 | Squiggle id of the away team. |
| `away_team` | String | Name of the away team. |
| `away_goals` | Int64 | Goals (six points) by the away team. |
| `away_behinds` | Int64 | Behinds (one point) by the away team. |
| `away_score` | Int64 | Points scored by the away team. |
| `winner` | String | Name of the winner; null before the end and for a draw. |
| `winner_team_id` | Int64 | Squiggle team id of the winner. |
| `percent_complete` | Int64 | How much of the game is played, 0 to 100. |
| `clock` | String | State of the game in words, such as Full Time. |
| `is_final` | Int64 | Code of the final, 0 for a home-and-away game. In 2026, 7 is a wildcard final, 3 a qualifying final, 2 an elimination final, 4 a semi-final, 5 a preliminary final and 6 the Grand Final. |
| `is_grand_final` | Boolean | True for the Grand Final. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#squiggle_games-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#squiggle_games-example}

```python
squiggle_games(round=1, season=2026)
```

## squiggle_sources

The forecasting models whose tips Squiggle collects.

**Endpoint URL:** `GET https://api.squiggle.com.au/`

**Valid URL:** [https://api.squiggle.com.au/?q=sources](https://api.squiggle.com.au/?q=sources)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|

### Returns {#squiggle_sources-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `source_id` | Int64 | Squiggle id of the model. |
| `source` | String | Name of the forecasting model. |
| `url` | String | Address of the model's website. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#squiggle_sources-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#squiggle_sources-example}

```python
squiggle_sources()
```

## squiggle_tips

Every model's tip for each game: predicted winner, margin and confidence, and how it scored.

**Endpoint URL:** `GET https://api.squiggle.com.au/`

**Valid URL:** [https://api.squiggle.com.au/?q=tips&year=2026&round=1](https://api.squiggle.com.au/?q=tips&year=2026&round=1)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `year` | `season` |  | `Y` |  | Season (YYYY). |
| `round` | `round` |  |  | `Y` | Round number; omitted, the whole season. |

### Returns {#squiggle_tips-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `source_id` | Int64 | Squiggle id of the model. |
| `source` | String | Name of the forecasting model. |
| `season` | Int64 | Season year, such as 2026. |
| `round` | Int64 | Round number of the game. |
| `game_id` | Int64 | Squiggle id of the game. |
| `date` | Datetime | Start of the game in Melbourne, without a time zone. |
| `home_team_id` | Int64 | Squiggle id of the home team. |
| `home_team` | String | Name of the home team. |
| `away_team_id` | Int64 | Squiggle id of the away team. |
| `away_team` | String | Name of the away team. |
| `tip_team_id` | Int64 | Squiggle team id of the tipped winner. |
| `tip` | String | Name of the tipped winner. |
| `confidence` | Float64 | Model's probability for its tip, 50 to 100. |
| `margin` | Float64 | Predicted margin for the tipped team, in points. |
| `home_confidence` | Float64 | Model's probability of a home win, 0 to 100. |
| `home_margin` | Float64 | Predicted home margin in points; negative for an away win. |
| `correct` | Boolean | True when the tip was right; null before the end. |
| `margin_error` | Float64 | Points between the predicted and the actual margin. |
| `bits` | Float64 | Information score of the tip: higher is better, negative is worse than a coin flip. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#squiggle_tips-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#squiggle_tips-example}

```python
squiggle_tips(round=1, season=2026)
```

## squiggle_standings

The AFL ladder after a round.

**Endpoint URL:** `GET https://api.squiggle.com.au/`

**Valid URL:** [https://api.squiggle.com.au/?q=standings&year=2026&round=3](https://api.squiggle.com.au/?q=standings&year=2026&round=3)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `year` | `season` |  | `Y` |  | Season (YYYY). |
| `round` | `round` |  |  | `Y` | Round number; omitted, the latest. |

### Returns {#squiggle_standings-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season year, such as 2026. |
| `round` | Int64 | Round the ladder stands after. |
| `rank` | Int64 | Position on the ladder. |
| `team_id` | Int64 | Squiggle id of the team. |
| `team` | String | Name of the team. |
| `played` | Int64 | Games played this season. |
| `wins` | Int64 | Games won this season. |
| `losses` | Int64 | Games lost this season. |
| `draws` | Int64 | Games drawn this season. |
| `points` | Int64 | Premiership points. |
| `percentage` | Float64 | Points for divided by points against, times 100. |
| `points_for` | Int64 | Points scored this season. |
| `points_against` | Int64 | Points conceded this season. |
| `goals_for` | Int64 | Goals kicked this season. |
| `behinds_for` | Int64 | Behinds kicked this season. |
| `goals_against` | Int64 | Goals conceded this season. |
| `behinds_against` | Int64 | Behinds conceded this season. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#squiggle_standings-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#squiggle_standings-example}

```python
squiggle_standings(round=3, season=2026)
```

## squiggle_projected_ladder

The models' projected final ladders.

**Endpoint URL:** `GET https://api.squiggle.com.au/`

**Valid URL:** [https://api.squiggle.com.au/?q=ladder&year=2026&round=3](https://api.squiggle.com.au/?q=ladder&year=2026&round=3)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `year` | `season` |  | `Y` |  | Season (YYYY). |
| `round` | `round` |  |  | `Y` | Round number; omitted, the latest. |

### Returns {#squiggle_projected_ladder-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `source_id` | Int64 | Squiggle id of the model. |
| `source` | String | Name of the forecasting model. |
| `season` | Int64 | Season year, such as 2026. |
| `round` | Int64 | Round the projection was made in. |
| `rank` | Int64 | Position on the model's projected ladder. |
| `team_id` | Int64 | Squiggle id of the team. |
| `team` | String | Name of the team. |
| `mean_rank` | Float64 | Average final position over the model's simulations. |
| `wins` | Float64 | Wins the model projects for the season. |
| `percentage` | Float64 | Percentage the model projects; null when it gives none. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#squiggle_projected_ladder-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#squiggle_projected_ladder-example}

```python
squiggle_projected_ladder(round=3, season=2026)
```

## squiggle_power_rankings

The models' power rankings of the teams.

**Endpoint URL:** `GET https://api.squiggle.com.au/`

**Valid URL:** [https://api.squiggle.com.au/?q=power&year=2026&round=3](https://api.squiggle.com.au/?q=power&year=2026&round=3)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `year` | `season` |  | `Y` |  | Season (YYYY). |
| `round` | `round` |  |  | `Y` | Round number; omitted, the latest. |

### Returns {#squiggle_power_rankings-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `source_id` | Int64 | Squiggle id of the model. |
| `source` | String | Name of the forecasting model. |
| `season` | Int64 | Season year, such as 2026. |
| `round` | Int64 | Round the ranking was made in. |
| `rank` | Int64 | Position in the model's ranking. |
| `team_id` | Int64 | Squiggle id of the team. |
| `team` | String | Name of the team. |
| `power` | Float64 | Model's rating of the team, on the model's own scale. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#squiggle_power_rankings-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#squiggle_power_rankings-example}

```python
squiggle_power_rankings(round=3, season=2026)
```
