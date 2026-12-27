---
title: CIBACOPA — CIBACOPA site (cibacopa.mx, Mexico)
sidebar_label: CIBACOPA site (cibacopa.mx, Mexico)
description: "CIBACOPA — CIBACOPA site (cibacopa.mx, Mexico) — endpoint reference in sdv-py, the SportsDataverse Python package."
sidebar_position: 10
toc_max_heading_level: 2
---
# CIBACOPA — CIBACOPA site (cibacopa.mx, Mexico)

`sportsdataverse.basketball.cibacopa` — 4 endpoints.

> **Note:** Unofficial and unsupported: these are the JSON routes the league's own site, cibacopa.mx, calls. `cibacopa_runtime` spaces requests at least 1 s apart. Payloads are not redistributed as release assets.

> **Note:** The site lists games from the 2026 season on (first game 2026-02-14).

> **Note:** `game_id` is the Genius Sports match id: pass it as `match_id` to genius_player_box, genius_team_box, genius_pbp and genius_shots for the box score, plays and shots.

> **Note:** The site asks for all games at once and cuts the list to 100 without a limit; `cibacopa_runtime` sends one and refuses a list that reaches it.

**See also** (this API family):

- [CIBACOPA](https://cibacopa.mx) — the league site these wrappers read
- [hoopR](https://hoopR.sportsdataverse.org) — SportsDataverse men's basketball (R)

## cibacopa_games

Every game the site lists, with its Genius Sports match id (2026 season on).

**Endpoint URL:** `GET https://cibacopa.mx/api/public/games`

**Valid URL:** [https://cibacopa.mx/api/public/games](https://cibacopa.mx/api/public/games)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|

### Returns {#cibacopa_games-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | The Genius Sports match id; pass it as match_id to the genius_* game wrappers. |
| `season` | Int64 | Calendar year the game is played in (the league plays February to June). |
| `season_id` | Int64 | The site's season id; the academy teams' games have one of their own. |
| `phase_id` | Int64 | The site's id of the phase within the season. |
| `game_date` | Date | Local calendar date of the game. |
| `tipoff_local` | Datetime | Scheduled start in local time, without a time zone (see timezone). |
| `timezone` | String | IANA time zone the site stores with the start time, e.g. America/Tijuana. |
| `status` | String | Game status, e.g. completed. |
| `home_team_id` | String | The site's text key of the home team, e.g. astros-de-jalisco. |
| `away_team_id` | String | The site's text key of the away team. |
| `home_score` | Int64 | Final points of the home team. |
| `away_score` | Int64 | Final points of the away team. |
| `venue` | String | City and arena name in one text, e.g. JALISCO: Arena Astros. |
| `tv_channel` | String | Channels that show the game. |
| `video_url` | String | URL of the game's video, when the site has one. |
| `livestats_url` | String | URL of the game's Genius Sports live page. |

**`return_parsed=False`** — the raw record (`dict`): `{'rows': <the list the route answers, or the standings object>}`.

### Raises {#cibacopa_games-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The site has nothing for the request (HTTP 404, an empty list). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. The fetch failed or the answer is not the one asked for (an unreadable body, a cut-off game list). |
| `TypeError` | A query in `params`, or an unsupported keyword argument. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |

### Example {#cibacopa_games-example}

```python
cibacopa_games()
```

## cibacopa_teams

The league's teams, academy teams included.

**Endpoint URL:** `GET https://cibacopa.mx/api/public/teams`

**Valid URL:** [https://cibacopa.mx/api/public/teams](https://cibacopa.mx/api/public/teams)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|

### Returns {#cibacopa_teams-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `team_id` | String | The site's text key of the team; joins home_team_id and away_team_id of cibacopa_games. |
| `team` | String | Team name with its city. |
| `team_code` | String | Three-letter team code. |
| `primary_color` | String | Team color as a hex code. |
| `secondary_color` | String | Second team color as a hex code. |
| `logo_url` | String | URL of the team's logo. |

**`return_parsed=False`** — the raw record (`dict`): `{'rows': <the list the route answers, or the standings object>}`.

### Raises {#cibacopa_teams-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The site has nothing for the request (HTTP 404, an empty list). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. The fetch failed or the answer is not the one asked for (an unreadable body, a cut-off game list). |
| `TypeError` | A query in `params`, or an unsupported keyword argument. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |

### Example {#cibacopa_teams-example}

```python
cibacopa_teams()
```

## cibacopa_standings

The current standings.

**Endpoint URL:** `GET https://cibacopa.mx/api/public/standings`

**Valid URL:** [https://cibacopa.mx/api/public/standings](https://cibacopa.mx/api/public/standings)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|

### Returns {#cibacopa_standings-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season_id` | Int64 | The site's season id; the academy teams' games have one of their own. |
| `phase_id` | Int64 | The site's id of the phase within the season. |
| `group` | String | Name of the standings table, e.g. Regular Season. |
| `position` | Int64 | Place in the table. |
| `team_id` | String | The site's text key of the team; joins home_team_id and away_team_id of cibacopa_games. |
| `games` | Int64 | Games the team has played in this table. |
| `wins` | Int64 | Games the team has won in this table. |
| `losses` | Int64 | Games the team has lost in this table. |
| `win_percentage` | Float64 | Share of games won, from 0 to 1. |
| `streak` | Int64 | Current run of results: positive for wins, negative for losses. |
| `points_for` | Int64 | Points scored over the season. |
| `points_against` | Int64 | Points allowed over the season. |

**`return_parsed=False`** — the raw record (`dict`): `{'rows': <the list the route answers, or the standings object>}`.

### Raises {#cibacopa_standings-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The site has nothing for the request (HTTP 404, an empty list). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. The fetch failed or the answer is not the one asked for (an unreadable body, a cut-off game list). |
| `TypeError` | A query in `params`, or an unsupported keyword argument. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |

### Example {#cibacopa_standings-example}

```python
cibacopa_standings()
```

## cibacopa_players

Every player the site lists, with club, size, nationality and per-game averages.

**Endpoint URL:** `GET https://cibacopa.mx/api/public/players`

**Valid URL:** [https://cibacopa.mx/api/public/players](https://cibacopa.mx/api/public/players)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|

### Returns {#cibacopa_players-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | The site's player id. |
| `player_name` | String | Player's full name. |
| `team_id` | String | The site's text key of the team; joins home_team_id and away_team_id of cibacopa_games. |
| `height_cm` | Int64 | Player's height in centimeters; null when the site has 0. |
| `weight_kg` | Int64 | Player's weight in kilograms; null when the site has 0. |
| `nationality` | String | Player's nationality in English capitals, e.g. UNITED STATES. |
| `points_per_game` | Float64 | Points per game. |
| `rebounds_per_game` | Float64 | Rebounds per game. |
| `assists_per_game` | Float64 | Assists per game. |
| `is_active` | Boolean | Whether the site marks the player as active. |

**`return_parsed=False`** — the raw record (`dict`): `{'rows': <the list the route answers, or the standings object>}`.

### Raises {#cibacopa_players-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The site has nothing for the request (HTTP 404, an empty list). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. The fetch failed or the answer is not the one asked for (an unreadable body, a cut-off game list). |
| `TypeError` | A query in `params`, or an unsupported keyword argument. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |

### Example {#cibacopa_players-example}

```python
cibacopa_players()
```
