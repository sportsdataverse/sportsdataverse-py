---
title: Australian football — AFL API v2 (aflapi.afl.com.au; runtime only, no key)
sidebar_label: AFL API v2 (aflapi.afl.com.au; runtime only, no key)
description: "Australian football — AFL API v2 (aflapi.afl.com.au; runtime only, no key) — endpoint reference in sdv-py, the SportsDataverse Python package."
sidebar_position: 10
toc_max_heading_level: 2
---
# Australian football — AFL API v2 (aflapi.afl.com.au; runtime only, no key)

`sportsdataverse.australian_football` — 8 endpoints.

> **Note:** Runtime only: calls go to the API behind afl.com.au when you run a function. It is undocumented, so sdv-py publishes no data from it and ships no bulk tooling. Requests from one process are spaced at least half a second apart. No key.

> **Note:** Every season has a `comp_season_id`: read it from `afl_seasons` (competition 1 is the AFL, 3 the AFLW). Paged routes are followed to the end.

**See also** (this API family):

- [AFL](https://www.afl.com.au/fixture) — fixture, ladder and match pages
- [espn_australian_football_scoreboard](https://py.sportsdataverse.org/docs/australian_football/) — ESPN's AFL scoreboards

## afl_competitions

Every competition the API covers: AFL, AFLW and state leagues.

**Endpoint URL:** `GET https://aflapi.afl.com.au/afl/v2/competitions`

**Valid URL:** [https://aflapi.afl.com.au/afl/v2/competitions?pageSize=100](https://aflapi.afl.com.au/afl/v2/competitions?pageSize=100)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|

### Returns {#afl_competitions-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `competition_id` | Int64 | AFL API competition id (1 AFL, 3 AFLW). |
| `code` | String | Short code of the competition, such as AFL. |
| `competition_name` | String | Name of the competition. |
| `provider_id` | String | Champion Data's id for the row, such as CD_C014. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#afl_competitions-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such season or team, or a ladder before the season starts. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. Also more pages than one call may fetch; narrow the arguments or pass `page`. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#afl_competitions-example}

```python
afl_competitions()
```

## afl_seasons

A competition's seasons with the comp_season_id the other functions take.

**Endpoint URL:** `GET https://aflapi.afl.com.au/afl/v2/competitions/{competition_id}/compseasons`

**Valid URL:** [https://aflapi.afl.com.au/afl/v2/competitions/1/compseasons?pageSize=100](https://aflapi.afl.com.au/afl/v2/competitions/1/compseasons?pageSize=100)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `competition_id` | `competition_id` |  |  | `Y` | Competition id, from ``afl_competitions``: 1 AFL, 3 AFLW. |

### Returns {#afl_seasons-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season_id` | Int64 | AFL API season id, the comp_season_id argument. |
| `season_name` | String | Name of the season. |
| `short_name` | String | Short name of the season. |
| `current_round` | Int64 | Number of the season's current round. |
| `provider_id` | String | Champion Data's id for the row, such as CD_C014. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#afl_seasons-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such season or team, or a ladder before the season starts. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. Also more pages than one call may fetch; narrow the arguments or pass `page`. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#afl_seasons-example}

```python
afl_seasons()
```

## afl_rounds

A season's rounds with their dates.

**Endpoint URL:** `GET https://aflapi.afl.com.au/afl/v2/compseasons/{comp_season_id}/rounds`

**Valid URL:** [https://aflapi.afl.com.au/afl/v2/compseasons/85/rounds?pageSize=100](https://aflapi.afl.com.au/afl/v2/compseasons/85/rounds?pageSize=100)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `comp_season_id` | `comp_season_id` |  | `Y` |  | Season id, from ``afl_seasons`` (85 is the 2026 AFL Premiership). |

### Returns {#afl_rounds-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `round_id` | Int64 | AFL API round id. |
| `round` | Int64 | Round number; 0 is Opening Round. |
| `round_name` | String | Name of the round. |
| `abbreviation` | String | Short name of the round. |
| `start_time` | Datetime | Start time, UTC. |
| `end_time` | Datetime | End of the round, UTC. |
| `provider_id` | String | Champion Data's id for the row, such as CD_C014. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#afl_rounds-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such season or team, or a ladder before the season starts. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. Also more pages than one call may fetch; narrow the arguments or pass `page`. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#afl_rounds-example}

```python
afl_rounds(comp_season_id=85)
```

## afl_ladder

The ladder: season, home and away records, percentage and form. A season that has not started has none (`NoDataError`).

**Endpoint URL:** `GET https://aflapi.afl.com.au/afl/v2/compseasons/{comp_season_id}/ladders`

**Valid URL:** [https://aflapi.afl.com.au/afl/v2/compseasons/85/ladders](https://aflapi.afl.com.au/afl/v2/compseasons/85/ladders)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `comp_season_id` | `comp_season_id` |  | `Y` |  | Season id, from ``afl_seasons`` (85 is the 2026 AFL Premiership). |

### Returns {#afl_ladder-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season_id` | Int64 | AFL API season id, the comp_season_id argument. |
| `round` | Int64 | Round the ladder stands after. |
| `conference` | String | Conference; null unless the season has them. |
| `position` | Int64 | Position on the ladder. |
| `team_id` | Int64 | AFL API team id; it differs by competition. |
| `team_name` | String | Name of the team. |
| `team_abbreviation` | String | Short code of the team. |
| `played` | Int64 | Matches played this season. |
| `wins` | Int64 | Matches won this season. |
| `losses` | Int64 | Matches lost this season. |
| `draws` | Int64 | Matches drawn this season. |
| `points` | Int64 | Premiership points. |
| `percentage` | Float64 | Points for divided by points against, times 100. |
| `points_for` | Int64 | Points scored this season. |
| `points_against` | Int64 | Points conceded this season. |
| `highest_score` | Int64 | Highest score of the season. |
| `lowest_score` | Int64 | Lowest score of the season. |
| `average_winning_margin` | Float64 | Average margin of the team's wins, in points. |
| `average_losing_margin` | Float64 | Average margin of the team's losses, in points. |
| `players_used` | Int64 | Players used this season. |
| `quarters_won` | Int64 | Quarters won this season. |
| `home_wins` | Int64 | Wins in home matches. |
| `home_losses` | Int64 | Losses in home matches. |
| `home_draws` | Int64 | Draws in home matches. |
| `interstate_wins` | Int64 | Wins in interstate matches. |
| `interstate_losses` | Int64 | Losses in interstate matches. |
| `interstate_draws` | Int64 | Draws in interstate matches. |
| `day_wins` | Int64 | Wins in day matches. |
| `day_losses` | Int64 | Losses in day matches. |
| `day_draws` | Int64 | Draws in day matches. |
| `night_wins` | Int64 | Wins in night matches. |
| `night_losses` | Int64 | Losses in night matches. |
| `night_draws` | Int64 | Draws in night matches. |
| `form` | String | Results by round, first round first: W, L, D, and B for a bye. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#afl_ladder-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such season or team, or a ladder before the season starts. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. Also more pages than one call may fetch; narrow the arguments or pass `page`. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#afl_ladder-example}

```python
afl_ladder(comp_season_id=85)
```

## afl_matches

Fixtures and results: teams, goals, behinds, score, venue, start time and status.

**Endpoint URL:** `GET https://aflapi.afl.com.au/afl/v2/matches`

**Valid URL:** [https://aflapi.afl.com.au/afl/v2/matches?pageSize=100&compSeasonId=85&roundNumber=1](https://aflapi.afl.com.au/afl/v2/matches?pageSize=100&compSeasonId=85&roundNumber=1)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `compSeasonId` | `comp_season_id` |  | `Y` |  | Season id, from ``afl_seasons`` (85 is the 2026 AFL Premiership). |
| `roundNumber` | `round` |  |  | `Y` | Round number; omitted, the whole season. |

### Returns {#afl_matches-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `match_id` | Int64 | AFL API match id. |
| `provider_id` | String | Champion Data's id for the row, such as CD_C014. |
| `season_id` | Int64 | AFL API season id, the comp_season_id argument. |
| `round` | Int64 | Round number; 0 is Opening Round. |
| `round_name` | String | Name of the round. |
| `start_time` | Datetime | Start time, UTC. |
| `status` | String | State of the match, such as CONCLUDED or SCHEDULED. |
| `home_team_id` | Int64 | AFL API id of the home team. |
| `home_team_name` | String | Name of the home team. |
| `home_team_abbreviation` | String | Short code of the home team. |
| `home_goals` | Int64 | Goals (six points) by the home team. |
| `home_behinds` | Int64 | Behinds (one point) by the home team. |
| `home_score` | Int64 | Points scored by the home team. |
| `away_team_id` | Int64 | AFL API id of the away team. |
| `away_team_name` | String | Name of the away team. |
| `away_team_abbreviation` | String | Short code of the away team. |
| `away_goals` | Int64 | Goals (six points) by the away team. |
| `away_behinds` | Int64 | Behinds (one point) by the away team. |
| `away_score` | Int64 | Points scored by the away team. |
| `venue_id` | Int64 | AFL API venue id. |
| `venue_name` | String | Name of the ground. |
| `venue_state` | String | State or territory of the ground. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#afl_matches-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such season or team, or a ladder before the season starts. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. Also more pages than one call may fetch; narrow the arguments or pass `page`. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#afl_matches-example}

```python
afl_matches(comp_season_id=85, round=1)
```

## afl_teams

A season's teams with club, nickname and home ground.

**Endpoint URL:** `GET https://aflapi.afl.com.au/afl/v2/teams`

**Valid URL:** [https://aflapi.afl.com.au/afl/v2/teams?pageSize=100&compSeasonId=85](https://aflapi.afl.com.au/afl/v2/teams?pageSize=100&compSeasonId=85)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `compSeasonId` | `comp_season_id` |  | `Y` |  | Season id, from ``afl_seasons`` (85 is the 2026 AFL Premiership). |

### Returns {#afl_teams-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `team_id` | Int64 | AFL API team id; it differs by competition. |
| `team_name` | String | Name of the team. |
| `team_abbreviation` | String | Short code of the team. |
| `nickname` | String | Nickname of the team. |
| `team_type` | String | MEN or WOMEN team. |
| `club_id` | Int64 | AFL API club id, shared by the club's teams. |
| `club_name` | String | Name of the club. |
| `home_venue` | String | Home ground of the team. |
| `provider_id` | String | Champion Data's id for the row, such as CD_C014. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#afl_teams-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such season or team, or a ladder before the season starts. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. Also more pages than one call may fetch; narrow the arguments or pass `page`. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#afl_teams-example}

```python
afl_teams(comp_season_id=85)
```

## afl_squad

One team's list: jumper number, position, measurements and draft details.

**Endpoint URL:** `GET https://aflapi.afl.com.au/afl/v2/squads`

**Valid URL:** [https://aflapi.afl.com.au/afl/v2/squads?teamId=1&compSeasonId=85](https://aflapi.afl.com.au/afl/v2/squads?teamId=1&compSeasonId=85)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `teamId` | `team_id` |  | `Y` |  | Team id, from ``afl_teams``. |
| `compSeasonId` | `comp_season_id` |  | `Y` |  | Season id, from ``afl_seasons`` (85 is the 2026 AFL Premiership). |

### Returns {#afl_squad-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season_id` | Int64 | AFL API season id, the comp_season_id argument. |
| `team_id` | Int64 | AFL API team id; it differs by competition. |
| `team_name` | String | Name of the team. |
| `player_id` | Int64 | AFL API player id. |
| `first_name` | String | Player's first name. |
| `last_name` | String | Player's last name. |
| `jersey` | Int64 | Jumper number of the player. |
| `position` | String | Playing position of the player. |
| `birth_date` | Date | Player's date of birth. |
| `height_cm` | Int64 | Height in centimetres. |
| `weight_kg` | Int64 | Weight in kilograms; null when not given. |
| `recruited_from` | String | Clubs the player came through before the AFL. |
| `debut_year` | Int64 | Year of the player's AFL debut. |
| `draft_year` | Int64 | Year the player was drafted. |
| `draft_type` | String | Draft the player came through, such as National Draft. |
| `draft_position` | Int64 | Pick number in that draft. |
| `provider_id` | String | Champion Data's id for the row, such as CD_C014. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#afl_squad-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such season or team, or a ladder before the season starts. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. Also more pages than one call may fetch; narrow the arguments or pass `page`. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#afl_squad-example}

```python
afl_squad(comp_season_id=85, team_id=1)
```

## afl_venues

Grounds with city, state and time zone.

**Endpoint URL:** `GET https://aflapi.afl.com.au/afl/v2/venues`

**Valid URL:** [https://aflapi.afl.com.au/afl/v2/venues?pageSize=100](https://aflapi.afl.com.au/afl/v2/venues?pageSize=100)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|

### Returns {#afl_venues-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `venue_id` | Int64 | AFL API venue id. |
| `venue_name` | String | Name of the ground. |
| `abbreviation` | String | Short name of the ground. |
| `location` | String | City or town of the ground. |
| `state` | String | State or territory of the ground. |
| `timezone` | String | Time zone of the ground, such as Australia/Melbourne. |
| `land_owner` | String | Traditional owners of the land the ground is on. |
| `provider_id` | String | Champion Data's id for the row, such as CD_C014. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#afl_venues-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such season or team, or a ladder before the season starts. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. Also more pages than one call may fetch; narrow the arguments or pass `page`. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#afl_venues-example}

```python
afl_venues()
```
