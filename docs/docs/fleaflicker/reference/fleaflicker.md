---
title: Fleaflicker — Fleaflicker API (fleaflicker.com/api; runtime only, no key)
sidebar_label: Fleaflicker API (fleaflicker.com/api; runtime only, no key)
description: "Fleaflicker — Fleaflicker API (fleaflicker.com/api; runtime only, no key) — endpoint reference in sdv-py, the SportsDataverse Python package."
sidebar_position: 10
toc_max_heading_level: 2
---
# Fleaflicker — Fleaflicker API (fleaflicker.com/api; runtime only, no key)

`sportsdataverse.providers.fleaflicker` — 13 endpoints.

> **Note:** Data from Fleaflicker's documented API (https://www.fleaflicker.com/api-docs/index.html). No key. sdv-py publishes no data from it: each call reads one league when you run it, and calls from one process are spaced a second apart, as the site asks.

> **Note:** Owners' names are not returned.

> **Note:** Ids are Fleaflicker's own. `fleaflicker_rosters()` adds each player's Sportradar id, and `mfl_players()` maps Fleaflicker player ids to other sites'.

**See also** (this API family):

- [Fleaflicker API](https://www.fleaflicker.com/api-docs/index.html) — the API reference

## fleaflicker_standings

A fantasy league's standings: overall, division and postseason record, points, streak and waivers.

**Endpoint URL:** `GET https://www.fleaflicker.com/api/FetchLeagueStandings`

**Valid URL:** [https://www.fleaflicker.com/api/FetchLeagueStandings?league_id=206154&sport=NFL](https://www.fleaflicker.com/api/FetchLeagueStandings?league_id=206154&sport=NFL)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league_id` | `league_id` |  | `Y` |  | Fleaflicker league id. |
| `sport` | `sport` |  |  | `Y` | ``NFL``, ``MLB``, ``NBA`` or ``NHL``. A league id belongs to one sport. |
| `season` | `season` |  |  | `Y` | Season (YYYY); omitted, the current one. |

### Returns {#fleaflicker_standings-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `sport` | String | Sport of the league: NFL, MLB, NBA or NHL. |
| `league_id` | Int64 | Fleaflicker id of the league. |
| `season` | Int64 | Season year of the standings. |
| `division_id` | Int64 | Fleaflicker id of the division. |
| `division` | String | Name of the division; null when it has none. |
| `team_id` | Int64 | Fleaflicker id of the fantasy team. |
| `team` | String | Name of the fantasy team. |
| `wins` | Int64 | Games the team won overall. |
| `losses` | Int64 | Games the team lost overall. |
| `ties` | Int64 | Games the team tied overall. |
| `rank` | Int64 | Rank of the team by record overall. |
| `win_percentage` | Float64 | Share of games won, from 0 to 1. |
| `division_wins` | Int64 | Games the team won within the division. |
| `division_losses` | Int64 | Games the team lost within the division. |
| `division_ties` | Int64 | Games the team tied within the division. |
| `division_rank` | Int64 | Rank of the team by record within the division. |
| `postseason_wins` | Int64 | Games the team won in the postseason. |
| `postseason_losses` | Int64 | Games the team lost in the postseason. |
| `postseason_ties` | Int64 | Games the team tied in the postseason. |
| `postseason_rank` | Int64 | Rank of the team by record in the postseason. |
| `points_for` | Float64 | Points the team has scored. |
| `points_against` | Float64 | Points scored against the team. |
| `streak` | Int64 | Current streak: positive for wins, negative for losses. |
| `waiver_position` | Int64 | Place of the team in the waiver order; null in a league that bids. |
| `waiver_budget` | Float64 | Money the team has left for waiver bids; null in a league without bids. |
| `draft_position` | Int64 | Place of the team in the next draft; null before it is set. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#fleaflicker_standings-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#fleaflicker_standings-example}

```python
fleaflicker_standings(league_id=206154)
```

## fleaflicker_category_standings

A rotisserie league's standings by category. A league that scores points has no rows here.

**Endpoint URL:** `GET https://www.fleaflicker.com/api/FetchLeagueStandings`

**Valid URL:** [https://www.fleaflicker.com/api/FetchLeagueStandings?league_id=21579&sport=MLB&season=2019](https://www.fleaflicker.com/api/FetchLeagueStandings?league_id=21579&sport=MLB&season=2019)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league_id` | `league_id` |  | `Y` |  | Fleaflicker league id. |
| `sport` | `sport` |  |  | `Y` | ``NFL``, ``MLB``, ``NBA`` or ``NHL``. A league id belongs to one sport. |
| `season` | `season` |  |  | `Y` | Season (YYYY); omitted, the current one. |

### Returns {#fleaflicker_category_standings-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `sport` | String | Sport of the league: NFL, MLB, NBA or NHL. |
| `league_id` | Int64 | Fleaflicker id of the league. |
| `season` | Int64 | Season year of the standings. |
| `team_id` | Int64 | Fleaflicker id of the fantasy team. |
| `team` | String | Name of the fantasy team. |
| `overall_rank` | Int64 | Place of the team in the league. |
| `total_points` | Float64 | Rotisserie points of the team over all categories. |
| `category_id` | Int64 | Fleaflicker id of the statistic. |
| `category` | String | Name of the statistic. |
| `abbreviation` | String | Short name of the statistic. |
| `lower_is_better` | Boolean | True for a statistic such as earned run average, where less is better. |
| `value` | Float64 | Value of the statistic for the team. |
| `category_rank` | Int64 | Place of the team in the category. |
| `category_points` | Float64 | Rotisserie points the place in the category is worth. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#fleaflicker_category_standings-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#fleaflicker_category_standings-example}

```python
fleaflicker_category_standings(league_id=21579, season=2019, sport='MLB')
```

## fleaflicker_rules

A league's scoring rules.

**Endpoint URL:** `GET https://www.fleaflicker.com/api/FetchLeagueRules`

**Valid URL:** [https://www.fleaflicker.com/api/FetchLeagueRules?league_id=206154&sport=NFL](https://www.fleaflicker.com/api/FetchLeagueRules?league_id=206154&sport=NFL)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league_id` | `league_id` |  | `Y` |  | Fleaflicker league id. |
| `sport` | `sport` |  |  | `Y` | ``NFL``, ``MLB``, ``NBA`` or ``NHL``. A league id belongs to one sport. |

### Returns {#fleaflicker_rules-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `sport` | String | Sport of the league: NFL, MLB, NBA or NHL. |
| `league_id` | Int64 | Fleaflicker id of the league. |
| `group` | String | Group the scoring rule is listed under, such as Passing. |
| `category_id` | Int64 | Fleaflicker id of the statistic. |
| `category` | String | Name of the statistic. |
| `abbreviation` | String | Short name of the statistic. |
| `description` | String | The scoring rule in words. |
| `points` | Float64 | Points the rule gives. |
| `for_every` | Int64 | How many of the statistic the points are for. |
| `points_per` | Float64 | Points for a single one of the statistic, where the league gives fractions. |
| `from_value` | Float64 | Value of the statistic the rule starts at; null for no lower limit. |
| `to_value` | Float64 | Value of the statistic the rule stops at; null for no upper limit. |
| `is_bonus` | Boolean | True for a bonus on top of other points. |
| `applies_to_all` | Boolean | True for a rule that counts for every position. |
| `applies_to` | List | Positions the rule counts for. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#fleaflicker_rules-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#fleaflicker_rules-example}

```python
fleaflicker_rules(league_id=206154)
```

## fleaflicker_roster_positions

A league's roster slots: how many start, and who may fill them.

**Endpoint URL:** `GET https://www.fleaflicker.com/api/FetchLeagueRules`

**Valid URL:** [https://www.fleaflicker.com/api/FetchLeagueRules?league_id=206154&sport=NFL](https://www.fleaflicker.com/api/FetchLeagueRules?league_id=206154&sport=NFL)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league_id` | `league_id` |  | `Y` |  | Fleaflicker league id. |
| `sport` | `sport` |  |  | `Y` | ``NFL``, ``MLB``, ``NBA`` or ``NHL``. A league id belongs to one sport. |

### Returns {#fleaflicker_roster_positions-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `sport` | String | Sport of the league: NFL, MLB, NBA or NHL. |
| `league_id` | Int64 | Fleaflicker id of the league. |
| `slot` | String | Name of the lineup slot, such as RB/WR/TE. |
| `group` | String | Part of the lineup: START, BENCH, INJURED or TAXI. |
| `starters` | Int64 | Places in the slot: how many players start there, or fit on injured reserve or the taxi squad; 0 for the bench. |
| `minimum` | Int64 | Fewest players of the kind a team must have. |
| `maximum` | Int64 | Most players of the kind a team may have; null for no limit. |
| `eligible_positions` | List | Positions that may fill the slot. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#fleaflicker_roster_positions-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#fleaflicker_roster_positions-example}

```python
fleaflicker_roster_positions(league_id=206154)
```

## fleaflicker_scoreboard

A scoring period's games with teams, scores and results.

**Endpoint URL:** `GET https://www.fleaflicker.com/api/FetchLeagueScoreboard`

**Valid URL:** [https://www.fleaflicker.com/api/FetchLeagueScoreboard?league_id=206154&sport=NFL&scoring_period=5](https://www.fleaflicker.com/api/FetchLeagueScoreboard?league_id=206154&sport=NFL&scoring_period=5)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league_id` | `league_id` |  | `Y` |  | Fleaflicker league id. |
| `sport` | `sport` |  |  | `Y` | ``NFL``, ``MLB``, ``NBA`` or ``NHL``. A league id belongs to one sport. |
| `season` | `season` |  |  | `Y` | Season (YYYY); omitted, the current one. |
| `scoring_period` | `period` |  |  | `Y` | Week of an NFL season, day of the others; omitted, the current one. |

### Returns {#fleaflicker_scoreboard-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `sport` | String | Sport of the league: NFL, MLB, NBA or NHL. |
| `league_id` | Int64 | Fleaflicker id of the league. |
| `season` | Int64 | Season year, such as 2026; null where Fleaflicker leaves out the current one. |
| `period` | Int64 | Scoring period: the week of an NFL season, or the matchup of another sport. |
| `period_start` | Datetime | Start of the scoring period, UTC. |
| `game_id` | Int64 | Fleaflicker id of the fantasy game. |
| `home_team_id` | Int64 | Fleaflicker id of the home team. |
| `home_team` | String | Name of the home team. |
| `home_score` | Float64 | Points of the home team. |
| `home_projected` | Float64 | Projected points of the home team; null where Fleaflicker gives none. |
| `home_result` | String | WIN, LOSE or TIE for the home team; null before the end. |
| `away_team_id` | Int64 | Fleaflicker id of the away team. |
| `away_team` | String | Name of the away team. |
| `away_score` | Float64 | Points of the away team. |
| `away_projected` | Float64 | Projected points of the away team; null where Fleaflicker gives none. |
| `away_result` | String | WIN, LOSE or TIE for the away team; null before the end. |
| `is_final` | Boolean | True once the score is final. |
| `is_in_progress` | Boolean | True while the period is being played. |
| `is_playoffs` | Boolean | True for a game of the league's playoffs. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#fleaflicker_scoreboard-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#fleaflicker_scoreboard-example}

```python
fleaflicker_scoreboard(league_id=206154, period=5)
```

## fleaflicker_boxscore

Both lineups of a fantasy game with each player's points.

**Endpoint URL:** `GET https://www.fleaflicker.com/api/FetchLeagueBoxscore`

**Valid URL:** [https://www.fleaflicker.com/api/FetchLeagueBoxscore?league_id=206154&fantasy_game_id=47213790&sport=NFL](https://www.fleaflicker.com/api/FetchLeagueBoxscore?league_id=206154&fantasy_game_id=47213790&sport=NFL)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league_id` | `league_id` |  | `Y` |  | Fleaflicker league id. |
| `fantasy_game_id` | `game_id` |  | `Y` |  | Fleaflicker game id, from ``fleaflicker_scoreboard()``. |
| `sport` | `sport` |  |  | `Y` | ``NFL``, ``MLB``, ``NBA`` or ``NHL``. A league id belongs to one sport. |
| `scoring_period` | `period` |  |  | `Y` | Week of an NFL season, day of the others; omitted, the current one. |

### Returns {#fleaflicker_boxscore-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `sport` | String | Sport of the league: NFL, MLB, NBA or NHL. |
| `league_id` | Int64 | Fleaflicker id of the league. |
| `game_id` | Int64 | Fleaflicker id of the fantasy game. |
| `side` | String | Side of the game the player is on, home or away. |
| `team_id` | Int64 | Fleaflicker id of the fantasy team. |
| `team` | String | Name of the fantasy team. |
| `group` | String | Part of the lineup: START, BENCH, INJURED or TAXI. |
| `slot` | String | Lineup slot the player is in, such as RB or BN. |
| `player_id` | Int64 | Fleaflicker id of the player; ids are per sport. |
| `player` | String | Full name of the player. |
| `position` | String | Position of the player. |
| `pro_team` | String | Code of the player's professional team; FA for a free agent. |
| `points` | Float64 | Fantasy points of the player in the period; null before a game has a score. |
| `projected_points` | Float64 | Projected fantasy points of the player in the period. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#fleaflicker_boxscore-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#fleaflicker_boxscore-example}

```python
fleaflicker_boxscore(game_id=47213790, league_id=206154)
```

## fleaflicker_rosters

Every team's players, with injury, share of leagues that own the player, and Sportradar id.

**Endpoint URL:** `GET https://www.fleaflicker.com/api/FetchLeagueRosters`

**Valid URL:** [https://www.fleaflicker.com/api/FetchLeagueRosters?external_id_type=SPORTRADAR&league_id=206154&sport=NFL](https://www.fleaflicker.com/api/FetchLeagueRosters?external_id_type=SPORTRADAR&league_id=206154&sport=NFL)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league_id` | `league_id` |  | `Y` |  | Fleaflicker league id. |
| `sport` | `sport` |  |  | `Y` | ``NFL``, ``MLB``, ``NBA`` or ``NHL``. A league id belongs to one sport. |
| `season` | `season` |  |  | `Y` | Season (YYYY); omitted, the current one. |
| `scoring_period` | `period` |  |  | `Y` | Week of an NFL season, day of the others; omitted, the current one. |

### Returns {#fleaflicker_rosters-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `sport` | String | Sport of the league: NFL, MLB, NBA or NHL. |
| `league_id` | Int64 | Fleaflicker id of the league. |
| `team_id` | Int64 | Fleaflicker id of the fantasy team. |
| `team` | String | Name of the fantasy team. |
| `player_id` | Int64 | Fleaflicker id of the player; ids are per sport. |
| `player` | String | Full name of the player. |
| `position` | String | Position of the player. |
| `pro_team` | String | Code of the player's professional team; FA for a free agent. |
| `sportradar_id` | String | Sportradar id of the player, a UUID. |
| `is_keeper` | Boolean | True for a player marked as a keeper. |
| `on_trading_block` | Boolean | True for a player the team offers for trade. |
| `injury_status` | String | Status on the injury report, such as Questionable; null for a healthy player. |
| `injury` | String | What is injured, such as Knee. |
| `percent_owned` | Float64 | Percentage of Fleaflicker leagues in which a team owns the player. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#fleaflicker_rosters-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#fleaflicker_rosters-example}

```python
fleaflicker_rosters(league_id=206154)
```

## fleaflicker_roster

One team's players by lineup slot, with points and projection for the period.

**Endpoint URL:** `GET https://www.fleaflicker.com/api/FetchRoster`

**Valid URL:** [https://www.fleaflicker.com/api/FetchRoster?league_id=206154&team_id=1373501&sport=NFL](https://www.fleaflicker.com/api/FetchRoster?league_id=206154&team_id=1373501&sport=NFL)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league_id` | `league_id` |  | `Y` |  | Fleaflicker league id. |
| `team_id` | `team_id` |  | `Y` |  | Fleaflicker team id, from ``fleaflicker_standings()``. |
| `sport` | `sport` |  |  | `Y` | ``NFL``, ``MLB``, ``NBA`` or ``NHL``. A league id belongs to one sport. |
| `season` | `season` |  |  | `Y` | Season (YYYY); omitted, the current one. |
| `scoring_period` | `period` |  |  | `Y` | Week of an NFL season, day of the others; omitted, the current one. |

### Returns {#fleaflicker_roster-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `sport` | String | Sport of the league: NFL, MLB, NBA or NHL. |
| `league_id` | Int64 | Fleaflicker id of the league. |
| `team_id` | Int64 | Fleaflicker id of the fantasy team. |
| `group` | String | Part of the lineup: START, BENCH, INJURED or TAXI. |
| `slot` | String | Lineup slot the player is in, such as RB or BN. |
| `player_id` | Int64 | Fleaflicker id of the player; ids are per sport. |
| `player` | String | Full name of the player. |
| `position` | String | Position of the player. |
| `pro_team` | String | Code of the player's professional team; FA for a free agent. |
| `is_keeper` | Boolean | True for a player marked as a keeper. |
| `on_trading_block` | Boolean | True for a player the team offers for trade. |
| `points` | Float64 | Fantasy points of the player in the period; null before a game has a score. |
| `projected_points` | Float64 | Projected fantasy points of the player in the period. |
| `injury_status` | String | Status on the injury report, such as Questionable; null for a healthy player. |
| `injury` | String | What is injured, such as Knee. |
| `percent_owned` | Float64 | Percentage of Fleaflicker leagues in which a team owns the player. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#fleaflicker_roster-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#fleaflicker_roster-example}

```python
fleaflicker_roster(league_id=206154, team_id=1373501)
```

## fleaflicker_team_picks

A team's coming draft picks, and whose they were.

**Endpoint URL:** `GET https://www.fleaflicker.com/api/FetchTeamPicks`

**Valid URL:** [https://www.fleaflicker.com/api/FetchTeamPicks?league_id=206154&team_id=1373501&sport=NFL](https://www.fleaflicker.com/api/FetchTeamPicks?league_id=206154&team_id=1373501&sport=NFL)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league_id` | `league_id` |  | `Y` |  | Fleaflicker league id. |
| `team_id` | `team_id` |  | `Y` |  | Fleaflicker team id, from ``fleaflicker_standings()``. |
| `sport` | `sport` |  |  | `Y` | ``NFL``, ``MLB``, ``NBA`` or ``NHL``. A league id belongs to one sport. |

### Returns {#fleaflicker_team_picks-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `sport` | String | Sport of the league: NFL, MLB, NBA or NHL. |
| `league_id` | Int64 | Fleaflicker id of the league. |
| `season` | Int64 | Season of the draft the pick is in. |
| `round` | Int64 | Round of the draft. |
| `slot` | Int64 | Pick in the round; null before the order is set. |
| `overall` | Int64 | Pick in the whole draft; null before the order is set. |
| `team_id` | Int64 | Fleaflicker id of the fantasy team. |
| `team` | String | Name of the fantasy team. |
| `original_team_id` | Int64 | Fleaflicker id of the team the pick first belonged to; null when it was not traded. |
| `original_team` | String | Name of the team the pick first belonged to; null when it was not traded. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#fleaflicker_team_picks-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#fleaflicker_team_picks-example}

```python
fleaflicker_team_picks(league_id=206154, team_id=1373501)
```

## fleaflicker_draft_board

A league's draft: overall pick, round, slot, team and player.

**Endpoint URL:** `GET https://www.fleaflicker.com/api/FetchLeagueDraftBoard`

**Valid URL:** [https://www.fleaflicker.com/api/FetchLeagueDraftBoard?league_id=12100&sport=NHL&season=2026](https://www.fleaflicker.com/api/FetchLeagueDraftBoard?league_id=12100&sport=NHL&season=2026)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league_id` | `league_id` |  | `Y` |  | Fleaflicker league id. |
| `sport` | `sport` |  |  | `Y` | ``NFL``, ``MLB``, ``NBA`` or ``NHL``. A league id belongs to one sport. |
| `season` | `season` |  |  | `Y` | Season (YYYY); omitted, the current one. |
| `draft_number` | `draft_number` |  |  | `Y` | Which of the season's drafts, from 1; omitted, the latest. |

### Returns {#fleaflicker_draft_board-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `sport` | String | Sport of the league: NFL, MLB, NBA or NHL. |
| `league_id` | Int64 | Fleaflicker id of the league. |
| `overall` | Int64 | Pick in the whole draft; null before the order is set. |
| `round` | Int64 | Round of the draft. |
| `slot` | Int64 | Pick in the round, from 1. |
| `team_id` | Int64 | Fleaflicker id of the fantasy team. |
| `team` | String | Name of the fantasy team. |
| `player_id` | Int64 | Fleaflicker id of the player; ids are per sport. |
| `player` | String | Full name of the player. |
| `position` | String | Position of the player. |
| `pro_team` | String | Code of the player's professional team; FA for a free agent. |
| `is_keeper` | Boolean | True for a pick spent on keeping a player. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#fleaflicker_draft_board-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#fleaflicker_draft_board-example}

```python
fleaflicker_draft_board(league_id=12100, season=2026, sport='NHL')
```

## fleaflicker_transactions

A league's adds, drops, claims and trades, newest first, 30 at a time.

**Endpoint URL:** `GET https://www.fleaflicker.com/api/FetchLeagueTransactions`

**Valid URL:** [https://www.fleaflicker.com/api/FetchLeagueTransactions?league_id=206154&sport=NFL](https://www.fleaflicker.com/api/FetchLeagueTransactions?league_id=206154&sport=NFL)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league_id` | `league_id` |  | `Y` |  | Fleaflicker league id. |
| `sport` | `sport` |  |  | `Y` | ``NFL``, ``MLB``, ``NBA`` or ``NHL``. A league id belongs to one sport. |
| `team_id` | `team_id` |  |  | `Y` | Only this team. |
| `result_offset` | `offset` |  |  | `Y` | Rows to skip. The raw answer's ``resultOffsetNext`` is the next page. |

### Returns {#fleaflicker_transactions-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `sport` | String | Sport of the league: NFL, MLB, NBA or NHL. |
| `league_id` | Int64 | Fleaflicker id of the league. |
| `timestamp` | Datetime | When the transaction was made, UTC. |
| `type` | String | Kind of transaction: ADD, CLAIM, DROP, TRADE, DRAFT or IMPORT. |
| `team_id` | Int64 | Fleaflicker id of the fantasy team. |
| `team` | String | Name of the fantasy team. |
| `player_id` | Int64 | Fleaflicker id of the player; ids are per sport. |
| `player` | String | Full name of the player. |
| `position` | String | Position of the player. |
| `pro_team` | String | Code of the player's professional team; FA for a free agent. |
| `bid` | Int64 | Winning waiver bid; null where there was none. |
| `trade_id` | Int64 | Fleaflicker id of the trade; null for another kind of transaction. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#fleaflicker_transactions-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#fleaflicker_transactions-example}

```python
fleaflicker_transactions(league_id=206154)
```

## fleaflicker_trades

A league's trades, one row per player or pick under the team that gets it, 10 trades at a time.

**Endpoint URL:** `GET https://www.fleaflicker.com/api/FetchTrades`

**Valid URL:** [https://www.fleaflicker.com/api/FetchTrades?league_id=206154&sport=NFL&filter=TRADES_COMPLETED](https://www.fleaflicker.com/api/FetchTrades?league_id=206154&sport=NFL&filter=TRADES_COMPLETED)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league_id` | `league_id` |  | `Y` |  | Fleaflicker league id. |
| `sport` | `sport` |  |  | `Y` | ``NFL``, ``MLB``, ``NBA`` or ``NHL``. A league id belongs to one sport. |
| `filter` | `status` |  |  | `Y` | ``TRADES_COMPLETED`` or ``TRADES_UNDER_REVIEW``. |
| `result_offset` | `offset` |  |  | `Y` | Rows to skip. The raw answer's ``resultOffsetNext`` is the next page. |

### Returns {#fleaflicker_trades-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `sport` | String | Sport of the league: NFL, MLB, NBA or NHL. |
| `league_id` | Int64 | Fleaflicker id of the league. |
| `trade_id` | Int64 | Fleaflicker id of the trade. |
| `status` | String | State of the trade, such as EXECUTED, OPEN or VETOED. |
| `proposed_at` | Datetime | When the trade was proposed, UTC. |
| `approved_at` | Datetime | When the trade was approved, UTC. |
| `team_id` | Int64 | Fleaflicker id of the team that gets the player or pick or, on a released row, lets the player go. |
| `team` | String | Name of the team that gets the player or pick or, on a released row, lets the player go. |
| `asset` | String | player or pick for what the team gets, released for a player it lets go to make room. |
| `player_id` | Int64 | Fleaflicker id of the player; ids are per sport. |
| `player` | String | Full name of the player. |
| `position` | String | Position of the player. |
| `pro_team` | String | Code of the player's professional team; FA for a free agent. |
| `pick_season` | Int64 | Season of the draft the pick is in; null for a player. |
| `pick_round` | Int64 | Round of the pick; null for a player. |
| `pick_slot` | Int64 | Pick in the round; null for a player, and before the order is set. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#fleaflicker_trades-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#fleaflicker_trades-example}

```python
fleaflicker_trades(league_id=206154)
```

## fleaflicker_players

A league's player pool with owner, points and projection for the period, 30 players at a time.

**Endpoint URL:** `GET https://www.fleaflicker.com/api/FetchPlayerListing`

**Valid URL:** [https://www.fleaflicker.com/api/FetchPlayerListing?league_id=206154&sport=NFL&filter.query=Allen](https://www.fleaflicker.com/api/FetchPlayerListing?league_id=206154&sport=NFL&filter.query=Allen)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league_id` | `league_id` |  | `Y` |  | Fleaflicker league id. |
| `sport` | `sport` |  |  | `Y` | ``NFL``, ``MLB``, ``NBA`` or ``NHL``. A league id belongs to one sport. |
| `sort` | `sort` |  |  | `Y` | Order: ``SORT_SEASON_TOTAL``, ``SORT_SEASON_AVERAGE``, ``SORT_DRAFT_RANKING``, ``SORT_SCORING_PERIOD``, ``SORT_PROJECTIONS``, ``SORT_LAST_X_SHORT`` or ``SORT_LAST_X_LONG``. |
| `filter.query` | `name` |  |  | `Y` | Text of a player's name. |
| `filter.free_agent_only` | `free_agents_only` |  |  | `Y` | True for only the players no team has. |
| `result_offset` | `offset` |  |  | `Y` | Rows to skip. The raw answer's ``resultOffsetNext`` is the next page. |

### Returns {#fleaflicker_players-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `sport` | String | Sport of the league: NFL, MLB, NBA or NHL. |
| `league_id` | Int64 | Fleaflicker id of the league. |
| `player_id` | Int64 | Fleaflicker id of the player; ids are per sport. |
| `player` | String | Full name of the player. |
| `position` | String | Position of the player. |
| `pro_team` | String | Code of the player's professional team; FA for a free agent. |
| `eligible_positions` | List | Positions the player may be used at. |
| `team_id` | Int64 | Fleaflicker id of the team that owns the player; null for a free agent. |
| `team` | String | Name of the team that owns the player; null for a free agent. |
| `is_keeper` | Boolean | True for a player marked as a keeper. |
| `listed_points` | Float64 | The points the list is ordered by, which depend on sort: a projection when no sort is given. |
| `points` | Float64 | Fantasy points of the player in the period; null before a game has a score. |
| `projected_points` | Float64 | Projected fantasy points of the player in the period. |
| `injury_status` | String | Status on the injury report, such as Questionable; null for a healthy player. |
| `injury` | String | What is injured, such as Knee. |
| `percent_owned` | Float64 | Percentage of Fleaflicker leagues in which a team owns the player. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#fleaflicker_players-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#fleaflicker_players-example}

```python
fleaflicker_players(league_id=206154, name='Allen')
```
