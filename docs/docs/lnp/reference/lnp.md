---
title: Italian Serie A2 (LNP) — Serie A2 (www.legapallacanestro.com, Italy)
sidebar_label: Serie A2 (www.legapallacanestro.com, Italy)
description: "Italian Serie A2 (LNP) — Serie A2 (www.legapallacanestro.com, Italy) — endpoint reference in sdv-py, the SportsDataverse Python package."
sidebar_position: 10
toc_max_heading_level: 2
---
# Italian Serie A2 (LNP) — Serie A2 (www.legapallacanestro.com, Italy)

`sportsdataverse.basketball.lnp` — 10 endpoints.

> **Note:** Unofficial and unsupported: these are the pages of the league's own site and the schedule feed they load (lnpstat.domino.it). robots.txt asks for `Crawl-delay: 10`, so `lnp_runtime` leaves ten seconds between any two requests. Payloads are not redistributed as release assets.

> **Note:** Coverage by season (END year): games and box scores from 2002; play-by-play from 2018. The 2013 play-by-play has teams, events and score but no players and no clock. The site lists 2004 and 2005 regular seasons without games. It has no shot positions in any season, only the wording kept in `shot_zone`.

> **Note:** The play-by-play leaves some events out. Through 2020 a blocked shot has no missed-shot row, only the `block_received` row of the shooter's team, so field goal attempts count short by the blocks received. Some 2026 and 2027 games lack `block_received` rows. In 2013 the site prints the same word for a block and a shot blocked, one row for each team: both are `block_or_received`.

> **Note:** lnp_schedule asks for one file or page a round: about 47 requests (8 minutes) for 2025-26, up to about 80 for a season before 2016-17. Cups, all-star games and the third level are left out.

> **Note:** A game takes two requests. One box score page feeds lnp_game, lnp_periods, lnp_box_players and lnp_box_teams: fetch it once with `return_parsed=False` and hand it to the four parsers. For a few games lnp_pbp asks for that page too: overtimes that the period line merges or leaves out, a period line with a blank fourth quarter, or plays without the row that ends the game. The last also need the schedule, one request a round up to the game's own. lnp_pbp refuses these games until their day is over (in UTC). So do lnp_game, lnp_periods, lnp_box_players and lnp_box_teams where the period line has a blank fourth quarter or does not add up to the final score.

**See also** (this API family):

- [LNP](https://www.legapallacanestro.com) — the league site these wrappers read
- [hoopR](https://hoopR.sportsdataverse.org) — SportsDataverse men's basketball (R)

## lnp_schedule

A season's schedule and results, every stage: regular season, second phases, playoffs, playouts (2001-02 on).

**Endpoint URL:** `GET https://www.legapallacanestro.com/serie/1/archivio-storico/{season}`

**Valid URL:** [https://www.legapallacanestro.com/serie/1/archivio-storico/2026](https://www.legapallacanestro.com/serie/1/archivio-storico/2026)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Required. Season END year (2026 = 2025-26). The site lists 2002 (2001-02) on; an earlier year raises NoDataError. ``lnp_runtime`` sends the site's own code (``x2526``), so the example URL shows the year. |

### Returns {#lnp_schedule-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season END year (2026 = 2025-26). |
| `competition` | String | The site's competition code within the season, e.g. ita2, ita2_a, ita2_ply; part of a game's key. |
| `game_id` | String | The site's game id. Ids are numbered anew every season, so a game's key is season, competition and game_id. |
| `stage` | String | Stage of the season: regular, second_phase, clock_round, play_in, playoff or playout. |
| `round` | String | Round as the site numbers or names it; all where the archive lists a competition in one table. |
| `round_name` | String | The site's Italian name of the round; null in regular rounds from 2016-17 on. |
| `group` | String | Group of a second phase, e.g. GIALLO or SALVEZZA. |
| `game_date` | Date | Local (Italian) calendar date of the game. |
| `tipoff_local` | Datetime | Scheduled start in Italian local time, without a time zone; null when the site has no time. |
| `is_finished` | Boolean | Whether the game has been played. |
| `home_team_id` | Int64 | The site's team id of the home team; null when the site gives names only (before 2016-17, clock rounds). |
| `home_team` | String | Home team name of that season. |
| `away_team_id` | Int64 | The site's team id of the away team; null when the site gives names only (before 2016-17, clock rounds). |
| `away_team` | String | Away team name of that season. |
| `home_score` | Int64 | Final points of the home team; null until the game is finished. |
| `away_score` | Int64 | Final points of the away team; null until the game is finished. |
| `arena` | String | Arena name; null when the site has none. |

**`return_parsed=False`** — the raw record (`dict`): `{'rows': <the games, table rows, players or page record>, '_request': {...}}`.

### Raises {#lnp_schedule-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The site has nothing for the request (HTTP 404, a season it does not list, no such game, a game without the box score or plays). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. The fetch failed or the answer is not the one asked for (a page for another game or season, a game that is not finished, a changed layout, plays or box score that do not add up to the final score). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. A season or id of the wrong form. |
| `TypeError` | A query in `params`, or an unsupported keyword argument. |

### Example {#lnp_schedule-example}

```python
lnp_schedule(season=2026)
```

## lnp_standings

The standings of one regular-season or second-phase competition.

**Endpoint URL:** `GET https://www.legapallacanestro.com/serie/1/archivio-storico/classifiche/{season}/{competition}`

**Valid URL:** [https://www.legapallacanestro.com/serie/1/archivio-storico/classifiche/2026/ita2](https://www.legapallacanestro.com/serie/1/archivio-storico/classifiche/2026/ita2)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Required. Season END year (2026 = 2025-26). The site lists 2002 (2001-02) on; an earlier year raises NoDataError. ``lnp_runtime`` sends the site's own code (``x2526``), so the example URL shows the year. |
| `competition` | `competition` |  | `Y` |  | Required. The site's competition code, e.g. ``ita2`` or ``ita2_ply``; ``competition`` in lnp_schedule. |

### Returns {#lnp_standings-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season END year (2026 = 2025-26). |
| `competition` | String | The site's competition code within the season, e.g. ita2, ita2_a, ita2_ply; part of a game's key. |
| `position` | Int64 | Place in the table. |
| `team_id` | Int64 | The site's team id; null for a table that only the archive has. |
| `team` | String | Team name of that season, sponsor included. |
| `points` | Int64 | Standings points, any penalty included. |
| `games` | Int64 | Games the team has played in this table. |
| `wins` | Int64 | Games the team has won in this table. |
| `losses` | Int64 | Games the team has lost in this table. |
| `win_percentage` | Float64 | Share of games won, 0 to 100. |
| `points_for` | Int64 | Points scored over the season. |
| `points_against` | Int64 | Points allowed over the season. |
| `home_wins` | Int64 | Home games won. |
| `home_losses` | Int64 | Home games lost. |
| `away_wins` | Int64 | Away games won. |
| `away_losses` | Int64 | Away games lost. |
| `last_five` | String | Record over the last five games as wins-losses. |

**`return_parsed=False`** — the raw record (`dict`): `{'rows': <the games, table rows, players or page record>, '_request': {...}}`.

### Raises {#lnp_standings-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The site has nothing for the request (HTTP 404, a season it does not list, no such game, a game without the box score or plays). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. The fetch failed or the answer is not the one asked for (a page for another game or season, a game that is not finished, a changed layout, plays or box score that do not add up to the final score). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. A season or id of the wrong form. |
| `TypeError` | A query in `params`, or an unsupported keyword argument. |

### Example {#lnp_standings-example}

```python
lnp_standings(competition='ita2', season=2026)
```

## lnp_game

One game's header: date, teams, final score and overtimes (2001-02 on).

**Endpoint URL:** `GET https://www.legapallacanestro.com/wp/match/{game_id}/{competition}/{season}`

**Valid URL:** [https://www.legapallacanestro.com/wp/match/ita2_4/ita2/2026](https://www.legapallacanestro.com/wp/match/ita2_4/ita2/2026)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Required. Season END year (2026 = 2025-26). The site lists 2002 (2001-02) on; an earlier year raises NoDataError. ``lnp_runtime`` sends the site's own code (``x2526``), so the example URL shows the year. |
| `competition` | `competition` |  | `Y` |  | Required. The site's competition code, e.g. ``ita2`` or ``ita2_ply``; ``competition`` in lnp_schedule. |
| `game_id` | `game_id` |  | `Y` |  | Required. The site's game id within the season, e.g. ``ita2_4``; ``game_id`` in lnp_schedule. The game must be finished. |

### Returns {#lnp_game-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season END year (2026 = 2025-26). |
| `competition` | String | The site's competition code within the season, e.g. ita2, ita2_a, ita2_ply; part of a game's key. |
| `game_id` | String | The site's game id. Ids are numbered anew every season, so a game's key is season, competition and game_id. |
| `game_date` | Date | Local (Italian) calendar date of the game. |
| `tipoff_local` | Datetime | Scheduled start in Italian local time, without a time zone; null when the site has no time. |
| `home_team_id` | Int64 | The site's team id of the home team; null when the site gives names only (before 2016-17, clock rounds). |
| `home_team` | String | Home team name of that season. |
| `away_team_id` | Int64 | The site's team id of the away team; null when the site gives names only (before 2016-17, clock rounds). |
| `away_team` | String | Away team name of that season. |
| `home_score` | Int64 | Final points of the home team; null until the game is finished. |
| `away_score` | Int64 | Final points of the away team; null until the game is finished. |
| `overtimes` | Int64 | Number of overtimes played, from the period line. Where the line is level after four quarters and prints fewer, or there is no whole line, from the minutes both teams played. |
| `periods_match_final` | Boolean | Whether the points by period add up to the final score; null without a whole period line. |

**`return_parsed=False`** — the raw record (`dict`): `{'rows': <the games, table rows, players or page record>, '_request': {...}}`.

### Raises {#lnp_game-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The site has nothing for the request (HTTP 404, a season it does not list, no such game, a game without the box score or plays). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. The fetch failed or the answer is not the one asked for (a page for another game or season, a game that is not finished, a changed layout, plays or box score that do not add up to the final score). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. A season or id of the wrong form. |
| `TypeError` | A query in `params`, or an unsupported keyword argument. |

### Example {#lnp_game-example}

```python
lnp_game(competition='ita2', game_id='ita2_4', season=2026)
```

## lnp_periods

One game's points by period.

**Endpoint URL:** `GET https://www.legapallacanestro.com/wp/match/{game_id}/{competition}/{season}`

**Valid URL:** [https://www.legapallacanestro.com/wp/match/ita2_4/ita2/2026](https://www.legapallacanestro.com/wp/match/ita2_4/ita2/2026)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Required. Season END year (2026 = 2025-26). The site lists 2002 (2001-02) on; an earlier year raises NoDataError. ``lnp_runtime`` sends the site's own code (``x2526``), so the example URL shows the year. |
| `competition` | `competition` |  | `Y` |  | Required. The site's competition code, e.g. ``ita2`` or ``ita2_ply``; ``competition`` in lnp_schedule. |
| `game_id` | `game_id` |  | `Y` |  | Required. The site's game id within the season, e.g. ``ita2_4``; ``game_id`` in lnp_schedule. The game must be finished. |

### Returns {#lnp_periods-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season END year (2026 = 2025-26). |
| `competition` | String | The site's competition code within the season, e.g. ita2, ita2_a, ita2_ply; part of a game's key. |
| `game_id` | String | The site's game id. Ids are numbered anew every season, so a game's key is season, competition and game_id. |
| `period` | Int64 | Period number: 1 to 4 for quarters, 5 on for overtimes. In a few games the site prints all overtimes as one row 5, or none of them. |
| `home_score` | Int64 | Points the home team scored in the period. |
| `away_score` | Int64 | Points the away team scored in the period. |

**`return_parsed=False`** — the raw record (`dict`): `{'rows': <the games, table rows, players or page record>, '_request': {...}}`.

### Raises {#lnp_periods-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The site has nothing for the request (HTTP 404, a season it does not list, no such game, a game without the box score or plays). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. The fetch failed or the answer is not the one asked for (a page for another game or season, a game that is not finished, a changed layout, plays or box score that do not add up to the final score). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. A season or id of the wrong form. |
| `TypeError` | A query in `params`, or an unsupported keyword argument. |

### Example {#lnp_periods-example}

```python
lnp_periods(competition='ita2', game_id='ita2_4', season=2026)
```

## lnp_box_players

One game's player box score (2001-02 on).

**Endpoint URL:** `GET https://www.legapallacanestro.com/wp/match/{game_id}/{competition}/{season}`

**Valid URL:** [https://www.legapallacanestro.com/wp/match/ita2_4/ita2/2026](https://www.legapallacanestro.com/wp/match/ita2_4/ita2/2026)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Required. Season END year (2026 = 2025-26). The site lists 2002 (2001-02) on; an earlier year raises NoDataError. ``lnp_runtime`` sends the site's own code (``x2526``), so the example URL shows the year. |
| `competition` | `competition` |  | `Y` |  | Required. The site's competition code, e.g. ``ita2`` or ``ita2_ply``; ``competition`` in lnp_schedule. |
| `game_id` | `game_id` |  | `Y` |  | Required. The site's game id within the season, e.g. ``ita2_4``; ``game_id`` in lnp_schedule. The game must be finished. |

### Returns {#lnp_box_players-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season END year (2026 = 2025-26). |
| `competition` | String | The site's competition code within the season, e.g. ita2, ita2_a, ita2_ply; part of a game's key. |
| `game_id` | String | The site's game id. Ids are numbered anew every season, so a game's key is season, competition and game_id. |
| `team_id` | Int64 | The site's team id, stable across seasons and sponsor names; null when an old page carries none. |
| `team` | String | Team name of that season, sponsor included. |
| `opponent_id` | Int64 | The site's team id of the opponent; null when an old page carries none. |
| `opponent` | String | Name of the opponent. |
| `is_home` | Boolean | Whether the row's team is the home team; null on rows that belong to neither team. |
| `player_id` | String | The site's player id (A and digits), stable across seasons and clubs; null when the page gives none. |
| `player_name` | String | Player name as the page prints it. |
| `jersey_number` | String | Shirt number as text (0 and 00 differ); null in old games. |
| `is_starter` | Boolean | Whether the player was in the starting five. |
| `points` | Int64 | Points scored by the player in the game. |
| `minutes` | Int64 | Minutes played, rounded by the site to whole minutes; the players' sum on a team row. |
| `fouls` | Int64 | Personal fouls committed. |
| `fouls_drawn` | Int64 | Opponents' fouls committed on the player in the game. |
| `two_points_made` | Int64 | Two-point field goals made. |
| `two_points_attempted` | Int64 | Two-point field goals attempted. |
| `three_points_made` | Int64 | Three-point field goals made. |
| `three_points_attempted` | Int64 | Three-point field goals attempted. |
| `free_throws_made` | Int64 | Free throws made. |
| `free_throws_attempted` | Int64 | Free throws attempted. |
| `offensive_rebounds` | Int64 | Offensive rebounds. |
| `defensive_rebounds` | Int64 | Defensive rebounds. |
| `rebounds` | Int64 | Offensive and defensive rebounds together. |
| `blocks` | Int64 | Opponents' shots blocked by the player in the game. |
| `blocks_received` | Int64 | Own shots blocked by the opponent. |
| `turnovers` | Int64 | Turnovers committed. |
| `steals` | Int64 | Steals credited. |
| `assists` | Int64 | Assists credited. |
| `valuation` | Int64 | The league's valuation (index rating). |
| `offensive_efficiency` | Float64 | The site's OER: points per possession used. |

**`return_parsed=False`** — the raw record (`dict`): `{'rows': <the games, table rows, players or page record>, '_request': {...}}`.

### Raises {#lnp_box_players-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The site has nothing for the request (HTTP 404, a season it does not list, no such game, a game without the box score or plays). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. The fetch failed or the answer is not the one asked for (a page for another game or season, a game that is not finished, a changed layout, plays or box score that do not add up to the final score). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. A season or id of the wrong form. |
| `TypeError` | A query in `params`, or an unsupported keyword argument. |

### Example {#lnp_box_players-example}

```python
lnp_box_players(competition='ita2', game_id='ita2_4', season=2026)
```

## lnp_box_teams

One game's team box score (2001-02 on).

**Endpoint URL:** `GET https://www.legapallacanestro.com/wp/match/{game_id}/{competition}/{season}`

**Valid URL:** [https://www.legapallacanestro.com/wp/match/ita2_4/ita2/2026](https://www.legapallacanestro.com/wp/match/ita2_4/ita2/2026)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Required. Season END year (2026 = 2025-26). The site lists 2002 (2001-02) on; an earlier year raises NoDataError. ``lnp_runtime`` sends the site's own code (``x2526``), so the example URL shows the year. |
| `competition` | `competition` |  | `Y` |  | Required. The site's competition code, e.g. ``ita2`` or ``ita2_ply``; ``competition`` in lnp_schedule. |
| `game_id` | `game_id` |  | `Y` |  | Required. The site's game id within the season, e.g. ``ita2_4``; ``game_id`` in lnp_schedule. The game must be finished. |

### Returns {#lnp_box_teams-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season END year (2026 = 2025-26). |
| `competition` | String | The site's competition code within the season, e.g. ita2, ita2_a, ita2_ply; part of a game's key. |
| `game_id` | String | The site's game id. Ids are numbered anew every season, so a game's key is season, competition and game_id. |
| `team_id` | Int64 | The site's team id, stable across seasons and sponsor names; null when an old page carries none. |
| `team` | String | Team name of that season, sponsor included. |
| `opponent_id` | Int64 | The site's team id of the opponent; null when an old page carries none. |
| `opponent` | String | Name of the opponent. |
| `is_home` | Boolean | Whether the row's team is the home team; null on rows that belong to neither team. |
| `points` | Int64 | Points scored by the team in the game. |
| `minutes` | Int64 | Minutes played, rounded by the site to whole minutes; the players' sum on a team row. |
| `fouls` | Int64 | Personal fouls committed. |
| `fouls_drawn` | Int64 | Opponents' fouls committed on the team's players in the game. |
| `two_points_made` | Int64 | Two-point field goals made. |
| `two_points_attempted` | Int64 | Two-point field goals attempted. |
| `three_points_made` | Int64 | Three-point field goals made. |
| `three_points_attempted` | Int64 | Three-point field goals attempted. |
| `free_throws_made` | Int64 | Free throws made. |
| `free_throws_attempted` | Int64 | Free throws attempted. |
| `offensive_rebounds` | Int64 | Offensive rebounds. |
| `defensive_rebounds` | Int64 | Defensive rebounds. |
| `rebounds` | Int64 | Offensive and defensive rebounds together. |
| `blocks` | Int64 | Opponents' shots blocked by the team in the game. |
| `blocks_received` | Int64 | Own shots blocked by the opponent. |
| `turnovers` | Int64 | Turnovers committed. |
| `steals` | Int64 | Steals credited. |
| `assists` | Int64 | Assists credited. |
| `valuation` | Int64 | The league's valuation (index rating). |
| `offensive_efficiency` | Float64 | The site's OER: points per possession used. Null in four 2001-02 playoff games, where the site adds one player's line to both teams' totals; the other totals of these games leave it out. |

**`return_parsed=False`** — the raw record (`dict`): `{'rows': <the games, table rows, players or page record>, '_request': {...}}`.

### Raises {#lnp_box_teams-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The site has nothing for the request (HTTP 404, a season it does not list, no such game, a game without the box score or plays). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. The fetch failed or the answer is not the one asked for (a page for another game or season, a game that is not finished, a changed layout, plays or box score that do not add up to the final score). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. A season or id of the wrong form. |
| `TypeError` | A query in `params`, or an unsupported keyword argument. |

### Example {#lnp_box_teams-example}

```python
lnp_box_teams(competition='ita2', game_id='ita2_4', season=2026)
```

## lnp_pbp

One game's play-by-play, one row per event (2017-18 on).

**Endpoint URL:** `GET https://www.legapallacanestro.com/wp/match/{game_id}/{competition}/{season}/play-by-play`

**Valid URL:** [https://www.legapallacanestro.com/wp/match/ita2_4/ita2/2026/play-by-play](https://www.legapallacanestro.com/wp/match/ita2_4/ita2/2026/play-by-play)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Required. Season END year (2026 = 2025-26). The site lists 2002 (2001-02) on; an earlier year raises NoDataError. ``lnp_runtime`` sends the site's own code (``x2526``), so the example URL shows the year. |
| `competition` | `competition` |  | `Y` |  | Required. The site's competition code, e.g. ``ita2`` or ``ita2_ply``; ``competition`` in lnp_schedule. |
| `game_id` | `game_id` |  | `Y` |  | Required. The site's game id within the season, e.g. ``ita2_4``; ``game_id`` in lnp_schedule. The game must be finished. |

### Returns {#lnp_pbp-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season END year (2026 = 2025-26). |
| `competition` | String | The site's competition code within the season, e.g. ita2, ita2_a, ita2_ply; part of a game's key. |
| `game_id` | String | The site's game id. Ids are numbered anew every season, so a game's key is season, competition and game_id. |
| `event_index` | Int64 | Position of the event in the game, from 1. |
| `period` | Int64 | Period number, read from the game clock: 1 to 4 for quarters, 5 on for overtimes. |
| `clock` | String | Time left in the period as MM:SS; null in 2012-13, when plays carry no time. |
| `seconds_remaining` | Int64 | Seconds left in the period; null in 2012-13. |
| `seconds_elapsed` | Int64 | Seconds played in the game so far, the clock the site prints; null in 2012-13. |
| `team_id` | Int64 | The site's team id, stable across seasons and sponsor names; null when an old page carries none. |
| `team` | String | Team name of that season, sponsor included. |
| `opponent_id` | Int64 | The site's team id of the opponent; null when an old page carries none. |
| `opponent` | String | Name of the opponent. |
| `is_home` | Boolean | Whether the row's team is the home team; null on rows that belong to neither team. |
| `player_id` | String | The site's player id; null on team events, in 2012-13, and where the site links a player to a placeholder instead of an id (player_name is kept). |
| `player_name` | String | Player name as the plays print it, last name first; null on team events. |
| `event_type` | String | Kind of event: shot, free_throw, offensive_rebound, defensive_rebound, assist, turnover, steal, block, block_received (own shot blocked; through 2019-20 that shot has no missed-shot row of its own), block_or_received (2012-13, when the site does not tell the two apart), foul, technical_foul, foul_drawn, substitution_in, timeout, period_end, unlabeled (the site prints a blank row) or other. The site records no player going out. |
| `event_text` | String | The site's Italian text of the event. |
| `shot_value` | Int64 | Points the shot or free throw is worth; null on other events. |
| `shot_made` | Boolean | Whether the shot or free throw went in; null on other events. |
| `shot_zone` | String | Where the site's wording puts a field goal: area, outside_area, three or dunk. |
| `points` | Int64 | Points the event scored; 0 when none. |
| `home_score` | Int64 | Home team's running score after the event. |
| `away_score` | Int64 | Away team's running score after the event. |
| `is_reordered` | Boolean | Whether the page's rows were out of game order, so they were put back in order by the clock and the running score was counted again from the plays. |

**`return_parsed=False`** — the raw record (`dict`): `{'rows': <the games, table rows, players or page record>, '_request': {...}}`.

### Raises {#lnp_pbp-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The site has nothing for the request (HTTP 404, a season it does not list, no such game, a game without the box score or plays). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. The fetch failed or the answer is not the one asked for (a page for another game or season, a game that is not finished, a changed layout, plays or box score that do not add up to the final score). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. A season or id of the wrong form. |
| `TypeError` | A query in `params`, or an unsupported keyword argument. |

### Example {#lnp_pbp-example}

```python
lnp_pbp(competition='ita2', game_id='ita2_4', season=2026)
```

## lnp_roster

A team's current roster.

**Endpoint URL:** `GET https://www.legapallacanestro.com/squadra/wp/{team_id}`

**Valid URL:** [https://www.legapallacanestro.com/squadra/wp/13088](https://www.legapallacanestro.com/squadra/wp/13088)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `team_id` | `team_id` |  | `Y` |  | Required. The site's team id, e.g. 13088. |

### Returns {#lnp_roster-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season END year (2026 = 2025-26). |
| `team_id` | Int64 | The site's team id. |
| `team` | String | Name of the team as the site writes it. |
| `player_id` | String | The site's player id (A and digits), stable across seasons and clubs; null when the page gives none. |
| `player_name` | String | Player name as the page prints it. |
| `jersey_number` | String | Shirt number as text (0 and 00 differ); null in old games. |
| `position` | String | Playing position in Italian. |
| `birth_date` | Date | Player's date of birth, as the league publishes it. |
| `height_cm` | Int64 | Player's height in centimeters. |
| `weight_kg` | Int64 | Player's weight in kilograms. |
| `nationality` | String | Player's nationality as the site writes it. |

**`return_parsed=False`** — the raw record (`dict`): `{'rows': <the games, table rows, players or page record>, '_request': {...}}`.

### Raises {#lnp_roster-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The site has nothing for the request (HTTP 404, a season it does not list, no such game, a game without the box score or plays). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. The fetch failed or the answer is not the one asked for (a page for another game or season, a game that is not finished, a changed layout, plays or box score that do not add up to the final score). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. A season or id of the wrong form. |
| `TypeError` | A query in `params`, or an unsupported keyword argument. |

### Example {#lnp_roster-example}

```python
lnp_roster(team_id=13088)
```

## lnp_player

A player's profile.

**Endpoint URL:** `GET https://www.legapallacanestro.com/giocatore/wp/{player_id}`

**Valid URL:** [https://www.legapallacanestro.com/giocatore/wp/A53578](https://www.legapallacanestro.com/giocatore/wp/A53578)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `player_id` | `player_id` |  | `Y` |  | Required. The site's player id, e.g. ``A53578``. |

### Returns {#lnp_player-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `player_id` | String | The site's player id (A and digits), stable across seasons and clubs; null when the page gives none. |
| `player_name` | String | Player name as the page prints it. |
| `jersey_number` | String | Shirt number as text (0 and 00 differ); null in old games. |
| `position` | String | Playing position in Italian. |
| `birth_date` | Date | Player's date of birth, as the league publishes it. |
| `height_cm` | Int64 | Player's height in centimeters. |
| `weight_kg` | Int64 | Player's weight in kilograms. |
| `nationality` | String | Player's nationality as the site writes it. |
| `team_id` | Int64 | The site's team id of the player's current club. |
| `team` | String | Name of the player's current club. |

**`return_parsed=False`** — the raw record (`dict`): `{'rows': <the games, table rows, players or page record>, '_request': {...}}`.

### Raises {#lnp_player-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The site has nothing for the request (HTTP 404, a season it does not list, no such game, a game without the box score or plays). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. The fetch failed or the answer is not the one asked for (a page for another game or season, a game that is not finished, a changed layout, plays or box score that do not add up to the final score). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. A season or id of the wrong form. |
| `TypeError` | A query in `params`, or an unsupported keyword argument. |

### Example {#lnp_player-example}

```python
lnp_player(player_id='A53578')
```

## lnp_player_seasons

A player's career totals by competition and club.

**Endpoint URL:** `GET https://www.legapallacanestro.com/giocatore/wp/{player_id}`

**Valid URL:** [https://www.legapallacanestro.com/giocatore/wp/A53578](https://www.legapallacanestro.com/giocatore/wp/A53578)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `player_id` | `player_id` |  | `Y` |  | Required. The site's player id, e.g. ``A53578``. |

### Returns {#lnp_player_seasons-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `player_id` | String | The site's player id (A and digits), stable across seasons and clubs. |
| `season` | Int64 | Season END year (2026 = 2025-26). |
| `competition` | String | The site's competition code; cups and Serie B are listed too. |
| `competition_name` | String | The site's Italian name of the competition. |
| `team_id` | Int64 | The site's team id, stable across seasons and sponsor names. |
| `team` | String | Team name of that season, sponsor included. |
| `games` | Int64 | Games played by the player for the club in the competition of this row. |
| `points` | Int64 | Points scored by the player for the club in the competition of this row. |
| `minutes` | Int64 | Minutes played over the season. |
| `fouls` | Int64 | Personal fouls committed. |
| `fouls_drawn` | Int64 | Opponents' fouls committed on the player in the competition of this row. |
| `two_points_made` | Int64 | Two-point field goals made. |
| `two_points_attempted` | Int64 | Two-point field goals attempted. |
| `three_points_made` | Int64 | Three-point field goals made. |
| `three_points_attempted` | Int64 | Three-point field goals attempted. |
| `free_throws_made` | Int64 | Free throws made. |
| `free_throws_attempted` | Int64 | Free throws attempted. |
| `offensive_rebounds` | Int64 | Offensive rebounds. |
| `defensive_rebounds` | Int64 | Defensive rebounds. |
| `rebounds` | Int64 | Offensive and defensive rebounds together. |
| `blocks` | Int64 | Opponents' shots blocked by the player for the club in the competition of this row. |
| `blocks_received` | Int64 | Own shots blocked by the opponent. |
| `turnovers` | Int64 | Turnovers committed. |
| `steals` | Int64 | Steals credited. |
| `assists` | Int64 | Assists credited. |
| `valuation` | Int64 | The league's valuation (index rating). |

**`return_parsed=False`** — the raw record (`dict`): `{'rows': <the games, table rows, players or page record>, '_request': {...}}`.

### Raises {#lnp_player_seasons-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The site has nothing for the request (HTTP 404, a season it does not list, no such game, a game without the box score or plays). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. The fetch failed or the answer is not the one asked for (a page for another game or season, a game that is not finished, a changed layout, plays or box score that do not add up to the final score). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. A season or id of the wrong form. |
| `TypeError` | A query in `params`, or an unsupported keyword argument. |

### Example {#lnp_player_seasons-example}

```python
lnp_player_seasons(player_id='A53578')
```
