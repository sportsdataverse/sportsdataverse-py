---
title: Tennis — WTA API (api.wtatennis.com; runtime only, no key)
sidebar_label: WTA API (api.wtatennis.com; runtime only, no key)
description: "Tennis — WTA API (api.wtatennis.com; runtime only, no key) — endpoint reference in sdv-py, the SportsDataverse Python package."
sidebar_position: 10
toc_max_heading_level: 2
---
# Tennis — WTA API (api.wtatennis.com; runtime only, no key)

`sportsdataverse.tennis` — 15 endpoints.

> **Note:** Runtime only: each call sends GET requests to the JSON routes behind wtatennis.com. They are undocumented and the site's terms do not allow bulk collection, so sdv-py publishes no data from them and ships no bulk tooling. Requests from one process are spaced at least half a second apart. No key.

> **Note:** The API sends at most 100 rows a page. `wta_rankings`, `wta_players`, `wta_player_matches` and `wta_tournaments` read every page unless `page` is given.

> **Note:** Player and tournament ids are the WTA's own, not ESPN's. Match statistics are totals by set; the API has no point-by-point record.

**See also** (this API family):

- [WTA](https://www.wtatennis.com/) — rankings, players, scores and draws
- [espn_tennis_scoreboard](https://py.sportsdataverse.org/docs/tennis/) — ESPN's ATP and WTA scoreboards

## wta_rankings

Singles or doubles rankings, current or on a past date.

**Endpoint URL:** `GET https://api.wtatennis.com/tennis/players/ranked`

**Valid URL:** [https://api.wtatennis.com/tennis/players/ranked?type=rankSingles&metric=SINGLES&page=0&pageSize=100](https://api.wtatennis.com/tennis/players/ranked?type=rankSingles&metric=SINGLES&page=0&pageSize=100)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `discipline` | `discipline` |  |  | `Y` | ``singles`` or ``doubles``. |
| `at` | `date` |  |  | `Y` | Ranking date as YYYY-MM-DD: the list in force that day. Omitted, the current list. |
| `page` | `page` |  |  | `Y` | One page of 100 rows, from 0; omitted, every page. |

### Returns {#wta_rankings-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `rank` | Int64 | Position in the ranking. |
| `player_id` | Int64 | The player's WTA id, the same in every wta function. |
| `player` | String | Full name of the player. |
| `player_country` | String | Player's country as a three-letter code. |
| `birth_date` | Date | Player's date of birth. |
| `points` | Int64 | Ranking points behind the position. |
| `tournaments_played` | Int64 | Tournaments counted in the ranking. |
| `movement` | Int64 | Places gained since the previous list; negative is places lost. |
| `ranked_at` | Date | Date of the ranking list. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#wta_rankings-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such player (HTTP 404). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An unknown `discipline`, a request of more than 60 pages, or an argument the API rejected (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit, a server error, or an answer that is not JSON. |

### Example {#wta_rankings-example}

```python
wta_rankings(page=0)
```

## wta_players

Find players by name.

**Endpoint URL:** `GET https://api.wtatennis.com/tennis/players`

**Valid URL:** [https://api.wtatennis.com/tennis/players?name=swiatek&pageSize=100](https://api.wtatennis.com/tennis/players?name=swiatek&pageSize=100)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `name` | `name` |  | `Y` |  | Part of a player's name. |
| `page` | `page` |  |  | `Y` | One page of 100 rows, from 0; omitted, every page. |

### Returns {#wta_players-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | The player's WTA id, the same in every wta function. |
| `player` | String | Full name of the player. |
| `first_name` | String | First name of the player. |
| `last_name` | String | Last name of the player. |
| `country` | String | Player's country as a three-letter code. |
| `birth_date` | Date | Player's date of birth. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#wta_players-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such player (HTTP 404). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An unknown `discipline`, a request of more than 60 pages, or an argument the API rejected (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit, a server error, or an answer that is not JSON. |

### Example {#wta_players-example}

```python
wta_players(name='swiatek')
```

## wta_player

One player: name, country and birth date.

**Endpoint URL:** `GET https://api.wtatennis.com/tennis/players/{player_id}`

**Valid URL:** [https://api.wtatennis.com/tennis/players/324166](https://api.wtatennis.com/tennis/players/324166)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `player_id` | `player_id` |  | `Y` |  | WTA player id, from ``wta_players`` or ``wta_rankings``. |

### Returns {#wta_player-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | The player's WTA id, the same in every wta function. |
| `player` | String | Full name of the player. |
| `first_name` | String | First name of the player. |
| `last_name` | String | Last name of the player. |
| `country` | String | Player's country as a three-letter code. |
| `birth_date` | Date | Player's date of birth. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#wta_player-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such player (HTTP 404). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An unknown `discipline`, a request of more than 60 pages, or an argument the API rejected (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit, a server error, or an answer that is not JSON. |

### Example {#wta_player-example}

```python
wta_player(player_id=324166)
```

## wta_player_matches

A player's matches, latest first: opponent, round, score, result, points and prize money.

**Endpoint URL:** `GET https://api.wtatennis.com/tennis/players/{player_id}/matches`

**Valid URL:** [https://api.wtatennis.com/tennis/players/324166/matches?type=S&year=2026&pageSize=100](https://api.wtatennis.com/tennis/players/324166/matches?type=S&year=2026&pageSize=100)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `player_id` | `player_id` |  | `Y` |  | WTA player id, from ``wta_players`` or ``wta_rankings``. |
| `year` | `year` |  |  | `Y` | Year; omitted, the whole career. |
| `discipline` | `discipline` |  |  | `Y` | ``singles`` or ``doubles``. |
| `page` | `page` |  |  | `Y` | One page of 100 rows, from 0; omitted, every page. |

### Returns {#wta_player_matches-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `tournament_id` | Int64 | WTA tournament id, the same in every year. |
| `year` | Int64 | Year of the edition. |
| `tournament` | String | Tournament name as the WTA registers it, often the city. |
| `level` | String | Tournament level as the WTA codes it, such as GS for a Grand Slam. |
| `start_date` | Date | First day of the tournament, not of the match. |
| `city` | String | City the tournament is played in. |
| `country` | String | Country the tournament is played in. |
| `surface` | String | Playing surface in capitals, such as HARD. |
| `discipline` | String | singles or doubles. |
| `draw` | String | main or qualifying. |
| `round` | String | Round as the WTA writes it, such as R32, Q or F. |
| `round_number` | Int64 | Order of the round within the draw, from 1. |
| `player_id` | Int64 | The player's WTA id, the same in every wta function. |
| `player` | String | Full name of the player. |
| `player_country` | String | Player's country as a three-letter code. |
| `partner_id` | Int64 | WTA player id of the player's partner; missing in singles. |
| `partner` | String | Full name of the player's partner; missing in singles. |
| `partner_country` | String | Partner's country as a three-letter code. |
| `opponent_id` | Int64 | WTA player id of the opponent; missing for a bye. |
| `opponent` | String | Full name of the opponent; missing for a bye. |
| `opponent_country` | String | Opponent's country as a three-letter code. |
| `opponent_partner_id` | Int64 | WTA player id of the opponent's partner; missing in singles. |
| `opponent_partner` | String | Full name of the opponent's partner; missing in singles. |
| `opponent_partner_country` | String | Country of the opponent's partner as a three-letter code. |
| `player_rank` | Int64 | Player's ranking at the time; missing when the WTA has none. |
| `opponent_rank` | Int64 | Opponent's ranking at the time; missing when the WTA has none. |
| `player_seed` | Int64 | Player's seed; missing when unseeded. |
| `opponent_seed` | Int64 | Opponent's seed; missing when unseeded. |
| `player_entry` | String | How the player entered, as the WTA codes it (Q qualifier, W wild card, L lucky loser); missing for a direct entry. |
| `opponent_entry` | String | How the opponent entered, as the WTA codes it (Q qualifier, W wild card, L lucky loser); missing for a direct entry. |
| `won` | Boolean | True when the player won the match. |
| `outcome` | String | How the match ended: completed, retired, walkover or bye. |
| `score` | String | Score by set, winner first. |
| `ranking_points` | Float64 | Ranking points the player earned at the tournament. |
| `prize_money` | Float64 | Prize money the player earned at the tournament, in US dollars. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#wta_player_matches-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such player (HTTP 404). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An unknown `discipline`, a request of more than 60 pages, or an argument the API rejected (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit, a server error, or an answer that is not JSON. |

### Example {#wta_player_matches-example}

```python
wta_player_matches(player_id=324166, year=2026)
```

## wta_player_season

A player's season totals and percentages on serve and return.

**Endpoint URL:** `GET https://api.wtatennis.com/tennis/players/{player_id}/year/{year}`

**Valid URL:** [https://api.wtatennis.com/tennis/players/324166/year/2026](https://api.wtatennis.com/tennis/players/324166/year/2026)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `player_id` | `player_id` |  | `Y` |  | WTA player id, from ``wta_players`` or ``wta_rankings``. |
| `year` | `year` |  | `Y` |  | Season (YYYY). |

### Returns {#wta_player_season-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | The player's WTA id, the same in every wta function. |
| `year` | Int64 | Season (YYYY) the row covers. |
| `first_name` | String | First name of the player. |
| `last_name` | String | Last name of the player. |
| `country` | String | Player's country as a three-letter code. |
| `level` | String | Tournament level the row covers, as coded by the WTA (TOUR for tour matches). |
| `surface` | String | Surface the row covers; All for every surface. |
| `matches` | Int64 | Matches with statistics behind the row. |
| `current_rank` | Int64 | Singles ranking now; missing when unranked. |
| `year_end_rank` | Int64 | Singles ranking at the end of the season; missing when unranked. |
| `aces` | Int64 | Aces served in the season. |
| `double_faults` | Int64 | Double faults in the season. |
| `first_serve_pct` | Float64 | First serves in, percent. |
| `first_serve_points_won` | Int64 | Points won on first serve. |
| `first_serve_points_played` | Int64 | Points played on first serve. |
| `first_serve_points_won_pct` | Float64 | First-serve points won, percent. |
| `second_serve_points_won` | Int64 | Points won on second serve. |
| `second_serve_points_played` | Int64 | Points played on second serve. |
| `second_serve_points_won_pct` | Float64 | Second-serve points won, percent. |
| `service_points_won_pct` | Float64 | Service points won, percent. |
| `service_games_played` | Int64 | Service games played. |
| `service_games_won_pct` | Float64 | Service games won, percent. |
| `break_points_faced` | Int64 | Break points faced on serve. |
| `break_points_lost` | Int64 | Break points lost on serve. |
| `break_points_saved_pct` | Float64 | Break points saved, percent. |
| `first_return_points_won` | Int64 | Points won against the opponent's first serve. |
| `first_return_points_played` | Int64 | Points played against the opponent's first serve. |
| `first_return_points_won_pct` | Float64 | Points won against the opponent's first serve, percent. |
| `second_return_points_won` | Int64 | Points won against the opponent's second serve. |
| `second_return_points_played` | Int64 | Points played against the opponent's second serve. |
| `second_return_points_won_pct` | Float64 | Points won against the opponent's second serve, percent. |
| `return_points_won_pct` | Float64 | Return points won, percent. |
| `return_games_played` | Int64 | Return games the player played. |
| `return_games_won_pct` | Float64 | Return games won, percent. |
| `break_point_chances` | Int64 | Break points played on the opponent's serve. |
| `break_points_converted` | Int64 | Break points won on the opponent's serve. |
| `break_points_converted_pct` | Float64 | Break points won on the opponent's serve, percent. |
| `total_points_won_pct` | Float64 | All points won, percent. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#wta_player_season-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such player (HTTP 404). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An unknown `discipline`, a request of more than 60 pages, or an argument the API rejected (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit, a server error, or an answer that is not JSON. |

### Example {#wta_player_season-example}

```python
wta_player_season(player_id=324166, year=2026)
```

## wta_player_ranking_history

A player's singles, doubles and race rankings week by week.

**Endpoint URL:** `GET https://api.wtatennis.com/tennis/players/{player_id}/ranking`

**Valid URL:** [https://api.wtatennis.com/tennis/players/324166/ranking](https://api.wtatennis.com/tennis/players/324166/ranking)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `player_id` | `player_id` |  | `Y` |  | WTA player id, from ``wta_players`` or ``wta_rankings``. |

### Returns {#wta_player_ranking_history-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | The player's WTA id, the same in every wta function. |
| `player` | String | Full name of the player. |
| `ranked_at` | Date | Date of the ranking list. |
| `singles_rank` | Int64 | Singles ranking; missing when unranked. |
| `doubles_rank` | Int64 | Doubles ranking; missing when unranked. |
| `race_singles_rank` | Int64 | Position in the singles race to the WTA Finals; missing when unranked. |
| `race_doubles_rank` | Int64 | Position in the doubles race to the WTA Finals; missing when unranked. |
| `year_end` | Boolean | True for the last list of a year. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#wta_player_ranking_history-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such player (HTTP 404). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An unknown `discipline`, a request of more than 60 pages, or an argument the API rejected (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit, a server error, or an answer that is not JSON. |

### Example {#wta_player_ranking_history-example}

```python
wta_player_ranking_history(player_id=324166)
```

## wta_head_to_head

Every match two players have played against each other.

**Endpoint URL:** `GET https://api.wtatennis.com/tennis/players/{player_id}/headtohead/{opponent_id}`

**Valid URL:** [https://api.wtatennis.com/tennis/players/324166/headtohead/320760](https://api.wtatennis.com/tennis/players/324166/headtohead/320760)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `player_id` | `player_id` |  | `Y` |  | WTA player id, from ``wta_players`` or ``wta_rankings``. |
| `opponent_id` | `opponent_id` |  | `Y` |  | The other player's WTA id. |

### Returns {#wta_head_to_head-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `tournament_id` | Int64 | WTA tournament id, the same in every year. |
| `year` | Int64 | Year of the edition. |
| `tournament` | String | Tournament name as the WTA registers it, often the city. |
| `level` | String | Tournament level as the WTA codes it, such as GS for a Grand Slam. |
| `start_date` | Date | First day of the tournament, not of the match. |
| `city` | String | City the tournament is played in. |
| `country` | String | Country the tournament is played in. |
| `surface` | String | Playing surface in capitals, such as HARD. |
| `discipline` | String | singles or doubles. |
| `draw` | String | main or qualifying. |
| `round` | String | Round as the WTA writes it, such as R32, Q or F. |
| `round_number` | Int64 | Order of the round within the draw, from 1. |
| `player_id` | Int64 | The player's WTA id, the same in every wta function. |
| `player` | String | Full name of the player. |
| `player_country` | String | Player's country as a three-letter code. |
| `partner_id` | Int64 | WTA player id of the player's partner; missing in singles. |
| `partner` | String | Full name of the player's partner; missing in singles. |
| `partner_country` | String | Partner's country as a three-letter code. |
| `opponent_id` | Int64 | WTA player id of the opponent; missing for a bye. |
| `opponent` | String | Full name of the opponent; missing for a bye. |
| `opponent_country` | String | Opponent's country as a three-letter code. |
| `opponent_partner_id` | Int64 | WTA player id of the opponent's partner; missing in singles. |
| `opponent_partner` | String | Full name of the opponent's partner; missing in singles. |
| `opponent_partner_country` | String | Country of the opponent's partner as a three-letter code. |
| `player_rank` | Int64 | Player's ranking at the time; missing when the WTA has none. |
| `opponent_rank` | Int64 | Opponent's ranking at the time; missing when the WTA has none. |
| `player_seed` | Int64 | Player's seed; missing when unseeded. |
| `opponent_seed` | Int64 | Opponent's seed; missing when unseeded. |
| `player_entry` | String | How the player entered, as the WTA codes it (Q qualifier, W wild card, L lucky loser); missing for a direct entry. |
| `opponent_entry` | String | How the opponent entered, as the WTA codes it (Q qualifier, W wild card, L lucky loser); missing for a direct entry. |
| `won` | Boolean | True when the player won the match. |
| `outcome` | String | How the match ended: completed, retired, walkover or bye. |
| `score` | String | Score by set, winner first. |
| `ranking_points` | Float64 | Ranking points the player earned at the tournament. |
| `prize_money` | Float64 | Prize money the player earned at the tournament, in US dollars. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#wta_head_to_head-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such player (HTTP 404). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An unknown `discipline`, a request of more than 60 pages, or an argument the API rejected (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit, a server error, or an answer that is not JSON. |

### Example {#wta_head_to_head-example}

```python
wta_head_to_head(opponent_id=320760, player_id=324166)
```

## wta_tournaments

The calendar between two dates: level, surface, city, draw sizes, prize money and champions.

**Endpoint URL:** `GET https://api.wtatennis.com/tennis/tournaments/`

**Valid URL:** [https://api.wtatennis.com/tennis/tournaments/?from=2026-06-01&to=2026-07-31&pageSize=100](https://api.wtatennis.com/tennis/tournaments/?from=2026-06-01&to=2026-07-31&pageSize=100)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `from` | `from_date` |  | `Y` |  | First day as YYYY-MM-DD. |
| `to` | `to_date` |  | `Y` |  | Last day as YYYY-MM-DD. |
| `page` | `page` |  |  | `Y` | One page of 100 rows, from 0; omitted, every page. |

### Returns {#wta_tournaments-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `tournament_id` | Int64 | WTA tournament id, the same in every year. |
| `year` | Int64 | Year of the edition. |
| `tournament` | String | Tournament name as the WTA registers it, often the city. |
| `title` | String | Full title of the edition with its sponsor. |
| `level` | String | Tournament level, such as Grand Slam, WTA 1000 or ITF. |
| `start_date` | Date | First day of the tournament. |
| `end_date` | Date | Last day of the tournament. |
| `city` | String | City the tournament is played in. |
| `country` | String | Country the tournament is played in. |
| `surface` | String | Playing surface, such as Hard, Clay or Grass. |
| `indoor` | Boolean | True when played indoors. |
| `singles_draw_size` | Int64 | Players in the singles main draw. |
| `doubles_draw_size` | Int64 | Teams in the doubles main draw. |
| `prize_money` | Int64 | Total prize money in prize_money_currency. |
| `prize_money_currency` | String | Currency of the prize money as a three-letter code. |
| `status` | String | Where the edition stands, such as past or future. |
| `singles_champion_id` | Int64 | WTA player id of the singles champion; missing until the final is played. |
| `singles_champion` | String | Name of the singles champion; missing until the final is played. |
| `doubles_champions` | String | Names of the doubles champions, joined by a slash. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#wta_tournaments-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such player (HTTP 404). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An unknown `discipline`, a request of more than 60 pages, or an argument the API rejected (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit, a server error, or an answer that is not JSON. |

### Example {#wta_tournaments-example}

```python
wta_tournaments(from_date='2026-06-01', to_date='2026-07-31')
```

## wta_tournament

One edition of a tournament.

**Endpoint URL:** `GET https://api.wtatennis.com/tennis/tournaments/{tournament_id}/{year}`

**Valid URL:** [https://api.wtatennis.com/tennis/tournaments/901/2026](https://api.wtatennis.com/tennis/tournaments/901/2026)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `tournament_id` | `tournament_id` |  | `Y` |  | WTA tournament id, from ``wta_tournaments`` (901 is the Australian Open); the same in every year. |
| `year` | `year` |  | `Y` |  | Year of the edition. |

### Returns {#wta_tournament-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `tournament_id` | Int64 | WTA tournament id, the same in every year. |
| `year` | Int64 | Year of the edition. |
| `tournament` | String | Tournament name as the WTA registers it, often the city. |
| `title` | String | Full title of the edition with its sponsor. |
| `level` | String | Tournament level, such as Grand Slam, WTA 1000 or ITF. |
| `start_date` | Date | First day of the tournament. |
| `end_date` | Date | Last day of the tournament. |
| `city` | String | City the tournament is played in. |
| `country` | String | Country the tournament is played in. |
| `surface` | String | Playing surface, such as Hard, Clay or Grass. |
| `indoor` | Boolean | True when played indoors. |
| `singles_draw_size` | Int64 | Players in the singles main draw. |
| `doubles_draw_size` | Int64 | Teams in the doubles main draw. |
| `prize_money` | Int64 | Total prize money in prize_money_currency. |
| `prize_money_currency` | String | Currency of the prize money as a three-letter code. |
| `status` | String | Where the edition stands, such as past or future. |
| `singles_champion_id` | Int64 | WTA player id of the singles champion; missing until the final is played. |
| `singles_champion` | String | Name of the singles champion; missing until the final is played. |
| `doubles_champions` | String | Names of the doubles champions, joined by a slash. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#wta_tournament-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such player (HTTP 404). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An unknown `discipline`, a request of more than 60 pages, or an argument the API rejected (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit, a server error, or an answer that is not JSON. |

### Example {#wta_tournament-example}

```python
wta_tournament(tournament_id=901, year=2026)
```

## wta_tournament_matches

Every match of an edition (larger tour events from 2016, Grand Slams from 2025, no rows before): players, seeds, set scores, court, start time, duration and winner.

**Endpoint URL:** `GET https://api.wtatennis.com/tennis/tournaments/{tournament_id}/{year}/matches`

**Valid URL:** [https://api.wtatennis.com/tennis/tournaments/901/2026/matches](https://api.wtatennis.com/tennis/tournaments/901/2026/matches)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `tournament_id` | `tournament_id` |  | `Y` |  | WTA tournament id, from ``wta_tournaments`` (901 is the Australian Open); the same in every year. |
| `year` | `year` |  | `Y` |  | Year of the edition. |

### Returns {#wta_tournament_matches-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `tournament_id` | Int64 | WTA tournament id, the same in every year. |
| `year` | Int64 | Year of the edition. |
| `tournament` | String | Tournament name as the WTA registers it, often the city. |
| `level` | String | Tournament level, such as Grand Slam or WTA 1000. |
| `surface` | String | Playing surface, such as Hard, Clay or Grass. |
| `match_id` | String | Match id within the edition, such as LS122. |
| `discipline` | String | singles or doubles. |
| `draw` | String | main or qualifying. |
| `round` | String | Round: a number from 1, then Q quarterfinal, S semifinal, F final; missing where the WTA has none. |
| `state` | String | State of the match as the WTA codes it; F is finished. |
| `start_time` | Datetime | Start time of the match (UTC). |
| `duration` | String | Playing time as HH:MM:SS. |
| `court` | String | Court the match is played on. |
| `player_a_id` | Int64 | WTA player id of the player on side a. |
| `player_a` | String | Name of the player on side a. |
| `player_a_country` | String | Country of the player on side a as a three-letter code. |
| `partner_a_id` | Int64 | WTA player id of the second player on side a; missing in singles. |
| `partner_a` | String | Name of the second player on side a; missing in singles. |
| `partner_a_country` | String | Country of the second player on side a as a three-letter code. |
| `seed_a` | Int64 | Seed of side a; missing when unseeded. |
| `entry_a` | String | How side a entered, as the WTA codes it, such as Q, Wc or Ll; missing for a direct entry. |
| `player_b_id` | Int64 | WTA player id of the player on side b. |
| `player_b` | String | Name of the player on side b. |
| `player_b_country` | String | Country of the player on side b as a three-letter code. |
| `partner_b_id` | Int64 | WTA player id of the second player on side b; missing in singles. |
| `partner_b` | String | Name of the second player on side b; missing in singles. |
| `partner_b_country` | String | Country of the second player on side b as a three-letter code. |
| `seed_b` | Int64 | Seed of side b; missing when unseeded. |
| `entry_b` | String | How side b entered, as the WTA codes it, such as Q, Wc or Ll; missing for a direct entry. |
| `winner` | String | Side that won, a or b; missing until the match ends. |
| `outcome` | String | How the match ended: completed, retired or walkover. |
| `score` | String | Score by set, winner first. |
| `sets_played` | Int64 | Sets played in the match. |
| `set1_a` | Int64 | Games side a won in set 1; missing when the set was not played. |
| `set1_b` | Int64 | Games side b won in set 1; missing when the set was not played. |
| `set1_tiebreak` | Int64 | Tiebreak points of the side that lost set 1; missing without a tiebreak. |
| `set2_a` | Int64 | Games side a won in set 2; missing when the set was not played. |
| `set2_b` | Int64 | Games side b won in set 2; missing when the set was not played. |
| `set2_tiebreak` | Int64 | Tiebreak points of the side that lost set 2; missing without a tiebreak. |
| `set3_a` | Int64 | Games side a won in set 3; missing when the set was not played. |
| `set3_b` | Int64 | Games side b won in set 3; missing when the set was not played. |
| `set3_tiebreak` | Int64 | Tiebreak points of the side that lost set 3; missing without a tiebreak. |
| `point_a` | String | Points of side a in the current game; missing after the match. |
| `point_b` | String | Points of side b in the current game; missing after the match. |
| `serving` | String | Side that is serving, as the WTA codes it; missing after the match. |
| `last_updated` | Datetime | Time of the last update of the score (UTC). |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#wta_tournament_matches-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such player (HTTP 404). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An unknown `discipline`, a request of more than 60 pages, or an argument the API rejected (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit, a server error, or an answer that is not JSON. |

### Example {#wta_tournament_matches-example}

```python
wta_tournament_matches(tournament_id=901, year=2026)
```

## wta_match_score

One match's score and state.

**Endpoint URL:** `GET https://api.wtatennis.com/tennis/tournaments/{tournament_id}/{year}/matches/{match_id}/score`

**Valid URL:** [https://api.wtatennis.com/tennis/tournaments/1020/2026/matches/LS122/score](https://api.wtatennis.com/tennis/tournaments/1020/2026/matches/LS122/score)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `tournament_id` | `tournament_id` |  | `Y` |  | WTA tournament id, from ``wta_tournaments`` (901 is the Australian Open); the same in every year. |
| `year` | `year` |  | `Y` |  | Year of the edition. |
| `match_id` | `match_id` |  | `Y` |  | Match id, from ``wta_tournament_matches``, such as ``LS122``. |

### Returns {#wta_match_score-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `tournament_id` | Int64 | WTA tournament id, the same in every year. |
| `year` | Int64 | Year of the edition. |
| `tournament` | String | Tournament name as the WTA registers it, often the city. |
| `level` | String | Tournament level, such as Grand Slam or WTA 1000. |
| `surface` | String | Playing surface, such as Hard, Clay or Grass. |
| `match_id` | String | Match id within the edition, such as LS122. |
| `discipline` | String | singles or doubles. |
| `draw` | String | main or qualifying. |
| `round` | String | Round: a number from 1, then Q quarterfinal, S semifinal, F final; missing where the WTA has none. |
| `state` | String | State of the match as the WTA codes it; F is finished. |
| `start_time` | Datetime | Start time of the match (UTC). |
| `duration` | String | Playing time as HH:MM:SS. |
| `court` | String | Court the match is played on. |
| `player_a_id` | Int64 | WTA player id of the player on side a. |
| `player_a` | String | Name of the player on side a. |
| `player_a_country` | String | Country of the player on side a as a three-letter code. |
| `partner_a_id` | Int64 | WTA player id of the second player on side a; missing in singles. |
| `partner_a` | String | Name of the second player on side a; missing in singles. |
| `partner_a_country` | String | Country of the second player on side a as a three-letter code. |
| `seed_a` | Int64 | Seed of side a; missing when unseeded. |
| `entry_a` | String | How side a entered, as the WTA codes it, such as Q, Wc or Ll; missing for a direct entry. |
| `player_b_id` | Int64 | WTA player id of the player on side b. |
| `player_b` | String | Name of the player on side b. |
| `player_b_country` | String | Country of the player on side b as a three-letter code. |
| `partner_b_id` | Int64 | WTA player id of the second player on side b; missing in singles. |
| `partner_b` | String | Name of the second player on side b; missing in singles. |
| `partner_b_country` | String | Country of the second player on side b as a three-letter code. |
| `seed_b` | Int64 | Seed of side b; missing when unseeded. |
| `entry_b` | String | How side b entered, as the WTA codes it, such as Q, Wc or Ll; missing for a direct entry. |
| `winner` | String | Side that won, a or b; missing until the match ends. |
| `outcome` | String | How the match ended: completed, retired or walkover. |
| `score` | String | Score by set, winner first. |
| `sets_played` | Int64 | Sets played in the match. |
| `set1_a` | Int64 | Games side a won in set 1; missing when the set was not played. |
| `set1_b` | Int64 | Games side b won in set 1; missing when the set was not played. |
| `set1_tiebreak` | Int64 | Tiebreak points of the side that lost set 1; missing without a tiebreak. |
| `set2_a` | Int64 | Games side a won in set 2; missing when the set was not played. |
| `set2_b` | Int64 | Games side b won in set 2; missing when the set was not played. |
| `set2_tiebreak` | Int64 | Tiebreak points of the side that lost set 2; missing without a tiebreak. |
| `set3_a` | Int64 | Games side a won in set 3; missing when the set was not played. |
| `set3_b` | Int64 | Games side b won in set 3; missing when the set was not played. |
| `set3_tiebreak` | Int64 | Tiebreak points of the side that lost set 3; missing without a tiebreak. |
| `point_a` | String | Points of side a in the current game; missing after the match. |
| `point_b` | String | Points of side b in the current game; missing after the match. |
| `serving` | String | Side that is serving, as the WTA codes it; missing after the match. |
| `last_updated` | Datetime | Time of the last update of the score (UTC). |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#wta_match_score-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such player (HTTP 404). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An unknown `discipline`, a request of more than 60 pages, or an argument the API rejected (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit, a server error, or an answer that is not JSON. |

### Example {#wta_match_score-example}

```python
wta_match_score(match_id='LS122', tournament_id=1020, year=2026)
```

## wta_match_stats

One match's serve, return and break-point statistics, one row per side and set.

**Endpoint URL:** `GET https://api.wtatennis.com/tennis/tournaments/{tournament_id}/{year}/matches/{match_id}/stats`

**Valid URL:** [https://api.wtatennis.com/tennis/tournaments/1020/2026/matches/LS122/stats](https://api.wtatennis.com/tennis/tournaments/1020/2026/matches/LS122/stats)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `tournament_id` | `tournament_id` |  | `Y` |  | WTA tournament id, from ``wta_tournaments`` (901 is the Australian Open); the same in every year. |
| `year` | `year` |  | `Y` |  | Year of the edition. |
| `match_id` | `match_id` |  | `Y` |  | Match id, from ``wta_tournament_matches``, such as ``LS122``. |

### Returns {#wta_match_stats-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `tournament_id` | Int64 | WTA tournament id, the same in every year. |
| `year` | Int64 | Year of the edition. |
| `match_id` | String | Match id within the edition, such as LS122. |
| `set_number` | Int64 | Set the row covers; 0 is the whole match. |
| `side` | String | Side of the match, a or b, as in wta_tournament_matches. |
| `aces` | Int64 | Aces served by the side. |
| `second_serve_aces` | Int64 | Aces on a second serve. |
| `double_faults` | Int64 | Double faults by the side. |
| `first_serve_points_won` | Int64 | Points won on first serve. |
| `first_serve_points_played` | Int64 | Points played on first serve. |
| `service_points_won` | Int64 | Points won on serve. |
| `service_points_played` | Int64 | Points played on serve. |
| `service_games_played` | Int64 | Service games played. |
| `break_points_converted` | Int64 | Break points won on the opponent's serve. |
| `break_point_chances` | Int64 | Break points played on the opponent's serve. |
| `total_points_won` | Int64 | Points won, serving and returning. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#wta_match_stats-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such player (HTTP 404). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An unknown `discipline`, a request of more than 60 pages, or an argument the API rejected (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit, a server error, or an answer that is not JSON. |

### Example {#wta_match_stats-example}

```python
wta_match_stats(match_id='LS122', tournament_id=1020, year=2026)
```

## wta_tournament_players

The entrants of each event of an edition with seed, entry and how they finished.

**Endpoint URL:** `GET https://api.wtatennis.com/tennis/tournaments/{tournament_id}/{year}/players`

**Valid URL:** [https://api.wtatennis.com/tennis/tournaments/1020/2026/players](https://api.wtatennis.com/tennis/tournaments/1020/2026/players)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `tournament_id` | `tournament_id` |  | `Y` |  | WTA tournament id, from ``wta_tournaments`` (901 is the Australian Open); the same in every year. |
| `year` | `year` |  | `Y` |  | Year of the edition. |

### Returns {#wta_tournament_players-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `tournament_id` | Int64 | WTA tournament id, the same in every year. |
| `year` | Int64 | Year of the edition. |
| `event` | String | Event code: LS singles, RS singles qualifying, LD doubles, RD doubles qualifying. |
| `player_id` | Int64 | The player's WTA id, the same in every wta function. |
| `player` | String | Full name of the player. |
| `player_country` | String | Player's country as a three-letter code. |
| `partner_id` | Int64 | WTA player id of the player's partner; missing in singles. |
| `partner` | String | Full name of the player's partner; missing in singles. |
| `partner_country` | String | Partner's country as a three-letter code. |
| `seed` | Int64 | Seed in the event; missing when unseeded. |
| `entry` | String | How the entry was made: WC wild card, Q qualifier, LL lucky loser, ALT alternate; missing for a direct entry. |
| `eliminated` | Boolean | True once the entry has lost. |
| `champion` | Boolean | True for the winner of the event. |
| `runner_up` | Boolean | True for the losing finalist. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#wta_tournament_players-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such player (HTTP 404). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An unknown `discipline`, a request of more than 60 pages, or an argument the API rejected (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit, a server error, or an answer that is not JSON. |

### Example {#wta_tournament_players-example}

```python
wta_tournament_players(tournament_id=1020, year=2026)
```

## wta_tournament_draw

The draw of each event of an edition, one row per line of the draw; a joint event can list the men's draws too.

**Endpoint URL:** `GET https://api.wtatennis.com/tennis/tournaments/{tournament_id}/{year}/draw`

**Valid URL:** [https://api.wtatennis.com/tennis/tournaments/1020/2026/draw](https://api.wtatennis.com/tennis/tournaments/1020/2026/draw)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `tournament_id` | `tournament_id` |  | `Y` |  | WTA tournament id, from ``wta_tournaments`` (901 is the Australian Open); the same in every year. |
| `year` | `year` |  | `Y` |  | Year of the edition. |

### Returns {#wta_tournament_draw-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `tournament_id` | Int64 | WTA tournament id, the same in every year. |
| `year` | Int64 | Year of the edition. |
| `event` | String | Event code: LS singles, RS singles qualifying, LD doubles, RD doubles qualifying. A joint event adds the men's: MS, QS, MD. |
| `event_name` | String | Name of the event, such as Women's Singles. |
| `position` | Int64 | Line of the draw, from the top; lines 1 and 2 meet in the first round. |
| `player_id` | Int64 | The player's WTA id, the same in every wta function. |
| `player` | String | Full name of the player. |
| `player_country` | String | Player's country as a three-letter code. |
| `player_code` | String | Letter-and-number id of a player with no WTA id, such as the ATP id in the men's draws of a joint event. |
| `partner_id` | Int64 | WTA player id of the player's partner; missing in singles. |
| `partner` | String | Full name of the player's partner; missing in singles. |
| `partner_country` | String | Partner's country as a three-letter code. |
| `partner_code` | String | Letter-and-number id of a partner with no WTA id, such as the ATP id in the men's draws of a joint event. |
| `seed` | Int64 | Seed in the event; missing when unseeded. |
| `rank` | Int64 | Ranking the entry was made with; missing when unranked. |
| `entry` | String | How the entry was made: WC wild card, Q qualifier, LL lucky loser, ALT alternate; missing for a direct entry. |
| `bye` | Boolean | True for a line that is a bye. |
| `group` | String | Group of a round-robin event; missing in a knockout draw. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#wta_tournament_draw-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such player (HTTP 404). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An unknown `discipline`, a request of more than 60 pages, or an argument the API rejected (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit, a server error, or an answer that is not JSON. |

### Example {#wta_tournament_draw-example}

```python
wta_tournament_draw(tournament_id=1020, year=2026)
```

## wta_live_matches

The matches in play or just finished at every tournament.

**Endpoint URL:** `GET https://api.wtatennis.com/tennis/matches/global`

**Valid URL:** [https://api.wtatennis.com/tennis/matches/global](https://api.wtatennis.com/tennis/matches/global)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|

### Returns {#wta_live_matches-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `tournament_id` | Int64 | WTA tournament id, the same in every year. |
| `year` | Int64 | Year of the edition. |
| `tournament` | String | Tournament name as the WTA registers it, often the city. |
| `level` | String | Tournament level, such as Grand Slam or WTA 1000. |
| `surface` | String | Playing surface, such as Hard, Clay or Grass. |
| `match_id` | String | Match id within the edition, such as LS122. |
| `discipline` | String | singles or doubles. |
| `draw` | String | main or qualifying. |
| `round` | String | Round: a number from 1, then Q quarterfinal, S semifinal, F final; missing where the WTA has none. |
| `state` | String | State of the match as the WTA codes it; F is finished. |
| `start_time` | Datetime | Start time of the match (UTC). |
| `duration` | String | Playing time as HH:MM:SS. |
| `court` | String | Court the match is played on. |
| `player_a_id` | Int64 | WTA player id of the player on side a. |
| `player_a` | String | Name of the player on side a. |
| `player_a_country` | String | Country of the player on side a as a three-letter code. |
| `partner_a_id` | Int64 | WTA player id of the second player on side a; missing in singles. |
| `partner_a` | String | Name of the second player on side a; missing in singles. |
| `partner_a_country` | String | Country of the second player on side a as a three-letter code. |
| `seed_a` | Int64 | Seed of side a; missing when unseeded. |
| `entry_a` | String | How side a entered, as the WTA codes it, such as Q, Wc or Ll; missing for a direct entry. |
| `player_b_id` | Int64 | WTA player id of the player on side b. |
| `player_b` | String | Name of the player on side b. |
| `player_b_country` | String | Country of the player on side b as a three-letter code. |
| `partner_b_id` | Int64 | WTA player id of the second player on side b; missing in singles. |
| `partner_b` | String | Name of the second player on side b; missing in singles. |
| `partner_b_country` | String | Country of the second player on side b as a three-letter code. |
| `seed_b` | Int64 | Seed of side b; missing when unseeded. |
| `entry_b` | String | How side b entered, as the WTA codes it, such as Q, Wc or Ll; missing for a direct entry. |
| `winner` | String | Side that won, a or b; missing until the match ends. |
| `outcome` | String | How the match ended: completed, retired or walkover. |
| `score` | String | Score by set, winner first. |
| `sets_played` | Int64 | Sets played in the match. |
| `set1_a` | Int64 | Games side a won in set 1; missing when the set was not played. |
| `set1_b` | Int64 | Games side b won in set 1; missing when the set was not played. |
| `set1_tiebreak` | Int64 | Tiebreak points of the side that lost set 1; missing without a tiebreak. |
| `set2_a` | Int64 | Games side a won in set 2; missing when the set was not played. |
| `set2_b` | Int64 | Games side b won in set 2; missing when the set was not played. |
| `set2_tiebreak` | Int64 | Tiebreak points of the side that lost set 2; missing without a tiebreak. |
| `set3_a` | Int64 | Games side a won in set 3; missing when the set was not played. |
| `set3_b` | Int64 | Games side b won in set 3; missing when the set was not played. |
| `set3_tiebreak` | Int64 | Tiebreak points of the side that lost set 3; missing without a tiebreak. |
| `point_a` | String | Points of side a in the current game; missing after the match. |
| `point_b` | String | Points of side b in the current game; missing after the match. |
| `serving` | String | Side that is serving, as the WTA codes it; missing after the match. |
| `last_updated` | Datetime | Time of the last update of the score (UTC). |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#wta_live_matches-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. No such player (HTTP 404). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. An unknown `discipline`, a request of more than 60 pages, or an argument the API rejected (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a refusal, a rate limit, a server error, or an answer that is not JSON. |

### Example {#wta_live_matches-example}

```python
wta_live_matches()
```
