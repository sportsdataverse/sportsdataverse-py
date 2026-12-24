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

One tennis tournament's matches on one day -> one row per match

**Endpoint URL:** `GET https://graphite-secure.sports.yahoo.com/v1/query/shangrila/tennisMatchesByDate`

**Valid URL:** [https://graphite-secure.sports.yahoo.com/v1/query/shangrila/tennisMatchesByDate?tournamentId=65&season=2026&date=2026-07-01](https://graphite-secure.sports.yahoo.com/v1/query/shangrila/tennisMatchesByDate?tournamentId=65&season=2026&date=2026-07-01)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `tournamentId` | `tournament_id` |  |  | `Y` | Yahoo tournament id (e.g. ``65`` for Wimbledon), the ``tournament_id`` column of the match rows. Without it there are no matches. |
| `season` | `season` |  |  | `Y` | Season year (e.g. ``2026``). |
| `date` | `date` |  |  | `Y` | Day to read (``YYYY-MM-DD``). Without it there are no matches. |

### Returns {#yahoo_tennis_matches_by_date-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `tournament_id` | String | Yahoo tournament id, the same every season (e.g. "65", Wimbledon). |
| `tournament_name` | String | Tournament name, sponsor included (e.g. "Rolex Shanghai Masters"). |
| `tournament_status` | String | Status Yahoo gives the tournament (e.g. "FINAL"). |
| `tournament_start` | String | Start of the tournament as Yahoo sends it (ISO 8601, US Central offset). yahoo_tennis_tournaments_by_date does not send it: null there. |
| `tournament_end` | String | End of the tournament as Yahoo sends it (ISO 8601, US Central offset). Null from yahoo_tennis_tournaments_by_date. |
| `venue_city` | String | City of the tournament (e.g. "London"). Null from yahoo_tennis_tournaments_by_date. |
| `venue_state` | String | State of the tournament, where Yahoo names one. Null from yahoo_tennis_tournaments_by_date. |
| `venue_country` | String | Country of the tournament (e.g. "England"). Null from yahoo_tennis_tournaments_by_date. |
| `season` | Int64 | Season year (e.g. 2026). Null from yahoo_tennis_tournaments_by_date. |
| `level` | String | Tier Yahoo gives the tournament (e.g. "GRAND_SLAM"); null when it gives none, 2021 included. Null from yahoo_tennis_tournaments_by_date. |
| `event_id` | String | Yahoo id of the draw the match belongs to, in one season (e.g. "ten.e.1853"). |
| `event_name` | String | Draw the match belongs to (e.g. "Men's Singles", "Mixed Doubles"). Null from yahoo_tennis_tournaments_by_date; gender and match_type name the draw there. |
| `gender` | String | "MEN", "WOMEN" or "MIXED". |
| `match_type` | String | "SINGLES" or "DOUBLES". |
| `match_id` | String | Yahoo match id (e.g. "ten.g.15753055"); the game_id argument of yahoo_playbook_tennis_match. |
| `match_date` | String | Day of the match (YYYY-MM-DD). |
| `start_time` | String | Start of the match as Yahoo sends it (ISO 8601, US Central offset). |
| `match_status` | String | "FINAL", "FORFEITED" (a retirement, with the scores up to it, or a walkover, with none) or "CANCELLED" on past matches. A few 2021 "FINAL" matches have no set scores. |
| `round` | String | Round name (e.g. "Round of 128", "Quarterfinals", "Finals"). |
| `winner` | Int64 | Side that won: 1 for the player_1 columns, 2 for player_2. Null when nobody won. |
| `url` | String | The match on sports.yahoo.com; null for 2021. |
| `player_1_id` | String | Yahoo player id of the first side's player (the first of a doubles pair), e.g. "ten.p.1068". |
| `player_1_name` | String | Name of the first side's player (the first of a doubles pair). |
| `player_1_country` | String | Country of the first side's player; null when Yahoo names none. |
| `player_1_partner_id` | String | Yahoo player id of the first side's second player in doubles; null in singles. |
| `player_1_partner_name` | String | Name of the first side's second player in doubles; null in singles. |
| `player_1_partner_country` | String | Country of the first side's second player; null in singles, and when Yahoo names none. |
| `player_1_seed` | Int64 | Seed of the first side in this draw; null when unseeded. |
| `player_1_sets_won` | Int64 | Sets the first side won: Yahoo's own count, else counted from the set scores of a finished match. Null when there is neither. |
| `player_1_set_1` | Int64 | Games the first side won in set 1; null when the set was not played. |
| `player_1_set_2` | Int64 | Games the first side won in set 2; null when the set was not played. |
| `player_1_set_3` | Int64 | Games the first side won in set 3; null when the set was not played. |
| `player_1_set_4` | Int64 | Games the first side won in set 4; null when the set was not played. |
| `player_1_set_5` | Int64 | Games the first side won in set 5; null when the set was not played. |
| `player_1_set_1_tiebreak` | Int64 | Points the first side won in the set 1 tiebreak; null when the set had none. |
| `player_1_set_2_tiebreak` | Int64 | Points the first side won in the set 2 tiebreak; null when the set had none. |
| `player_1_set_3_tiebreak` | Int64 | Points the first side won in the set 3 tiebreak; null when the set had none. |
| `player_1_set_4_tiebreak` | Int64 | Points the first side won in the set 4 tiebreak; null when the set had none. |
| `player_1_set_5_tiebreak` | Int64 | Points the first side won in the set 5 tiebreak; null when the set had none. |
| `player_2_id` | String | Yahoo player id of the second side's player (the first of a doubles pair), e.g. "ten.p.1068". |
| `player_2_name` | String | Name of the second side's player (the first of a doubles pair). |
| `player_2_country` | String | Country of the second side's player; null when Yahoo names none. |
| `player_2_partner_id` | String | Yahoo player id of the second side's second player in doubles; null in singles. |
| `player_2_partner_name` | String | Name of the second side's second player in doubles; null in singles. |
| `player_2_partner_country` | String | Country of the second side's second player; null in singles, and when Yahoo names none. |
| `player_2_seed` | Int64 | Seed of the second side in this draw; null when unseeded. |
| `player_2_sets_won` | Int64 | Sets the second side won: Yahoo's own count, else counted from the set scores of a finished match. Null when there is neither. |
| `player_2_set_1` | Int64 | Games the second side won in set 1; null when the set was not played. |
| `player_2_set_2` | Int64 | Games the second side won in set 2; null when the set was not played. |
| `player_2_set_3` | Int64 | Games the second side won in set 3; null when the set was not played. |
| `player_2_set_4` | Int64 | Games the second side won in set 4; null when the set was not played. |
| `player_2_set_5` | Int64 | Games the second side won in set 5; null when the set was not played. |
| `player_2_set_1_tiebreak` | Int64 | Points the second side won in the set 1 tiebreak; null when the set had none. |
| `player_2_set_2_tiebreak` | Int64 | Points the second side won in the set 2 tiebreak; null when the set had none. |
| `player_2_set_3_tiebreak` | Int64 | Points the second side won in the set 3 tiebreak; null when the set had none. |
| `player_2_set_4_tiebreak` | Int64 | Points the second side won in the set 4 tiebreak; null when the set had none. |
| `player_2_set_5_tiebreak` | Int64 | Points the second side won in the set 5 tiebreak; null when the set had none. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#yahoo_tennis_matches_by_date-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#yahoo_tennis_matches_by_date-example}

```python
yahoo_tennis_matches_by_date(date='2026-07-01', season='2026', tournament_id='65')
```

## yahoo_tennis_tournament

One tennis tournament's draws, men's, women's and mixed -> one row per match

**Endpoint URL:** `GET https://graphite-secure.sports.yahoo.com/v1/query/shangrila/tennisTournament`

**Valid URL:** [https://graphite-secure.sports.yahoo.com/v1/query/shangrila/tennisTournament?tournamentId=65&season=2026](https://graphite-secure.sports.yahoo.com/v1/query/shangrila/tennisTournament?tournamentId=65&season=2026)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `tournamentId` | `tournament_id` |  |  | `Y` | Yahoo tournament id (e.g. ``65`` for Wimbledon), the ``tournament_id`` column of the match rows. |
| `season` | `season` |  |  | `Y` | Season year (e.g. ``2026``). Pass it: without one Yahoo picks an edition itself, not always the latest. Full Wimbledon draws were there from 2021, none for 2020 or before. |

### Returns {#yahoo_tennis_tournament-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `tournament_id` | String | Yahoo tournament id, the same every season (e.g. "65", Wimbledon). |
| `tournament_name` | String | Tournament name, sponsor included (e.g. "Rolex Shanghai Masters"). |
| `tournament_status` | String | Status Yahoo gives the tournament (e.g. "FINAL"). |
| `tournament_start` | String | Start of the tournament as Yahoo sends it (ISO 8601, US Central offset). yahoo_tennis_tournaments_by_date does not send it: null there. |
| `tournament_end` | String | End of the tournament as Yahoo sends it (ISO 8601, US Central offset). Null from yahoo_tennis_tournaments_by_date. |
| `venue_city` | String | City of the tournament (e.g. "London"). Null from yahoo_tennis_tournaments_by_date. |
| `venue_state` | String | State of the tournament, where Yahoo names one. Null from yahoo_tennis_tournaments_by_date. |
| `venue_country` | String | Country of the tournament (e.g. "England"). Null from yahoo_tennis_tournaments_by_date. |
| `season` | Int64 | Season year (e.g. 2026). Null from yahoo_tennis_tournaments_by_date. |
| `level` | String | Tier Yahoo gives the tournament (e.g. "GRAND_SLAM"); null when it gives none, 2021 included. Null from yahoo_tennis_tournaments_by_date. |
| `event_id` | String | Yahoo id of the draw the match belongs to, in one season (e.g. "ten.e.1853"). |
| `event_name` | String | Draw the match belongs to (e.g. "Men's Singles", "Mixed Doubles"). Null from yahoo_tennis_tournaments_by_date; gender and match_type name the draw there. |
| `gender` | String | "MEN", "WOMEN" or "MIXED". |
| `match_type` | String | "SINGLES" or "DOUBLES". |
| `match_id` | String | Yahoo match id (e.g. "ten.g.15753055"); the game_id argument of yahoo_playbook_tennis_match. |
| `match_date` | String | Day of the match (YYYY-MM-DD). |
| `start_time` | String | Start of the match as Yahoo sends it (ISO 8601, US Central offset). |
| `match_status` | String | "FINAL", "FORFEITED" (a retirement, with the scores up to it, or a walkover, with none) or "CANCELLED" on past matches. A few 2021 "FINAL" matches have no set scores. |
| `round` | String | Round name (e.g. "Round of 128", "Quarterfinals", "Finals"). |
| `winner` | Int64 | Side that won: 1 for the player_1 columns, 2 for player_2. Null when nobody won. |
| `url` | String | The match on sports.yahoo.com; null for 2021. |
| `player_1_id` | String | Yahoo player id of the first side's player (the first of a doubles pair), e.g. "ten.p.1068". |
| `player_1_name` | String | Name of the first side's player (the first of a doubles pair). |
| `player_1_country` | String | Country of the first side's player; null when Yahoo names none. |
| `player_1_partner_id` | String | Yahoo player id of the first side's second player in doubles; null in singles. |
| `player_1_partner_name` | String | Name of the first side's second player in doubles; null in singles. |
| `player_1_partner_country` | String | Country of the first side's second player; null in singles, and when Yahoo names none. |
| `player_1_seed` | Int64 | Seed of the first side in this draw; null when unseeded. |
| `player_1_sets_won` | Int64 | Sets the first side won: Yahoo's own count, else counted from the set scores of a finished match. Null when there is neither. |
| `player_1_set_1` | Int64 | Games the first side won in set 1; null when the set was not played. |
| `player_1_set_2` | Int64 | Games the first side won in set 2; null when the set was not played. |
| `player_1_set_3` | Int64 | Games the first side won in set 3; null when the set was not played. |
| `player_1_set_4` | Int64 | Games the first side won in set 4; null when the set was not played. |
| `player_1_set_5` | Int64 | Games the first side won in set 5; null when the set was not played. |
| `player_1_set_1_tiebreak` | Int64 | Points the first side won in the set 1 tiebreak; null when the set had none. |
| `player_1_set_2_tiebreak` | Int64 | Points the first side won in the set 2 tiebreak; null when the set had none. |
| `player_1_set_3_tiebreak` | Int64 | Points the first side won in the set 3 tiebreak; null when the set had none. |
| `player_1_set_4_tiebreak` | Int64 | Points the first side won in the set 4 tiebreak; null when the set had none. |
| `player_1_set_5_tiebreak` | Int64 | Points the first side won in the set 5 tiebreak; null when the set had none. |
| `player_2_id` | String | Yahoo player id of the second side's player (the first of a doubles pair), e.g. "ten.p.1068". |
| `player_2_name` | String | Name of the second side's player (the first of a doubles pair). |
| `player_2_country` | String | Country of the second side's player; null when Yahoo names none. |
| `player_2_partner_id` | String | Yahoo player id of the second side's second player in doubles; null in singles. |
| `player_2_partner_name` | String | Name of the second side's second player in doubles; null in singles. |
| `player_2_partner_country` | String | Country of the second side's second player; null in singles, and when Yahoo names none. |
| `player_2_seed` | Int64 | Seed of the second side in this draw; null when unseeded. |
| `player_2_sets_won` | Int64 | Sets the second side won: Yahoo's own count, else counted from the set scores of a finished match. Null when there is neither. |
| `player_2_set_1` | Int64 | Games the second side won in set 1; null when the set was not played. |
| `player_2_set_2` | Int64 | Games the second side won in set 2; null when the set was not played. |
| `player_2_set_3` | Int64 | Games the second side won in set 3; null when the set was not played. |
| `player_2_set_4` | Int64 | Games the second side won in set 4; null when the set was not played. |
| `player_2_set_5` | Int64 | Games the second side won in set 5; null when the set was not played. |
| `player_2_set_1_tiebreak` | Int64 | Points the second side won in the set 1 tiebreak; null when the set had none. |
| `player_2_set_2_tiebreak` | Int64 | Points the second side won in the set 2 tiebreak; null when the set had none. |
| `player_2_set_3_tiebreak` | Int64 | Points the second side won in the set 3 tiebreak; null when the set had none. |
| `player_2_set_4_tiebreak` | Int64 | Points the second side won in the set 4 tiebreak; null when the set had none. |
| `player_2_set_5_tiebreak` | Int64 | Points the second side won in the set 5 tiebreak; null when the set had none. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#yahoo_tennis_tournament-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#yahoo_tennis_tournament-example}

```python
yahoo_tennis_tournament(season='2026', tournament_id='65')
```

## yahoo_tennis_tournaments

The season's tennis tournaments -> one row per event (a tournament's singles and doubles are two)

**Endpoint URL:** `GET https://graphite-secure.sports.yahoo.com/v1/query/shangrila/tennisTournaments`

**Valid URL:** [https://graphite-secure.sports.yahoo.com/v1/query/shangrila/tennisTournaments?leagueId=atp&season=2026](https://graphite-secure.sports.yahoo.com/v1/query/shangrila/tennisTournaments?leagueId=atp&season=2026)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `leagueId` | `league_id` |  |  | `Y` | ``atp`` (men's and mixed) or ``wta``, in lower case (``ATP`` answers no rows). Pass one: the list without a league leaves out events that the two leagues' own lists hold. |
| `matchType` | `match_type` |  |  | `Y` | ``SINGLES`` or ``DOUBLES``; both by default. |
| `season` | `season` |  |  | `Y` | Season year (e.g. ``2026``). The lists start after 2016. |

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
yahoo_tennis_tournaments(league_id='atp', season='2026')
```

## yahoo_tennis_tournaments_by_date

Every tennis match Yahoo lists on one day, all tournaments -> one row per match

**Endpoint URL:** `GET https://graphite-secure.sports.yahoo.com/v1/query/shangrila/tennisTournamentsByDate`

**Valid URL:** [https://graphite-secure.sports.yahoo.com/v1/query/shangrila/tennisTournamentsByDate?date=2026-07-01](https://graphite-secure.sports.yahoo.com/v1/query/shangrila/tennisTournamentsByDate?date=2026-07-01)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  |  | `Y` | Season year (e.g. ``2026``). Optional; one that is not the date's own year answers nothing. |
| `date` | `date` |  |  | `Y` | Day to read (``YYYY-MM-DD``). Without it there are no matches. |

### Returns {#yahoo_tennis_tournaments_by_date-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `tournament_id` | String | Yahoo tournament id, the same every season (e.g. "65", Wimbledon). |
| `tournament_name` | String | Tournament name, sponsor included (e.g. "Rolex Shanghai Masters"). |
| `tournament_status` | String | Status Yahoo gives the tournament (e.g. "FINAL"). |
| `tournament_start` | String | Start of the tournament as Yahoo sends it (ISO 8601, US Central offset). yahoo_tennis_tournaments_by_date does not send it: null there. |
| `tournament_end` | String | End of the tournament as Yahoo sends it (ISO 8601, US Central offset). Null from yahoo_tennis_tournaments_by_date. |
| `venue_city` | String | City of the tournament (e.g. "London"). Null from yahoo_tennis_tournaments_by_date. |
| `venue_state` | String | State of the tournament, where Yahoo names one. Null from yahoo_tennis_tournaments_by_date. |
| `venue_country` | String | Country of the tournament (e.g. "England"). Null from yahoo_tennis_tournaments_by_date. |
| `season` | Int64 | Season year (e.g. 2026). Null from yahoo_tennis_tournaments_by_date. |
| `level` | String | Tier Yahoo gives the tournament (e.g. "GRAND_SLAM"); null when it gives none, 2021 included. Null from yahoo_tennis_tournaments_by_date. |
| `event_id` | String | Yahoo id of the draw the match belongs to, in one season (e.g. "ten.e.1853"). |
| `event_name` | String | Draw the match belongs to (e.g. "Men's Singles", "Mixed Doubles"). Null from yahoo_tennis_tournaments_by_date; gender and match_type name the draw there. |
| `gender` | String | "MEN", "WOMEN" or "MIXED". |
| `match_type` | String | "SINGLES" or "DOUBLES". |
| `match_id` | String | Yahoo match id (e.g. "ten.g.15753055"); the game_id argument of yahoo_playbook_tennis_match. |
| `match_date` | String | Day of the match (YYYY-MM-DD). |
| `start_time` | String | Start of the match as Yahoo sends it (ISO 8601, US Central offset). |
| `match_status` | String | "FINAL", "FORFEITED" (a retirement, with the scores up to it, or a walkover, with none) or "CANCELLED" on past matches. A few 2021 "FINAL" matches have no set scores. |
| `round` | String | Round name (e.g. "Round of 128", "Quarterfinals", "Finals"). |
| `winner` | Int64 | Side that won: 1 for the player_1 columns, 2 for player_2. Null when nobody won. |
| `url` | String | The match on sports.yahoo.com; null for 2021. |
| `player_1_id` | String | Yahoo player id of the first side's player (the first of a doubles pair), e.g. "ten.p.1068". |
| `player_1_name` | String | Name of the first side's player (the first of a doubles pair). |
| `player_1_country` | String | Country of the first side's player; null when Yahoo names none. |
| `player_1_partner_id` | String | Yahoo player id of the first side's second player in doubles; null in singles. |
| `player_1_partner_name` | String | Name of the first side's second player in doubles; null in singles. |
| `player_1_partner_country` | String | Country of the first side's second player; null in singles, and when Yahoo names none. |
| `player_1_seed` | Int64 | Seed of the first side in this draw; null when unseeded. |
| `player_1_sets_won` | Int64 | Sets the first side won: Yahoo's own count, else counted from the set scores of a finished match. Null when there is neither. |
| `player_1_set_1` | Int64 | Games the first side won in set 1; null when the set was not played. |
| `player_1_set_2` | Int64 | Games the first side won in set 2; null when the set was not played. |
| `player_1_set_3` | Int64 | Games the first side won in set 3; null when the set was not played. |
| `player_1_set_4` | Int64 | Games the first side won in set 4; null when the set was not played. |
| `player_1_set_5` | Int64 | Games the first side won in set 5; null when the set was not played. |
| `player_1_set_1_tiebreak` | Int64 | Points the first side won in the set 1 tiebreak; null when the set had none. |
| `player_1_set_2_tiebreak` | Int64 | Points the first side won in the set 2 tiebreak; null when the set had none. |
| `player_1_set_3_tiebreak` | Int64 | Points the first side won in the set 3 tiebreak; null when the set had none. |
| `player_1_set_4_tiebreak` | Int64 | Points the first side won in the set 4 tiebreak; null when the set had none. |
| `player_1_set_5_tiebreak` | Int64 | Points the first side won in the set 5 tiebreak; null when the set had none. |
| `player_2_id` | String | Yahoo player id of the second side's player (the first of a doubles pair), e.g. "ten.p.1068". |
| `player_2_name` | String | Name of the second side's player (the first of a doubles pair). |
| `player_2_country` | String | Country of the second side's player; null when Yahoo names none. |
| `player_2_partner_id` | String | Yahoo player id of the second side's second player in doubles; null in singles. |
| `player_2_partner_name` | String | Name of the second side's second player in doubles; null in singles. |
| `player_2_partner_country` | String | Country of the second side's second player; null in singles, and when Yahoo names none. |
| `player_2_seed` | Int64 | Seed of the second side in this draw; null when unseeded. |
| `player_2_sets_won` | Int64 | Sets the second side won: Yahoo's own count, else counted from the set scores of a finished match. Null when there is neither. |
| `player_2_set_1` | Int64 | Games the second side won in set 1; null when the set was not played. |
| `player_2_set_2` | Int64 | Games the second side won in set 2; null when the set was not played. |
| `player_2_set_3` | Int64 | Games the second side won in set 3; null when the set was not played. |
| `player_2_set_4` | Int64 | Games the second side won in set 4; null when the set was not played. |
| `player_2_set_5` | Int64 | Games the second side won in set 5; null when the set was not played. |
| `player_2_set_1_tiebreak` | Int64 | Points the second side won in the set 1 tiebreak; null when the set had none. |
| `player_2_set_2_tiebreak` | Int64 | Points the second side won in the set 2 tiebreak; null when the set had none. |
| `player_2_set_3_tiebreak` | Int64 | Points the second side won in the set 3 tiebreak; null when the set had none. |
| `player_2_set_4_tiebreak` | Int64 | Points the second side won in the set 4 tiebreak; null when the set had none. |
| `player_2_set_5_tiebreak` | Int64 | Points the second side won in the set 5 tiebreak; null when the set had none. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#yahoo_tennis_tournaments_by_date-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#yahoo_tennis_tournaments_by_date-example}

```python
yahoo_tennis_tournaments_by_date(date='2026-07-01')
```
