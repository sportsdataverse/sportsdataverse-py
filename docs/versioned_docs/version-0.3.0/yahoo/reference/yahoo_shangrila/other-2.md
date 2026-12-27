---
title: "Yahoo Sports — Yahoo Sports Shangrila (graphite-secure.sports.yahoo.com) — Other: motorsport_standings–trending_game"
sidebar_label: "Other: motorsport_standings–trending_game"
sidebar_position: 11
description: "Yahoo Sports — Yahoo Sports Shangrila (graphite-secure.sports.yahoo.com) — Other: motorsport_standings–trending_game — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# Yahoo Sports — Yahoo Sports Shangrila (graphite-secure.sports.yahoo.com) — Other: motorsport_standings–trending_game

**See also** (this API family):

- [cfbfastR](https://cfbfastR.sportsdataverse.org) — R sister package for college football
- [Yahoo Sports](https://sports.yahoo.com) — data origin (unofficial, undocumented endpoints)

## yahoo_motorsport_standings

Yahoo shangrila persisted query `motorsportStandings` -> one row per `leagues` entry

**Endpoint URL:** `GET https://graphite-secure.sports.yahoo.com/v1/query/shangrila/motorsportStandings`

**Valid URL:** [https://graphite-secure.sports.yahoo.com/v1/query/shangrila/motorsportStandings](https://graphite-secure.sports.yahoo.com/v1/query/shangrila/motorsportStandings)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  |  | `Y` | league query parameter. |
| `season` | `season` |  |  | `Y` | Season year (e.g. 2024). |

### Returns {#yahoo_motorsport_standings-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `name` | String | Full name of the racing series, such as `NASCAR Cup Series`. |
| `full_name` | String | Yahoo's key for the league, such as `motorsports.l.nascar`. |
| `current_league_season` | String | JSON-encoded list of the league's current season, with its name, its season and sometimes its start and end dates. |
| `league_seasons` | String | JSON-encoded list of the seasons for which Yahoo carries data for this league. |
| `driver_season_stats` | String | JSON-encoded list of the series' drivers, each with the player and that driver's season stats. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#yahoo_motorsport_standings-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#yahoo_motorsport_standings-example}

```python
yahoo_motorsport_standings()
```

## yahoo_nascar_drivers

Yahoo shangrila persisted query `nascarDrivers` -> one row per `leagues` entry

**Endpoint URL:** `GET https://graphite-secure.sports.yahoo.com/v1/query/shangrila/nascarDrivers`

**Valid URL:** [https://graphite-secure.sports.yahoo.com/v1/query/shangrila/nascarDrivers](https://graphite-secure.sports.yahoo.com/v1/query/shangrila/nascarDrivers)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  |  | `Y` | league query parameter. |

### Returns {#yahoo_nascar_drivers-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `short_name` | String | Short name of the racing series, `NASCAR`. |
| `players` | String | JSON-encoded list of the series' drivers, each with a Yahoo player id. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#yahoo_nascar_drivers-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#yahoo_nascar_drivers-example}

```python
yahoo_nascar_drivers()
```

## yahoo_nav_dropdown_tray

Yahoo shangrila persisted query `navDropdownTray` -> tables: nfl, nhl, nba, mlb, wnba, ncaab, ncaaf, ncaaw, sportsbook_legal_states

**Endpoint URL:** `GET https://graphite-secure.sports.yahoo.com/v1/query/shangrila/navDropdownTray`

**Valid URL:** [https://graphite-secure.sports.yahoo.com/v1/query/shangrila/navDropdownTray](https://graphite-secure.sports.yahoo.com/v1/query/shangrila/navDropdownTray)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `getSoccerData` | `get_soccer_data` |  |  | `Y` | getSoccerData query parameter. |
| `soccerLeagueIds` | `soccer_league_ids` |  |  | `Y` | soccerLeagueIds query parameter. |
| `soccerTeamIds` | `soccer_team_ids` |  |  | `Y` | soccerTeamIds query parameter. |

### Returns {#yahoo_nav_dropdown_tray-returns}

**`return_parsed=True`** (default) — A dict of polars/pandas DataFrames keyed by the payload's `data` collections (one table per documented key below); pass `return_as_pandas=True` for a dict of `pandas.DataFrame`s (same keys).

**nfl**

| col_name | type | description |
|---|---|---|
| `short_name` | String | Short name of the league, such as `NFL`. |
| `teams` | String | JSON-encoded list of teams, each with a Yahoo team id. |

**nhl**

| col_name | type | description |
|---|---|---|
| `short_name` | String | Short name of the league, such as `NFL`. |
| `teams` | String | JSON-encoded list of teams, each with a Yahoo team id. |

**nba**

| col_name | type | description |
|---|---|---|
| `short_name` | String | Short name of the league, such as `NFL`. |
| `teams` | String | JSON-encoded list of teams, each with a Yahoo team id. |

**mlb**

| col_name | type | description |
|---|---|---|
| `short_name` | String | Short name of the league, such as `NFL`. |
| `teams` | String | JSON-encoded list of teams, each with a Yahoo team id. |

**wnba**

| col_name | type | description |
|---|---|---|
| `short_name` | String | Short name of the league, such as `NFL`. |
| `teams` | String | JSON-encoded list of teams, each with a Yahoo team id. |

**ncaab**

| col_name | type | description |
|---|---|---|
| `poll_name` | String | Poll the ranking comes from, such as `AP Top 25`. |
| `rank` | Int64 | Team's rank in the poll. |
| `team_id` | String | Yahoo team id, such as `nfl.t.21`. |
| `team_team_id` | String | Yahoo team id, read from the nested team object. |
| `team_display_name` | String | Team's short name, such as `Dallas`. |
| `team_alias_url` | String | Yahoo page URL of the team. |
| `team_team_logo_url` | String | Image URL of the team's standard logo. |
| `team_team_logo_white_url` | String | Image URL of the team's white logo. |
| `team_team_standings_team_record_display_name` | String | The team's record in the standings, such as `11-1`. |

**ncaaf**

| col_name | type | description |
|---|---|---|
| `poll_name` | String | Poll the ranking comes from, such as `AP Top 25`. |
| `rank` | Int64 | Team's rank in the poll. |
| `team_id` | String | Yahoo team id, such as `nfl.t.21`. |
| `team_team_id` | String | Yahoo team id, read from the nested team object. |
| `team_display_name` | String | Team's short name, such as `Dallas`. |
| `team_alias_url` | String | Yahoo page URL of the team. |
| `team_team_logo_url` | String | Image URL of the team's standard logo. |
| `team_team_logo_white_url` | String | Image URL of the team's white logo. |
| `team_division_division_id` | String | Yahoo's number for the team's division, such as 1. |
| `team_division_name` | String | Name of the team's division, such as `FBS`. |
| `team_conference_conference_id` | String | Yahoo's number for the team's conference, such as 8. |
| `team_conference_name` | String | Name of the team's conference, such as `SEC`. |
| `team_team_standings_team_record_display_name` | String | The team's record in the standings, such as `11-1`. |

**ncaaw**

| col_name | type | description |
|---|---|---|
| `poll_name` | String | Poll the ranking comes from, such as `AP Top 25`. |
| `rank` | Int64 | Team's rank in the poll. |
| `team_id` | String | Yahoo team id, such as `nfl.t.21`. |
| `team_team_id` | String | Yahoo team id, read from the nested team object. |
| `team_display_name` | String | Team's short name, such as `Dallas`. |
| `team_alias_url` | String | Yahoo page URL of the team. |
| `team_team_logo_url` | String | Image URL of the team's standard logo. |
| `team_team_logo_white_url` | String | Image URL of the team's white logo. |
| `team_team_standings_team_record_display_name` | String | The team's record in the standings, such as `11-1`. |

**sportsbook_legal_states**

| col_name | type | description |
|---|---|---|
| `value` | String | State where Yahoo's betting partner operates, as a two-letter code such as `AZ`. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#yahoo_nav_dropdown_tray-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#yahoo_nav_dropdown_tray-example}

```python
yahoo_nav_dropdown_tray()
```

## yahoo_pick_distribution

Yahoo shangrila persisted query `pickDistribution` -> one row per `leagues` entry

**Endpoint URL:** `GET https://graphite-secure.sports.yahoo.com/v1/query/shangrila/pickDistribution`

**Valid URL:** [https://graphite-secure.sports.yahoo.com/v1/query/shangrila/pickDistribution](https://graphite-secure.sports.yahoo.com/v1/query/shangrila/pickDistribution)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  |  | `Y` | league query parameter. |
| `dates` | `dates` |  |  | `Y` | Date or date range filter (YYYYMMDD or YYYYMMDD-YYYYMMDD). |
| `count` | `count` |  |  | `Y` | count query parameter. |

### Returns {#yahoo_pick_distribution-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `ncaaf_games` | String | JSON-encoded list of NCAAF game nodes carrying the pick or odds distribution for the slate. |
| `conferences` | String | JSON-encoded list of the league's conference nodes, each carrying an id, a name and its member teams. |
| `nfl_games` | String | JSON-encoded list of NFL games; an empty list, or null, on the rows of other leagues. |
| `nba_games` | String | JSON-encoded list of NBA games; an empty list, or null, on the rows of other leagues. |
| `ncaab_games` | String | JSON-encoded list of men's college basketball games; an empty list, or null, on the rows of other leagues. |
| `mlb_games` | String | JSON-encoded list of MLB games; an empty list, or null, on the rows of other leagues. |
| `nhl_games` | String | JSON-encoded list of NHL games; an empty list, or null, on the rows of other leagues. |
| `wnba_games` | String | JSON-encoded list of WNBA games; an empty list, or null, on the rows of other leagues. |
| `soccer_games` | String | JSON-encoded list of soccer games; an empty list, or null, on the rows of other leagues. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#yahoo_pick_distribution-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#yahoo_pick_distribution-example}

```python
yahoo_pick_distribution()
```

## yahoo_playoff_bracket

Yahoo shangrila persisted query `playoffBracket` -> one row per `leagues.bracketSlots` entry

**Endpoint URL:** `GET https://graphite-secure.sports.yahoo.com/v1/query/shangrila/playoffBracket`

**Valid URL:** [https://graphite-secure.sports.yahoo.com/v1/query/shangrila/playoffBracket](https://graphite-secure.sports.yahoo.com/v1/query/shangrila/playoffBracket)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  |  | `Y` | league query parameter. |
| `season` | `season` |  |  | `Y` | Season year (e.g. 2024). |
| `tournament` | `tournament` |  |  | `Y` | tournament query parameter. |
| `type` | `type` |  |  | `Y` | type query parameter. |
| `playoffRounds` | `playoff_rounds` |  |  | `Y` | playoffRounds query parameter. |

### Returns {#yahoo_playoff_bracket-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `id` | String | Number of the slot in the playoff bracket. |
| `location` | String | Side of the bracket the slot is drawn on, `LEFT`, `RIGHT` or `CENTER`. |
| `display_order` | Int64 | Position of the bracket slot within its round, controlling top-to-bottom rendering. |
| `season` | Int64 | Season as Yahoo numbers it, such as 2025. |
| `max_games` | Int64 | Maximum number of games the playoff series can run to. |
| `winner_bracket_slot_id` | String | Identifier of the bracket slot the winner of this slot advances into. |
| `playoff_series` | String | JSON-encoded playoff-series node the game belongs to. |
| `predictive_playoff_matchup` | String | JSON-encoded playoff matchup Yahoo projects from the current standings. |
| `conference_name` | String | Name of the conference, such as `NFC`. |
| `playoff_round_round_number` | Int64 | Number of the playoff round, 1 for the first. |
| `playoff_round_display_name` | String | Name of the playoff round, such as `Wildcard`. |
| `conference` | String | Conference of the playoff bracket slot; null where `conference_name` holds it. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#yahoo_playoff_bracket-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#yahoo_playoff_bracket-example}

```python
yahoo_playoff_bracket()
```

## yahoo_playoff_series_game

Yahoo shangrila persisted query `playoffSeriesGame` -> one row per `games` entry

**Endpoint URL:** `GET https://graphite-secure.sports.yahoo.com/v1/query/shangrila/playoffSeriesGame`

**Valid URL:** [https://graphite-secure.sports.yahoo.com/v1/query/shangrila/playoffSeriesGame](https://graphite-secure.sports.yahoo.com/v1/query/shangrila/playoffSeriesGame)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `gameId` | `game_id` |  |  | `Y` | gameId query parameter. |

### Returns {#yahoo_playoff_series_game-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `game_id` | String | Yahoo game id, such as `nfl.g.20261224021`. |
| `playoff_series_series_scores` | String | State of the series, as text, such as `Florida wins series 4-2`. |
| `playoff_series_series_scores_short` | String | State of the series, as short text, such as `FLA win 4-2`. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#yahoo_playoff_series_game-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#yahoo_playoff_series_game-example}

```python
yahoo_playoff_series_game()
```

## yahoo_polymarket_game

Yahoo shangrila persisted query `polymarketGame` -> one row per `games` entry

**Endpoint URL:** `GET https://graphite-secure.sports.yahoo.com/v1/query/shangrila/polymarketGame`

**Valid URL:** [https://graphite-secure.sports.yahoo.com/v1/query/shangrila/polymarketGame](https://graphite-secure.sports.yahoo.com/v1/query/shangrila/polymarketGame)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `gameId` | `game_id` |  |  | `Y` | gameId query parameter. |

### Returns {#yahoo_polymarket_game-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `game_id` | String | Yahoo game id, such as `nfl.g.20261224021`. |
| `polymarket_url` | String | Polymarket prediction-market URL for wagering on the game. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#yahoo_polymarket_game-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#yahoo_polymarket_game-example}

```python
yahoo_polymarket_game()
```

## yahoo_racing_schedule

Yahoo shangrila persisted query `racingSchedule` -> one row per `leagues` entry

**Endpoint URL:** `GET https://graphite-secure.sports.yahoo.com/v1/query/shangrila/racingSchedule`

**Valid URL:** [https://graphite-secure.sports.yahoo.com/v1/query/shangrila/racingSchedule](https://graphite-secure.sports.yahoo.com/v1/query/shangrila/racingSchedule)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  |  | `Y` | league query parameter. |
| `season` | `season` |  |  | `Y` | Season year (e.g. 2024). |
| `today` | `today` |  |  | `Y` | today query parameter. |
| `hasSeries` | `has_series` |  |  | `Y` | hasSeries query parameter. |

### Returns {#yahoo_racing_schedule-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `league_seasons` | String | JSON-encoded list of the seasons for which Yahoo carries data for this league. |
| `current_season` | Int64 | Season the league is currently playing, as the four-digit starting year. |
| `short_name` | String | Short name of the racing series, such as `NASCAR`. |
| `league_id` | String | Yahoo's number for the racing series, such as 15 for NASCAR. |
| `races` | String | JSON-encoded list of the season's races, each with its id, name and start time. |
| `prev_races` | String | JSON-encoded list of the races already run. |
| `next_races` | String | JSON-encoded list of the races still to come; empty once the season is over. |
| `today_race` | String | JSON-encoded list of the races on the day asked for. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#yahoo_racing_schedule-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#yahoo_racing_schedule-example}

```python
yahoo_racing_schedule()
```

## yahoo_scoreboard_game

Yahoo shangrila persisted query `scoreboardGame` -> one row per `games` entry

**Endpoint URL:** `GET https://graphite-secure.sports.yahoo.com/v1/query/shangrila/scoreboardGame`

**Valid URL:** [https://graphite-secure.sports.yahoo.com/v1/query/shangrila/scoreboardGame?gameId=nfl.g.20261224021](https://graphite-secure.sports.yahoo.com/v1/query/shangrila/scoreboardGame?gameId=nfl.g.20261224021)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `gameId` | `game_id` |  |  | `Y` | gameId query parameter. |
| `season` | `season` |  |  | `Y` | Season year (e.g. 2024). |
| `seasonPhase` | `season_phase` |  |  | `Y` | seasonPhase query parameter. |
| `statLeaderCount` | `stat_leader_count` |  |  | `Y` | statLeaderCount query parameter. |
| `singleStatLeader` | `single_stat_leader` |  |  | `Y` | singleStatLeader query parameter. |
| `betEventState` | `bet_event_state` |  |  | `Y` | betEventState query parameter. |

### Returns {#yahoo_scoreboard_game-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `game_id` | String | Yahoo composite game id (e.g., "ncaaf.g.202509250099"). |
| `display_name` | String | Matchup label in "Away @ Home" form (e.g., "Army @ East Carolina"). |
| `partner_url` | String | JSON-encoded list of partner links for the game, each with a `partnerName` and a `partnerUrl`. |
| `away_team_id` | String | Yahoo composite team id of the away team as carried on the game node (e.g., "ncaaf.t.97"). |
| `home_team_id` | String | Yahoo composite team id of the home team as carried on the game node (e.g., "ncaaf.t.99"). |
| `away_score` | Int64 | Points scored by the away team in the game so far, or its final total once the game is over. |
| `home_score` | Int64 | Points scored by the home team in the game so far, or its final total once the game is over. |
| `start_time` | String | Scheduled start as an ISO 8601 timestamp with UTC offset (e.g., "2025-09-25T18:30:00-05:00"). |
| `start_date` | String | Calendar date of the scheduled start with its UTC offset appended (e.g., "2025-09-25-05:00"). |
| `if_necessary` | String | True for a playoff game that is played only if the series needs it. |
| `status` | String | Uppercase game status code (e.g., "FINAL"). |
| `status_display_name` | String | Short game or event status as shown on the scoreboard (e.g., "Final", "12:00 pm ET"). |
| `full_status_display_name` | String | Long-form game status label including overtime and date context (e.g., "Final/OT"). |
| `season` | Int64 | Season year the game belongs to (e.g., 2025). |
| `season_phase` | String | Phase of the season the game is in, such as `REGULAR_SEASON` or `POSTSEASON`. |
| `time_left` | String | Time left in the period in progress; `0:00` or `:00.0` once the game is final. |
| `tournament_id` | String | Yahoo's number for the tournament the game belongs to; null outside a tournament. |
| `display_result` | String | Score line written away score first, then home score (e.g., "6-28"). |
| `playoff_series` | String | JSON-encoded playoff-series node the game belongs to. |
| `playoff_game_order` | String | Number of the game in its playoff series; null outside the playoffs. |
| `winning_team_id` | String | Composite Yahoo team id of the side that won the game (e.g., "ncaaf.t.29"). |
| `broadcast_channels` | String | JSON-encoded list of the channels broadcasting the event. |
| `brief` | String | Short editorial blurb summarizing the game's state or result. |
| `event_extended_display_name` | String | Long-form event title used for marquee games, such as a bowl or rivalry name. |
| `special_event_type` | String | Marker identifying a special framing for the game, such as a bowl game or neutral-site showcase. |
| `bets` | String | JSON-encoded list of the betting markets offered on the event (spread, moneyline and total). |
| `gametime_ticket_url` | String | Gametime affiliate ticket-purchase URL for the event or team. |
| `teams` | String | JSON-encoded list of teams, each with a Yahoo team id. |
| `week` | Int64 | Week of the season the game is in; null in sports without weeks. |
| `league_name` | String | Display name of the league the game belongs to (e.g., "College Football"). |
| `league_full_name` | String | Yahoo's key for the league, such as `mlb`, `golf.l.euro` or `motorsports.l.f1`. |
| `league_display_short` | String | Short league label used in navigation and compact UI (e.g., "NCAA FB"). |
| `league_short_name` | String | Short league code (e.g., "NCAAF"). |
| `league_sport_name` | String | Sport the league plays, such as `Baseball`. |
| `league_alias_url` | String | Yahoo page URL of the league. |
| `league_alias_subpages` | String | JSON-encoded list of the pages under the league's Yahoo page, each with a `url` and a `type`. |
| `league_league_logo_url` | String | Image URL of the league's logo. |
| `alias_url` | String | Absolute sports.yahoo.com URL of the entity's page (e.g., "https://sports.yahoo.com/ncaaf/players/464024/"). |
| `away_team_full_name` | String | Full name of the away team, school or city plus nickname (e.g., "Army Black Knights"). |
| `away_team_team_id` | String | Yahoo composite team id of the away team (e.g., "ncaaf.t.29"). |
| `away_team_display_name` | String | Short display name of the away team as shown on the scoreboard (e.g., "Army"). |
| `away_team_abbreviation` | String | Uppercase abbreviation of the away team (e.g., "ARMY"). |
| `away_team_alias_url` | String | Yahoo page URL of the away team. |
| `away_team_alias_scoreboard_links` | String | JSON-encoded list of scoreboard links for the away team, each with a `url` and a `type`. |
| `away_team_nickname` | String | Nickname of the away team without its school or city (e.g., "Black Knights"). |
| `away_team_team_logo_white_url` | String | Image URL of the away team's white logo, for dark backgrounds. |
| `away_team_team_logo_url` | String | Image URL of the away team's standard logo. |
| `away_team_team_standings_team_record_display_name` | String | The away team's record in the standings, such as `93-69`. |
| `away_team_rank_polls` | String | JSON-encoded list of the poll rankings the away team currently holds. |
| `away_team_playoff_seeds` | String | JSON-encoded list of the away team's playoff-seed entries for the season. |
| `away_team_record_display_name` | String | Win-loss record Yahoo shows for the away team with this game, such as `36-47`. |
| `away_team_record_wins` | Int64 | Wins in the record Yahoo shows for the away team with this game. |
| `away_team_record_losses` | Int64 | Losses in the record Yahoo shows for the away team with this game. |
| `away_team_record_ties` | Int64 | Ties in the record Yahoo shows for the away team with this game. |
| `home_team_full_name` | String | Full name of the home team, school or city plus nickname (e.g., "East Carolina Pirates"). |
| `home_team_team_id` | String | Yahoo composite team id of the home team (e.g., "ncaaf.t.29"). |
| `home_team_display_name` | String | Short display name of the home team as shown on the scoreboard (e.g., "East Carolina"). |
| `home_team_abbreviation` | String | Uppercase abbreviation of the home team (e.g., "ECU"). |
| `home_team_alias_url` | String | Yahoo page URL of the home team. |
| `home_team_alias_scoreboard_links` | String | JSON-encoded list of scoreboard links for the home team, each with a `url` and a `type`. |
| `home_team_nickname` | String | Nickname of the home team without its school or city (e.g., "Pirates"). |
| `home_team_team_logo_white_url` | String | Image URL of the home team's white logo, for dark backgrounds. |
| `home_team_team_logo_url` | String | Image URL of the home team's standard logo. |
| `home_team_team_standings_team_record_display_name` | String | The home team's record in the standings, such as `93-69`. |
| `home_team_rank_polls` | String | JSON-encoded list of the poll rankings the home team currently holds. |
| `home_team_playoff_seeds` | String | JSON-encoded list of the home team's playoff-seed entries for the season. |
| `home_team_record_display_name` | String | Win-loss record Yahoo shows for the home team with this game, such as `36-47`. |
| `home_team_record_wins` | Int64 | Wins in the record Yahoo shows for the home team with this game. |
| `home_team_record_losses` | Int64 | Losses in the record Yahoo shows for the home team with this game. |
| `home_team_record_ties` | Int64 | Ties in the record Yahoo shows for the home team with this game. |
| `current_period_overtime` | Boolean | Flag indicating that the period in progress is an overtime period. |
| `current_period_short_display_name` | String | Abbreviated label for the period in progress (e.g., "4th"). |
| `news_break_subtext` | String | Secondary line of the news-break banner attached to the game. |
| `news_break_title` | String | Headline of the news-break banner attached to the game. |
| `news_break_url` | String | URL of the article behind the game's news-break banner. |
| `news_break_uuid` | String | Yahoo content UUID of the article behind the game's news-break banner. |
| `news_break_type` | String | Category of the news-break banner, such as an injury note, preview or recap. |
| `game_odds_summary_favorite_id` | String | Yahoo composite team id of the pregame betting favorite. |
| `venue_display_name` | String | Name of the venue hosting the event. |
| `weather_temperature` | Int64 | Temperature at the game. |
| `game_ticket_price_currency_symbol` | String | Currency symbol of the ticket price, such as `$`. |
| `game_ticket_price_price` | String | Ticket price Yahoo shows for the game, such as 17.00. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#yahoo_scoreboard_game-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#yahoo_scoreboard_game-example}

```python
yahoo_scoreboard_game(game_id='nfl.g.20261224021')
```

## yahoo_trending_event_ids

Yahoo shangrila persisted query `trendingEventIds` -> one row per `trendingEvents` entry

**Endpoint URL:** `GET https://graphite-secure.sports.yahoo.com/v1/query/shangrila/trendingEventIds`

**Valid URL:** [https://graphite-secure.sports.yahoo.com/v1/query/shangrila/trendingEventIds](https://graphite-secure.sports.yahoo.com/v1/query/shangrila/trendingEventIds)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `count` | `count` |  |  | `Y` | count query parameter. |
| `league` | `league` |  |  | `Y` | league query parameter. |
| `dateFlipOffset` | `date_flip_offset` |  |  | `Y` | dateFlipOffset query parameter. |

### Returns {#yahoo_trending_event_ids-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `event_type` | String | Kind of event the id belongs to, such as `GAME`. |
| `event_id` | String | Yahoo id of the trending event, a game id such as `nba.g.2026122225`. |
| `event_group_id` | String | Yahoo event id shared by the editions of one event, such as `golf.e.792`, `ten.e.2041` or `combat.e.2144`. |
| `season` | Int64 | Season as Yahoo numbers it, such as 2025. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#yahoo_trending_event_ids-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#yahoo_trending_event_ids-example}

```python
yahoo_trending_event_ids()
```

## yahoo_trending_game_ids

Yahoo shangrila persisted query `trendingGameIds` -> one row per `trendingGames` entry

**Endpoint URL:** `GET https://graphite-secure.sports.yahoo.com/v1/query/shangrila/trendingGameIds`

**Valid URL:** [https://graphite-secure.sports.yahoo.com/v1/query/shangrila/trendingGameIds](https://graphite-secure.sports.yahoo.com/v1/query/shangrila/trendingGameIds)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `count` | `count` |  |  | `Y` | count query parameter. |
| `league` | `league` |  |  | `Y` | league query parameter. |
| `dateFlipOffset` | `date_flip_offset` |  |  | `Y` | dateFlipOffset query parameter. |
| `dates` | `dates` |  |  | `Y` | Date or date range filter (YYYYMMDD or YYYYMMDD-YYYYMMDD). |

### Returns {#yahoo_trending_game_ids-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `game_id` | String | Yahoo game id, such as `nfl.g.20261224021`. |
| `game_season_phase` | String | Season phase the game belongs to, such as `REGULAR_SEASON`. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#yahoo_trending_game_ids-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#yahoo_trending_game_ids-example}

```python
yahoo_trending_game_ids()
```
