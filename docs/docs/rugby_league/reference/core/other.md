---
title: "Rugby league — ESPN core API (v2) — Other"
sidebar_label: "Other"
sidebar_position: 3
description: "Rugby league — ESPN core API (v2) — Other — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# Rugby league — ESPN core API (v2) — Other

## espn_rugby_league_league_root

League root.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/rugby-league/leagues/3`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/rugby-league/leagues/3](https://sports.core.api.espn.com/v2/sports/rugby-league/leagues/3)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `3` (required; no default). `3`, the NRL: the only league https://sports.core.api.espn.com/v2/sports/rugby-league/leagues lists. |

### Returns {#espn_rugby_league_league_root-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API resource for this league record (e.g., the NBA league root). |
| `id` | Int64 | ESPN numeric identifier for the league (e.g., 46 for the NBA). |
| `guid` | String | ESPN globally unique identifier (UUID) for the league. |
| `uid` | String | ESPN universal identifier for the league, combining sport and league ids (e.g., "s:40~l:46"). |
| `name` | String | Full official name of the league (e.g., "National Basketball Association"). |
| `display_name` | String | Display name of the league (e.g., "NBA"). |
| `abbreviation` | String | Short abbreviation of the league (e.g., "NBA"). |
| `short_name` | String | Short name of the league (e.g., "NBA"). |
| `midsize_name` | String | Medium-length league name; for rugby and rugby league, the league id again. |
| `slug` | String | URL-friendly lowercase identifier for the league (e.g., "nba"). |
| `is_tournament` | Boolean | Whether the league is a tournament-style competition rather than a standing league. |
| `links` | String | JSON-encoded list of link nodes for the league's ESPN web pages, each with href, text, rel, language and access flags. |
| `logos` | String | JSON-encoded list of league logo image nodes, each with href, width, height, rel and last-updated timestamp. |
| `is_club_competition` | Boolean | ESPN's flag for a competition between clubs. Not reliable: it is true for the Six Nations and false for the NRL. |
| `season_$ref` | String | URL of the ESPN Core API resource for the league's current season. |
| `season_year` | Int64 | Year ESPN uses to label the current season. For a season that crosses calendar years, basketball and hockey leagues use the year it ends (2027 for 2026-27); American football and soccer use the year it starts. |
| `season_description` | String | Season in words (e.g. "2027 Six Nations"). |
| `season_start_date` | String | Start date and time of the current season as an ISO 8601 UTC timestamp (e.g., "2026-09-30T07:00Z"). |
| `season_end_date` | String | End date and time of the current season as an ISO 8601 UTC timestamp (e.g., "2027-06-26T06:59Z"). |
| `season_display_name` | String | Display label of the current season (e.g., "2026-27"). |
| `season_type_$ref` | String | URL of the ESPN Core API resource for the current season type (e.g., preseason, regular season). |
| `season_type_id` | Int64 | ESPN identifier of the current season type (e.g., 1 for preseason). |
| `season_type_type` | Int64 | Numeric code of the current season type (e.g., 1 for preseason). |
| `season_type_name` | String | Name of the current season type (e.g., "Preseason"). |
| `season_type_abbreviation` | String | Short abbreviation of the current season type (e.g., "pre"). |
| `season_type_start_date` | String | Start date and time of the current season type as an ISO 8601 UTC timestamp (e.g., "2026-09-30T07:00Z"). |
| `season_type_end_date` | String | End date and time of the current season type as an ISO 8601 UTC timestamp (e.g., "2026-10-20T06:59Z"). |
| `season_type_has_groups` | Boolean | Whether the current season type has groups (conferences/divisions). |
| `season_type_has_standings` | Boolean | Whether standings are published for the current season type. |
| `season_type_has_legs` | Boolean | Whether the current season type is split into legs. |
| `season_type_groups_$ref` | String | URL of the ESPN Core API groups resource for the current season type. |
| `season_type_week_$ref` | String | URL of the ESPN Core API current week. |
| `season_type_week_number` | Int64 | Number of the current week or round. |
| `season_type_week_start_date` | String | Start of the week as ESPN sends it (ISO 8601, UTC). |
| `season_type_week_end_date` | String | End of the week as ESPN sends it (ISO 8601, UTC). |
| `season_type_week_text` | String | Name of the week (e.g. "Week 1", "Grand Final"). |
| `season_type_week_rankings_$ref` | String | URL of the ESPN Core API week's rankings. |
| `season_type_weeks_$ref` | String | URL of the ESPN Core API weeks resource for the current season type. |
| `season_type_slug` | String | URL-friendly identifier of the current season type (e.g., "preseason"). |
| `season_types_$ref` | String | URL of the ESPN Core API resource listing all season types for the current season. |
| `season_types_count` | Int64 | Total number of season types in the current season (e.g., 5). |
| `season_types_page_index` | Int64 | Index of the current page of the season types listing (1-based). |
| `season_types_page_size` | Int64 | Number of season types returned per page in the listing. |
| `season_types_page_count` | Int64 | Total number of pages in the season types listing. |
| `season_types_items` | String | JSON-encoded list of season type nodes for the current season, each with id, name, abbreviation, dates, and links to groups, weeks and corrections. |
| `seasons_$ref` | String | URL of the ESPN Core API resource listing all seasons for the league. |
| `teams_$ref` | String | URL of the ESPN Core API teams resource for the league's current season. |
| `group_$ref` | String | URL of the ESPN Core API group resource (league-level group within the current season type). |
| `groups_$ref` | String | URL of the ESPN Core API groups resource (conferences/divisions) for the current season type. |
| `events_$ref` | String | URL of the ESPN Core API events resource listing the league's games. |
| `notes_$ref` | String | URL of the ESPN Core API notes resource for the league. |
| `rankings_$ref` | String | URL of the ESPN Core API rankings resource for the league. |
| `athletes_$ref` | String | URL of the ESPN Core API athletes resource for the league. |
| `calendar_$ref` | String | URL of the ESPN Core API calendar resource for the league. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_rugby_league_league_root-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_rugby_league_league_root-example}

```python
espn_rugby_league_league_root(league='3')
```

## espn_rugby_league_seasons

Seasons.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/rugby-league/leagues/3/seasons`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/rugby-league/leagues/3/seasons?limit=200](https://sports.core.api.espn.com/v2/sports/rugby-league/leagues/3/seasons?limit=200)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `3` (required; no default). `3`, the NRL: the only league https://sports.core.api.espn.com/v2/sports/rugby-league/leagues lists. |
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |

### Returns {#espn_rugby_league_seasons-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API season resource that this row links to (e.g., ".../leagues/nba/seasons/2027"). |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`follow_links=True`** — ESPN answers this list with links only. Pass True to fetch what each link points to and return its fields as columns beside the link: one more request per row, ten at a time.

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_rugby_league_seasons-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_rugby_league_seasons-example}

```python
espn_rugby_league_seasons(league='3')
```

## espn_rugby_league_player_core

Athlete core.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/rugby-league/leagues/3/athletes/{athlete_id}`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/rugby-league/leagues/3/athletes/292355](https://sports.core.api.espn.com/v2/sports/rugby-league/leagues/3/athletes/292355)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `3` (required; no default). `3`, the NRL: the only league https://sports.core.api.espn.com/v2/sports/rugby-league/leagues lists. |
| `athlete_id` | `athlete_id` |  | `Y` |  | athlete_id path parameter. |

### Returns {#espn_rugby_league_player_core-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API resource for this athlete (the athlete record in the league's athletes collection). |
| `id` | Int64 | ESPN numeric athlete identifier (e.g., 4239). |
| `uid` | String | ESPN universal identifier string encoding sport, league and athlete ids (e.g., "s:40~l:46~a:4239"). |
| `guid` | String | ESPN globally unique identifier (UUID string) for the athlete. |
| `type` | String | Sport type of the athlete record (e.g., "basketball"). |
| `first_name` | String | Athlete's given name (e.g., "Evan"). |
| `last_name` | String | Athlete's family name (e.g., "Turner"). |
| `full_name` | String | Athlete's complete name, first and last (e.g., "Evan Turner"). |
| `display_name` | String | Athlete's full name as shown on ESPN (e.g., "Evan Turner"). |
| `short_name` | String | Abbreviated athlete name, first initial plus last name (e.g., "E. Turner"). |
| `links` | String | JSON-encoded list of ESPN web link nodes for the athlete (e.g., the player card), each with href, rel, text, language and premium/external flags. |
| `slug` | String | URL-friendly lowercase hyphenated athlete name used in ESPN links (e.g., "evan-turner"). |
| `linked` | Boolean | Whether the athlete record is linked to related ESPN entities or pages (true/false). |
| `alternate_ids_opta` | String | Opta id of the player. |
| `position_$ref` | String | URL of the ESPN Core API position resource for the athlete's position. |
| `position_id` | Int64 | ESPN numeric identifier of the athlete's position (e.g., 3). |
| `position_name` | String | Name of the athlete's position (e.g., "Guard"). |
| `position_display_name` | String | Full display label of the athlete's position (e.g., "Guard"). |
| `position_leaf` | Boolean | Whether the position is a leaf node in ESPN's position hierarchy, i.e., has no sub-positions (true/false). |
| `team_$ref` | String | URL of the ESPN Core API team resource for the athlete's team, scoped to a season. |
| `status_id` | Int64 | ESPN numeric identifier of the athlete's roster status (e.g., 2). |
| `status_name` | String | Name of the athlete's roster status (e.g., "Inactive"). |
| `status_type` | String | Lowercase code for the athlete's roster status type (e.g., "inactive"). |
| `status_abbreviation` | String | Short label for the athlete's roster status (e.g., "Inactive"). |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_rugby_league_player_core-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_rugby_league_player_core-example}

```python
espn_rugby_league_player_core(league='3', athlete_id='292355')
```

## espn_rugby_league_games

Events.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/rugby-league/leagues/3/events`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/rugby-league/leagues/3/events?limit=500](https://sports.core.api.espn.com/v2/sports/rugby-league/leagues/3/events?limit=500)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `3` (required; no default). `3`, the NRL: the only league https://sports.core.api.espn.com/v2/sports/rugby-league/leagues lists. |
| `dates` | `dates` |  |  | `Y` | Date or date range filter (YYYYMMDD or YYYYMMDD-YYYYMMDD). |
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |

### Returns {#espn_rugby_league_games-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API event resource the row links to, e.g. "http://sports.core.api.espn.com/v2/sports/basketball/leagues/nba/events/{event_id}". |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`follow_links=True`** — ESPN answers this list with links only. Pass True to fetch what each link points to and return its fields as columns beside the link: one more request per row, ten at a time.

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_rugby_league_games-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_rugby_league_games-example}

```python
espn_rugby_league_games(league='3')
```

## espn_rugby_league_game

Event.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/rugby-league/leagues/3/events/{event_id}`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/rugby-league/leagues/3/events/604844](https://sports.core.api.espn.com/v2/sports/rugby-league/leagues/3/events/604844)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `3` (required; no default). `3`, the NRL: the only league https://sports.core.api.espn.com/v2/sports/rugby-league/leagues lists. |
| `event_id` | `event_id` |  | `Y` |  | event_id path parameter. |

### Returns {#espn_rugby_league_game-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API resource for this event (game), the canonical link to the event record. |
| `id` | Int64 | ESPN numeric identifier for the event (game). |
| `uid` | String | ESPN universal identifier string for the event, which combines the sport, league and event id. |
| `date` | String | Scheduled start date and time of the event in ISO 8601 UTC form (e.g., "2025-10-22T00:00Z"). |
| `name` | String | Full event name, normally the matchup written as away team at home team. |
| `short_name` | String | Abbreviated event name using team abbreviations, normally away at home. |
| `time_valid` | Boolean | Whether the event's scheduled start time is confirmed. True means the listed time is valid, and false means it is a placeholder. |
| `competitions` | String | JSON-encoded list of the event's competition nodes, each holding the matchup details (teams, status, and similar) for the game. |
| `links` | String | JSON-encoded list of web link objects for the event, each with a relation type and an href URL. |
| `venues` | String | JSON-encoded list of venue nodes where the event is played, with fields such as venue name, address and indoor flag. |
| `season_$ref` | String | URL of the ESPN Core API season resource that the event belongs to. |
| `season_type_$ref` | String | URL of the ESPN Core API season type resource (e.g., regular season or postseason) that the event belongs to. |
| `week_$ref` | String | URL of the ESPN Core API week the game belongs to. |
| `league_$ref` | String | URL of the ESPN Core API league resource (e.g., the NBA) that the event belongs to. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_rugby_league_game-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_rugby_league_game-example}

```python
espn_rugby_league_game(league='3', event_id='604844')
```

## espn_rugby_league_teams_core

Teams core.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/rugby-league/leagues/3/teams`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/rugby-league/leagues/3/teams?limit=1000&page=1](https://sports.core.api.espn.com/v2/sports/rugby-league/leagues/3/teams?limit=1000&page=1)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `3` (required; no default). `3`, the NRL: the only league https://sports.core.api.espn.com/v2/sports/rugby-league/leagues lists. |
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |
| `page` | `page` |  |  | `Y` | page query parameter. |

### Returns {#espn_rugby_league_teams_core-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | Core v2 URL of one team in the league (.../teams/{team_id}); one row per team on the requested page. |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`follow_links=True`** — ESPN answers this list with links only. Pass True to fetch what each link points to and return its fields as columns beside the link: one more request per row, ten at a time.

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_rugby_league_teams_core-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_rugby_league_teams_core-example}

```python
espn_rugby_league_teams_core(league='3')
```

### See Also {#espn_rugby_league_teams_core-see-also}

- [`espn_rugby_league_teams_site`](../site.md#espn_rugby_league_teams_site) — the team list itself, with names and ids (Site v2).

## espn_rugby_league_team_core

Team core.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/rugby-league/leagues/3/teams/{team_id}`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/rugby-league/leagues/3/teams/289199](https://sports.core.api.espn.com/v2/sports/rugby-league/leagues/3/teams/289199)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `3` (required; no default). `3`, the NRL: the only league https://sports.core.api.espn.com/v2/sports/rugby-league/leagues lists. |
| `team_id` | `team_id` |  | `Y` |  | team_id path parameter. |

### Returns {#espn_rugby_league_team_core-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API resource for this team in the given season (the team record itself). |
| `id` | Int64 | ESPN numeric team identifier (e.g., 4). |
| `guid` | String | ESPN globally unique identifier (UUID) for the team. |
| `uid` | String | ESPN universal identifier string encoding sport, league and team (e.g., "s:40~l:46~t:4"). |
| `slug` | String | Lowercase hyphenated URL slug for the team (e.g., "chicago-bulls"). |
| `name` | String | Team nickname without the location (e.g., "Bulls"). |
| `abbreviation` | String | Short uppercase team code used by ESPN (e.g., "CHI"). |
| `display_name` | String | Full team name combining location and nickname (e.g., "Chicago Bulls"). |
| `short_display_name` | String | Shortened display name of the team, typically the nickname (e.g., "Bulls"). |
| `is_active` | Boolean | Whether the team is currently active in the league. |
| `is_all_star` | Boolean | Whether the team is an All-Star exhibition team rather than a regular franchise team. |
| `logos` | String | JSON-encoded list of team logo image nodes, each with href, width, height, rel and last-updated timestamp. |
| `links` | String | JSON-encoded list of ESPN web link nodes for the team (e.g., the clubhouse page), each with href, rel, text, language and premium/external flags. |
| `is_national` | Boolean | True for a national team. |
| `form` | String | Results of the last five games, W, L or D (e.g. "WWWWL"). |
| `record_$ref` | String | URL of the ESPN Core API resource for the team's win-loss records for the season. |
| `venue_$ref` | String | URL of the ESPN Core API resource for the team's home venue. |
| `venue_id` | Int64 | ESPN numeric identifier for the home venue (e.g., 1847). |
| `venue_guid` | String | ESPN globally unique identifier (UUID) for the home venue. |
| `venue_full_name` | String | Full name of the team's home venue (e.g., "United Center"). |
| `venue_grass` | Boolean | Whether the home venue has a natural grass playing surface. |
| `venue_indoor` | Boolean | Whether the home venue is an indoor facility. |
| `venue_images` | String | JSON-encoded list of image nodes for the home venue, each with href, width, height and rel. |
| `groups_$ref` | String | URL of the ESPN Core API resource for the league groups (conference/division) the team belongs to in the season. |
| `notes_$ref` | String | URL of the ESPN Core API resource listing notes attached to the team. |
| `events_$ref` | String | URL of the ESPN Core API resource listing the team's events (games) for the season. |
| `default_league_$ref` | String | URL of the ESPN Core API league ESPN files the team under. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_rugby_league_team_core-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_rugby_league_team_core-example}

```python
espn_rugby_league_team_core(league='3', team_id='289199')
```

### See Also {#espn_rugby_league_team_core-see-also}

- [`espn_rugby_league_team`](../site.md#espn_rugby_league_team) — the same team from Site v2.

## espn_rugby_league_venues

Venues.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/rugby-league/leagues/3/venues`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/rugby-league/leagues/3/venues?limit=1000](https://sports.core.api.espn.com/v2/sports/rugby-league/leagues/3/venues?limit=1000)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `3` (required; no default). `3`, the NRL: the only league https://sports.core.api.espn.com/v2/sports/rugby-league/leagues lists. |
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |

### Returns {#espn_rugby_league_venues-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API venue resource this row links to (e.g., "http://sports.core.api.espn.com/v2/sports/basketball/leagues/nba/venues/14"), which returns the venue's full details. |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`follow_links=True`** — ESPN answers this list with links only. Pass True to fetch what each link points to and return its fields as columns beside the link: one more request per row, ten at a time.

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_rugby_league_venues-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_rugby_league_venues-example}

```python
espn_rugby_league_venues(league='3')
```

## espn_rugby_league_venue

Venue.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/rugby-league/leagues/3/venues/{venue_id}`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/rugby-league/leagues/3/venues/289224](https://sports.core.api.espn.com/v2/sports/rugby-league/leagues/3/venues/289224)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `3` (required; no default). `3`, the NRL: the only league https://sports.core.api.espn.com/v2/sports/rugby-league/leagues lists. |
| `venue_id` | `venue_id` |  | `Y` |  | venue_id path parameter. |

### Returns {#espn_rugby_league_venue-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API venue resource this row links to (e.g., "http://sports.core.api.espn.com/v2/sports/football/leagues/nfl/venues/3663"). |
| `id` | Int64 | Numeric identifier of the venue in the source's own id system. |
| `guid` | String | ESPN globally unique identifier (UUID string) for the venue. |
| `full_name` | String | Full official name of the venue (e.g., "Burke-Tarr Stadium"). |
| `short_name` | String | Venue name shortened for narrow tables. |
| `grass` | Boolean | Whether the venue's playing surface is natural grass (true) or artificial turf (false). |
| `indoor` | Boolean | Whether the venue is an indoor (enclosed or domed) stadium (true) or an outdoor one (false). |
| `images` | String | JSON-encoded list of venue images; often empty. |
| `address_city` | String | City or town the venue is in. |
| `address_state` | String | State or region; for rugby, sometimes the country. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_rugby_league_venue-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_rugby_league_venue-example}

```python
espn_rugby_league_venue(league='3', venue_id=289224)
```

## espn_rugby_league_franchises

Franchises.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/rugby-league/leagues/3/franchises`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/rugby-league/leagues/3/franchises?limit=200](https://sports.core.api.espn.com/v2/sports/rugby-league/leagues/3/franchises?limit=200)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `3` (required; no default). `3`, the NRL: the only league https://sports.core.api.espn.com/v2/sports/rugby-league/leagues lists. |
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |

### Returns {#espn_rugby_league_franchises-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API franchise resource this row links to (e.g., "http://sports.core.api.espn.com/v2/sports/basketball/leagues/nba/franchises/1"), which returns that franchise's full record. |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`follow_links=True`** — ESPN answers this list with links only. Pass True to fetch what each link points to and return its fields as columns beside the link: one more request per row, ten at a time.

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_rugby_league_franchises-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_rugby_league_franchises-example}

```python
espn_rugby_league_franchises(league='3')
```

## espn_rugby_league_franchise

Franchise.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/rugby-league/leagues/3/franchises/{franchise_id}`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/rugby-league/leagues/3/franchises/289194](https://sports.core.api.espn.com/v2/sports/rugby-league/leagues/3/franchises/289194)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `3` (required; no default). `3`, the NRL: the only league https://sports.core.api.espn.com/v2/sports/rugby-league/leagues lists. |
| `franchise_id` | `franchise_id` |  | `Y` |  | franchise_id path parameter. |

### Returns {#espn_rugby_league_franchise-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API franchise resource for this franchise. |
| `id` | Int64 | Numeric identifier of the franchise in the source's own id system. |
| `uid` | String | ESPN universal identifier for the franchise, composed of sport, league and franchise ids (e.g., "s:40~l:46~f:2"). |
| `slug` | String | Lowercase hyphenated URL-friendly identifier for the franchise (e.g., "boston-celtics"). |
| `name` | String | Franchise nickname without the location (e.g., "Celtics"). |
| `abbreviation` | String | Short alphabetic code for the franchise (e.g., "BOS"). |
| `display_name` | String | Full franchise name combining location and nickname (e.g., "Boston Celtics"). |
| `short_display_name` | String | Shortened display name for the franchise, usually the nickname (e.g., "Celtics"). |
| `is_active` | Boolean | Whether the franchise is currently active in the league. |
| `logos` | String | JSON-encoded list of logo images. |
| `venue_$ref` | String | URL of the ESPN Core API venue resource for the franchise's home arena. |
| `venue_id` | Int64 | ESPN numeric identifier of the home venue. |
| `venue_guid` | String | Globally unique identifier (GUID) of the home venue. |
| `venue_full_name` | String | Full official name of the franchise's home venue (e.g., "TD Garden"). |
| `venue_address_city` | String | City where the franchise's home venue is located (e.g., "Boston"). |
| `venue_address_state` | String | Two-letter state abbreviation where the home venue is located (e.g., "MA"). |
| `venue_grass` | Boolean | Whether the home venue has a natural grass playing surface; false for indoor venues such as basketball arenas. |
| `venue_indoor` | Boolean | Whether the home venue is an indoor facility. |
| `venue_images` | String | JSON-encoded list of image nodes for the home venue, each with alt text, height, width, href URL and rel tags. |
| `team_$ref` | String | URL of the ESPN Core API season-specific team resource linked to this franchise. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_rugby_league_franchise-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_rugby_league_franchise-example}

```python
espn_rugby_league_franchise(league='3', franchise_id=289194)
```

## espn_rugby_league_positions

Positions.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/rugby-league/leagues/3/positions`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/rugby-league/leagues/3/positions?limit=200](https://sports.core.api.espn.com/v2/sports/rugby-league/leagues/3/positions?limit=200)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `3` (required; no default). `3`, the NRL: the only league https://sports.core.api.espn.com/v2/sports/rugby-league/leagues lists. |
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |

### Returns {#espn_rugby_league_positions-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API position resource this row links to (e.g., http://sports.core.api.espn.com/v2/sports/basketball/leagues/nba/positions/0), which holds the position's details. |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`follow_links=True`** — ESPN answers this list with links only. Pass True to fetch what each link points to and return its fields as columns beside the link: one more request per row, ten at a time.

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_rugby_league_positions-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_rugby_league_positions-example}

```python
espn_rugby_league_positions(league='3')
```

## espn_rugby_league_position

Position.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/rugby-league/leagues/3/positions/{position_id}`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/rugby-league/leagues/3/positions/1](https://sports.core.api.espn.com/v2/sports/rugby-league/leagues/3/positions/1)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `3` (required; no default). `3`, the NRL: the only league https://sports.core.api.espn.com/v2/sports/rugby-league/leagues lists. |
| `position_id` | `position_id` |  | `Y` |  | position_id path parameter. |

### Returns {#espn_rugby_league_position-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API position resource for this position (e.g., Point Guard). |
| `id` | Int64 | ESPN numeric identifier for the position within the positions resource (e.g., 1). |
| `name` | String | Name of the position as ESPN labels it (e.g., "Point Guard"). |
| `display_name` | String | Full human-readable label for the position (e.g., "Point Guard"). |
| `leaf` | Boolean | Whether the position is a leaf in the position hierarchy, meaning it has no more specific child positions; TRUE for specific positions like Point Guard. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_rugby_league_position-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_rugby_league_position-example}

```python
espn_rugby_league_position(league='3', position_id='1')
```
