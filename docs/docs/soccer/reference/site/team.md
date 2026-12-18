---
title: "Soccer (all) — ESPN site API (v2) — Team"
sidebar_label: "Team"
sidebar_position: 1
description: "Soccer (all) — ESPN site API (v2) — Team — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# Soccer (all) — ESPN site API (v2) — Team

## espn_soccer_teams_site

Teams site.

**Endpoint URL:** `GET https://site.api.espn.com/apis/site/v2/sports/soccer/eng.1/teams`

**Valid URL:** [https://site.api.espn.com/apis/site/v2/sports/soccer/eng.1/teams?limit=1000](https://site.api.espn.com/apis/site/v2/sports/soccer/eng.1/teams?limit=1000)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `eng.1` (required; no default). ESPN lists every slug (`eng.1`, `esp.1`, `uefa.champions`, ...) at https://sports.core.api.espn.com/v2/sports/soccer/leagues?limit=1000 (the default page holds 25): the slug is the path segment after `/leagues/` in each item's `$ref`. |
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |

### Returns {#espn_soccer_teams_site-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `team_id` | String | ESPN numeric identifier for the team. |
| `display_name` | String | Full display name of the team (e.g. 'Los Angeles Lakers'). |
| `abbreviation` | String | Team abbreviation. |
| `location` | String | Team location/city. |
| `name` | String | Short team name, typically the mascot (e.g. 'Lakers'). |
| `short_display_name` | String | Short team display name. |
| `nickname` | String | Alternative nickname used by ESPN for the team. |
| `slug` | String | URL slug for the team. |
| `uid` | String | ESPN universal id for the team. |
| `color` | String | Primary team color (hex). |
| `alternate_color` | String | Secondary team color (hex). |
| `is_active` | Boolean | Whether the team is currently active. |
| `is_all_star` | Boolean | Whether the team is an all-star side. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_soccer_teams_site-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_soccer_teams_site-example}

```python
espn_soccer_teams_site(league='eng.1')
```

### See Also {#espn_soccer_teams_site-see-also}

- [`espn_soccer_teams_core`](../core/other.md#espn_soccer_teams_core) — the Core v2 index of team `$ref` pointers.

## espn_soccer_team

Team.

**Endpoint URL:** `GET https://site.api.espn.com/apis/site/v2/sports/soccer/eng.1/teams/{team_id}`

**Valid URL:** [https://site.api.espn.com/apis/site/v2/sports/soccer/eng.1/teams/4](https://site.api.espn.com/apis/site/v2/sports/soccer/eng.1/teams/4)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `eng.1` (required; no default). ESPN lists every slug (`eng.1`, `esp.1`, `uefa.champions`, ...) at https://sports.core.api.espn.com/v2/sports/soccer/leagues?limit=1000 (the default page holds 25): the slug is the path segment after `/leagues/` in each item's `$ref`. |
| `team_id` | `team_id` |  | `Y` |  | team_id path parameter. |

### Returns {#espn_soccer_team-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `team_abbreviation` | String | Short uppercase team code used by ESPN (e.g., "CHI"). |
| `team_alternate_color` | String | Secondary team color as a hex RGB string without the leading hash (e.g., "000000"). |
| `team_color` | String | Primary team color as a hex RGB string without the leading hash (e.g., "ce1141"). |
| `team_display_name` | String | Full team name including location and nickname (e.g., "Chicago Bulls"). |
| `team_franchise_$ref` | String | URL of the ESPN Core API franchise resource the team belongs to. |
| `team_franchise_abbreviation` | String | Short uppercase code for the franchise, as given on the franchise resource. |
| `team_franchise_color` | String | Franchise primary color as a hex RGB string without the leading hash. |
| `team_franchise_display_name` | String | Full franchise name including location and nickname. |
| `team_franchise_id` | Int64 | ESPN numeric identifier of the franchise. |
| `team_franchise_is_active` | Boolean | Whether the franchise is currently active (true) or defunct (false). |
| `team_franchise_location` | String | Location (city or region) portion of the franchise name. |
| `team_franchise_name` | String | Nickname portion of the franchise name, without the location. |
| `team_franchise_short_display_name` | String | Shortened display name of the franchise, typically the nickname. |
| `team_franchise_slug` | String | Lowercase hyphenated URL slug identifying the franchise. |
| `team_franchise_team_$ref` | String | URL of the ESPN Core API team resource that the franchise currently fields. |
| `team_franchise_uid` | String | ESPN universal identifier string for the franchise, composed of sport, league and franchise/team ids. |
| `team_franchise_venue_$ref` | String | URL of the ESPN Core API venue resource for the franchise's home venue. |
| `team_franchise_venue_address_city` | String | City where the franchise's home venue is located (e.g., "Chicago"). |
| `team_franchise_venue_address_state` | String | Two-letter state abbreviation where the franchise's home venue is located (e.g., "IL"). |
| `team_franchise_venue_full_name` | String | Full official name of the franchise's home venue (e.g., "United Center"). |
| `team_franchise_venue_grass` | Boolean | Whether the franchise's home venue has a natural grass playing surface. |
| `team_franchise_venue_guid` | String | ESPN globally unique identifier (GUID) of the franchise's home venue. |
| `team_franchise_venue_id` | Int64 | ESPN numeric identifier of the franchise's home venue. |
| `team_franchise_venue_images` | String | JSON-encoded list of image nodes (href, width, height, rel) for the franchise's home venue. |
| `team_franchise_venue_indoor` | Boolean | Whether the franchise's home venue is an indoor facility. |
| `team_franchise_venue_short_name` | String | Shortened name of the franchise's home venue (e.g., "United Center"). |
| `team_groups_id` | Int64 | ESPN numeric identifier of the group (such as a division or conference) the team belongs to. |
| `team_groups_is_conference` | Boolean | Whether the team's group is a conference (true) rather than a division (false). |
| `team_groups_parent_id` | Int64 | ESPN numeric identifier of the parent group that contains the team's group. |
| `team_id` | Int64 | ESPN numeric identifier of the team (e.g., 4). |
| `team_is_active` | Boolean | Whether the team is currently active in the league. |
| `team_links` | String | JSON-encoded list of ESPN web links for the team (e.g., clubhouse), each with href, rel, text and language. |
| `team_location` | String | Location portion of the team name, usually the city or region (e.g., "Chicago"). |
| `team_logos` | String | JSON-encoded list of team logo image nodes, each with href, width, height, rel and last-updated timestamp. |
| `team_name` | String | Team nickname without the location. |
| `team_next_event` | String | JSON-encoded list of the team's upcoming scheduled event(s). |
| `team_record_items` | String | JSON-encoded list of the team's record entries (e.g., overall, home, road), each with a summary and stats. |
| `team_short_display_name` | String | Shortened team display name, typically the nickname (e.g., "Bulls"). |
| `team_slug` | String | Lowercase hyphenated URL slug for the team (e.g., "chicago-bulls"). |
| `team_standing_summary` | String | Text summary of the team's current standing, such as its rank within its division or conference. |
| `team_uid` | String | ESPN universal identifier string for the team, composed of sport, league and team ids (e.g., "s:40~l:46~t:4"). |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_soccer_team-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_soccer_team-example}

```python
espn_soccer_team(league='eng.1', team_id='4')
```

### See Also {#espn_soccer_team-see-also}

- [`espn_soccer_team_core`](../core/other.md#espn_soccer_team_core) — the same team from Core v2.

## espn_soccer_team_roster

Team roster.

**Endpoint URL:** `GET https://site.api.espn.com/apis/site/v2/sports/soccer/eng.1/teams/{team_id}/roster`

**Valid URL:** [https://site.api.espn.com/apis/site/v2/sports/soccer/eng.1/teams/4/roster?limit=500](https://site.api.espn.com/apis/site/v2/sports/soccer/eng.1/teams/4/roster?limit=500)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `eng.1` (required; no default). ESPN lists every slug (`eng.1`, `esp.1`, `uefa.champions`, ...) at https://sports.core.api.espn.com/v2/sports/soccer/leagues?limit=1000 (the default page holds 25): the slug is the path segment after `/leagues/` in each item's `$ref`. |
| `team_id` | `team_id` |  | `Y` |  | team_id path parameter. |
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |

### Returns {#espn_soccer_team_roster-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `athlete_id` | String | ESPN numeric identifier for the athlete. |
| `uid` | String | ESPN universal id for the athlete. |
| `first_name` | String | Athlete's first (given) name. |
| `last_name` | String | Athlete's last (family) name. |
| `display_name` | String | Athlete's full display name as shown on ESPN. |
| `short_name` | String | Athlete's abbreviated display name (e.g. 'L. James'). |
| `jersey` | String | Athlete's jersey number as a string. |
| `age` | Int64 | Athlete age in years. |
| `date_of_birth` | String | Athlete date of birth (ISO 8601). |
| `height` | Float64 | Athlete height in inches. |
| `display_height` | String | Athlete height, formatted for display. |
| `weight` | Float64 | Athlete weight in pounds. |
| `display_weight` | String | Athlete weight, formatted for display. |
| `position` | String | Position abbreviation. |
| `position_name` | String | Full position name (e.g. 'Point Guard', 'Goalkeeper'). |
| `birth_city` | String | Athlete birth city. |
| `birth_country` | String | Athlete birth country. |
| `citizenship` | String | Athlete citizenship. |
| `gender` | String | Athlete gender. |
| `slug` | String | URL slug for the athlete. |
| `status` | String | Roster status (e.g. Active). |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_soccer_team_roster-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_soccer_team_roster-example}

```python
espn_soccer_team_roster(league='eng.1', team_id='4')
```

## espn_soccer_team_schedule

Team schedule.

**Endpoint URL:** `GET https://site.api.espn.com/apis/site/v2/sports/soccer/eng.1/teams/{team_id}/schedule`

**Valid URL:** [https://site.api.espn.com/apis/site/v2/sports/soccer/eng.1/teams/4/schedule](https://site.api.espn.com/apis/site/v2/sports/soccer/eng.1/teams/4/schedule)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `eng.1` (required; no default). ESPN lists every slug (`eng.1`, `esp.1`, `uefa.champions`, ...) at https://sports.core.api.espn.com/v2/sports/soccer/leagues?limit=1000 (the default page holds 25): the slug is the path segment after `/leagues/` in each item's `$ref`. |
| `team_id` | `team_id` |  | `Y` |  | team_id path parameter. |
| `season` | `season` |  |  | `Y` | Season year (e.g. 2024). |

### Returns {#espn_soccer_team_schedule-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `id` | Int64 | ESPN numeric event identifier. |
| `date` | String | Event timestamp (ISO 8601, UTC). |
| `name` | String | Full event name (e.g. 'Team A at Team B'). |
| `short_name` | String | Abbreviated event name (e.g. 'TA @ TB'). |
| `time_valid` | Boolean | Whether the event time is confirmed. |
| `competitions` | String | Competition detail (list of dicts, stringified): competitors, venue, status. |
| `links` | String | Related links (list, stringified). |
| `season_year` | Int64 | Four-digit season year. |
| `season_display_name` | String | Human-readable season label (e.g. '2024-25'). |
| `season_type_id` | Int64 | ESPN numeric identifier for the season type. |
| `season_type_type` | Int64 | Season type numeric code. |
| `season_type_name` | String | Season type name (e.g. Regular Season). |
| `season_type_abbreviation` | String | Season type abbreviation. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_soccer_team_schedule-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_soccer_team_schedule-example}

```python
espn_soccer_team_schedule(league='eng.1', team_id='4')
```

## espn_soccer_team_record

Deprecated, removed in 0.4.0; use `espn_soccer_team` instead. ESPN answers this team route with an empty object.

**Endpoint URL:** `GET https://site.api.espn.com/apis/site/v2/sports/soccer/eng.1/teams/{team_id}/record`

**Valid URL:** [https://site.api.espn.com/apis/site/v2/sports/soccer/eng.1/teams/4/record](https://site.api.espn.com/apis/site/v2/sports/soccer/eng.1/teams/4/record)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `eng.1` (required; no default). ESPN lists every slug (`eng.1`, `esp.1`, `uefa.champions`, ...) at https://sports.core.api.espn.com/v2/sports/soccer/leagues?limit=1000 (the default page holds 25): the slug is the path segment after `/leagues/` in each item's `$ref`. |
| `team_id` | `team_id` |  | `Y` |  | team_id path parameter. |

### Returns {#espn_soccer_team_record-returns}

**`return_parsed=True`** (default) — the output of `parse_items`; pass `return_as_pandas=True` for a `pandas.DataFrame`.

No returns table is published for this endpoint: deprecated (replaced by team): Site v2 answers an empty object in nba, wnba, mbb, wbb, nfl, cfb, mlb and nhl for a real team id (2026-12-15); no capture is possible.

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_soccer_team_record-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_soccer_team_record-example}

```python
espn_soccer_team_record(league='eng.1', team_id='4')
```

### See Also {#espn_soccer_team_record-see-also}

- [`espn_soccer_team`](team.md#espn_soccer_team) — its replacement; this wrapper is deprecated.

## espn_soccer_team_depthcharts

Team depth charts.

**Endpoint URL:** `GET https://site.api.espn.com/apis/site/v2/sports/soccer/eng.1/teams/{team_id}/depthcharts`

**Valid URL:** [https://site.api.espn.com/apis/site/v2/sports/soccer/eng.1/teams/4/depthcharts](https://site.api.espn.com/apis/site/v2/sports/soccer/eng.1/teams/4/depthcharts)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `eng.1` (required; no default). ESPN lists every slug (`eng.1`, `esp.1`, `uefa.champions`, ...) at https://sports.core.api.espn.com/v2/sports/soccer/leagues?limit=1000 (the default page holds 25): the slug is the path segment after `/leagues/` in each item's `$ref`. |
| `team_id` | `team_id` |  | `Y` |  | team_id path parameter. |

### Returns {#espn_soccer_team_depthcharts-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season the depth chart belongs to (payload season.year). |
| `season_type` | Int64 | Season type of the depth chart (payload season.type; 2 regular season, 4 off season). |
| `team_id` | Int64 | ESPN team id (Int64), read from the payload's inline team object (team.id, sent as a string such as "4"); the same on every row. |
| `team_display_name` | String | Full name of the team (e.g., "Cincinnati Bengals"). |
| `team_abbreviation` | String | Abbreviation of the team (e.g., "CIN"). |
| `group_id` | Int64 | ESPN id of the depth-chart group (e.g., 16 for the NFL's "Base 4-3 D"). |
| `group_name` | String | Name of the depth-chart group (e.g., "3WR 1TE", "Special Teams", "Power Play"; "Depth Chart" where a league has one group). |
| `position_slot` | String | ESPN's key for the slot (e.g., "wr1", "lde", "c"); it tells apart slots that share a position, such as NFL's three wide-receiver spots. |
| `position_id` | Int64 | ESPN position id of the slot. |
| `position_abbreviation` | String | Abbreviation of the slot's position (e.g., "WR", "LDE"). |
| `position_name` | String | Full name of the slot's position (e.g., "Wide Receiver"). |
| `depth_rank` | Int64 | The athlete's place in the slot's list, from 1 (1 = the starter). |
| `athlete_id` | Int64 | ESPN athlete id (Int64), read from the athlete entry's own id in the slot's athletes list (inline, sent as a string, no $ref). |
| `athlete_display_name` | String | Full name of the athlete. |
| `athlete_short_name` | String | Short name of the athlete (e.g., "B. Cook"). |
| `espn_timestamp` | String | Time ESPN stamped on the payload (ISO-8601 UTC, e.g., "2026-12-15T16:55:43Z"). |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_soccer_team_depthcharts-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_soccer_team_depthcharts-example}

```python
espn_soccer_team_depthcharts(league='eng.1', team_id='4')
```

## espn_soccer_team_injuries

Deprecated, removed in 0.4.0; use `espn_soccer_injuries` instead. ESPN answers this team route with an empty object.

**Endpoint URL:** `GET https://site.api.espn.com/apis/site/v2/sports/soccer/eng.1/teams/{team_id}/injuries`

**Valid URL:** [https://site.api.espn.com/apis/site/v2/sports/soccer/eng.1/teams/4/injuries](https://site.api.espn.com/apis/site/v2/sports/soccer/eng.1/teams/4/injuries)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `eng.1` (required; no default). ESPN lists every slug (`eng.1`, `esp.1`, `uefa.champions`, ...) at https://sports.core.api.espn.com/v2/sports/soccer/leagues?limit=1000 (the default page holds 25): the slug is the path segment after `/leagues/` in each item's `$ref`. |
| `team_id` | `team_id` |  | `Y` |  | team_id path parameter. |

### Returns {#espn_soccer_team_injuries-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `id` | Int64 | ESPN numeric identifier for the team. |
| `display_name` | String | Team's full display name as shown on ESPN (e.g., "Atlanta Hawks"); each row is one team. |
| `injuries` | String | Injury entries for the team's athletes (list of dicts, stringified): each names the athlete and carries status, type, details, dates and ESPN's comments. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_soccer_team_injuries-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_soccer_team_injuries-example}

```python
espn_soccer_team_injuries(league='eng.1', team_id='4')
```

### See Also {#espn_soccer_team_injuries-see-also}

- [`espn_soccer_injuries`](other.md#espn_soccer_injuries) — its replacement; this wrapper is deprecated.

## espn_soccer_team_transactions

Deprecated, removed in 0.4.0; use `espn_soccer_transactions` instead. ESPN answers this team route with an empty object.

**Endpoint URL:** `GET https://site.api.espn.com/apis/site/v2/sports/soccer/eng.1/teams/{team_id}/transactions`

**Valid URL:** [https://site.api.espn.com/apis/site/v2/sports/soccer/eng.1/teams/4/transactions](https://site.api.espn.com/apis/site/v2/sports/soccer/eng.1/teams/4/transactions)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `eng.1` (required; no default). ESPN lists every slug (`eng.1`, `esp.1`, `uefa.champions`, ...) at https://sports.core.api.espn.com/v2/sports/soccer/leagues?limit=1000 (the default page holds 25): the slug is the path segment after `/leagues/` in each item's `$ref`. |
| `team_id` | `team_id` |  | `Y` |  | team_id path parameter. |

### Returns {#espn_soccer_team_transactions-returns}

**`return_parsed=True`** (default) — the output of `parse_items`; pass `return_as_pandas=True` for a `pandas.DataFrame`.

No returns table is published for this endpoint: deprecated (replaced by transactions): Site v2 answers an empty object in nba, wnba, mbb, wbb, nfl, cfb, mlb and nhl for a real team id (2026-12-15); no capture is possible.

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_soccer_team_transactions-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_soccer_team_transactions-example}

```python
espn_soccer_team_transactions(league='eng.1', team_id='4')
```

### See Also {#espn_soccer_team_transactions-see-also}

- [`espn_soccer_transactions`](other.md#espn_soccer_transactions) — its replacement; this wrapper is deprecated.

## espn_soccer_team_history

Deprecated, removed in 0.4.0. ESPN answers this team route with an empty object.

**Endpoint URL:** `GET https://site.api.espn.com/apis/site/v2/sports/soccer/eng.1/teams/{team_id}/history`

**Valid URL:** [https://site.api.espn.com/apis/site/v2/sports/soccer/eng.1/teams/4/history](https://site.api.espn.com/apis/site/v2/sports/soccer/eng.1/teams/4/history)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `eng.1` (required; no default). ESPN lists every slug (`eng.1`, `esp.1`, `uefa.champions`, ...) at https://sports.core.api.espn.com/v2/sports/soccer/leagues?limit=1000 (the default page holds 25): the slug is the path segment after `/leagues/` in each item's `$ref`. |
| `team_id` | `team_id` |  | `Y` |  | team_id path parameter. |

### Returns {#espn_soccer_team_history-returns}

**`return_parsed=True`** (default) — the output of `parse_items`; pass `return_as_pandas=True` for a `pandas.DataFrame`.

No returns table is published for this endpoint: deprecated: Site v2 answers an empty object in nba, wnba, mbb, wbb, nfl, cfb, mlb and nhl for a real team id (2026-12-15); no capture is possible.

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_soccer_team_history-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_soccer_team_history-example}

```python
espn_soccer_team_history(league='eng.1', team_id='4')
```

## espn_soccer_team_news

Deprecated, removed in 0.4.0; use `espn_soccer_news` instead. ESPN answers this team route with an empty object.

**Endpoint URL:** `GET https://site.api.espn.com/apis/site/v2/sports/soccer/eng.1/teams/{team_id}/news`

**Valid URL:** [https://site.api.espn.com/apis/site/v2/sports/soccer/eng.1/teams/4/news?limit=50](https://site.api.espn.com/apis/site/v2/sports/soccer/eng.1/teams/4/news?limit=50)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `eng.1` (required; no default). ESPN lists every slug (`eng.1`, `esp.1`, `uefa.champions`, ...) at https://sports.core.api.espn.com/v2/sports/soccer/leagues?limit=1000 (the default page holds 25): the slug is the path segment after `/leagues/` in each item's `$ref`. |
| `team_id` | `team_id` |  | `Y` |  | team_id path parameter. |
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |

### Returns {#espn_soccer_team_news-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `id` | Int64 | ESPN numeric identifier for the article. |
| `now_id` | String | ESPN 'now' feed id. |
| `content_key` | String | Internal content key. |
| `data_source_identifier` | String | Source-system identifier. |
| `type` | String | Article type (Story, Media, HeadlineNews, etc.). |
| `headline` | String | Article headline. |
| `description` | String | Article summary/description. |
| `last_modified` | String | Last-modified timestamp (ISO 8601). |
| `published` | String | Publish timestamp (ISO 8601). |
| `images` | String | Article images (list, stringified). |
| `categories` | String | Article categories (list, stringified). |
| `premium` | Boolean | Whether the article is premium/paywalled. |
| `byline` | String | Author byline string as published by ESPN. |
| `links_web_href` | String | Web article URL. |
| `links_mobile_href` | String | Mobile article URL. |
| `links_api_self_href` | String | ESPN API canonical self-link for the article resource. |
| `links_app_sportscenter_href` | String | SportsCenter app deep link. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_soccer_team_news-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_soccer_team_news-example}

```python
espn_soccer_team_news(league='eng.1', team_id='4')
```

### See Also {#espn_soccer_team_news-see-also}

- [`espn_soccer_news`](other.md#espn_soccer_news) — its replacement; this wrapper is deprecated.

## espn_soccer_team_leaders

Deprecated, removed in 0.4.0; use `espn_soccer_season_type_leaders` instead. ESPN answers this team route with an empty object.

**Endpoint URL:** `GET https://site.api.espn.com/apis/site/v2/sports/soccer/eng.1/teams/{team_id}/leaders`

**Valid URL:** [https://site.api.espn.com/apis/site/v2/sports/soccer/eng.1/teams/4/leaders](https://site.api.espn.com/apis/site/v2/sports/soccer/eng.1/teams/4/leaders)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `eng.1` (required; no default). ESPN lists every slug (`eng.1`, `esp.1`, `uefa.champions`, ...) at https://sports.core.api.espn.com/v2/sports/soccer/leagues?limit=1000 (the default page holds 25): the slug is the path segment after `/leagues/` in each item's `$ref`. |
| `team_id` | `team_id` |  | `Y` |  | team_id path parameter. |

### Returns {#espn_soccer_team_leaders-returns}

**`return_parsed=True`** (default) — the output of `parse_items`; pass `return_as_pandas=True` for a `pandas.DataFrame`.

No returns table is published for this endpoint: deprecated (replaced by season_type_leaders): Site v2 answers an empty object in nba, wnba, mbb, wbb, nfl, cfb, mlb and nhl for a real team id (2026-12-15); no capture is possible.

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_soccer_team_leaders-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_soccer_team_leaders-example}

```python
espn_soccer_team_leaders(league='eng.1', team_id='4')
```

### See Also {#espn_soccer_team_leaders-see-also}

- [`espn_soccer_season_type_leaders`](../core/season.md#espn_soccer_season_type_leaders) — its replacement; this wrapper is deprecated.
