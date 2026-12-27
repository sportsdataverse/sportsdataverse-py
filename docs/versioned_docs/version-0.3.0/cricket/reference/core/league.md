---
title: "Cricket — ESPN core API (v2) — League"
sidebar_label: "League"
sidebar_position: 3
description: "Cricket — ESPN core API (v2) — League — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# Cricket — ESPN core API (v2) — League

## espn_cricket_league_root

Deprecated, removed in 0.4.0. League root.

:::warning[Deprecated]

`espn_cricket_league_root` warns when called and is removed in 0.4.0. ESPN Core v2 serves no cricket: /v2/sports/cricket/leagues lists no leagues, and /v2/sports/cricket/leagues/8048 answers HTTP 400 "Invalid sport/league combination" for every route (checked 2026-12-03). Use the Site v2 cricket wrappers instead (espn_cricket_scoreboard, espn_cricket_summary, espn_cricket_standings, espn_cricket_news).

:::

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048](https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `8048` (required; no default). ESPN names cricket leagues by number (`'8048'`, the IPL, is the one this family's Site v2 routes are verified on). No ESPN route lists them all; https://site.api.espn.com/apis/site/v2/sports/cricket/scorepanel lists those in play, each with its numeric `slug` (when that is empty, its `id`, which works the same). |

### Returns {#espn_cricket_league_root-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API resource for this league record (e.g., the NBA league root). |
| `abbreviation` | String | Short abbreviation of the league (e.g., "NBA"). |
| `color` | String | Primary brand color of the league, as a hex RGB string without the leading hash (e.g., "253b73"). |
| `display_name` | String | Display name of the league (e.g., "NBA"). |
| `gender` | String | Gender of the league's competitors, as an uppercase string (e.g., "MALE"). |
| `guid` | String | ESPN globally unique identifier (UUID) for the league. |
| `id` | Int64 | ESPN numeric identifier for the league (e.g., 46 for the NBA). |
| `is_tournament` | Boolean | Whether the league is a tournament-style competition rather than a standing league. |
| `links` | String | JSON-encoded list of link nodes for the league's ESPN web pages, each with href, text, rel, language and access flags. |
| `logos` | String | JSON-encoded list of league logo image nodes, each with href, width, height, rel and last-updated timestamp. |
| `name` | String | Full official name of the league (e.g., "National Basketball Association"). |
| `short_name` | String | Short name of the league (e.g., "NBA"). |
| `slug` | String | URL-friendly lowercase identifier for the league (e.g., "nba"). |
| `uid` | String | ESPN universal identifier for the league, combining sport and league ids (e.g., "s:40~l:46"). |
| `athletes_$ref` | String | URL of the ESPN Core API athletes resource for the league. |
| `awards_$ref` | String | URL of the ESPN Core API awards resource for the league. |
| `calendar_$ref` | String | URL of the ESPN Core API calendar resource for the league. |
| `draft_$ref` | String | URL of the ESPN Core API draft resource for the league's current season. |
| `events_$ref` | String | URL of the ESPN Core API events resource listing the league's games. |
| `franchises_$ref` | String | URL of the ESPN Core API franchises resource for the league. |
| `group_$ref` | String | URL of the ESPN Core API group resource (league-level group within the current season type). |
| `groups_$ref` | String | URL of the ESPN Core API groups resource (conferences/divisions) for the current season type. |
| `leaders_$ref` | String | URL of the ESPN Core API statistical leaders resource for the league. |
| `notes_$ref` | String | URL of the ESPN Core API notes resource for the league. |
| `rankings_$ref` | String | URL of the ESPN Core API rankings resource for the league. |
| `season_$ref` | String | URL of the ESPN Core API resource for the league's current season. |
| `season_athletes_$ref` | String | URL of the ESPN Core API athletes resource for the current season. |
| `season_coaches_$ref` | String | URL of the ESPN Core API coaches resource for the current season. |
| `season_display_name` | String | Display label of the current season (e.g., "2026-27"). |
| `season_end_date` | String | End date and time of the current season as an ISO 8601 UTC timestamp (e.g., "2027-06-26T06:59Z"). |
| `season_futures_$ref` | String | URL of the ESPN Core API futures (betting odds) resource for the current season. |
| `season_power_index_leaders_$ref` | String | URL of the ESPN Core API power index leaders resource for the current season. |
| `season_power_indexes_$ref` | String | URL of the ESPN Core API power indexes resource for the current season. |
| `season_rankings_$ref` | String | URL of the ESPN Core API rankings resource for the current season. |
| `season_start_date` | String | Start date and time of the current season as an ISO 8601 UTC timestamp (e.g., "2026-09-30T07:00Z"). |
| `season_type_$ref` | String | URL of the ESPN Core API resource for the current season type (e.g., preseason, regular season). |
| `season_type_abbreviation` | String | Short abbreviation of the current season type (e.g., "pre"). |
| `season_type_corrections_$ref` | String | URL of the ESPN Core API corrections resource for the current season type. |
| `season_type_end_date` | String | End date and time of the current season type as an ISO 8601 UTC timestamp (e.g., "2026-10-20T06:59Z"). |
| `season_type_groups_$ref` | String | URL of the ESPN Core API groups resource for the current season type. |
| `season_type_has_groups` | Boolean | Whether the current season type has groups (conferences/divisions). |
| `season_type_has_legs` | Boolean | Whether the current season type is split into legs. |
| `season_type_has_standings` | Boolean | Whether standings are published for the current season type. |
| `season_type_id` | Int64 | ESPN identifier of the current season type (e.g., 1 for preseason). |
| `season_type_name` | String | Name of the current season type (e.g., "Preseason"). |
| `season_type_slug` | String | URL-friendly identifier of the current season type (e.g., "preseason"). |
| `season_type_start_date` | String | Start date and time of the current season type as an ISO 8601 UTC timestamp (e.g., "2026-09-30T07:00Z"). |
| `season_type_type` | Int64 | Numeric code of the current season type (e.g., 1 for preseason). |
| `season_type_weeks_$ref` | String | URL of the ESPN Core API weeks resource for the current season type. |
| `season_type_year` | Int64 | Season year the current season type belongs to (e.g., 2027). |
| `season_types_$ref` | String | URL of the ESPN Core API resource listing all season types for the current season. |
| `season_types_count` | Int64 | Total number of season types in the current season (e.g., 5). |
| `season_types_items` | String | JSON-encoded list of season type nodes for the current season, each with id, name, abbreviation, dates, and links to groups, weeks and corrections. |
| `season_types_page_count` | Int64 | Total number of pages in the season types listing. |
| `season_types_page_index` | Int64 | Index of the current page of the season types listing (1-based). |
| `season_types_page_size` | Int64 | Number of season types returned per page in the listing. |
| `season_year` | Int64 | Year ESPN uses to label the current season. For a season that crosses calendar years, basketball and hockey leagues use the year it ends (2027 for 2026-27); American football and soccer use the year it starts. |
| `seasons_$ref` | String | URL of the ESPN Core API resource listing all seasons for the league. |
| `teams_$ref` | String | URL of the ESPN Core API teams resource for the league's current season. |
| `transactions_$ref` | String | URL of the ESPN Core API transactions resource for the league. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_cricket_league_root-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_cricket_league_root-example}

```python
espn_cricket_league_root(league='8048')
```

## espn_cricket_league_calendar

Deprecated, removed in 0.4.0. The league's current-season calendar: the dates ESPN lists (game days by default) and its season types and weeks.

:::warning[Deprecated]

`espn_cricket_league_calendar` warns when called and is removed in 0.4.0. ESPN Core v2 serves no cricket: /v2/sports/cricket/leagues lists no leagues, and /v2/sports/cricket/leagues/8048 answers HTTP 400 "Invalid sport/league combination" for every route (checked 2026-12-03). Use the Site v2 cricket wrappers instead (espn_cricket_scoreboard, espn_cricket_summary, espn_cricket_standings, espn_cricket_news).

:::

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/calendar/{calendar_type}`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/calendar/ondays](https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/calendar/ondays)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `8048` (required; no default). ESPN names cricket leagues by number (`'8048'`, the IPL, is the one this family's Site v2 routes are verified on). No ESPN route lists them all; https://site.api.espn.com/apis/site/v2/sports/cricket/scorepanel lists those in play, each with its numeric `slug` (when that is empty, its `id`, which works the same). |
| `calendar_type` | `calendar_type` |  |  | `Y` | ``ondays`` (days with games, the default), ``offdays``, or ESPN's ``whitelist`` / ``blacklist`` date lists. |

### Returns {#espn_cricket_league_calendar-returns}

**`return_parsed=True`** (default) — a dict of `polars.DataFrame`s: `dates` (one row per listed date) and `sections` (one row per week of each season type, with its label and date range; one row per season type where ESPN lists no weeks) (one table per documented key below); pass `return_as_pandas=True` for a dict of `pandas.DataFrame`s (same keys).

**dates**

| col_name | type | description |
|---|---|---|
| `date` | String | One listed date, as ESPN's ISO timestamp (e.g., "2026-10-03T07:00Z"). |
| `calendar_type` | String | The calendar the dates come from ("ondays", "offdays", "blacklist" or "whitelist"). |
| `start_date` | String | First day of the calendar's window (the current season). |
| `end_date` | String | Last day of the calendar's window. |

**sections**

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season of the calendar, read from the payload's season link (/seasons/<year>). |
| `season_type` | Int64 | ESPN season type of the section (1 preseason, 2 regular season, 3 postseason, 4 off season, 5 the NBA's play-in). |
| `section_label` | String | Name of the season type (e.g., "Regular Season"). |
| `section_detail` | String | Date range of the season type as ESPN displays it (e.g., "Oct 20-Apr 11"); null where ESPN gives none. |
| `section_start_date` | String | First day of the season type, as ESPN's ISO timestamp. |
| `section_end_date` | String | Last day of the season type, as ESPN's ISO timestamp. |
| `week` | Int64 | Week number within the season type; null for a season type without weeks. |
| `week_label` | String | Name of the week (e.g., "Week 1", "Preseason Week 1"); null for a season type without weeks. |
| `week_alternate_label` | String | ESPN's alternate name of the week; null for a season type without weeks. |
| `week_detail` | String | Date range of the week as ESPN displays it (e.g., "Sep 6-15"). |
| `week_start_date` | String | First day of the week, as ESPN's ISO timestamp. |
| `week_end_date` | String | Last day of the week, as ESPN's ISO timestamp. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_cricket_league_calendar-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_cricket_league_calendar-example}

```python
espn_cricket_league_calendar(league='8048')
```

## espn_cricket_league_notes

Deprecated, removed in 0.4.0. ESPN answers this league route with no notes.

:::warning[Deprecated]

`espn_cricket_league_notes` warns when called and is removed in 0.4.0. ESPN Core v2 serves no cricket: /v2/sports/cricket/leagues lists no leagues, and /v2/sports/cricket/leagues/8048 answers HTTP 400 "Invalid sport/league combination" for every route (checked 2026-12-03). Use the Site v2 cricket wrappers instead (espn_cricket_scoreboard, espn_cricket_summary, espn_cricket_standings, espn_cricket_news).

:::

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/notes`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/notes](https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/notes)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `8048` (required; no default). ESPN names cricket leagues by number (`'8048'`, the IPL, is the one this family's Site v2 routes are verified on). No ESPN route lists them all; https://site.api.espn.com/apis/site/v2/sports/cricket/scorepanel lists those in play, each with its numeric `slug` (when that is empty, its `id`, which works the same). |

### Returns {#espn_cricket_league_notes-returns}

**`return_parsed=True`** (default) — the output of `parse_items`; pass `return_as_pandas=True` for a `pandas.DataFrame`.

No returns table is published for this endpoint: deprecated: zero items in nba, wnba, mbb, wbb, nfl, cfb, mlb and nhl (2026-12-15 and 2026-10-07); no rows to capture.

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_cricket_league_notes-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_cricket_league_notes-example}

```python
espn_cricket_league_notes(league='8048')
```
