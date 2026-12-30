---
title: "MMA — ESPN core API (v2) — Player"
sidebar_label: "Player"
sidebar_position: 3
description: "MMA — ESPN core API (v2) — Player — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# MMA — ESPN core API (v2) — Player

## espn_mma_player_core

Athlete core.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/mma/leagues/ufc/athletes/{athlete_id}`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/mma/leagues/ufc/athletes/4049391](https://sports.core.api.espn.com/v2/sports/mma/leagues/ufc/athletes/4049391)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `ufc` (required; no default). `ufc` or `pfl`, or another promotion of https://sports.core.api.espn.com/v2/sports/mma/leagues (48 on 2026-12-22). |
| `athlete_id` | `athlete_id` |  | `Y` |  | ESPN fighter id. |

### Returns {#espn_mma_player_core-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API resource for this athlete (the athlete record in the league's athletes collection). |
| `id` | Int64 | ESPN numeric athlete identifier (e.g., 4239). |
| `uid` | String | ESPN universal identifier string encoding sport, league and athlete ids (e.g., "s:40~l:46~a:4239"). |
| `guid` | String | ESPN globally unique identifier (UUID string) for the athlete. |
| `first_name` | String | Athlete's given name (e.g., "Evan"). |
| `last_name` | String | Athlete's family name (e.g., "Turner"). |
| `full_name` | String | Athlete's complete name, first and last (e.g., "Evan Turner"). |
| `display_name` | String | Athlete's full name as shown on ESPN (e.g., "Evan Turner"). |
| `short_name` | String | Abbreviated athlete name, first initial plus last name (e.g., "E. Turner"). |
| `weight` | Float64 | Athlete's weight in pounds (e.g., 220.0). |
| `display_weight` | String | Weight formatted for display in pounds (e.g., "220 lbs"). |
| `height` | Float64 | Athlete's height in inches (e.g., 78.0). |
| `display_height` | String | Height formatted for display in feet and inches (e.g., 6' 6"). |
| `age` | Int64 | Athlete's age in years as of the payload's capture date. |
| `date_of_birth` | String | Athlete's birth date and time as an ISO 8601 UTC timestamp (e.g., "1988-10-27T07:00Z"). |
| `gender` | String | Gender as ESPN codes it (e.g. "MALE"). |
| `links` | String | JSON-encoded list of ESPN web link nodes for the athlete (e.g., the player card), each with href, rel, text, language and premium/external flags. |
| `citizenship` | String | Country of citizenship. |
| `slug` | String | URL-friendly lowercase hyphenated athlete name used in ESPN links (e.g., "evan-turner"). |
| `linked` | Boolean | Whether the athlete record is linked to related ESPN entities or pages (true/false). |
| `active` | Boolean | Whether the athlete is currently active on a roster (true) or not (false). |
| `reach` | Float64 | Reach in inches. |
| `display_reach` | String | Reach with its unit. |
| `images` | String | JSON-encoded list of the fighter's images. |
| `citizenship_country_alternate_id` | Int64 | ESPN id of the country of citizenship. |
| `citizenship_country_abbreviation` | String | Code of the country of citizenship. |
| `citizenship_country_color` | String | Main color ESPN keeps for the country, as a hex code. |
| `citizenship_country_alternate_color` | String | Second color ESPN keeps for the country, as a hex code. |
| `headshot_href` | String | URL of the athlete's headshot image on the ESPN CDN. |
| `headshot_alt` | String | Alt text for the athlete's headshot image, typically the athlete's name. |
| `flag_href` | String | URL of the flag image of the fighter's country. |
| `flag_alt` | String | Country the flag stands for. |
| `flag_rel` | String | JSON-encoded list of link tags on the flag image. |
| `statistics_$ref` | String | URL of the ESPN Core API statistics resource for this athlete. |
| `records_$ref` | String | URL of the ESPN Core API fighter's records. |
| `event_log_$ref` | String | URL of the ESPN Core API fighter's event log. |
| `status_id` | Int64 | ESPN numeric identifier of the athlete's roster status (e.g., 2). |
| `status_name` | String | Name of the athlete's roster status (e.g., "Inactive"). |
| `status_type` | String | Lowercase code for the athlete's roster status type (e.g., "inactive"). |
| `status_abbreviation` | String | Short label for the athlete's roster status (e.g., "Inactive"). |
| `leagues_$ref` | String | URL of the ESPN Core API list of promotions the fighter appears in. |
| `default_league_$ref` | String | URL of the ESPN Core API promotion ESPN files the fighter under. |
| `weight_class_id` | Int64 | ESPN id of the fighter's weight class. |
| `weight_class_text` | String | Weight class the fighter competes in, as text. |
| `weight_class_short_name` | String | Short name of the weight class. |
| `weight_class_slug` | String | URL slug of the weight class. |
| `stance_id` | Int64 | ESPN id of the stance. |
| `stance_text` | String | Stance (e.g. "Orthodox", "Southpaw"). |
| `association_id` | Int64 | ESPN id of the fighter's gym. |
| `association_name` | String | Gym the fighter trains at. |
| `association_location_country` | String | Country of the gym. |
| `nickname` | String | Nickname the fighter is announced under. |
| `styles` | String | JSON-encoded list of the fighter's fighting styles. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_mma_player_core-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_mma_player_core-example}

```python
espn_mma_player_core(league='ufc', athlete_id='4049391')
```

## espn_mma_player_eventlog

Athlete eventlog.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/mma/leagues/ufc/athletes/{athlete_id}/eventlog`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/mma/leagues/ufc/athletes/4049391/eventlog](https://sports.core.api.espn.com/v2/sports/mma/leagues/ufc/athletes/4049391/eventlog)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `ufc` (required; no default). `ufc` or `pfl`, or another promotion of https://sports.core.api.espn.com/v2/sports/mma/leagues (48 on 2026-12-22). |
| `athlete_id` | `athlete_id` |  | `Y` |  | ESPN fighter id. |

### Returns {#espn_mma_player_eventlog-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season of the log, read from the payload's $ref (/seasons/<year>/); ESPN serves the athlete's current season. |
| `event_id` | Int64 | ESPN event (game) id, read from the item's event link. |
| `competition_id` | Int64 | ESPN competition id, read from the item's competition link (the event id for a one-game event). |
| `team_id` | Int64 | ESPN id of the team the athlete played for in that game. |
| `played` | Boolean | True when the athlete appeared in the game. |
| `event_ref` | String | Core v2 URL of the event. |
| `competition_ref` | String | Core v2 URL of the competition. |
| `statistics_ref` | String | Core v2 URL of the athlete's statistics for that game (one more request reads them). |
| `count` | Int64 | Games in the athlete's log across every page (the events envelope's count), the same on every row; more than the row count means this is one page of several (pass params={'page': n}). |
| `page_count` | Int64 | Pages the log spans (the events envelope's pageCount, 25 games a page), the same on every row; above 1 means rows are missing from this frame. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_mma_player_eventlog-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_mma_player_eventlog-example}

```python
espn_mma_player_eventlog(league='ufc', athlete_id='4049391')
```

## espn_mma_player_record

A fighter's career record, with the wins and losses by knockout and submission.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/mma/leagues/ufc/athletes/{athlete_id}/records`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/mma/leagues/ufc/athletes/4049391/records](https://sports.core.api.espn.com/v2/sports/mma/leagues/ufc/athletes/4049391/records)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `ufc` (required; no default). `ufc` or `pfl`, or another promotion of https://sports.core.api.espn.com/v2/sports/mma/leagues (48 on 2026-12-22). |
| `athlete_id` | `athlete_id` |  | `Y` |  | ESPN fighter id, as ``fighter_1_id`` gives it. |

### Returns {#espn_mma_player_record-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `athlete_id` | Int64 | ESPN athlete id of the fighter asked for. |
| `record_type` | String | ESPN record type (e.g. "total"). |
| `record_name` | String | Name of the record (e.g. "Overall"). |
| `record` | String | Wins, losses and draws as ESPN writes them (e.g. "10-1-0"). |
| `win_percentage` | Float64 | Share of bouts won, from 0 to 1. |
| `wins` | Int64 | Bouts the fighter has won, in the record named by the row. |
| `losses` | Int64 | Bouts the fighter has lost, in the record named by the row. |
| `draws` | Int64 | Bouts the fighter has drawn, in the record named by the row. |
| `no_contests` | Int64 | Bouts ruled a no contest. |
| `ko_tko_wins` | Int64 | Wins by knockout or technical knockout; part of wins. |
| `ko_tko_losses` | Int64 | Losses by knockout or technical knockout; part of losses. |
| `submission_wins` | Int64 | Wins by submission; part of wins. |
| `submission_losses` | Int64 | Losses by submission; part of losses. |
| `title_wins` | Int64 | Title bouts won. |
| `title_losses` | Int64 | Title bouts lost. |
| `title_draws` | Int64 | Title bouts drawn. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_mma_player_record-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_mma_player_record-example}

```python
espn_mma_player_record(league='ufc', athlete_id='4049391')
```
