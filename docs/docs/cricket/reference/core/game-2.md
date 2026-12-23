---
title: "Cricket — ESPN core API (v2) — Game: plays–official"
sidebar_label: "Game: plays–official"
sidebar_position: 2
description: "Cricket — ESPN core API (v2) — Game: plays–official — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# Cricket — ESPN core API (v2) — Game: plays–official

## espn_cricket_game_plays

Deprecated, removed in 0.4.0. Event plays.

:::warning[Deprecated]

`espn_cricket_game_plays` warns when called and is removed in 0.4.0. ESPN Core v2 serves no cricket: /v2/sports/cricket/leagues lists no leagues, and /v2/sports/cricket/leagues/8048 answers HTTP 400 "Invalid sport/league combination" for every route (checked 2026-12-03). Use the Site v2 cricket wrappers instead (espn_cricket_scoreboard, espn_cricket_summary, espn_cricket_standings, espn_cricket_news).

:::

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/events/{event_id}/competitions/{cid}/plays`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/events/401584793/competitions/401584793/plays?limit=1000&page=1](https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/events/401584793/competitions/401584793/plays?limit=1000&page=1)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `8048` (required; no default). ESPN names cricket leagues by number (`'8048'`, the IPL, is the one this family's Site v2 routes are verified on). No ESPN route lists them all; https://site.api.espn.com/apis/site/v2/sports/cricket/scorepanel lists those in play, each with its numeric `slug` (when that is empty, its `id`, which works the same). |
| `event_id` | `event_id` |  | `Y` |  | event_id path parameter. |
| `cid` | `cid` |  |  | `Y` | cid path parameter. |
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |
| `page` | `page` |  |  | `Y` | page query parameter. |

### Returns {#espn_cricket_game_plays-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API resource for this individual play within the event's plays collection. |
| `alternative_text` | String | Alternate full-sentence description of the play, often naming the players involved (e.g., "Jalen Duren vs. Brook Lopez (Cade Cunningham gains possession)"). |
| `away_score` | Int64 | Away team's score immediately after this play. |
| `clock_display_value` | String | Game clock remaining in the period when the play occurred, as a minutes:seconds string (e.g., "12:00"). |
| `clock_value` | Float64 | Game clock remaining in the period when the play occurred, in seconds (e.g., 720.0). |
| `coordinate_x` | Int64 | X coordinate of the play on the court shot-chart grid. Very large negative placeholder values (around -214748340) appear when no location is recorded. |
| `coordinate_y` | Int64 | Y coordinate of the play on the court shot-chart grid. Very large negative placeholder values (around -214748365) appear when no location is recorded. |
| `home_score` | Int64 | Home team's score immediately after this play. |
| `id` | Int64 | ESPN identifier for the play, built from the event id plus a play sequence suffix. |
| `modified` | String | UTC timestamp of the play's last modification, formatted to the minute (e.g., "2023-11-09T01:10Z"). |
| `period_display_value` | String | Label of the period in which the play occurred (e.g., "1st Quarter"). |
| `period_number` | Int64 | Number of the period in which the play occurred (e.g., 1 for the first quarter). |
| `points_attempted` | Int64 | Points the play attempted to score: 0 for non-shot plays, otherwise 1 for a free throw, 2 for a two-point shot or 3 for a three-point shot. |
| `priority` | Boolean | Whether ESPN flags the play as a priority (highlighted) play. |
| `probability_$ref` | String | URL of the ESPN Core API win probability resource tied to this play in the event. |
| `score_value` | Int64 | Points scored on the play; 0 when no points were scored. |
| `scoring_play` | Boolean | Whether the play resulted in points being scored. |
| `sequence_number` | String | Sequence number ordering the plays within the event, stored as text (e.g., "4"). |
| `shooting_play` | Boolean | Whether the play was a shot attempt. |
| `team_$ref` | String | URL of the ESPN Core API resource for the team the play is attributed to, for the season. |
| `text` | String | Full text description of the play (e.g., "Jalen Duren vs. Brook Lopez (Cade Cunningham gains possession)"). |
| `type_id` | Int64 | ESPN identifier of the play type (e.g., 615 for a jump ball). |
| `type_text` | String | Name of the play type (e.g., "Jumpball"). |
| `valid` | Boolean | Whether the play record is flagged as valid by ESPN. |
| `wallclock` | String | UTC wall-clock timestamp of when the play occurred, in ISO 8601 form (e.g., "2023-11-09T01:10:45Z"). |
| `short_alternative_text` | String | Abbreviated alternate description of the play using shortened player names (e.g., "B. Lopez blocks C. Cunningham 's 6-foot two point shot"). |
| `short_text` | String | Abbreviated description of the play using shortened player names (e.g., "B. Lopez blocks C. Cunningham 's 6-foot two point shot"). |
| `team_id` | Int64 | ESPN id of the team making the play, read from the play's team link. |
| `athlete_id` | Int64 | ESPN id of the first player ESPN lists on the play. The order is ESPN's and differs by sport and play type. First come the passer, rusher or kicker (football), the shooter or the player coming in (basketball), the shooter or faceoff winner (hockey), the pitcher (baseball), the scorer, fouler or player coming on (soccer). |
| `athlete2_id` | Int64 | ESPN id of the second player ESPN lists on the play, if any. For example the receiver or tackler (football), the player who assisted, blocked or went out (basketball), the goalkeeper on a save (hockey), the batter (baseball), the player who assisted, was fouled or went off (soccer). |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_cricket_game_plays-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_cricket_game_plays-example}

```python
espn_cricket_game_plays(league='8048', event_id='401584793')
```

## espn_cricket_game_play

Deprecated, removed in 0.4.0. Event play.

:::warning[Deprecated]

`espn_cricket_game_play` warns when called and is removed in 0.4.0. ESPN Core v2 serves no cricket: /v2/sports/cricket/leagues lists no leagues, and /v2/sports/cricket/leagues/8048 answers HTTP 400 "Invalid sport/league combination" for every route (checked 2026-12-03). Use the Site v2 cricket wrappers instead (espn_cricket_scoreboard, espn_cricket_summary, espn_cricket_standings, espn_cricket_news).

:::

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/events/{event_id}/competitions/{cid}/plays/{play_id}`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/events/401584793/competitions/401584793/plays/1](https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/events/401584793/competitions/401584793/plays/1)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `8048` (required; no default). ESPN names cricket leagues by number (`'8048'`, the IPL, is the one this family's Site v2 routes are verified on). No ESPN route lists them all; https://site.api.espn.com/apis/site/v2/sports/cricket/scorepanel lists those in play, each with its numeric `slug` (when that is empty, its `id`, which works the same). |
| `event_id` | `event_id` |  | `Y` |  | event_id path parameter. |
| `play_id` | `play_id` |  | `Y` |  | play_id path parameter. |
| `cid` | `cid` |  |  | `Y` | cid path parameter. |

### Returns {#espn_cricket_game_play-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API resource for this play within its event. |
| `alternative_text` | String | Alternate play-by-play description of the play, often with extra context such as who gains possession (e.g., "Jalen Duren vs. Brook Lopez (Cade Cunningham gains possession)"). |
| `away_score` | Int64 | Away team's score immediately after this play. |
| `home_score` | Int64 | Home team's score immediately after this play. |
| `id` | Int64 | Unique ESPN identifier for the play, built from the event id plus a play suffix (e.g., 4015847934). |
| `modified` | String | UTC timestamp, to the minute, of the last modification to the play record (e.g., "2023-11-09T01:10Z"). |
| `participants` | String | JSON-encoded list of players involved in the play, each with an order and ESPN Core API links to the athlete, position and statistics resources. |
| `points_attempted` | Int64 | Number of points the play attempted (e.g., 2 or 3 for a field goal attempt, 1 for a free throw), 0 for non-shot plays. |
| `priority` | Boolean | Whether ESPN flags the play as a priority (highlighted) play. |
| `score_value` | Int64 | Points scored on the play (0 if no points were scored). |
| `scoring_play` | Boolean | Whether the play resulted in points being scored. |
| `sequence_number` | String | Ordering number of the play within the game, stored as text; sorts plays chronologically. |
| `shooting_play` | Boolean | Whether the play is a shot attempt (made or missed). |
| `text` | String | Play-by-play description of the play (e.g., "Jalen Duren vs. Brook Lopez (Cade Cunningham gains possession)"). |
| `valid` | Boolean | Whether the play record is valid (not voided or removed). |
| `wallclock` | String | UTC timestamp of when the play happened in real time (e.g., "2023-11-09T01:10:45Z"). |
| `clock_display_value` | String | Game clock remaining in the period when the play occurred, as displayed (e.g., "12:00"). |
| `clock_value` | Float64 | Game clock remaining in the period when the play occurred, in seconds (e.g., 720.0). |
| `coordinate_x` | Int64 | X coordinate of the play's location on the playing surface; a large negative placeholder value (e.g., -214748340) appears when no location is recorded. |
| `coordinate_y` | Int64 | Y coordinate of the play's location on the playing surface; a large negative placeholder value (e.g., -214748365) appears when no location is recorded. |
| `period_display_value` | String | Label of the period in which the play occurred (e.g., "1st Quarter"). |
| `period_number` | Int64 | Number of the period (quarter, half or period, by sport) in which the play occurred; overtime periods continue the count. |
| `probability_$ref` | String | URL of the ESPN Core API win probability resource tied to this play within the event. |
| `team_$ref` | String | URL of the ESPN Core API team resource (for the season) for the team the play is credited to. |
| `type_id` | Int64 | ESPN identifier for the play type (e.g., 615 for a jump ball). |
| `type_text` | String | Name of the play type (e.g., "Jumpball"). |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_cricket_game_play-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_cricket_game_play-example}

```python
espn_cricket_game_play(league='8048', event_id='401584793', play_id='1')
```

## espn_cricket_game_play_personnel

Deprecated, removed in 0.4.0. Event play personnel.

:::warning[Deprecated]

`espn_cricket_game_play_personnel` warns when called and is removed in 0.4.0. ESPN Core v2 serves no cricket: /v2/sports/cricket/leagues lists no leagues, and /v2/sports/cricket/leagues/8048 answers HTTP 400 "Invalid sport/league combination" for every route (checked 2026-12-03). Use the Site v2 cricket wrappers instead (espn_cricket_scoreboard, espn_cricket_summary, espn_cricket_standings, espn_cricket_news).

:::

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/events/{event_id}/competitions/{cid}/plays/{play_id}/personnel`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/events/401584793/competitions/401584793/plays/1/personnel](https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/events/401584793/competitions/401584793/plays/1/personnel)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `8048` (required; no default). ESPN names cricket leagues by number (`'8048'`, the IPL, is the one this family's Site v2 routes are verified on). No ESPN route lists them all; https://site.api.espn.com/apis/site/v2/sports/cricket/scorepanel lists those in play, each with its numeric `slug` (when that is empty, its `id`, which works the same). |
| `event_id` | `event_id` |  | `Y` |  | event_id path parameter. |
| `play_id` | `play_id` |  | `Y` |  | play_id path parameter. |
| `cid` | `cid` |  |  | `Y` | cid path parameter. |

### Returns {#espn_cricket_game_play_personnel-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `event_id` | Int64 | ESPN event (game) id, read from the payload's $ref. |
| `competition_id` | Int64 | ESPN competition id, read from the payload's $ref (the event id for a single-competition game). |
| `play_id` | Int64 | ESPN play id, read from the payload's $ref. |
| `team_id` | Int64 | ESPN team id of the athlete's side, read from the competitor link. |
| `athlete_id` | Int64 | ESPN athlete id, read from the entry's athlete link. |
| `position_id` | Int64 | ESPN position id the athlete is listed at, read from the entry's position link. |
| `whereabouts_id` | Int64 | ESPN id of the athlete's whereabouts on the play (1 = in play). |
| `whereabouts_name` | String | ESPN key of the athlete's whereabouts (e.g., "ROSTER_WHEREABOUTS_IN_PLAY"). |
| `whereabouts_description` | String | The whereabouts as ESPN describes it (e.g., "In Play"). |
| `athlete_ref` | String | Core v2 URL of the athlete for that season. |
| `statistics_ref` | String | Core v2 URL of the athlete's statistics for the game. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_cricket_game_play_personnel-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_cricket_game_play_personnel-example}

```python
espn_cricket_game_play_personnel(league='8048', event_id='401584793', play_id='1')
```

## espn_cricket_game_situation

Deprecated, removed in 0.4.0. Event situation.

:::warning[Deprecated]

`espn_cricket_game_situation` warns when called and is removed in 0.4.0. ESPN Core v2 serves no cricket: /v2/sports/cricket/leagues lists no leagues, and /v2/sports/cricket/leagues/8048 answers HTTP 400 "Invalid sport/league combination" for every route (checked 2026-12-03). Use the Site v2 cricket wrappers instead (espn_cricket_scoreboard, espn_cricket_summary, espn_cricket_standings, espn_cricket_news).

:::

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/events/{event_id}/competitions/{cid}/situation`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/events/401584793/competitions/401584793/situation](https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/events/401584793/competitions/401584793/situation)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `8048` (required; no default). ESPN names cricket leagues by number (`'8048'`, the IPL, is the one this family's Site v2 routes are verified on). No ESPN route lists them all; https://site.api.espn.com/apis/site/v2/sports/cricket/scorepanel lists those in play, each with its numeric `slug` (when that is empty, its `id`, which works the same). |
| `event_id` | `event_id` |  | `Y` |  | event_id path parameter. |
| `cid` | `cid` |  |  | `Y` | cid path parameter. |

### Returns {#espn_cricket_game_situation-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API event situation resource for this game, which holds the live foul, timeout and last-play state. |
| `away_fouls_bonus_state` | String | Foul bonus status of the away team in the current period (e.g., "DOUBLE"). |
| `away_fouls_fouls_to_give` | Int64 | Number of team fouls the away team can still commit in the current period before the opponent is awarded bonus free throws. |
| `away_fouls_team_fouls` | Int64 | Total team fouls committed by the away team over the game so far. |
| `away_fouls_team_fouls_current` | Int64 | Team fouls committed by the away team in the current period. |
| `away_timeouts_timeouts_current` | Int64 | Away team's timeouts value that ESPN reports as current (the payload's timeouts.current). |
| `away_timeouts_timeouts_remaining_current` | Int64 | Number of timeouts the away team has remaining in the current period. |
| `home_fouls_bonus_state` | String | Foul bonus status of the home team in the current period (e.g., "DOUBLE"). |
| `home_fouls_fouls_to_give` | Int64 | Number of team fouls the home team can still commit in the current period before the opponent is awarded bonus free throws. |
| `home_fouls_team_fouls` | Int64 | Total team fouls committed by the home team over the game so far. |
| `home_fouls_team_fouls_current` | Int64 | Team fouls committed by the home team in the current period. |
| `home_timeouts_timeouts_current` | Int64 | Home team's timeouts value that ESPN reports as current (the payload's timeouts.current). |
| `home_timeouts_timeouts_remaining_current` | Int64 | Number of timeouts the home team has remaining in the current period. |
| `last_play_$ref` | String | URL of the ESPN Core API play resource for the most recent play in the game. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_cricket_game_situation-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_cricket_game_situation-example}

```python
espn_cricket_game_situation(league='8048', event_id='401584793')
```

## espn_cricket_game_status

Deprecated, removed in 0.4.0. Event status.

:::warning[Deprecated]

`espn_cricket_game_status` warns when called and is removed in 0.4.0. ESPN Core v2 serves no cricket: /v2/sports/cricket/leagues lists no leagues, and /v2/sports/cricket/leagues/8048 answers HTTP 400 "Invalid sport/league combination" for every route (checked 2026-12-03). Use the Site v2 cricket wrappers instead (espn_cricket_scoreboard, espn_cricket_summary, espn_cricket_standings, espn_cricket_news).

:::

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/events/{event_id}/competitions/{cid}/status`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/events/401584793/competitions/401584793/status](https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/events/401584793/competitions/401584793/status)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `8048` (required; no default). ESPN names cricket leagues by number (`'8048'`, the IPL, is the one this family's Site v2 routes are verified on). No ESPN route lists them all; https://site.api.espn.com/apis/site/v2/sports/cricket/scorepanel lists those in play, each with its numeric `slug` (when that is empty, its `id`, which works the same). |
| `event_id` | `event_id` |  | `Y` |  | event_id path parameter. |
| `cid` | `cid` |  |  | `Y` | cid path parameter. |

### Returns {#espn_cricket_game_status-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API event status resource for this event (the status of one game). |
| `clock` | Float64 | Seconds remaining on the game clock in the current period, as a number (e.g., 0.0 when a period has ended). |
| `display_clock` | String | Game clock formatted for display (e.g., "0.0"). |
| `period` | Int64 | Number of the period the game is in or ended in (e.g., 4 for the fourth quarter). |
| `type_completed` | Boolean | Whether the game has finished (true once the status is final). |
| `type_description` | String | Short description of the event status (e.g., "Final"). |
| `type_detail` | String | Detailed status text shown for the event (e.g., "Final"). |
| `type_id` | Int64 | ESPN numeric identifier of the status type (e.g., 3 for a final game). |
| `type_name` | String | ESPN constant name of the status type (e.g., "STATUS_FINAL"). |
| `type_short_detail` | String | Abbreviated status text for compact display (e.g., "Final"). |
| `type_state` | String | Coarse game state: "pre" for not started, "in" for in progress, "post" for finished (e.g., "post"). |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_cricket_game_status-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_cricket_game_status-example}

```python
espn_cricket_game_status(league='8048', event_id='401584793')
```

## espn_cricket_game_officials

Deprecated, removed in 0.4.0. Event officials.

:::warning[Deprecated]

`espn_cricket_game_officials` warns when called and is removed in 0.4.0. ESPN Core v2 serves no cricket: /v2/sports/cricket/leagues lists no leagues, and /v2/sports/cricket/leagues/8048 answers HTTP 400 "Invalid sport/league combination" for every route (checked 2026-12-03). Use the Site v2 cricket wrappers instead (espn_cricket_scoreboard, espn_cricket_summary, espn_cricket_standings, espn_cricket_news).

:::

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/events/{event_id}/competitions/{cid}/officials`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/events/401584793/competitions/401584793/officials](https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/events/401584793/competitions/401584793/officials)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `8048` (required; no default). ESPN names cricket leagues by number (`'8048'`, the IPL, is the one this family's Site v2 routes are verified on). No ESPN route lists them all; https://site.api.espn.com/apis/site/v2/sports/cricket/scorepanel lists those in play, each with its numeric `slug` (when that is empty, its `id`, which works the same). |
| `event_id` | `event_id` |  | `Y` |  | event_id path parameter. |
| `cid` | `cid` |  |  | `Y` | cid path parameter. |

### Returns {#espn_cricket_game_officials-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API resource for this official's assignment to the event (the event-official record). |
| `display_name` | String | Official's full name as ESPN displays it (e.g., "Rodney Mott"). |
| `first_name` | String | Official's given name (e.g., "Rodney"). |
| `full_name` | String | Official's full name, first and last (e.g., "Rodney Mott"). |
| `id` | Int64 | ESPN numeric identifier for the game official. |
| `last_name` | String | Official's family name (e.g., "Mott"). |
| `order` | Int64 | Position of the official in the event's officiating crew listing, starting at 1. |
| `position_display_name` | String | Display label for the official's role in the game (e.g., "Referee"). |
| `position_id` | Int64 | ESPN numeric identifier for the official's role (e.g., 40 for Referee). |
| `position_name` | String | Name of the official's role in the game (e.g., "Referee"). |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_cricket_game_officials-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_cricket_game_officials-example}

```python
espn_cricket_game_officials(league='8048', event_id='401584793')
```

## espn_cricket_game_broadcasts

Deprecated, removed in 0.4.0. Event broadcasts.

:::warning[Deprecated]

`espn_cricket_game_broadcasts` warns when called and is removed in 0.4.0. ESPN Core v2 serves no cricket: /v2/sports/cricket/leagues lists no leagues, and /v2/sports/cricket/leagues/8048 answers HTTP 400 "Invalid sport/league combination" for every route (checked 2026-12-03). Use the Site v2 cricket wrappers instead (espn_cricket_scoreboard, espn_cricket_summary, espn_cricket_standings, espn_cricket_news).

:::

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/events/{event_id}/competitions/{cid}/broadcasts`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/events/401584793/competitions/401584793/broadcasts](https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/events/401584793/competitions/401584793/broadcasts)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `8048` (required; no default). ESPN names cricket leagues by number (`'8048'`, the IPL, is the one this family's Site v2 routes are verified on). No ESPN route lists them all; https://site.api.espn.com/apis/site/v2/sports/cricket/scorepanel lists those in play, each with its numeric `slug` (when that is empty, its `id`, which works the same). |
| `event_id` | `event_id` |  | `Y` |  | event_id path parameter. |
| `cid` | `cid` |  |  | `Y` | cid path parameter. |

### Returns {#espn_cricket_game_broadcasts-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `channel` | Int64 | ESPN numeric channel identifier for the broadcast outlet carrying the event (e.g., 846). |
| `lang` | String | Language code of the broadcast (e.g., "en"). |
| `partnered` | Boolean | Whether the broadcast outlet is flagged as an ESPN partner (true/false). |
| `priority` | Int64 | Display priority of this broadcast among the event's listings; lower numbers rank first (e.g., 1). |
| `region` | String | Region code where the broadcast is available (e.g., "us"). |
| `slug` | String | URL-style slug for this broadcast listing (e.g., "fanduel-sn-wi"). |
| `station` | String | Station or network label the broadcast airs on (e.g., "FanDuel SN WI"). |
| `competition_$ref` | String | URL of the ESPN Core API competition resource for the event these broadcasts belong to. |
| `market_id` | Int64 | ESPN identifier of the broadcast market (e.g., 2). |
| `market_type` | String | Market the broadcast serves, such as "Home" or "Away" (e.g., "Home"). |
| `media_$ref` | String | URL of the ESPN Core API media resource describing the broadcasting outlet. |
| `media_call_letters` | String | Call letters or short station label of the media outlet (e.g., "FanDuel SN WI"). |
| `media_id` | Int64 | ESPN identifier of the media outlet (e.g., 846). |
| `media_logos` | String | JSON-encoded list of logo image nodes for the media outlet, each with href, alt, width, height, rel and lastUpdated. |
| `media_name` | String | Full name of the media outlet (e.g., "FanDuel Sports Network Wisconsin"). |
| `media_short_name` | String | Abbreviated name of the media outlet (e.g., "FanDuel SN WI"). |
| `media_slug` | String | URL-style slug for the media outlet (e.g., "fanduel-sports-network-wisconsin"). |
| `type_id` | Int64 | ESPN identifier of the broadcast type (e.g., 1 for television). |
| `type_long_name` | String | Full name of the broadcast type (e.g., "Television"). |
| `type_short_name` | String | Abbreviated name of the broadcast type (e.g., "TV"). |
| `type_slug` | String | URL-style slug for the broadcast type (e.g., "tv"). |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_cricket_game_broadcasts-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_cricket_game_broadcasts-example}

```python
espn_cricket_game_broadcasts(league='8048', event_id='401584793')
```

## espn_cricket_game_predictor

Deprecated, removed in 0.4.0. Event predictor.

:::warning[Deprecated]

`espn_cricket_game_predictor` warns when called and is removed in 0.4.0. ESPN Core v2 serves no cricket: /v2/sports/cricket/leagues lists no leagues, and /v2/sports/cricket/leagues/8048 answers HTTP 400 "Invalid sport/league combination" for every route (checked 2026-12-03). Use the Site v2 cricket wrappers instead (espn_cricket_scoreboard, espn_cricket_summary, espn_cricket_standings, espn_cricket_news).

:::

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/events/{event_id}/competitions/{cid}/predictor`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/events/401584793/competitions/401584793/predictor](https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/events/401584793/competitions/401584793/predictor)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `8048` (required; no default). ESPN names cricket leagues by number (`'8048'`, the IPL, is the one this family's Site v2 routes are verified on). No ESPN route lists them all; https://site.api.espn.com/apis/site/v2/sports/cricket/scorepanel lists those in play, each with its numeric `slug` (when that is empty, its `id`, which works the same). |
| `event_id` | `event_id` |  | `Y` |  | event_id path parameter. |
| `cid` | `cid` |  |  | `Y` | cid path parameter. |

### Returns {#espn_cricket_game_predictor-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API event-predictor resource for this game, which holds the matchup projections (BPI for basketball, FPI for football). |
| `last_modified` | String | UTC timestamp of the most recent update to the predictor run, in ISO 8601 form (e.g., "2024-06-28T05:09Z"). |
| `name` | String | Full matchup title for the game in the form "Away Team at Home Team" (e.g., "Detroit Pistons at Milwaukee Bucks"). |
| `short_name` | String | Abbreviated matchup title in the form "AWAY @ HOME" using team abbreviations (e.g., "DET @ MIL"). |
| `away_team_statistics` | String | JSON-encoded list of predictor statistics for the away team, such as the game projection (win probability percentage), each with its name, display name, description, display value and numeric value. |
| `away_team_team_$ref` | String | URL of the ESPN Core API season-specific team resource for the away team. |
| `home_team_team_$ref` | String | URL of the ESPN Core API season-specific team resource for the home team. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_cricket_game_predictor-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_cricket_game_predictor-example}

```python
espn_cricket_game_predictor(league='8048', event_id='401584793')
```

## espn_cricket_game_powerindex

Deprecated, removed in 0.4.0. Event power index.

:::warning[Deprecated]

`espn_cricket_game_powerindex` warns when called and is removed in 0.4.0. ESPN Core v2 serves no cricket: /v2/sports/cricket/leagues lists no leagues, and /v2/sports/cricket/leagues/8048 answers HTTP 400 "Invalid sport/league combination" for every route (checked 2026-12-03). Use the Site v2 cricket wrappers instead (espn_cricket_scoreboard, espn_cricket_summary, espn_cricket_standings, espn_cricket_news).

:::

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/events/{event_id}/competitions/{cid}/powerindex`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/events/401584793/competitions/401584793/powerindex](https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/events/401584793/competitions/401584793/powerindex)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `8048` (required; no default). ESPN names cricket leagues by number (`'8048'`, the IPL, is the one this family's Site v2 routes are verified on). No ESPN route lists them all; https://site.api.espn.com/apis/site/v2/sports/cricket/scorepanel lists those in play, each with its numeric `slug` (when that is empty, its `id`, which works the same). |
| `event_id` | `event_id` |  | `Y` |  | event_id path parameter. |
| `cid` | `cid` |  |  | `Y` | cid path parameter. |

### Returns {#espn_cricket_game_powerindex-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `count` | Int64 | Total number of power index entries (one per team) in the full result set for the event. |
| `items` | String | JSON-encoded list of reference objects, each holding a '$ref' URL to the ESPN Core API power index resource for one team in the event. |
| `page_count` | Int64 | Total number of pages available for this paginated response. |
| `page_index` | Int64 | One-based index of the page returned in this response (e.g., 1). |
| `page_size` | Int64 | Maximum number of items the API returns per page (e.g., 25). |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_cricket_game_powerindex-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_cricket_game_powerindex-example}

```python
espn_cricket_game_powerindex(league='8048', event_id='401584793')
```

## espn_cricket_game_propbets

Deprecated, removed in 0.4.0. One sportsbook's team and game prop bets for one game: one row per prop.

:::warning[Deprecated]

`espn_cricket_game_propbets` warns when called and is removed in 0.4.0. ESPN Core v2 serves no cricket: /v2/sports/cricket/leagues lists no leagues, and /v2/sports/cricket/leagues/8048 answers HTTP 400 "Invalid sport/league combination" for every route (checked 2026-12-03). Use the Site v2 cricket wrappers instead (espn_cricket_scoreboard, espn_cricket_summary, espn_cricket_standings, espn_cricket_news).

:::

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/events/{event_id}/competitions/{cid}/odds/{provider_id}/propBets`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/events/401873133/competitions/401873133/odds/100/propBets?limit=500](https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/events/401873133/competitions/401873133/odds/100/propBets?limit=500)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `8048` (required; no default). ESPN names cricket leagues by number (`'8048'`, the IPL, is the one this family's Site v2 routes are verified on). No ESPN route lists them all; https://site.api.espn.com/apis/site/v2/sports/cricket/scorepanel lists those in play, each with its numeric `slug` (when that is empty, its `id`, which works the same). |
| `event_id` | `event_id` |  | `Y` |  | event_id path parameter. |
| `provider_id` | `provider_id` |  | `Y` |  | ESPN odds provider id (``100`` is DraftKings); the ``provider_id`` column of the ``event_odds`` wrapper lists the books quoting the game. |
| `cid` | `cid` |  |  | `Y` | cid path parameter. |
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |

### Returns {#espn_cricket_game_propbets-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `last_updated` | String | When the sportsbook last updated the prop, as ESPN's ISO timestamp. |
| `competition_$ref` | String | Core v2 URL of the game. |
| `current_target_display_value` | String | The prop's current line as displayed (e.g., "21.5"). |
| `current_target_value` | Float64 | The prop's current line. |
| `open_target_display_value` | String | The prop's opening line as displayed. |
| `open_target_value` | Float64 | The prop's opening line. |
| `provider_$ref` | String | Core v2 URL of the sportsbook (casinos/<provider_id>). |
| `type_id` | Int64 | ESPN id of the prop market. |
| `type_name` | String | Name of the prop market (e.g., "1st Half Total"). |
| `team_$ref` | String | Core v2 URL of the team a team prop is on; null for a game prop. |
| `count` | Int64 | Number of props the sportsbook lists for the game, across every page. |
| `page_count` | Int64 | Number of pages at the requested page size. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_cricket_game_propbets-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_cricket_game_propbets-example}

```python
espn_cricket_game_propbets(league='8048', event_id='401873133', provider_id='100')
```

## espn_cricket_game_leaders

Deprecated, removed in 0.4.0. One game's statistical leaders by category (passing, rushing, ...): one row per category and leader.

:::warning[Deprecated]

`espn_cricket_game_leaders` warns when called and is removed in 0.4.0. ESPN Core v2 serves no cricket: /v2/sports/cricket/leagues lists no leagues, and /v2/sports/cricket/leagues/8048 answers HTTP 400 "Invalid sport/league combination" for every route (checked 2026-12-03). Use the Site v2 cricket wrappers instead (espn_cricket_scoreboard, espn_cricket_summary, espn_cricket_standings, espn_cricket_news).

:::

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/events/{event_id}/competitions/{cid}/leaders`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/events/401873098/competitions/401873098/leaders](https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/events/401873098/competitions/401873098/leaders)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `8048` (required; no default). ESPN names cricket leagues by number (`'8048'`, the IPL, is the one this family's Site v2 routes are verified on). No ESPN route lists them all; https://site.api.espn.com/apis/site/v2/sports/cricket/scorepanel lists those in play, each with its numeric `slug` (when that is empty, its `id`, which works the same). |
| `event_id` | `event_id` |  | `Y` |  | event_id path parameter. |
| `cid` | `cid` |  |  | `Y` | cid path parameter. |

### Returns {#espn_cricket_game_leaders-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season of the leaderboard when the payload's $ref names one; null for a game's leaders. |
| `season_type` | Int64 | Season type when the payload's $ref names one; null for a game's leaders. |
| `event_id` | Int64 | ESPN event (game) id, read from the payload's $ref. |
| `category_name` | String | ESPN stat key of the category (e.g., "passingYards", "totalTackles"). |
| `category_display_name` | String | Full name of the category (e.g., "Passing Yards"). |
| `category_short_display_name` | String | Short name of the category (e.g., "PASS"). |
| `category_abbreviation` | String | Abbreviation of the category's stat (e.g., "PYDS"). |
| `sort_order` | Int64 | Place of the leader in the category's list, from 1; a position, not a rank. |
| `athlete_id` | Int64 | ESPN athlete id, read from the leader's athlete link. |
| `team_id` | Int64 | ESPN team id, read from the leader's team link. |
| `value` | Float64 | The leader's value of the category's stat in the game. |
| `display_value` | String | The leader's line as ESPN displays it (e.g., "19/29, 258 YDS, 1 TD"). |
| `short_display_value` | String | Short form of the display value; null where ESPN gives none. |
| `active` | Boolean | Null on a game's leaders (only the all-time leaders carry the flag). |
| `athlete_ref` | String | Core v2 URL of the athlete for that season. |
| `team_ref` | String | Core v2 URL of the athlete's team for that season. |
| `statistics_ref` | String | Core v2 URL of the athlete's box-score statistics for the game. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_cricket_game_leaders-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_cricket_game_leaders-example}

```python
espn_cricket_game_leaders(league='8048', event_id='401873098')
```

## espn_cricket_game_scoringplays

Deprecated, removed in 0.4.0; use `espn_cricket_summary` instead. ESPN answers this event route with HTTP 404.

:::warning[Deprecated]

`espn_cricket_game_scoringplays` warns when called and is removed in 0.4.0. ESPN Core v2 serves no cricket: /v2/sports/cricket/leagues lists no leagues, and /v2/sports/cricket/leagues/8048 answers HTTP 400 "Invalid sport/league combination" for every route (checked 2026-12-03). Use the Site v2 cricket wrappers instead (espn_cricket_scoreboard, espn_cricket_summary, espn_cricket_standings, espn_cricket_news).

:::

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/events/{event_id}/competitions/{cid}/scoringplays`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/events/401584793/competitions/401584793/scoringplays](https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/events/401584793/competitions/401584793/scoringplays)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `8048` (required; no default). ESPN names cricket leagues by number (`'8048'`, the IPL, is the one this family's Site v2 routes are verified on). No ESPN route lists them all; https://site.api.espn.com/apis/site/v2/sports/cricket/scorepanel lists those in play, each with its numeric `slug` (when that is empty, its `id`, which works the same). |
| `event_id` | `event_id` |  | `Y` |  | event_id path parameter. |
| `cid` | `cid` |  |  | `Y` | cid path parameter. |

### Returns {#espn_cricket_game_scoringplays-returns}

**`return_parsed=True`** (default) — the output of `parse_items`; pass `return_as_pandas=True` for a `pandas.DataFrame`.

No returns table is published for this endpoint: deprecated (replaced by the summary scoring_plays frame): HTTP 404 for a played game in nba, wnba, mbb, wbb, nfl, cfb, mlb and nhl (2026-12-15).

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_cricket_game_scoringplays-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_cricket_game_scoringplays-example}

```python
espn_cricket_game_scoringplays(league='8048', event_id='401584793')
```

### See Also {#espn_cricket_game_scoringplays-see-also}

- [`espn_cricket_summary`](../site/other.md#espn_cricket_summary) — its replacement; this wrapper is deprecated.

## espn_cricket_game_official_detail

Deprecated, removed in 0.4.0. Event official detail.

:::warning[Deprecated]

`espn_cricket_game_official_detail` warns when called and is removed in 0.4.0. ESPN Core v2 serves no cricket: /v2/sports/cricket/leagues lists no leagues, and /v2/sports/cricket/leagues/8048 answers HTTP 400 "Invalid sport/league combination" for every route (checked 2026-12-03). Use the Site v2 cricket wrappers instead (espn_cricket_scoreboard, espn_cricket_summary, espn_cricket_standings, espn_cricket_news).

:::

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/events/{event_id}/competitions/{cid}/officials/{official_id}`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/events/401584793/competitions/401584793/officials/1](https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/events/401584793/competitions/401584793/officials/1)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `8048` (required; no default). ESPN names cricket leagues by number (`'8048'`, the IPL, is the one this family's Site v2 routes are verified on). No ESPN route lists them all; https://site.api.espn.com/apis/site/v2/sports/cricket/scorepanel lists those in play, each with its numeric `slug` (when that is empty, its `id`, which works the same). |
| `event_id` | `event_id` |  | `Y` |  | event_id path parameter. |
| `official_id` | `official_id` |  | `Y` |  | official_id path parameter. |
| `cid` | `cid` |  |  | `Y` | cid path parameter. |

### Returns {#espn_cricket_game_official_detail-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API resource for this official's assignment on the event (e.g., an event-scoped officials entry for a referee). |
| `display_name` | String | Full display name of the game official (e.g., "Rodney Mott"). |
| `first_name` | String | Given name of the game official (e.g., "Rodney"). |
| `full_name` | String | Full name of the game official, first and last (e.g., "Rodney Mott"). |
| `id` | Int64 | ESPN numeric identifier for the game official. |
| `last_name` | String | Family name of the game official (e.g., "Mott"). |
| `order` | Int64 | Position of the official in the event's officiating crew listing, starting at 1. |
| `position_display_name` | String | Display label for the official's role on the crew (e.g., "Referee"). |
| `position_id` | Int64 | ESPN numeric identifier for the official's role (e.g., 40 for Referee). |
| `position_name` | String | Name of the official's role on the crew (e.g., "Referee"). |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_cricket_game_official_detail-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_cricket_game_official_detail-example}

```python
espn_cricket_game_official_detail(league='8048', event_id='401584793', official_id='1')
```
