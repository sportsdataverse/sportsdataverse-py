---
title: "Cricket — ESPN core API (v2) — Season: players–awards"
sidebar_label: "Season: players–awards"
sidebar_position: 6
description: "Cricket — ESPN core API (v2) — Season: players–awards — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# Cricket — ESPN core API (v2) — Season: players–awards

## espn_cricket_season_players

Deprecated, removed in 0.4.0. Season athletes.

:::warning[Deprecated]

`espn_cricket_season_players` warns when called and is removed in 0.4.0. ESPN Core v2 serves no cricket: /v2/sports/cricket/leagues lists no leagues, and /v2/sports/cricket/leagues/8048 answers HTTP 400 "Invalid sport/league combination" for every route (checked 2026-12-03). Use the Site v2 cricket wrappers instead (espn_cricket_scoreboard, espn_cricket_summary, espn_cricket_standings, espn_cricket_news).

:::

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/seasons/{season}/athletes`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/seasons/2024/athletes?limit=100&page=1](https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/seasons/2024/athletes?limit=100&page=1)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `8048` (required; no default). ESPN names cricket leagues by number (`'8048'`, the IPL, is the one this family's Site v2 routes are verified on). No ESPN route lists them all; https://site.api.espn.com/apis/site/v2/sports/cricket/scorepanel lists those in play, each with its numeric `slug` (when that is empty, its `id`, which works the same). |
| `season` | `season` |  | `Y` |  | season path parameter. |
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |
| `page` | `page` |  |  | `Y` | page query parameter. |

### Returns {#espn_cricket_season_players-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API athlete resource for this season (e.g., an NBA athlete record under a given season), which links to that athlete's full season-scoped detail. |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`follow_links=True`** — ESPN answers this list with links only. Pass True to fetch what each link points to and return its fields as columns beside the link: one more request per row, ten at a time.

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_cricket_season_players-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_cricket_season_players-example}

```python
espn_cricket_season_players(league='8048', season=2024)
```

## espn_cricket_season_coaches

Deprecated, removed in 0.4.0. Season coaches.

:::warning[Deprecated]

`espn_cricket_season_coaches` warns when called and is removed in 0.4.0. ESPN Core v2 serves no cricket: /v2/sports/cricket/leagues lists no leagues, and /v2/sports/cricket/leagues/8048 answers HTTP 400 "Invalid sport/league combination" for every route (checked 2026-12-03). Use the Site v2 cricket wrappers instead (espn_cricket_scoreboard, espn_cricket_summary, espn_cricket_standings, espn_cricket_news).

:::

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/seasons/{season}/coaches`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/seasons/2024/coaches?limit=500](https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/seasons/2024/coaches?limit=500)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `8048` (required; no default). ESPN names cricket leagues by number (`'8048'`, the IPL, is the one this family's Site v2 routes are verified on). No ESPN route lists them all; https://site.api.espn.com/apis/site/v2/sports/cricket/scorepanel lists those in play, each with its numeric `slug` (when that is empty, its `id`, which works the same). |
| `season` | `season` |  | `Y` |  | season path parameter. |
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |

### Returns {#espn_cricket_season_coaches-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API coach resource for a head coach in the given season, nested under the season's coaches listing (e.g., .../leagues/nba/seasons/2024/coaches/...). |

**`follow_links=True`** — ESPN answers this list with links only. Pass True to fetch what each link points to and return its fields as columns beside the link: one more request per row, ten at a time.

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_cricket_season_coaches-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_cricket_season_coaches-example}

```python
espn_cricket_season_coaches(league='8048', season=2024)
```

## espn_cricket_season_draft

Deprecated, removed in 0.4.0. Season draft.

:::warning[Deprecated]

`espn_cricket_season_draft` warns when called and is removed in 0.4.0. ESPN Core v2 serves no cricket: /v2/sports/cricket/leagues lists no leagues, and /v2/sports/cricket/leagues/8048 answers HTTP 400 "Invalid sport/league combination" for every route (checked 2026-12-03). Use the Site v2 cricket wrappers instead (espn_cricket_scoreboard, espn_cricket_summary, espn_cricket_standings, espn_cricket_news).

:::

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/seasons/{season}/draft`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/seasons/2024/draft](https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/seasons/2024/draft)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `8048` (required; no default). ESPN names cricket leagues by number (`'8048'`, the IPL, is the one this family's Site v2 routes are verified on). No ESPN route lists them all; https://site.api.espn.com/apis/site/v2/sports/cricket/scorepanel lists those in play, each with its numeric `slug` (when that is empty, its `id`, which works the same). |
| `season` | `season` |  | `Y` |  | season path parameter. |

### Returns {#espn_cricket_season_draft-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | Core v2 URL of this draft resource. |
| `display_name` | String | Full name of the draft (e.g., "2024 National Basketball Association Draft"). |
| `links` | String | JSON-encoded list of ESPN web links for the draft (href, rel, text). |
| `number_of_rounds` | Int64 | Number of rounds in the draft. |
| `positions` | String | JSON-encoded list of the position resources the draft uses (Core v2 $ref links with abbreviations). |
| `short_display_name` | String | Short name of the draft (e.g., "2024 NBA Draft"). |
| `uid` | String | ESPN universal id of the draft (e.g., "s:40~l:46~e:draft~y:2024"). |
| `year` | Int64 | Year the draft was held (e.g., 2024), the season in its Core v2 path. |
| `athletes_$ref` | String | Core v2 URL of the draft's athlete (prospect) collection. |
| `rounds_$ref` | String | Core v2 URL of the draft's rounds, which hold the picks. |
| `status_$ref` | String | Core v2 URL of the draft's status resource. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_cricket_season_draft-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_cricket_season_draft-example}

```python
espn_cricket_season_draft(league='8048', season=2024)
```

## espn_cricket_season_draft_rounds

Deprecated, removed in 0.4.0. Every pick of one season's draft, round by round: one row per pick.

:::warning[Deprecated]

`espn_cricket_season_draft_rounds` warns when called and is removed in 0.4.0. ESPN Core v2 serves no cricket: /v2/sports/cricket/leagues lists no leagues, and /v2/sports/cricket/leagues/8048 answers HTTP 400 "Invalid sport/league combination" for every route (checked 2026-12-03). Use the Site v2 cricket wrappers instead (espn_cricket_scoreboard, espn_cricket_summary, espn_cricket_standings, espn_cricket_news).

:::

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/seasons/{season}/draft/rounds`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/seasons/2026/draft/rounds](https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/seasons/2026/draft/rounds)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `8048` (required; no default). ESPN names cricket leagues by number (`'8048'`, the IPL, is the one this family's Site v2 routes are verified on). No ESPN route lists them all; https://site.api.espn.com/apis/site/v2/sports/cricket/scorepanel lists those in play, each with its numeric `slug` (when that is empty, its `id`, which works the same). |
| `season` | `season` |  | `Y` |  | season path parameter. |

### Returns {#espn_cricket_season_draft_rounds-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `round_number` | Int64 | Round of the pick, read from the round it is listed under. |
| `pick` | Int64 | Pick number within the round. |
| `overall` | Int64 | Overall pick number in the draft. |
| `traded` | Boolean | Whether the pick was traded. |
| `trade_note` | String | ESPN's note on how the team got the pick (e.g., "via IND"); it can be set when traded is false. |
| `status_id` | Int64 | ESPN status id of the pick (3 is selection made). |
| `status_name` | String | Status key of the pick (e.g., "SELECTION_MADE"). |
| `status_description` | String | Status of the pick (e.g., "Selection Made"). |
| `athlete_$ref` | String | Core v2 URL of the drafted player's draft profile (/draft/athletes/<id>); that id is not the athlete id. |
| `team_$ref` | String | Core v2 URL of the team holding the pick. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_cricket_season_draft_rounds-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_cricket_season_draft_rounds-example}

```python
espn_cricket_season_draft_rounds(league='8048', season=2026)
```

## espn_cricket_season_draft_round_picks

Deprecated, removed in 0.4.0. ESPN answers this draft route with HTTP 404.

:::warning[Deprecated]

`espn_cricket_season_draft_round_picks` warns when called and is removed in 0.4.0. ESPN Core v2 serves no cricket: /v2/sports/cricket/leagues lists no leagues, and /v2/sports/cricket/leagues/8048 answers HTTP 400 "Invalid sport/league combination" for every route (checked 2026-12-03). Use the Site v2 cricket wrappers instead (espn_cricket_scoreboard, espn_cricket_summary, espn_cricket_standings, espn_cricket_news).

:::

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/seasons/{season}/draft/rounds/{round_num}/picks`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/seasons/2024/draft/rounds/1/picks](https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/seasons/2024/draft/rounds/1/picks)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `8048` (required; no default). ESPN names cricket leagues by number (`'8048'`, the IPL, is the one this family's Site v2 routes are verified on). No ESPN route lists them all; https://site.api.espn.com/apis/site/v2/sports/cricket/scorepanel lists those in play, each with its numeric `slug` (when that is empty, its `id`, which works the same). |
| `season` | `season` |  | `Y` |  | season path parameter. |
| `round_num` | `round_num` |  | `Y` |  | round_num path parameter. |

### Returns {#espn_cricket_season_draft_round_picks-returns}

**`return_parsed=True`** (default) — the output of `parse_items`; pass `return_as_pandas=True` for a `pandas.DataFrame`.

No returns table is published for this endpoint: deprecated (replaced by season_draft_rounds): draft/rounds/1/picks answers HTTP 404 for the latest draft in nba, wnba, mbb, wbb, nfl, cfb, mlb and nhl (2026-12-15).

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_cricket_season_draft_round_picks-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_cricket_season_draft_round_picks-example}

```python
espn_cricket_season_draft_round_picks(league='8048', season=2024, round_num='1')
```

## espn_cricket_season_futures

Deprecated, removed in 0.4.0. Season futures.

:::warning[Deprecated]

`espn_cricket_season_futures` warns when called and is removed in 0.4.0. ESPN Core v2 serves no cricket: /v2/sports/cricket/leagues lists no leagues, and /v2/sports/cricket/leagues/8048 answers HTTP 400 "Invalid sport/league combination" for every route (checked 2026-12-03). Use the Site v2 cricket wrappers instead (espn_cricket_scoreboard, espn_cricket_summary, espn_cricket_standings, espn_cricket_news).

:::

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/seasons/{season}/futures`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/seasons/2024/futures](https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/seasons/2024/futures)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `8048` (required; no default). ESPN names cricket leagues by number (`'8048'`, the IPL, is the one this family's Site v2 routes are verified on). No ESPN route lists them all; https://site.api.espn.com/apis/site/v2/sports/cricket/scorepanel lists those in play, each with its numeric `slug` (when that is empty, its `id`, which works the same). |
| `season` | `season` |  | `Y` |  | season path parameter. |

### Returns {#espn_cricket_season_futures-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API resource for this season futures market (e.g., the league championship winner market for a given season). |
| `display_name` | String | Human-readable label for the futures market (e.g., "NBA Championship Winner"). |
| `futures` | String | JSON-encoded list of futures entries for the market, each with the odds provider (id, name, priority, active flag) and the sportsbook lines pairing a team reference with its odds value (e.g., "+440"). |
| `id` | Int64 | Numeric ESPN identifier for the futures market (e.g., 2564). |
| `name` | String | Short name of the futures market (e.g., "NBA - Winner"). |
| `type` | String | Machine-readable key for the kind of futures market (e.g., "winLeague"). |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_cricket_season_futures-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_cricket_season_futures-example}

```python
espn_cricket_season_futures(league='8048', season=2024)
```

## espn_cricket_season_freeagents

Deprecated, removed in 0.4.0; use `espn_cricket_transactions` instead. ESPN answers this season route with no free agents.

:::warning[Deprecated]

`espn_cricket_season_freeagents` warns when called and is removed in 0.4.0. ESPN Core v2 serves no cricket: /v2/sports/cricket/leagues lists no leagues, and /v2/sports/cricket/leagues/8048 answers HTTP 400 "Invalid sport/league combination" for every route (checked 2026-12-03). Use the Site v2 cricket wrappers instead (espn_cricket_scoreboard, espn_cricket_summary, espn_cricket_standings, espn_cricket_news).

:::

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/seasons/{season}/freeagents`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/seasons/2024/freeagents](https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/seasons/2024/freeagents)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `8048` (required; no default). ESPN names cricket leagues by number (`'8048'`, the IPL, is the one this family's Site v2 routes are verified on). No ESPN route lists them all; https://site.api.espn.com/apis/site/v2/sports/cricket/scorepanel lists those in play, each with its numeric `slug` (when that is empty, its `id`, which works the same). |
| `season` | `season` |  | `Y` |  | season path parameter. |

### Returns {#espn_cricket_season_freeagents-returns}

**`return_parsed=True`** (default) — the output of `parse_items`; pass `return_as_pandas=True` for a `pandas.DataFrame`.

No returns table is published for this endpoint: deprecated: zero items in nfl, cfb, mlb, nhl (seasons 2025-2027) and HTTP 400 FreeAgent not supported in nba, wnba, mbb, wbb (2026-12-15); no rows to capture.

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_cricket_season_freeagents-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_cricket_season_freeagents-example}

```python
espn_cricket_season_freeagents(league='8048', season=2024)
```

### See Also {#espn_cricket_season_freeagents-see-also}

- [`espn_cricket_transactions`](../site/other.md#espn_cricket_transactions) — its replacement; this wrapper is deprecated.

## espn_cricket_season_powerindex

Deprecated, removed in 0.4.0. Season power index.

:::warning[Deprecated]

`espn_cricket_season_powerindex` warns when called and is removed in 0.4.0. ESPN Core v2 serves no cricket: /v2/sports/cricket/leagues lists no leagues, and /v2/sports/cricket/leagues/8048 answers HTTP 400 "Invalid sport/league combination" for every route (checked 2026-12-03). Use the Site v2 cricket wrappers instead (espn_cricket_scoreboard, espn_cricket_summary, espn_cricket_standings, espn_cricket_news).

:::

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/seasons/{season}/powerindex[/{team_id}]`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/seasons/2024/powerindex](https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/seasons/2024/powerindex)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `8048` (required; no default). ESPN names cricket leagues by number (`'8048'`, the IPL, is the one this family's Site v2 routes are verified on). No ESPN route lists them all; https://site.api.espn.com/apis/site/v2/sports/cricket/scorepanel lists those in play, each with its numeric `slug` (when that is empty, its `id`, which works the same). |
| `season` | `season` |  | `Y` |  | season path parameter. |
| `team_id` | `team_id` |  |  | `Y` | team_id path parameter. |

### Returns {#espn_cricket_season_powerindex-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `last_updated` | String | Timestamp when ESPN last updated this power-index row, as an ISO-8601 UTC string (e.g., 2024-06-22T02:31Z). |
| `max_game_date` | String | Timestamp of the latest game included in this power-index run, as an ISO-8601 UTC string (e.g., "2024-06-18T05:51Z"). |
| `run_cutoff_date` | String | Cutoff timestamp for the data feeding this power-index model run, as an ISO-8601 UTC string (e.g., "2024-06-21T10:00Z"). |
| `run_date_time_key` | Int64 | Numeric key identifying the model run, formatted as YYYYMMDDHHMMSS digits (e.g., 20240621222237). |
| `season` | Int64 | Season the power-index row belongs to, as a four-digit year such as 2024. |
| `season_type` | Int64 | ESPN numeric code for the part of the season the power-index row covers: 2 is regular season, 3 is postseason and 5 is the play-in. |
| `stats` | String | Stringified list of the team's power-index statistics, each entry a dictionary with fields such as `abbreviation` and `description`. |
| `league_$ref` | String | URL of the ESPN Core API league resource for the league this power-index row belongs to. |
| `team_$ref` | String | URL of the ESPN Core API team resource for the team this power-index row describes. |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_cricket_season_powerindex-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_cricket_season_powerindex-example}

```python
espn_cricket_season_powerindex(league='8048', season=2024)
```

## espn_cricket_season_powerindex_leaders

Deprecated, removed in 0.4.0. Season power index leaders.

:::warning[Deprecated]

`espn_cricket_season_powerindex_leaders` warns when called and is removed in 0.4.0. ESPN Core v2 serves no cricket: /v2/sports/cricket/leagues lists no leagues, and /v2/sports/cricket/leagues/8048 answers HTTP 400 "Invalid sport/league combination" for every route (checked 2026-12-03). Use the Site v2 cricket wrappers instead (espn_cricket_scoreboard, espn_cricket_summary, espn_cricket_standings, espn_cricket_news).

:::

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/seasons/{season}/powerindex/leaders`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/seasons/2024/powerindex/leaders](https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/seasons/2024/powerindex/leaders)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `8048` (required; no default). ESPN names cricket leagues by number (`'8048'`, the IPL, is the one this family's Site v2 routes are verified on). No ESPN route lists them all; https://site.api.espn.com/apis/site/v2/sports/cricket/scorepanel lists those in play, each with its numeric `slug` (when that is empty, its `id`, which works the same). |
| `season` | `season` |  | `Y` |  | season path parameter. |

### Returns {#espn_cricket_season_powerindex_leaders-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `display_name` | String | Human-readable label for the power-index category the leaders are ranked on (e.g., "BPI Leader"). |
| `leaders` | String | JSON-encoded list of the top teams for this power-index category, each with a display value, short display value (such as a win-loss record), numeric value, and a team reference link. |
| `name` | String | Short machine-readable identifier of the power-index category (e.g., "bpi"). |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_cricket_season_powerindex_leaders-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_cricket_season_powerindex_leaders-example}

```python
espn_cricket_season_powerindex_leaders(league='8048', season=2024)
```

## espn_cricket_season_awards

Deprecated, removed in 0.4.0. Season awards.

:::warning[Deprecated]

`espn_cricket_season_awards` warns when called and is removed in 0.4.0. ESPN Core v2 serves no cricket: /v2/sports/cricket/leagues lists no leagues, and /v2/sports/cricket/leagues/8048 answers HTTP 400 "Invalid sport/league combination" for every route (checked 2026-12-03). Use the Site v2 cricket wrappers instead (espn_cricket_scoreboard, espn_cricket_summary, espn_cricket_standings, espn_cricket_news).

:::

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/seasons/{season}/awards`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/seasons/2024/awards?limit=200](https://sports.core.api.espn.com/v2/sports/cricket/leagues/8048/seasons/2024/awards?limit=200)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `8048` (required; no default). ESPN names cricket leagues by number (`'8048'`, the IPL, is the one this family's Site v2 routes are verified on). No ESPN route lists them all; https://site.api.espn.com/apis/site/v2/sports/cricket/scorepanel lists those in play, each with its numeric `slug` (when that is empty, its `id`, which works the same). |
| `season` | `season` |  | `Y` |  | season path parameter. |
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |

### Returns {#espn_cricket_season_awards-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API season award resource (e.g., the NBA MVP) for the season that this row links to. |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |

**`follow_links=True`** — ESPN answers this list with links only. Pass True to fetch what each link points to and return its fields as columns beside the link: one more request per row, ten at a time.

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_cricket_season_awards-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_cricket_season_awards-example}

```python
espn_cricket_season_awards(league='8048', season=2024)
```
