---
title: "NHL — NHL Web API — Playoff"
sidebar_label: "Playoff"
sidebar_position: 4
description: "NHL — NHL Web API — Playoff — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# NHL — NHL Web API — Playoff

## nhl_playoff_series

Pull a single playoff series payload.

**Endpoint URL:** `GET https://api-web.nhle.com/v1/schedule/playoff-series/{season}/{series_letter}`

**Valid URL:** [https://api-web.nhle.com/v1/schedule/playoff-series/20242025/a](https://api-web.nhle.com/v1/schedule/playoff-series/20242025/a)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | season path parameter. |
| `series_letter` | `series_letter` |  | `Y` |  | series_letter path parameter. |

### Returns {#nhl_playoff_series-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `round` | Int64 | Shootout round number. |
| `series_letter` | String | Single-letter label identifying this series within its playoff round (e.g., 'A', 'B'), as used by the NHL api-web. |
| `top_seed_team_id` | Int64 | Unique NHL api-web identifier for the higher-seeded team in this playoff series. |
| `top_seed_team_abbrev` | String | Three-letter abbreviation of the higher-seeded team in this NHL playoff series (e.g., 'TOR'). |
| `bottom_seed_team_id` | Int64 | Unique NHL api-web identifier for the lower-seeded team in this playoff series. |
| `bottom_seed_team_abbrev` | String | Three-letter abbreviation of the lower-seeded team in this NHL playoff series (e.g., 'BOS'). |
| `id` | Int64 | Unique player identifier. |
| `season` | Int64 | Season year (echoed from arg). |
| `game_type` | Int64 | Game type the row belongs to. |
| `game_number` | Int64 | Game number within the schedule. |
| `if_necessary` | Boolean | True when the game is an if-necessary playoff game, played only if the series has not already been decided. |
| `neutral_site` | Boolean | Whether the game is at a neutral site. |
| `start_time_utc` | String | Scheduled start time in UTC. |
| `eastern_utc_offset` | String | Eastern time UTC offset. |
| `venue_utc_offset` | String | Venue UTC offset. |
| `venue_timezone` | String | Venue time zone. |
| `game_state` | String | Game state (e.g., FINAL, LIVE). |
| `game_schedule_state` | String | Schedule state of the game. |
| `tv_broadcasts` | String | Nested list of TV broadcast details. |
| `game_center_link` | String | Link to the NHL game center page. |
| `venue_default` | String | Venue name (default language). |
| `away_team_id` | Int64 | Away team identifier. |
| `away_team_common_name_default` | String | Away team common name (default language). |
| `away_team_place_name_default` | String | Away team place name (default language). |
| `away_team_place_name_with_preposition_default` | String | Away team place name with preposition (default). |
| `away_team_place_name_with_preposition_fr` | String | Away team place name with preposition (French). |
| `away_team_abbrev` | String | Away team abbreviation. |
| `away_team_score` | Int64 | Away team final score. |
| `home_team_id` | Int64 | Home team identifier. |
| `home_team_common_name_default` | String | Home team common name (default language). |
| `home_team_place_name_default` | String | Home team place name (default language). |
| `home_team_place_name_fr` | String | Home team place name (French). |
| `home_team_place_name_with_preposition_default` | String | Home team place name with preposition (default). |
| `home_team_place_name_with_preposition_fr` | String | Home team place name with preposition (French). |
| `home_team_abbrev` | String | Home team abbreviation. |
| `home_team_score` | Int64 | Home team final score. |
| `period_descriptor_number` | Int64 | Period number. |
| `period_descriptor_period_type` | String | Period type (e.g., REG, OT). |
| `period_descriptor_max_regulation_periods` | Int64 | Maximum number of regulation periods. |
| `series_status_top_seed_wins` | Int64 | Number of wins accumulated by the higher-seeded team in this NHL playoff series to date. |
| `series_status_bottom_seed_wins` | Int64 | Number of wins accumulated by the lower-seeded team in this NHL playoff series to date. |
| `game_outcome_last_period_type` | String | Period type in which the game ended. |
| `game_outcome_ot_periods` | Float64 | Number of overtime periods played in the game that concluded this series or scheduled game, where applicable. |
| `away_team_place_name_fr` | String | Away team place name (French). |

**`return_parsed=False`** — the raw JSON payload: a `dict`, or a `list` for the endpoints that answer an array (`nhl_postal_lookup`, `nhl_smartlinks`).

### Raises {#nhl_playoff_series-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#nhl_playoff_series-example}

```python
nhl_playoff_series(season=2025, series_letter='a')
```

## nhl_playoff_bracket

Pull the full Stanley Cup playoff bracket for one year.

**Endpoint URL:** `GET https://api-web.nhle.com/v1/playoff-bracket/{year}`

**Valid URL:** [https://api-web.nhle.com/v1/playoff-bracket/2025](https://api-web.nhle.com/v1/playoff-bracket/2025)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `year` | `year` |  | `Y` |  | Four-digit year the playoffs were played in (2025 for the 2025 playoffs). |

### Returns {#nhl_playoff_bracket-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `bottom_seed_rank` | Int64 | Seed rank of the lower-seeded team. |
| `bottom_seed_rank_abbrev` | String | Seed abbreviation of the lower-seeded team (e.g., 'D1', 'WC1'). |
| `bottom_seed_wins` | Int64 | Series wins by the lower-seeded team. |
| `losing_team_id` | Int64 | NHL team id of the team that lost the series; null while the series is undecided. |
| `playoff_round` | Int64 | Playoff round the series belongs to. |
| `series_abbrev` | String | Short series label (e.g. "R1", "SCF"). |
| `series_letter` | String | Letter identifying the series within the bracket (A-H first round, I-L second round, M-N conference finals, O the Stanley Cup Final). |
| `series_title` | String | Series title (e.g. "1st Round", "Stanley Cup Final"). |
| `series_url` | String | NHL.com path of the series page. |
| `top_seed_rank` | Int64 | Seed rank of the higher-seeded team. |
| `top_seed_rank_abbrev` | String | Seed abbreviation of the higher-seeded team (e.g., 'D1', 'WC1'). |
| `top_seed_wins` | Int64 | Series wins by the higher-seeded team. |
| `winning_team_id` | Int64 | NHL team id of the series winner; null while the series is undecided. |
| `bottom_seed_team_abbrev` | String | Abbreviation of the lower-seeded team. |
| `bottom_seed_team_common_name_default` | String | Common name of the lower-seeded team (default locale). |
| `bottom_seed_team_common_name_fr` | String | Common name of the lower-seeded team (French). |
| `bottom_seed_team_dark_logo` | String | URL of the lower-seeded team's dark-background logo. |
| `bottom_seed_team_id` | Int64 | NHL team id of the lower-seeded team. |
| `bottom_seed_team_logo` | String | URL of the lower-seeded team's logo. |
| `bottom_seed_team_name_default` | String | Full name of the lower-seeded team (default locale). |
| `bottom_seed_team_name_fr` | String | Full name of the lower-seeded team (French). |
| `bottom_seed_team_place_name_with_preposition_default` | String | Place name of the lower-seeded team (default locale). |
| `bottom_seed_team_place_name_with_preposition_fr` | String | Place name of the lower-seeded team with its French preposition (e.g., "d'Ottawa"). |
| `top_seed_team_abbrev` | String | Abbreviation of the higher-seeded team. |
| `top_seed_team_common_name_default` | String | Common name of the higher-seeded team (default locale). |
| `top_seed_team_dark_logo` | String | URL of the higher-seeded team's dark-background logo. |
| `top_seed_team_id` | Int64 | NHL team id of the higher-seeded team. |
| `top_seed_team_logo` | String | URL of the higher-seeded team's logo. |
| `top_seed_team_name_default` | String | Full name of the higher-seeded team (default locale). |
| `top_seed_team_name_fr` | String | Full name of the higher-seeded team (French). |
| `top_seed_team_place_name_with_preposition_default` | String | Place name of the higher-seeded team (default locale). |
| `top_seed_team_place_name_with_preposition_fr` | String | Place name of the higher-seeded team with its French preposition (e.g., "d'Ottawa"). |
| `conference_abbrev` | String | Conference abbreviation. |
| `conference_name` | String | Conference name. |
| `series_logo` | String | URL of the series logo; set on the conference final and Stanley Cup Final rows only. |
| `series_logo_fr` | String | URL of the French series logo; set on the conference final and Stanley Cup Final rows only. |

**`return_parsed=False`** — the raw JSON payload: a `dict`, or a `list` for the endpoints that answer an array (`nhl_postal_lookup`, `nhl_smartlinks`).

### Raises {#nhl_playoff_bracket-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#nhl_playoff_bracket-example}

```python
nhl_playoff_bracket(year=2025)
```

## nhl_playoff_carousel

Pull the playoff series carousel (every series, round by round) for one season.

**Endpoint URL:** `GET https://api-web.nhle.com/v1/playoff-series/carousel/{season}`

**Valid URL:** [https://api-web.nhle.com/v1/playoff-series/carousel/20242025](https://api-web.nhle.com/v1/playoff-series/carousel/20242025)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | season path parameter. |

### Returns {#nhl_playoff_carousel-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season_id` | Int64 | NHL season id, 8 digits (e.g. 20242025). |
| `current_round` | Int64 | Playoff round in progress (the last round played once the playoffs end). |
| `round_label` | String | Slug label of the series' round (e.g., '1st-round', 'stanley-cup-final'). |
| `round_abbrev` | String | Abbreviation of the series' round ('R1', 'R2', 'CF' or 'SCF'). |
| `round_number` | Int64 | Playoff round number (1-4). |
| `losing_team_id` | Int64 | NHL team id of the team that lost the series; null while the series is undecided. |
| `needed_to_win` | Int64 | Wins needed to take the series. |
| `series_label` | String | Slug label of the series' round as the series carries it (e.g., '1st-round'). |
| `series_letter` | String | Letter identifying the series within its round (e.g., 'A'). |
| `series_link` | String | NHL.com path of the series page. |
| `winning_team_id` | Int64 | NHL team id of the series winner; null while the series is undecided. |
| `bottom_seed_abbrev` | String | Abbreviation of the lower-seeded team. |
| `bottom_seed_dark_logo` | String | URL of the lower-seeded team's dark-background logo. |
| `bottom_seed_id` | Int64 | NHL team id of the lower-seeded team. |
| `bottom_seed_logo` | String | URL of the lower-seeded team's logo. |
| `bottom_seed_wins` | Int64 | Series wins by the lower-seeded team. |
| `top_seed_abbrev` | String | Abbreviation of the higher-seeded team. |
| `top_seed_dark_logo` | String | URL of the higher-seeded team's dark-background logo. |
| `top_seed_id` | Int64 | NHL team id of the higher-seeded team. |
| `top_seed_logo` | String | URL of the higher-seeded team's logo. |
| `top_seed_wins` | Int64 | Series wins by the higher-seeded team. |

**`return_parsed=False`** — the raw JSON payload: a `dict`, or a `list` for the endpoints that answer an array (`nhl_postal_lookup`, `nhl_smartlinks`).

### Raises {#nhl_playoff_carousel-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#nhl_playoff_carousel-example}

```python
nhl_playoff_carousel(season=2025)
```
