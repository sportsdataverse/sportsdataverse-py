---
title: Volleyball — ESPN web API (v3)
sidebar_label: ESPN web API (v3)
description: "Volleyball — ESPN web API (v3) — endpoint reference in sdv-py, the SportsDataverse Python package."
sidebar_position: 21
toc_max_heading_level: 2
---
# Volleyball — ESPN web API (v3)

`sportsdataverse.volleyball` — 1 endpoint.

## espn_volleyball_player_overview

Athlete overview.

**Endpoint URL:** `GET https://site.web.api.espn.com/apis/common/v3/sports/volleyball/womens-college-volleyball/athletes/{athlete_id}/overview`

**Valid URL:** [https://site.web.api.espn.com/apis/common/v3/sports/volleyball/womens-college-volleyball/athletes/3928874/overview](https://site.web.api.espn.com/apis/common/v3/sports/volleyball/womens-college-volleyball/athletes/3928874/overview)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `womens-college-volleyball` (required; no default). `womens-college-volleyball` or `mens-college-volleyball`. https://sports.core.api.espn.com/v2/sports/volleyball/leagues also lists four leagues outside college. |
| `athlete_id` | `athlete_id` |  | `Y` |  | athlete_id path parameter. |

### Returns {#espn_volleyball_player_overview-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `next_game_display_name` | String | Heading of the block (e.g. "Previous Game"). |
| `next_game_league_id` | Int64 | ESPN's numeric id of the league the next match is in. |
| `next_game_league_uid` | String | ESPN uid of the league. |
| `next_game_league_name` | String | Full name of the league the next match is in. |
| `next_game_league_short_name` | String | Abbreviated name of the league the next match is in. |
| `next_game_league_abbreviation` | String | League abbreviation. |
| `next_game_league_slug` | String | ESPN slug of the league the next match is in. |
| `next_game_league_events` | String | JSON-encoded list of the matches in the block. |
| `game_log_display_name` | String | Heading of the game log block. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_volleyball_player_overview-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_volleyball_player_overview-example}

```python
espn_volleyball_player_overview(league='womens-college-volleyball', athlete_id='3928874')
```
