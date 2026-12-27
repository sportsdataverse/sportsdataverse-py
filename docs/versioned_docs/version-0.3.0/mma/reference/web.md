---
title: MMA — ESPN web API (v3)
sidebar_label: ESPN web API (v3)
description: "MMA — ESPN web API (v3) — endpoint reference in sdv-py, the SportsDataverse Python package."
sidebar_position: 21
toc_max_heading_level: 2
---
# MMA — ESPN web API (v3)

`sportsdataverse.mma` — 1 endpoint.

## espn_mma_player_fights

A fighter's record bout by bout, across every promotion ESPN covers.

**Endpoint URL:** `GET https://site.web.api.espn.com/apis/common/v3/sports/mma/ufc/athletes/{athlete_id}`

**Valid URL:** [https://site.web.api.espn.com/apis/common/v3/sports/mma/ufc/athletes/4049391](https://site.web.api.espn.com/apis/common/v3/sports/mma/ufc/athletes/4049391)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `ufc` (required; no default). `ufc` or `pfl`, or another promotion of https://sports.core.api.espn.com/v2/sports/mma/leagues (48 on 2026-12-22). |
| `athlete_id` | `athlete_id` |  | `Y` |  | ESPN fighter id, as ``fighter_1_id`` gives it. |

### Returns {#espn_mma_player_fights-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `athlete_id` | Int64 | ESPN athlete id of the fighter asked for. |
| `athlete_name` | String | Name of the fighter asked for. |
| `event_id` | Int64 | ESPN event id of the card. |
| `bout_id` | Int64 | ESPN competition id of the bout. |
| `league_id` | Int64 | ESPN id of the promotion. |
| `event_name` | String | Name of the card the bout was on, e.g. the UFC event title. |
| `event_short_name` | String | Abbreviated name of the card the bout was on. |
| `event_date` | String | Date of the bout as ESPN sends it (ISO 8601, UTC). |
| `opponent_id` | Int64 | ESPN athlete id of the opponent. |
| `opponent_name` | String | Name of the opponent. |
| `result` | String | Result for the fighter: "W", "L" or "D"; ESPN files a no contest under "D". |
| `method` | String | ESPN key of how the bout ended (e.g. "kotko", "no-contest"). |
| `method_name` | String | How the bout ended (e.g. "Decision - Unanimous"). |
| `end_round` | Int64 | Round the bout ended in. |
| `end_time` | String | Clock when the bout ended; null when ESPN has none. |
| `title_fight` | Boolean | True for a title bout. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_mma_player_fights-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_mma_player_fights-example}

```python
espn_mma_player_fights(league='ufc', athlete_id='4049391')
```
