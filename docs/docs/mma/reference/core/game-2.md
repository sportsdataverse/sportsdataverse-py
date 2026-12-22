---
title: "MMA — ESPN core API (v2) — Game: broadcasts–competitions"
sidebar_label: "Game: broadcasts–competitions"
sidebar_position: 2
description: "MMA — ESPN core API (v2) — Game: broadcasts–competitions — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# MMA — ESPN core API (v2) — Game: broadcasts–competitions

## espn_mma_game_broadcasts

Event broadcasts.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/mma/leagues/ufc/events/{event_id}/competitions/{cid}/broadcasts`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/mma/leagues/ufc/events/600061400/competitions/401913646/broadcasts](https://sports.core.api.espn.com/v2/sports/mma/leagues/ufc/events/600061400/competitions/401913646/broadcasts)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `ufc` (required; no default). `ufc` or `pfl`, or another promotion of https://sports.core.api.espn.com/v2/sports/mma/leagues (48 on 2026-12-22). |
| `event_id` | `event_id` |  | `Y` |  | ESPN event id: one fight card, from the scoreboard's ``event_id``. |
| `cid` | `cid` |  |  | `Y` | Bout (competition) id, from the scoreboard's ``bout_id``. Always pass it: the default, ``event_id``, is the card and not a bout. |

### Returns {#espn_mma_game_broadcasts-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `channel` | Int64 | ESPN numeric channel identifier for the broadcast outlet carrying the event (e.g., 846). |
| `slug` | String | URL-style slug for this broadcast listing (e.g., "fanduel-sn-wi"). |
| `priority` | Int64 | Display priority of this broadcast among the event's listings; lower numbers rank first (e.g., 1). |
| `lang` | String | Language code of the broadcast (e.g., "en"). |
| `region` | String | Region code where the broadcast is available (e.g., "us"). |
| `type_id` | Int64 | ESPN identifier of the broadcast type (e.g., 1 for television). |
| `type_short_name` | String | Abbreviated name of the broadcast type (e.g., "TV"). |
| `type_long_name` | String | Full name of the broadcast type (e.g., "Television"). |
| `type_slug` | String | URL-style slug for the broadcast type (e.g., "tv"). |
| `market_id` | Int64 | ESPN identifier of the broadcast market (e.g., 2). |
| `market_type` | String | Market the broadcast serves, such as "Home" or "Away" (e.g., "Home"). |
| `media_$ref` | String | URL of the ESPN Core API media resource describing the broadcasting outlet. |
| `media_id` | Int64 | ESPN identifier of the media outlet (e.g., 846). |
| `media_call_letters` | String | Call letters or short station label of the media outlet (e.g., "FanDuel SN WI"). |
| `media_name` | String | Full name of the media outlet (e.g., "FanDuel Sports Network Wisconsin"). |
| `media_short_name` | String | Abbreviated name of the media outlet (e.g., "FanDuel SN WI"). |
| `media_slug` | String | URL-style slug for the media outlet (e.g., "fanduel-sports-network-wisconsin"). |
| `media_logos` | String | JSON-encoded list of logo image nodes for the media outlet, each with href, alt, width, height, rel and lastUpdated. |
| `competition_$ref` | String | URL of the ESPN Core API competition resource for the event these broadcasts belong to. |
| `count` | Int64 | Total items in the ESPN collection across every page (the page envelope's count), the same on every row; more than the row count means this is one page of several (pass the wrapper's limit= or page=). |
| `page_count` | Int64 | Pages the collection spans at the requested limit (the page envelope's pageCount), the same on every row; above 1 means rows are missing from this frame. |
| `media_group_id` | Int64 | ESPN id of the media group that owns the broadcaster. |
| `media_group_name` | String | Media group (e.g. "Disney"). |
| `media_group_slug` | String | URL slug of the media group. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_mma_game_broadcasts-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_mma_game_broadcasts-example}

```python
espn_mma_game_broadcasts(league='ufc', event_id='600061400', cid='401913646')
```

## espn_mma_game_official_detail

Event official detail.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/mma/leagues/ufc/events/{event_id}/competitions/{cid}/officials/{official_id}`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/mma/leagues/ufc/events/600061400/competitions/401913646/officials/2593952](https://sports.core.api.espn.com/v2/sports/mma/leagues/ufc/events/600061400/competitions/401913646/officials/2593952)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `ufc` (required; no default). `ufc` or `pfl`, or another promotion of https://sports.core.api.espn.com/v2/sports/mma/leagues (48 on 2026-12-22). |
| `event_id` | `event_id` |  | `Y` |  | ESPN event id: one fight card, from the scoreboard's ``event_id``. |
| `official_id` | `official_id` |  | `Y` |  | Official id, from the bout's officials. |
| `cid` | `cid` |  |  | `Y` | Bout (competition) id, from the scoreboard's ``bout_id``. Always pass it: the default, ``event_id``, is the card and not a bout. |

### Returns {#espn_mma_game_official_detail-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `$ref` | String | URL of the ESPN Core API resource for this official's assignment on the event (e.g., an event-scoped officials entry for a referee). |
| `id` | Int64 | ESPN numeric identifier for the game official. |
| `first_name` | String | Given name of the game official (e.g., "Rodney"). |
| `last_name` | String | Family name of the game official (e.g., "Mott"). |
| `order` | Int64 | Position of the official in the event's officiating crew listing, starting at 1. |
| `position_name` | String | Name of the official's role on the crew (e.g., "Referee"). |
| `position_display_name` | String | Display label for the official's role on the crew (e.g., "Referee"). |
| `position_id` | Int64 | ESPN numeric identifier for the official's role (e.g., 40 for Referee). |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_mma_game_official_detail-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_mma_game_official_detail-example}

```python
espn_mma_game_official_detail(league='ufc', event_id='600061400', official_id='2593952', cid='401913646')
```

## espn_mma_game_competitions

The competitions of one event: tennis matches, the bouts of a fight card or racing sessions.

**Endpoint URL:** `GET https://sports.core.api.espn.com/v2/sports/mma/leagues/ufc/events/{event_id}/competitions`

**Valid URL:** [https://sports.core.api.espn.com/v2/sports/mma/leagues/ufc/events/600061400/competitions?limit=1000&page=1](https://sports.core.api.espn.com/v2/sports/mma/leagues/ufc/events/600061400/competitions?limit=1000&page=1)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `ufc` (required; no default). `ufc` or `pfl`, or another promotion of https://sports.core.api.espn.com/v2/sports/mma/leagues (48 on 2026-12-22). |
| `event_id` | `event_id` |  | `Y` |  | ESPN event id: one fight card, from the scoreboard's ``event_id``. |
| `limit` | `limit` |  |  | `Y` | Competitions per page. |
| `page` | `page` |  |  | `Y` | Page of the competitions, from 1. |

### Returns {#espn_mma_game_competitions-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `event_id` | Int64 | ESPN event id of the card. |
| `bout_id` | Int64 | ESPN competition id of the bout; the wrappers' cid argument. |
| `bout_date` | String | Scheduled start of the bout as ESPN sends it (ISO 8601, UTC). |
| `match_number` | Int64 | Place on the card counted from the top: 1 is the main event. |
| `card_segment` | String | Part of the card (e.g. "Main Card", "Prelims"). |
| `description` | String | Scheduled format (e.g. "5 Rnd (5-5-5-5-5)"). |
| `weight_class_id` | Int64 | ESPN id of the weight class. |
| `weight_class` | String | Weight class (e.g. "Heavyweight"). |
| `scheduled_rounds` | Int64 | Rounds the bout is scheduled for. |
| `round_seconds` | Int64 | Length of a round in seconds. |
| `fighter_1_id` | Int64 | ESPN athlete id of the first fighter ESPN lists. |
| `fighter_2_id` | Int64 | ESPN athlete id of the second fighter ESPN lists. |
| `winner` | Int64 | Fighter who won: 1 for the fighter_1 columns, 2 for fighter_2. Null before a result, and for a draw or a no contest. |
| `venue_id` | Int64 | ESPN numeric identifier of the venue (e.g., 5777). |
| `venue` | String | Full name of the arena the bout is held in. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_mma_game_competitions-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_mma_game_competitions-example}

```python
espn_mma_game_competitions(league='ufc', event_id='600061400')
```
