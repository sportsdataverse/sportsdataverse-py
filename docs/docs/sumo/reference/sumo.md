---
title: Sumo — Sumo-API (sumo-api.com; free with a visible credit and link, no key)
sidebar_label: Sumo-API (sumo-api.com; free with a visible credit and link, no key)
description: "Sumo — Sumo-API (sumo-api.com; free with a visible credit and link, no key) — endpoint reference in sdv-py, the SportsDataverse Python package."
sidebar_position: 10
toc_max_heading_level: 2
---
# Sumo — Sumo-API (sumo-api.com; free with a visible credit and link, no key)

`sportsdataverse.sumo` — 13 endpoints.

> **Note:** Sumo data provided by Sumo-API (https://www.sumo-api.com). It is free for sumo projects, commercial ones included; a page or screen that shows the data must show that credit with the link.

> **Note:** Sumo-API may be cached and stored, and asks callers not to burst. No key. Calls from one process are spaced half a second apart.

**See also** (this API family):

- [Sumo-API](https://www.sumo-api.com/api-guide) — the source, with its API guide

## sumo_rikishis

Sumo wrestlers with ring name, rank, stable, birth date, birthplace, height, weight and debut.

**Endpoint URL:** `GET https://www.sumo-api.com/api/rikishis`

**Valid URL:** [https://www.sumo-api.com/api/rikishis?heya=Isegahama](https://www.sumo-api.com/api/rikishis?heya=Isegahama)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `shikonaEn` | `shikona` |  |  | `Y` | Ring name in English. |
| `heya` | `heya` |  |  | `Y` | Stable, by its full English name, such as Isegahama. |
| `sumodbId` | `sumodb_id` |  |  | `Y` | SumoDB id of the wrestler. |
| `nskId` | `nsk_id` |  |  | `Y` | The Japan Sumo Association's id of the wrestler. |
| `intai` | `include_retired` |  |  | `Y` | True adds the retired wrestlers, about 8,500 more. |
| `limit` | `limit` |  |  | `Y` | Most rows to return, 1000 at most; omitted, every row, read 1000 at a time. |
| `skip` | `skip` |  |  | `Y` | Rows to skip. |

### Returns {#sumo_rikishis-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `rikishi_id` | Int64 | Sumo-API id of the wrestler. |
| `shikona` | String | Ring name of the wrestler in English. |
| `shikona_jp` | String | Ring name of the wrestler in Japanese; null where Sumo-API has none. |
| `current_rank` | String | Rank and side on the newest banzuke, such as Yokozuna 1 East; null for a retired wrestler. |
| `heya` | String | Stable the wrestler belongs to, in English. |
| `birth_date` | Date | Date of birth of the wrestler. |
| `shusshin` | String | Birthplace the wrestler is announced with. |
| `height` | Float64 | Height of the wrestler in centimeters. |
| `weight` | Float64 | Weight of the wrestler in kilograms. |
| `debut_basho_id` | Int64 | Tournament of the wrestler's debut, as year and month. |
| `retired_date` | Date | Date the wrestler retired; null for an active one. |
| `sumodb_id` | Int64 | SumoDB id of the wrestler. |
| `nsk_id` | Int64 | Id of the wrestler at the Japan Sumo Association; null where Sumo-API has none. |
| `updated_at` | Datetime | When Sumo-API last updated the wrestler, UTC. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#sumo_rikishis-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#sumo_rikishis-example}

```python
sumo_rikishis(heya='Isegahama')
```

## sumo_rikishi

One sumo wrestler. An id nobody has gives no rows.

**Endpoint URL:** `GET https://www.sumo-api.com/api/rikishi/{rikishi_id}`

**Valid URL:** [https://www.sumo-api.com/api/rikishi/19](https://www.sumo-api.com/api/rikishi/19)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `rikishi_id` | `rikishi_id` |  | `Y` |  | Sumo-API wrestler id, from ``sumo_rikishis()``. |

### Returns {#sumo_rikishi-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `rikishi_id` | Int64 | Sumo-API id of the wrestler. |
| `shikona` | String | Ring name of the wrestler in English. |
| `shikona_jp` | String | Ring name of the wrestler in Japanese; null where Sumo-API has none. |
| `current_rank` | String | Rank and side on the newest banzuke, such as Yokozuna 1 East; null for a retired wrestler. |
| `heya` | String | Stable the wrestler belongs to, in English. |
| `birth_date` | Date | Date of birth of the wrestler. |
| `shusshin` | String | Birthplace the wrestler is announced with. |
| `height` | Float64 | Height of the wrestler in centimeters. |
| `weight` | Float64 | Weight of the wrestler in kilograms. |
| `debut_basho_id` | Int64 | Tournament of the wrestler's debut, as year and month. |
| `retired_date` | Date | Date the wrestler retired; null for an active one. |
| `sumodb_id` | Int64 | SumoDB id of the wrestler. |
| `nsk_id` | Int64 | Id of the wrestler at the Japan Sumo Association; null where Sumo-API has none. |
| `updated_at` | Datetime | When Sumo-API last updated the wrestler, UTC. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#sumo_rikishi-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#sumo_rikishi-example}

```python
sumo_rikishi(rikishi_id=19)
```

## sumo_rikishi_stats

A wrestler's career record by division, with tournaments won.

**Endpoint URL:** `GET https://www.sumo-api.com/api/rikishi/{rikishi_id}/stats`

**Valid URL:** [https://www.sumo-api.com/api/rikishi/19/stats](https://www.sumo-api.com/api/rikishi/19/stats)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `rikishi_id` | `rikishi_id` |  | `Y` |  | Sumo-API wrestler id, from ``sumo_rikishis()``. |

### Returns {#sumo_rikishi_stats-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `rikishi_id` | Int64 | Sumo-API id of the wrestler. |
| `division` | String | Division, from Makuuchi (the highest) to Jonokuchi. |
| `basho` | Int64 | Tournaments the wrestler competed in at this level. |
| `matches` | Int64 | Bouts the wrestler fought at this level, absences left out. |
| `wins` | Int64 | Bouts the wrestler won at this level. |
| `losses` | Int64 | Bouts the wrestler lost at this level. |
| `absences` | Int64 | Bouts the wrestler missed at this level. |
| `yusho` | Int64 | Tournaments the wrestler won at this level. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#sumo_rikishi_stats-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#sumo_rikishi_stats-example}

```python
sumo_rikishi_stats(rikishi_id=19)
```

## sumo_rikishi_matches

A wrestler's bouts, newest first.

**Endpoint URL:** `GET https://www.sumo-api.com/api/rikishi/{rikishi_id}/matches`

**Valid URL:** [https://www.sumo-api.com/api/rikishi/19/matches?bashoId=202511](https://www.sumo-api.com/api/rikishi/19/matches?bashoId=202511)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `rikishi_id` | `rikishi_id` |  | `Y` |  | Sumo-API wrestler id, from ``sumo_rikishis()``. |
| `bashoId` | `basho_id` |  |  | `Y` | Only this tournament, as year and month (202511). |
| `limit` | `limit` |  |  | `Y` | Most rows to return; omitted, every bout. |
| `skip` | `skip` |  |  | `Y` | Rows to skip. |

### Returns {#sumo_rikishi_matches-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `basho_id` | Int64 | Tournament as year and month, such as 202511. |
| `division` | String | Division of the bout. |
| `day` | Int64 | Day of the tournament, 1 to 15; a playoff is day 16. |
| `match_number` | Int64 | Order of the bout on the day, the last being the highest ranked. |
| `east_id` | Int64 | Sumo-API id of the wrestler on the east side. |
| `east_shikona` | String | Ring name of the wrestler on the east side. |
| `east_rank` | String | Rank of the wrestler on the east side. |
| `west_id` | Int64 | Sumo-API id of the wrestler on the west side. |
| `west_shikona` | String | Ring name of the wrestler on the west side. |
| `west_rank` | String | Rank of the wrestler on the west side. |
| `kimarite` | String | Winning technique, in lower case; fusen is a win by the other wrestler's absence. |
| `winner_id` | Int64 | Sumo-API id of the winner; null before the bout is decided. |
| `winner_shikona` | String | Ring name of the winner; null before the bout is decided. |
| `loser_id` | Int64 | Sumo-API id of the loser; null before the bout is decided. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#sumo_rikishi_matches-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#sumo_rikishi_matches-example}

```python
sumo_rikishi_matches(basho_id=202511, rikishi_id=19)
```

## sumo_head_to_head

Every bout between two wrestlers, newest first.

**Endpoint URL:** `GET https://www.sumo-api.com/api/rikishi/{rikishi_id}/matches/{opponent_id}`

**Valid URL:** [https://www.sumo-api.com/api/rikishi/19/matches/22](https://www.sumo-api.com/api/rikishi/19/matches/22)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `rikishi_id` | `rikishi_id` |  | `Y` |  | Sumo-API wrestler id, from ``sumo_rikishis()``. |
| `opponent_id` | `opponent_id` |  | `Y` |  | The other wrestler's Sumo-API id. |
| `bashoId` | `basho_id` |  |  | `Y` | Only this tournament, as year and month (202511). |

### Returns {#sumo_head_to_head-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `basho_id` | Int64 | Tournament as year and month, such as 202511. |
| `division` | String | Division, from Makuuchi (the highest) to Jonokuchi. |
| `day` | Int64 | Day of the tournament, 1 to 15; a playoff is day 16. |
| `match_number` | Int64 | Order of the bout on the day, the last being the highest ranked. |
| `east_id` | Int64 | Sumo-API id of the wrestler on the east side. |
| `east_shikona` | String | Ring name of the wrestler on the east side. |
| `east_rank` | String | Rank of the wrestler on the east side. |
| `west_id` | Int64 | Sumo-API id of the wrestler on the west side. |
| `west_shikona` | String | Ring name of the wrestler on the west side. |
| `west_rank` | String | Rank of the wrestler on the west side. |
| `kimarite` | String | Winning technique, in lower case; fusen is a win by the other wrestler's absence. |
| `winner_id` | Int64 | Sumo-API id of the winner; null before the bout is decided. |
| `winner_shikona` | String | Ring name of the winner; null before the bout is decided. |
| `loser_id` | Int64 | Sumo-API id of the loser; null before the bout is decided. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#sumo_head_to_head-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#sumo_head_to_head-example}

```python
sumo_head_to_head(opponent_id=22, rikishi_id=19)
```

## sumo_basho

A tournament's division champions and special prizes, with its dates.

**Endpoint URL:** `GET https://www.sumo-api.com/api/basho/{basho_id}`

**Valid URL:** [https://www.sumo-api.com/api/basho/202511](https://www.sumo-api.com/api/basho/202511)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `basho_id` | `basho_id` |  | `Y` |  | Tournament as year and month, such as 202511. The six tournaments are in the odd months. |

### Returns {#sumo_basho-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `basho_id` | Int64 | Tournament as year and month, such as 202511. |
| `start_date` | Date | First day of the tournament. |
| `end_date` | Date | Last day of the tournament. |
| `award_type` | String | yusho for a division's championship, sansho for a special prize. |
| `award` | String | Division of a championship, or name of the special prize. |
| `rikishi_id` | Int64 | Sumo-API id of the wrestler. |
| `shikona` | String | Ring name of the wrestler in English. |
| `shikona_jp` | String | Ring name of the wrestler in Japanese; null where Sumo-API has none. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#sumo_basho-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#sumo_basho-example}

```python
sumo_basho(basho_id=202511)
```

## sumo_banzuke

A division's ranking sheet for a tournament, with each wrestler's record.

**Endpoint URL:** `GET https://www.sumo-api.com/api/basho/{basho_id}/banzuke/{division}`

**Valid URL:** [https://www.sumo-api.com/api/basho/202511/banzuke/Makuuchi](https://www.sumo-api.com/api/basho/202511/banzuke/Makuuchi)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `basho_id` | `basho_id` |  | `Y` |  | Tournament as year and month, such as 202511. The six tournaments are in the odd months. |
| `division` | `division` |  | `Y` |  | Division: ``Makuuchi`` (the highest), ``Juryo``, ``Makushita``, ``Sandanme``, ``Jonidan`` or ``Jonokuchi``. |

### Returns {#sumo_banzuke-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `basho_id` | Int64 | Tournament as year and month, such as 202511. |
| `division` | String | Division, from Makuuchi (the highest) to Jonokuchi. |
| `side` | String | Side of the banzuke, East or West; East ranks above West. |
| `rank` | String | Rank and side, such as Yokozuna 1 East. |
| `rank_value` | Int64 | Sumo-API's number of the rank: 101 for a Yokozuna, higher for a lower rank. |
| `rikishi_id` | Int64 | Sumo-API id of the wrestler. |
| `shikona` | String | Ring name of the wrestler in English. |
| `shikona_jp` | String | Ring name of the wrestler in Japanese; null where Sumo-API has none. |
| `wins` | Int64 | Bouts won in the tournament so far. |
| `losses` | Int64 | Bouts lost in the tournament so far. |
| `absences` | Int64 | Bouts missed in the tournament so far. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#sumo_banzuke-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#sumo_banzuke-example}

```python
sumo_banzuke(basho_id=202511, division='Makuuchi')
```

## sumo_torikumi

A division's bouts on one day of a tournament.

**Endpoint URL:** `GET https://www.sumo-api.com/api/basho/{basho_id}/torikumi/{division}/{day}`

**Valid URL:** [https://www.sumo-api.com/api/basho/202511/torikumi/Makuuchi/15](https://www.sumo-api.com/api/basho/202511/torikumi/Makuuchi/15)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `basho_id` | `basho_id` |  | `Y` |  | Tournament as year and month, such as 202511. The six tournaments are in the odd months. |
| `division` | `division` |  | `Y` |  | Division: ``Makuuchi`` (the highest), ``Juryo``, ``Makushita``, ``Sandanme``, ``Jonidan`` or ``Jonokuchi``. |
| `day` | `day` |  | `Y` |  | Day of the tournament, 1 to 15; a playoff is day 16. |

### Returns {#sumo_torikumi-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `basho_id` | Int64 | Tournament as year and month, such as 202511. |
| `division` | String | Division, from Makuuchi (the highest) to Jonokuchi. |
| `day` | Int64 | Day of the tournament, 1 to 15; a playoff is day 16. |
| `match_number` | Int64 | Order of the bout on the day, the last being the highest ranked. |
| `east_id` | Int64 | Sumo-API id of the wrestler on the east side. |
| `east_shikona` | String | Ring name of the wrestler on the east side. |
| `east_rank` | String | Rank of the wrestler on the east side. |
| `west_id` | Int64 | Sumo-API id of the wrestler on the west side. |
| `west_shikona` | String | Ring name of the wrestler on the west side. |
| `west_rank` | String | Rank of the wrestler on the west side. |
| `kimarite` | String | Winning technique, in lower case; fusen is a win by the other wrestler's absence. |
| `winner_id` | Int64 | Sumo-API id of the winner; null before the bout is decided. |
| `winner_shikona` | String | Ring name of the winner; null before the bout is decided. |
| `loser_id` | Int64 | Sumo-API id of the loser; null before the bout is decided. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#sumo_torikumi-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#sumo_torikumi-example}

```python
sumo_torikumi(basho_id=202511, day=15, division='Makuuchi')
```

## sumo_kimarite

Winning techniques, with how often each was used and when last.

**Endpoint URL:** `GET https://www.sumo-api.com/api/kimarite`

**Valid URL:** [https://www.sumo-api.com/api/kimarite?sortField=count&sortOrder=desc](https://www.sumo-api.com/api/kimarite?sortField=count&sortOrder=desc)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `sortField` | `sort` |  |  | `Y` | Column to sort by: ``count``, ``kimarite`` or ``lastUsage``. |
| `sortOrder` | `order` |  |  | `Y` | ``asc`` or ``desc``. |
| `limit` | `limit` |  |  | `Y` | Most rows to return, 1000 at most. |
| `skip` | `skip` |  |  | `Y` | Rows to skip. |

### Returns {#sumo_kimarite-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `kimarite` | String | Winning technique, in lower case; fusen is a win by the other wrestler's absence. |
| `count` | Int64 | Bouts won by the technique since 1958. |
| `last_basho_id` | Int64 | Tournament the technique was last recorded in, as year and month. |
| `last_day` | Int64 | Day of that tournament the technique was last recorded on. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#sumo_kimarite-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#sumo_kimarite-example}

```python
sumo_kimarite()
```

## sumo_kimarite_matches

The bouts won by one technique. The common ones have over 100,000, so page with `limit` and `skip`.

**Endpoint URL:** `GET https://www.sumo-api.com/api/kimarite/{kimarite}`

**Valid URL:** [https://www.sumo-api.com/api/kimarite/yorikiri?sortOrder=desc&limit=100](https://www.sumo-api.com/api/kimarite/yorikiri?sortOrder=desc&limit=100)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `kimarite` | `kimarite` |  | `Y` |  | Technique in lower case, such as yorikiri. |
| `sortOrder` | `order` |  |  | `Y` | ``asc`` or ``desc``, by tournament and day. |
| `limit` | `limit` |  |  | `Y` | Most rows to return, 1000 at most, which is also the default. |
| `skip` | `skip` |  |  | `Y` | Rows to skip. |

### Returns {#sumo_kimarite_matches-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `basho_id` | Int64 | Tournament as year and month, such as 202511. |
| `division` | String | Division, from Makuuchi (the highest) to Jonokuchi. |
| `day` | Int64 | Day of the tournament, 1 to 15; a playoff is day 16. |
| `match_number` | Int64 | Order of the bout on the day, the last being the highest ranked. |
| `east_id` | Int64 | Sumo-API id of the wrestler on the east side. |
| `east_shikona` | String | Ring name of the wrestler on the east side. |
| `east_rank` | String | Rank of the wrestler on the east side. |
| `west_id` | Int64 | Sumo-API id of the wrestler on the west side. |
| `west_shikona` | String | Ring name of the wrestler on the west side. |
| `west_rank` | String | Rank of the wrestler on the west side. |
| `kimarite` | String | Winning technique, in lower case; fusen is a win by the other wrestler's absence. |
| `winner_id` | Int64 | Sumo-API id of the winner; null before the bout is decided. |
| `winner_shikona` | String | Ring name of the winner; null before the bout is decided. |
| `loser_id` | Int64 | Sumo-API id of the loser; null before the bout is decided. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#sumo_kimarite_matches-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#sumo_kimarite_matches-example}

```python
sumo_kimarite_matches(kimarite='yorikiri', limit=100)
```

## sumo_measurements

Heights and weights as they were recorded, by wrestler or tournament.

**Endpoint URL:** `GET https://www.sumo-api.com/api/measurements`

**Valid URL:** [https://www.sumo-api.com/api/measurements?rikishiId=19](https://www.sumo-api.com/api/measurements?rikishiId=19)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `rikishiId` | `rikishi_id` |  |  | `Y` | Only this wrestler. Give this or ``basho_id``. |
| `bashoId` | `basho_id` |  |  | `Y` | Only this tournament, as year and month (202511). |
| `limit` | `limit` |  |  | `Y` | Most rows to return, 100 at most; omitted, every row, read 100 at a time. |
| `skip` | `skip` |  |  | `Y` | Rows to skip. |

### Returns {#sumo_measurements-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `basho_id` | Int64 | Tournament as year and month, such as 202511. |
| `rikishi_id` | Int64 | Sumo-API id of the wrestler. |
| `height` | Float64 | Height of the wrestler in centimeters. |
| `weight` | Float64 | Weight of the wrestler in kilograms. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#sumo_measurements-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#sumo_measurements-example}

```python
sumo_measurements(rikishi_id=19)
```

## sumo_ranks

The rank held in each tournament, by wrestler or tournament.

**Endpoint URL:** `GET https://www.sumo-api.com/api/ranks`

**Valid URL:** [https://www.sumo-api.com/api/ranks?rikishiId=19](https://www.sumo-api.com/api/ranks?rikishiId=19)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `rikishiId` | `rikishi_id` |  |  | `Y` | Only this wrestler. Give this or ``basho_id``. |
| `bashoId` | `basho_id` |  |  | `Y` | Only this tournament, as year and month (202511). |
| `limit` | `limit` |  |  | `Y` | Most rows to return, 100 at most; omitted, every row, read 100 at a time. |
| `skip` | `skip` |  |  | `Y` | Rows to skip. |

### Returns {#sumo_ranks-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `basho_id` | Int64 | Tournament as year and month, such as 202511. |
| `rikishi_id` | Int64 | Sumo-API id of the wrestler. |
| `rank` | String | Rank and side, such as Yokozuna 1 East. |
| `rank_value` | Int64 | Sumo-API's number of the rank: 101 for a Yokozuna, higher for a lower rank. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#sumo_ranks-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#sumo_ranks-example}

```python
sumo_ranks(rikishi_id=19)
```

## sumo_shikonas

Ring names and the tournament each was first used in, by wrestler or tournament.

**Endpoint URL:** `GET https://www.sumo-api.com/api/shikonas`

**Valid URL:** [https://www.sumo-api.com/api/shikonas?rikishiId=19](https://www.sumo-api.com/api/shikonas?rikishiId=19)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `rikishiId` | `rikishi_id` |  |  | `Y` | Only this wrestler. Give this or ``basho_id``. |
| `bashoId` | `basho_id` |  |  | `Y` | Only this tournament, as year and month (202511). |
| `limit` | `limit` |  |  | `Y` | Most rows to return, 100 at most; omitted, every row, read 100 at a time. |
| `skip` | `skip` |  |  | `Y` | Rows to skip. |

### Returns {#sumo_shikonas-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `basho_id` | Int64 | Tournament as year and month, such as 202511. |
| `rikishi_id` | Int64 | Sumo-API id of the wrestler. |
| `shikona` | String | Ring name of the wrestler in English. |
| `shikona_jp` | String | Ring name of the wrestler in Japanese; null where Sumo-API has none. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#sumo_shikonas-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#sumo_shikonas-example}

```python
sumo_shikonas(rikishi_id=19)
```
