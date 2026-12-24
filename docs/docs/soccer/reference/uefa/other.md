---
title: "Soccer (all) — UEFA front-end APIs (comp/match/standings/matchstats.uefa.com) — Other: competitions–livescore"
sidebar_label: "Other: competitions–livescore"
sidebar_position: 2
description: "Soccer (all) — UEFA front-end APIs (comp/match/standings/matchstats.uefa.com) — Other: competitions–livescore — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# Soccer (all) — UEFA front-end APIs (comp/match/standings/matchstats.uefa.com) — Other: competitions–livescore

**See also** (this API family):

- [UEFA.com](https://www.uefa.com/) — the public site these keyless front-end hosts render
- [uefa-api](https://github.com/ErikMichelson/uefa-api) — community TypeScript wrapper over the same hosts

## uefa_competitions

UEFA competitions by id (Champions League 1, Europa League 3, Conference League 2019).

**Endpoint URL:** `GET https://comp.uefa.com/v2/competitions`

**Valid URL:** [https://comp.uefa.com/v2/competitions?competitionIds=1%2C3%2C2019](https://comp.uefa.com/v2/competitions?competitionIds=1%2C3%2C2019)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `competitionIds` | `competition_ids` |  |  | `Y` | Required. Comma-separated competition ids. |

### Returns {#uefa_competitions-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `age` | String | Age category of the competition (e.g. 'ADULT', 'U21'). |
| `code` | String | UEFA competition code (e.g. 'UCL', 'EURO', 'UECL'). |
| `id` | String | Provider identifier for the entity (Utf8 join key). |
| `region` | String | UEFA region of the competition (e.g. 'CONTINENTAL'). |
| `sex` | String | Sex category of the competition's participants (e.g. 'MALE'). |
| `sports_type` | String | Sport the competition is played in (e.g. 'FOOTBALL'). |
| `team_category` | String | Kind of team that competes in the competition (e.g. 'CLUB'). |
| `type` | String | Type discriminator for the record. |
| `images_full_logo` | String | URL of the competition's full-color logo image (SVG). |
| `meta_data_name` | String | Display name of the competition from the metadata node (e.g. 'UEFA Champions League'). |
| `translations_name_en` | String | Competition name in English (e.g. 'UEFA Champions League'). |
| `translations_name_fr` | String | Competition name in French. |
| `translations_name_de` | String | Competition name in German. |
| `translations_name_es` | String | Competition name in Spanish. |
| `translations_name_pt` | String | Competition name in Portuguese. |
| `translations_name_it` | String | Competition name in Italian. |
| `translations_name_ru` | String | Competition name in Russian (e.g. 'Лига чемпионов УЕФА'). |
| `translations_name_zh` | String | Competition name in Chinese (e.g. '欧洲冠军联赛'). |
| `translations_name_ar` | String | Competition name in Arabic (e.g. 'دوري أبطال أوروبا'). |
| `translations_prequalifying_name_en` | String | English name used for the competition's pre-qualifying stage. |
| `translations_prequalifying_name_fr` | String | French name used for the competition's pre-qualifying stage. |
| `translations_prequalifying_name_de` | String | German name used for the competition's pre-qualifying stage. |
| `translations_prequalifying_name_es` | String | Spanish name used for the competition's pre-qualifying stage. |
| `translations_prequalifying_name_pt` | String | Portuguese name used for the competition's pre-qualifying stage. |
| `translations_prequalifying_name_it` | String | Italian name used for the competition's pre-qualifying stage. |
| `translations_prequalifying_name_ru` | String | Russian name used for the competition's pre-qualifying stage. |
| `translations_prequalifying_name_zh` | String | Chinese name used for the competition's pre-qualifying stage. |
| `translations_prequalifying_name_ar` | String | Arabic name used for the competition's pre-qualifying stage. |
| `translations_qualifying_name_en` | String | English name used for the competition's qualifying stage. |
| `translations_qualifying_name_fr` | String | French name used for the competition's qualifying stage. |
| `translations_qualifying_name_de` | String | German name used for the competition's qualifying stage. |
| `translations_qualifying_name_es` | String | Spanish name used for the competition's qualifying stage. |
| `translations_qualifying_name_pt` | String | Portuguese name used for the competition's qualifying stage. |
| `translations_qualifying_name_it` | String | Italian name used for the competition's qualifying stage. |
| `translations_qualifying_name_ru` | String | Russian name used for the competition's qualifying stage. |
| `translations_qualifying_name_zh` | String | Chinese name used for the competition's qualifying stage. |
| `translations_qualifying_name_ar` | String | Arabic name used for the competition's qualifying stage. |
| `translations_tournament_name_en` | String | English name used for the competition's final tournament stage. |
| `translations_tournament_name_fr` | String | French name used for the competition's final tournament stage. |
| `translations_tournament_name_de` | String | German name used for the competition's final tournament stage. |
| `translations_tournament_name_es` | String | Spanish name used for the competition's final tournament stage. |
| `translations_tournament_name_pt` | String | Portuguese name used for the competition's final tournament stage. |
| `translations_tournament_name_it` | String | Italian name used for the competition's final tournament stage. |
| `translations_tournament_name_ru` | String | Russian name used for the competition's final tournament stage. |
| `translations_tournament_name_zh` | String | Chinese name used for the competition's final tournament stage. |
| `translations_tournament_name_ar` | String | Arabic name used for the competition's final tournament stage. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#uefa_competitions-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The UEFA host answered 404 (unknown id or route). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. The UEFA host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. The fetch failed (a non-2xx answer or a connection failure after retries, e.g. a 403 from the edge, 429 or 5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#uefa_competitions-example}

```python
uefa_competitions(competition_ids='1,3,2019')
```

## uefa_livescore

Matches live right now across UEFA competitions.

**Endpoint URL:** `GET https://match.uefa.com/v5/livescore`

**Valid URL:** [https://match.uefa.com/v5/livescore](https://match.uefa.com/v5/livescore)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|

### Returns {#uefa_livescore-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `hash` | String | Provider-supplied hash string for the match's livescore record, e.g. "74435ff1eeaf91e06b98e573d3e9527c". |
| `id` | String | Provider identifier for the entity (Utf8 join key). |
| `lineup_status` | String | UEFA availability status of the match lineups (e.g., "NOT_AVAILABLE"). |
| `status` | String | UEFA match status (e.g. 'UPCOMING', 'LIVE', 'FINISHED'). |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#uefa_livescore-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The UEFA host answered 404 (unknown id or route). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. The UEFA host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. The fetch failed (a non-2xx answer or a connection failure after retries, e.g. a 403 from the edge, 429 or 5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#uefa_livescore-example}

```python
uefa_livescore()
```
