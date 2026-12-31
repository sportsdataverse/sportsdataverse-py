---
title: "Soccer (all) — UEFA front-end APIs (comp/match/standings/matchstats.uefa.com) — Team"
sidebar_label: "Team"
sidebar_position: 1
description: "Soccer (all) — UEFA front-end APIs (comp/match/standings/matchstats.uefa.com) — Team — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# Soccer (all) — UEFA front-end APIs (comp/match/standings/matchstats.uefa.com) — Team

**See also** (this API family):

- [UEFA.com](https://www.uefa.com/) — the public site these keyless front-end hosts render
- [uefa-api](https://github.com/ErikMichelson/uefa-api) — community TypeScript wrapper over the same hosts

## uefa_team_statistics

Per-team match statistics of one UEFA match (one row per team).

**Endpoint URL:** `GET https://matchstats.uefa.com/v1/team-statistics/{match_id}`

**Valid URL:** [https://matchstats.uefa.com/v1/team-statistics/2047742](https://matchstats.uefa.com/v1/team-statistics/2047742)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `match_id` | `match_id` |  | `Y` |  | Match id (from /v5/matches). |

### Returns {#uefa_team_statistics-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `id_provider` | String | Code of the data provider that supplied the team's match statistics, as given in the payload (e.g., "FAME"). |
| `statistics` | String | The team's full statistic list for the match, JSON-encoded (one {name, value} object per statistic). |
| `team_id` | String | Club: provider identifier for the entity (Utf8 join key). |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#uefa_team_statistics-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The UEFA host answered 404 (unknown id or route). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. The UEFA host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. The fetch failed (a non-2xx answer or a connection failure after retries, e.g. a 403 from the edge, 429 or 5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#uefa_team_statistics-example}

```python
uefa_team_statistics(match_id='2047742')
```

## uefa_teams

Teams entered in a UEFA competition season.

**Endpoint URL:** `GET https://comp.uefa.com/v2/teams`

**Valid URL:** [https://comp.uefa.com/v2/teams?competitionId=1&seasonYear=2026&limit=3&offset=0](https://comp.uefa.com/v2/teams?competitionId=1&seasonYear=2026&limit=3&offset=0)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `competitionId` | `competition_id` |  |  | `Y` | Required. 1 = Champions League, 3 = Europa League, 2019 = Conference League (see /v2/competitions). |
| `seasonYear` | `season_year` |  |  | `Y` | The season's end year (2026 = 2025-26). |
| `limit` | `limit` |  |  | `Y` | Rows per page. UEFA answers 404 when limit or offset is missing. |
| `offset` | `offset` |  |  | `Y` | Rows to skip. For more than 500 rows call again with offset 500, 1000, and so on. |

### Returns {#uefa_teams-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `association_id` | String | UEFA identifier of the national football association the team belongs to. |
| `association_logo_url` | String | URL of the logo for the team's national association on UEFA's image CDN. |
| `big_logo_url` | String | URL of the large version of the team's logo, sized 700x700, on UEFA's image CDN. |
| `confederation_type` | String | Football confederation the team belongs to, such as UEFA. |
| `country_code` | String | ISO country code. |
| `id` | String | Provider identifier for the entity (Utf8 join key). |
| `id_provider` | String | Code of the data provider the team id comes from (e.g., "FAME"). |
| `international_name` | String | Team name UEFA uses internationally, such as Bayern München. |
| `is_place_holder` | Boolean | True when the entry is a placeholder rather than an actual team. |
| `logo_url` | String | URL of the team's logo on the source CDN. |
| `medium_logo_url` | String | URL of the medium version of the team's logo, sized 240x240, on UEFA's image CDN. |
| `organization_id` | String | UEFA identifier of the organization the team belongs to, distinct from the team's own `id`. |
| `team_code` | String | Team's three-letter UEFA code (e.g. 'PSG'). |
| `team_type_detail` | String | Detailed team category code combining domestic status, gender and team level, such as DOMESTIC_MEN_TEAM_A. |
| `type_is_national` | Boolean | True when the team is a national team rather than a club side. |
| `type_team` | String | Broad team category code, such as DOMESTIC for club sides. |
| `translations_country_name_en` | String | Name of the team's country in English. |
| `translations_country_name_fr` | String | Name of the team's country in French. |
| `translations_country_name_de` | String | Name of the team's country in German. |
| `translations_country_name_es` | String | Name of the team's country in Spanish. |
| `translations_country_name_pt` | String | Name of the team's country in Portuguese. |
| `translations_country_name_it` | String | Name of the team's country in Italian. |
| `translations_country_name_ru` | String | Name of the team's country in Russian. |
| `translations_country_name_zh` | String | Name of the team's country in Chinese. |
| `translations_country_name_ar` | String | Name of the team's country in Arabic. |
| `translations_display_name_en` | String | Display name of the team in English, such as Arsenal. |
| `translations_display_name_fr` | String | Display name of the team in French. |
| `translations_display_name_de` | String | Display name of the team in German. |
| `translations_display_name_es` | String | Display name of the team in Spanish. |
| `translations_display_name_pt` | String | Display name of the team in Portuguese. |
| `translations_display_name_it` | String | Display name of the team in Italian. |
| `translations_display_name_ru` | String | Display name of the team in Russian, written in Cyrillic script. |
| `translations_display_name_zh` | String | Display name of the team in Chinese, written in Chinese characters. |
| `translations_display_name_ar` | String | Display name of the team in Arabic, written in Arabic script. |
| `translations_display_official_name_en` | String | Official name of the team in English, such as Arsenal FC. |
| `translations_display_official_name_fr` | String | Official name of the team in French. |
| `translations_display_official_name_de` | String | Official name of the team in German. |
| `translations_display_official_name_es` | String | Official name of the team in Spanish. |
| `translations_display_official_name_pt` | String | Official name of the team in Portuguese. |
| `translations_display_official_name_it` | String | Official name of the team in Italian. |
| `translations_display_official_name_ru` | String | Official name of the team in Russian, written in Cyrillic script. |
| `translations_display_official_name_zh` | String | Official name of the team in Chinese, written in Chinese characters. |
| `translations_display_official_name_ar` | String | Official name of the team in Arabic, written in Arabic script. |
| `translations_display_team_code_en` | String | Team's three-letter UEFA code as displayed in English, such as PSG. |
| `translations_display_team_code_fr` | String | Team's three-letter UEFA code for display in French, such as PSG. |
| `translations_display_team_code_de` | String | Team's three-letter UEFA code for display in German, such as PSG. |
| `translations_display_team_code_es` | String | Team's three-letter UEFA code for display in Spanish, such as PSG. |
| `translations_display_team_code_pt` | String | Team's three-letter UEFA code for display in Portuguese, such as PSG. |
| `translations_display_team_code_it` | String | Team's three-letter UEFA code for display in Italian, such as PSG. |
| `translations_display_team_code_ru` | String | Team's three-letter UEFA code for display in Russian, given in Latin letters such as PSG. |
| `translations_display_team_code_zh` | String | Team's three-letter UEFA code for display in Chinese, given in Latin letters such as PSG. |
| `translations_display_team_code_ar` | String | Team's three-letter UEFA code for display in Arabic, given in Latin letters such as PSG. |
| `translations_short_name_en` | String | Shortened name of the team in English, such as Bayern. |
| `translations_short_name_fr` | String | Shortened name of the team in French, such as Bayern. |
| `translations_short_name_de` | String | Shortened name of the team in German, such as Bayern. |
| `translations_short_name_es` | String | Shortened name of the team in Spanish, such as Bayern. |
| `translations_short_name_pt` | String | Shortened name of the team in Portuguese, such as Bayern. |
| `translations_short_name_it` | String | Shortened name of the team in Italian, such as Bayern. |
| `translations_short_name_ru` | String | Shortened name of the team in Russian, such as Бавария. |
| `translations_short_name_zh` | String | Shortened name of the team for display in Chinese, which can be in Latin letters, such as Bayern. |
| `translations_short_name_ar` | String | Shortened name of the team in Arabic, such as بايرن. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#uefa_teams-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The UEFA host answered 404 (unknown id or route). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. The UEFA host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. The fetch failed (a non-2xx answer or a connection failure after retries, e.g. a 403 from the edge, 429 or 5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#uefa_teams-example}

```python
uefa_teams(competition_id='1', limit='3', offset='0', season_year='2026')
```
