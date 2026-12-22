---
title: "Soccer (all) — UEFA front-end APIs (comp/match/standings/matchstats.uefa.com) — Other: competitions–matches"
sidebar_label: "Other: competitions–matches"
sidebar_position: 1
description: "Soccer (all) — UEFA front-end APIs (comp/match/standings/matchstats.uefa.com) — Other: competitions–matches — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# Soccer (all) — UEFA front-end APIs (comp/match/standings/matchstats.uefa.com) — Other: competitions–matches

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

## uefa_matches

Matches of a UEFA competition season.

**Endpoint URL:** `GET https://match.uefa.com/v5/matches`

**Valid URL:** [https://match.uefa.com/v5/matches?competitionId=1&seasonYear=2026&limit=3&offset=0](https://match.uefa.com/v5/matches?competitionId=1&seasonYear=2026&limit=3&offset=0)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `competitionId` | `competition_id` |  |  | `Y` | Required. 1 = Champions League, 3 = Europa League, 2019 = Conference League (see /v2/competitions). |
| `seasonYear` | `season_year` |  |  | `Y` | The season's end year (2026 = 2025-26). |
| `limit` | `limit` |  |  | `Y` | Rows per page. UEFA answers 404 when limit or offset is missing. |
| `offset` | `offset` |  |  | `Y` | Rows to skip. For more than 500 rows call again with offset 500, 1000, and so on. |

### Returns {#uefa_matches-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `behind_closed_doors` | Boolean | Whether the match was played behind closed doors, without spectators. |
| `competition_phase` | String | Competition phase: TOURNAMENT (main draw) or QUALIFYING. |
| `full_time_at` | String | ISO-8601 UTC timestamp of when full time was recorded (e.g., "2026-05-30T19:00:24.003Z"). |
| `id` | String | Provider identifier for the entity (Utf8 join key). |
| `lineup_status` | String | Availability status code of the match lineups (e.g., "TACTICAL_AVAILABLE"). |
| `match_attendance` | Int64 | Reported spectator attendance for the match, as a head count. |
| `referees` | String |  |
| `season_year` | String | Season year of the match as a string (e.g. '2026'). |
| `session_number` | Int64 |  |
| `status` | String | UEFA match status (e.g. 'UPCOMING', 'LIVE', 'FINISHED'). |
| `type` | String | Type discriminator for the record. |
| `away_team_association_id` | String | Identifier of the national football association the away team belongs to (e.g., "200039"). |
| `away_team_association_logo_url` | String | URL of the SVG logo of the away team's national association. |
| `away_team_big_logo_url` | String | URL of the away team's large 700x700 PNG logo. |
| `away_team_confederation_type` | String | Confederation of the away team's association (e.g., "UEFA"). |
| `away_team_country_code` | String | Away club: club: ISO country code. |
| `away_team_id` | String | Away club: club: provider identifier for the entity (Utf8 join key). |
| `away_team_id_provider` | String | Source system that issued the away team's identifier (e.g., "FAME"). |
| `away_team_international_name` | String | International name of the away team (e.g., "Arsenal"). |
| `away_team_is_place_holder` | Boolean | Whether the away team slot is a placeholder rather than a confirmed team. |
| `away_team_logo_url` | String | URL of the away team's small 70x70 PNG logo. |
| `away_team_medium_logo_url` | String | URL of the away team's medium 240x240 PNG logo. |
| `away_team_organization_id` | String | Provider organization identifier of the away team (e.g., "252280"). |
| `away_team_team_code` | String | Away team's three-letter UEFA code (e.g. 'PSG'); null when the team is not yet known. |
| `away_team_team_type_detail` | String | Detailed team-type code of the away team (e.g., "DOMESTIC_MEN_TEAM_A"). |
| `away_team_translations_country_name_en` | String | Away team's country name in English (e.g., "England"). |
| `away_team_translations_country_name_fr` | String | Away team's country name in French (e.g., "Angleterre"). |
| `away_team_translations_country_name_de` | String | Away team's country name in German (e.g., "England"). |
| `away_team_translations_country_name_es` | String | Away team's country name in Spanish (e.g., "Inglaterra"). |
| `away_team_translations_country_name_pt` | String | Away team's country name in Portuguese (e.g., "Inglaterra"). |
| `away_team_translations_country_name_it` | String | Away team's country name in Italian (e.g., "Inghilterra"). |
| `away_team_translations_country_name_ru` | String | Away team's country name in Russian (e.g., "Англия"). |
| `away_team_translations_country_name_zh` | String | Away team's country name in Chinese (e.g., "英格兰"). |
| `away_team_translations_country_name_ar` | String | Away team's country name in Arabic (e.g., "إنجلترا"). |
| `away_team_translations_display_name_en` | String | Away team's display name in English (e.g., "Arsenal"). |
| `away_team_translations_display_name_fr` | String | Away team's display name in French. |
| `away_team_translations_display_name_de` | String | Away team's display name in German. |
| `away_team_translations_display_name_es` | String | Away team's display name in Spanish. |
| `away_team_translations_display_name_pt` | String | Away team's display name in Portuguese. |
| `away_team_translations_display_name_it` | String | Away team's display name in Italian. |
| `away_team_translations_display_name_ru` | String | Away team's display name in Russian (e.g., "Арсенал"). |
| `away_team_translations_display_name_zh` | String | Away team's display name in Chinese (e.g., "阿森纳"). |
| `away_team_translations_display_name_ar` | String | Away team's display name in Arabic (e.g., "آرسنال"). |
| `away_team_translations_display_official_name_en` | String | Away team's official name in English (e.g., "Arsenal FC"). |
| `away_team_translations_display_official_name_fr` | String | Away team's official name in French. |
| `away_team_translations_display_official_name_de` | String | Away team's official name in German. |
| `away_team_translations_display_official_name_es` | String | Away team's official name in Spanish. |
| `away_team_translations_display_official_name_pt` | String | Away team's official name in Portuguese. |
| `away_team_translations_display_official_name_it` | String | Away team's official name in Italian. |
| `away_team_translations_display_official_name_ru` | String | Away team's official name in Russian. |
| `away_team_translations_display_official_name_zh` | String | Away team's official name in Chinese. |
| `away_team_translations_display_official_name_ar` | String | Away team's official name in Arabic. |
| `away_team_translations_display_team_code_en` | String | Away team's display code for English-language output (e.g., "ARS"). |
| `away_team_translations_display_team_code_fr` | String | Away team's display code for French-language output. |
| `away_team_translations_display_team_code_de` | String | Away team's display code for German-language output. |
| `away_team_translations_display_team_code_es` | String | Away team's display code for Spanish-language output. |
| `away_team_translations_display_team_code_pt` | String | Away team's display code for Portuguese-language output. |
| `away_team_translations_display_team_code_it` | String | Away team's display code for Italian-language output. |
| `away_team_translations_display_team_code_ru` | String | Away team's display code for Russian-language output. |
| `away_team_translations_display_team_code_zh` | String | Away team's display code for Chinese-language output. |
| `away_team_translations_display_team_code_ar` | String | Away team's display code for Arabic-language output. |
| `away_team_translations_short_name_en` | String | Away team's short name in English (e.g., "Arsenal"). |
| `away_team_translations_short_name_fr` | String | Away team's short name in French. |
| `away_team_translations_short_name_de` | String | Away team's short name in German. |
| `away_team_translations_short_name_es` | String | Away team's short name in Spanish. |
| `away_team_translations_short_name_pt` | String | Away team's short name in Portuguese. |
| `away_team_translations_short_name_it` | String | Away team's short name in Italian. |
| `away_team_translations_short_name_ru` | String | Away team's short name in Russian. |
| `away_team_translations_short_name_zh` | String | Away team's short name in Chinese. |
| `away_team_translations_short_name_ar` | String | Away team's short name in Arabic. |
| `away_team_type_is_national` | Boolean | Whether the away team is a national team rather than a club. |
| `away_team_type_team` | String | Team-type category of the away team (e.g., "DOMESTIC"). |
| `competition_age` | String | Age category of the competition (e.g., "ADULT"). |
| `competition_code` | String | Short code of the competition (e.g., "UCL"). |
| `competition_id` | String | Competition: provider identifier for the entity (Utf8 join key). |
| `competition_images_full_logo` | String | URL of the competition's full-color SVG logo. |
| `competition_meta_data_name` | String | Competition name as carried in its metadata (e.g., "UEFA Champions League"). |
| `competition_region` | String | Geographic scope of the competition (e.g., "CONTINENTAL"). |
| `competition_sex` | String | Gender category of the competition (e.g., "MALE"). |
| `competition_sports_type` | String | Sport the competition belongs to (e.g., "FOOTBALL"). |
| `competition_team_category` | String | Category of teams taking part in the competition (e.g., "CLUB"). |
| `competition_translations_name_en` | String | Competition name in English (e.g., "UEFA Champions League"). |
| `competition_translations_name_fr` | String | Competition name in French. |
| `competition_translations_name_de` | String | Competition name in German. |
| `competition_translations_name_es` | String | Competition name in Spanish. |
| `competition_translations_name_pt` | String | Competition name in Portuguese. |
| `competition_translations_name_it` | String | Competition name in Italian. |
| `competition_translations_name_ru` | String | Competition name in Russian (e.g., "Лига чемпионов УЕФА"). |
| `competition_translations_name_zh` | String | Competition name in Chinese (e.g., "欧洲冠军联赛"). |
| `competition_translations_name_ar` | String | Competition name in Arabic (e.g., "دوري أبطال أوروبا"). |
| `competition_translations_prequalifying_name_en` | String | Competition name used for its pre-qualifying stage, in English. |
| `competition_translations_prequalifying_name_fr` | String | Competition name used for its pre-qualifying stage, in French. |
| `competition_translations_prequalifying_name_de` | String | Competition name used for its pre-qualifying stage, in German. |
| `competition_translations_prequalifying_name_es` | String | Competition name used for its pre-qualifying stage, in Spanish. |
| `competition_translations_prequalifying_name_pt` | String | Competition name used for its pre-qualifying stage, in Portuguese. |
| `competition_translations_prequalifying_name_it` | String | Competition name used for its pre-qualifying stage, in Italian. |
| `competition_translations_prequalifying_name_ru` | String | Competition name used for its pre-qualifying stage, in Russian. |
| `competition_translations_prequalifying_name_zh` | String | Competition name used for its pre-qualifying stage, in Chinese. |
| `competition_translations_prequalifying_name_ar` | String | Competition name used for its pre-qualifying stage, in Arabic. |
| `competition_translations_qualifying_name_en` | String | Competition name used for its qualifying stage, in English. |
| `competition_translations_qualifying_name_fr` | String | Competition name used for its qualifying stage, in French. |
| `competition_translations_qualifying_name_de` | String | Competition name used for its qualifying stage, in German. |
| `competition_translations_qualifying_name_es` | String | Competition name used for its qualifying stage, in Spanish. |
| `competition_translations_qualifying_name_pt` | String | Competition name used for its qualifying stage, in Portuguese. |
| `competition_translations_qualifying_name_it` | String | Competition name used for its qualifying stage, in Italian. |
| `competition_translations_qualifying_name_ru` | String | Competition name used for its qualifying stage, in Russian. |
| `competition_translations_qualifying_name_zh` | String | Competition name used for its qualifying stage, in Chinese. |
| `competition_translations_qualifying_name_ar` | String | Competition name used for its qualifying stage, in Arabic. |
| `competition_translations_tournament_name_en` | String | Competition name used for its main tournament stage, in English. |
| `competition_translations_tournament_name_fr` | String | Competition name used for its main tournament stage, in French. |
| `competition_translations_tournament_name_de` | String | Competition name used for its main tournament stage, in German. |
| `competition_translations_tournament_name_es` | String | Competition name used for its main tournament stage, in Spanish. |
| `competition_translations_tournament_name_pt` | String | Competition name used for its main tournament stage, in Portuguese. |
| `competition_translations_tournament_name_it` | String | Competition name used for its main tournament stage, in Italian. |
| `competition_translations_tournament_name_ru` | String | Competition name used for its main tournament stage, in Russian. |
| `competition_translations_tournament_name_zh` | String | Competition name used for its main tournament stage, in Chinese. |
| `competition_translations_tournament_name_ar` | String | Competition name used for its main tournament stage, in Arabic. |
| `competition_type` | String | Competition: type discriminator for the record. |
| `home_team_association_id` | String | Identifier of the national football association the home team belongs to (e.g., "200043"). |
| `home_team_association_logo_url` | String | URL of the SVG logo of the home team's national association. |
| `home_team_big_logo_url` | String | URL of the home team's large 700x700 PNG logo. |
| `home_team_confederation_type` | String | Confederation of the home team's association (e.g., "UEFA"). |
| `home_team_country_code` | String | Home club: club: ISO country code. |
| `home_team_id` | String | Home club: club: provider identifier for the entity (Utf8 join key). |
| `home_team_id_provider` | String | Source system that issued the home team's identifier (e.g., "FAME"). |
| `home_team_international_name` | String | International name of the home team (e.g., "Paris"). |
| `home_team_is_place_holder` | Boolean | Whether the home team slot is a placeholder rather than a confirmed team. |
| `home_team_logo_url` | String | URL of the home team's small 70x70 PNG logo. |
| `home_team_medium_logo_url` | String | URL of the home team's medium 240x240 PNG logo. |
| `home_team_organization_id` | String | Provider organization identifier of the home team (e.g., "252747"). |
| `home_team_team_code` | String | Home team's three-letter UEFA code (e.g. 'ARS'); null when the team is not yet known. |
| `home_team_team_type_detail` | String | Detailed team-type code of the home team (e.g., "DOMESTIC_MEN_TEAM_A"). |
| `home_team_translations_country_name_en` | String | Home team's country name in English (e.g., "France"). |
| `home_team_translations_country_name_fr` | String | Home team's country name in French. |
| `home_team_translations_country_name_de` | String | Home team's country name in German (e.g., "Frankreich"). |
| `home_team_translations_country_name_es` | String | Home team's country name in Spanish (e.g., "Francia"). |
| `home_team_translations_country_name_pt` | String | Home team's country name in Portuguese (e.g., "França"). |
| `home_team_translations_country_name_it` | String | Home team's country name in Italian (e.g., "Francia"). |
| `home_team_translations_country_name_ru` | String | Home team's country name in Russian (e.g., "Франция"). |
| `home_team_translations_country_name_zh` | String | Home team's country name in Chinese (e.g., "法国"). |
| `home_team_translations_country_name_ar` | String | Home team's country name in Arabic (e.g., "فرنسا"). |
| `home_team_translations_display_name_en` | String | Home team's display name in English (e.g., "Paris"). |
| `home_team_translations_display_name_fr` | String | Home team's display name in French. |
| `home_team_translations_display_name_de` | String | Home team's display name in German. |
| `home_team_translations_display_name_es` | String | Home team's display name in Spanish. |
| `home_team_translations_display_name_pt` | String | Home team's display name in Portuguese. |
| `home_team_translations_display_name_it` | String | Home team's display name in Italian. |
| `home_team_translations_display_name_ru` | String | Home team's display name in Russian (e.g., "ПСЖ"). |
| `home_team_translations_display_name_zh` | String | Home team's display name in Chinese. |
| `home_team_translations_display_name_ar` | String | Home team's display name in Arabic. |
| `home_team_translations_display_official_name_en` | String | Home team's official name in English (e.g., "Paris Saint-Germain"). |
| `home_team_translations_display_official_name_fr` | String | Home team's official name in French. |
| `home_team_translations_display_official_name_de` | String | Home team's official name in German. |
| `home_team_translations_display_official_name_es` | String | Home team's official name in Spanish. |
| `home_team_translations_display_official_name_pt` | String | Home team's official name in Portuguese. |
| `home_team_translations_display_official_name_it` | String | Home team's official name in Italian. |
| `home_team_translations_display_official_name_ru` | String | Home team's official name in Russian (e.g., "Пари Сен-Жермен"). |
| `home_team_translations_display_official_name_zh` | String | Home team's official name in Chinese (e.g., "巴黎圣日耳曼"). |
| `home_team_translations_display_official_name_ar` | String | Home team's official name in Arabic (e.g., "باريس سان جيرمان"). |
| `home_team_translations_display_team_code_en` | String | Home team's display code in English (e.g., "PSG"). |
| `home_team_translations_display_team_code_fr` | String | Home team's display code in French (e.g., "PSG"). |
| `home_team_translations_display_team_code_de` | String | Home team's display code in German (e.g., "PSG"). |
| `home_team_translations_display_team_code_es` | String | Home team's display code in Spanish (e.g., "PSG"). |
| `home_team_translations_display_team_code_pt` | String | Home team's display code in Portuguese (e.g., "PSG"). |
| `home_team_translations_display_team_code_it` | String | Home team's display code in Italian (e.g., "PSG"). |
| `home_team_translations_display_team_code_ru` | String | Home team's display code in Russian (e.g., "PSG"). |
| `home_team_translations_display_team_code_zh` | String | Home team's display code in Chinese (e.g., "PSG"). |
| `home_team_translations_display_team_code_ar` | String | Home team's display code in Arabic (e.g., "PSG"). |
| `home_team_translations_short_name_en` | String | Home team's short name in English (e.g., "Paris"). |
| `home_team_translations_short_name_fr` | String | Home team's short name in French (e.g., "Paris"). |
| `home_team_translations_short_name_de` | String | Home team's short name in German (e.g., "Paris"). |
| `home_team_translations_short_name_es` | String | Home team's short name in Spanish (e.g., "Paris"). |
| `home_team_translations_short_name_pt` | String | Home team's short name in Portuguese (e.g., "Paris"). |
| `home_team_translations_short_name_it` | String | Home team's short name in Italian (e.g., "Paris"). |
| `home_team_translations_short_name_ru` | String | Home team's short name in Russian (e.g., "ПСЖ"). |
| `home_team_translations_short_name_zh` | String | Home team's short name as given for the Chinese locale (e.g., "Paris"). |
| `home_team_translations_short_name_ar` | String | Home team's short name in Arabic (e.g., "باريس"). |
| `home_team_type_is_national` | Boolean | Whether the home team is a national team rather than a club. |
| `home_team_type_team` | String | Home team category (e.g., "DOMESTIC" for a club side). |
| `kick_off_time_date` | String | Kick-off date of the match as a YYYY-MM-DD string (e.g., "2026-05-30"). |
| `kick_off_time_date_time` | String | Kick-off timestamp of the match as an ISO 8601 UTC string (e.g., "2026-05-30T16:00:00Z"). |
| `kick_off_time_utc_offset_in_hours` | Int64 | Local venue offset from UTC at kick-off, in hours (e.g., 2). |
| `matchday_competition_id` | String | Identifier of the competition the matchday belongs to (e.g., "1"). |
| `matchday_date_from` | String | Start of the matchday's date window as an ISO 8601 timestamp with offset (e.g., "2026-05-30T06:00:00+0000"). |
| `matchday_date_to` | String | End of the matchday's date window as an ISO 8601 timestamp with offset (e.g., "2026-05-30T21:59:59+0000"). |
| `matchday_format` | String | Match format applied on the matchday, i.e. how a draw is resolved (e.g., "EXTRA_TIME_WITH_PENALTIES"). |
| `matchday_id` | String | Provider identifier of the matchday (e.g., "36271"). |
| `matchday_long_name` | String | Full English label of the matchday (e.g., "Matchday 17"). |
| `matchday_name` | String | Abbreviated label of the matchday (e.g., "MD17"). |
| `matchday_phase` | String | Competition phase the matchday falls in (e.g., "TOURNAMENT"). |
| `matchday_round_id` | String | Identifier of the round the matchday belongs to (e.g., "2002115"). |
| `matchday_season_year` | String | Season year of the matchday as a string (e.g., "2026"). |
| `matchday_sequence_number` | String | Sequence number of the matchday, as a string (e.g., "1"). |
| `matchday_translations_long_name_en` | String | Full matchday label in English (e.g., "Matchday 17"). |
| `matchday_translations_long_name_fr` | String | Full matchday label in French (e.g., "Journée 17"). |
| `matchday_translations_long_name_de` | String | Full matchday label in German (e.g., "Spieltag 17"). |
| `matchday_translations_long_name_es` | String | Full matchday label in Spanish (e.g., "Jornada 17"). |
| `matchday_translations_long_name_pt` | String | Full matchday label in Portuguese (e.g., "Jornada 17"). |
| `matchday_translations_long_name_it` | String | Full matchday label in Italian (e.g., "Giornata 17"). |
| `matchday_translations_long_name_ru` | String | Full matchday label in Russian (e.g., "Тур 17"). |
| `matchday_translations_long_name_zh` | String | Full matchday label in Chinese (e.g., "比赛日 17"). |
| `matchday_translations_long_name_ar` | String | Full matchday label in Arabic (e.g., "الجولة 17"). |
| `matchday_translations_name_en` | String | Short matchday label in English (e.g., "MD 17"). |
| `matchday_translations_name_fr` | String | Short matchday label in French (e.g., "J 17"). |
| `matchday_translations_name_de` | String | Short matchday label in German (e.g., "ST 17"). |
| `matchday_translations_name_es` | String | Short matchday label in Spanish (e.g., "JOR 17"). |
| `matchday_translations_name_pt` | String | Short matchday label in Portuguese (e.g., "J 17"). |
| `matchday_translations_name_it` | String | Short matchday label in Italian (e.g., "G 17"). |
| `matchday_translations_name_ru` | String | Short matchday label in Russian (e.g., "Тур 17"). |
| `matchday_translations_name_zh` | String | Short matchday label in Chinese (e.g., "比赛日 17"). |
| `matchday_translations_name_ar` | String | Short matchday label as given for the Arabic locale (e.g., "MD 17"). |
| `matchday_type` | String | Type of the matchday (e.g., "FINAL"). |
| `player_events_penalty_scorers` | String |  |
| `player_events_scorers` | String |  |
| `player_of_the_match_player_age` | String |  |
| `player_of_the_match_player_birth_date` | String |  |
| `player_of_the_match_player_club_id` | String |  |
| `player_of_the_match_player_club_jersey_number` | String |  |
| `player_of_the_match_player_club_shirt_name` | String |  |
| `player_of_the_match_player_country_code` | String |  |
| `player_of_the_match_player_detailed_field_position` | String |  |
| `player_of_the_match_player_field_position` | String |  |
| `player_of_the_match_player_gender` | String |  |
| `player_of_the_match_player_id` | String |  |
| `player_of_the_match_player_image_url` | String |  |
| `player_of_the_match_player_international_name` | String |  |
| `player_of_the_match_player_national_field_position` | String |  |
| `player_of_the_match_player_national_jersey_number` | String |  |
| `player_of_the_match_player_national_shirt_name` | String |  |
| `player_of_the_match_player_national_team_id` | String |  |
| `player_of_the_match_player_translations_country_name_en` | String |  |
| `player_of_the_match_player_translations_country_name_fr` | String |  |
| `player_of_the_match_player_translations_country_name_de` | String |  |
| `player_of_the_match_player_translations_country_name_es` | String |  |
| `player_of_the_match_player_translations_country_name_pt` | String |  |
| `player_of_the_match_player_translations_country_name_it` | String |  |
| `player_of_the_match_player_translations_country_name_ru` | String |  |
| `player_of_the_match_player_translations_country_name_zh` | String |  |
| `player_of_the_match_player_translations_country_name_ar` | String |  |
| `player_of_the_match_player_translations_field_position_en` | String |  |
| `player_of_the_match_player_translations_field_position_fr` | String |  |
| `player_of_the_match_player_translations_field_position_de` | String |  |
| `player_of_the_match_player_translations_field_position_es` | String |  |
| `player_of_the_match_player_translations_field_position_pt` | String |  |
| `player_of_the_match_player_translations_field_position_it` | String |  |
| `player_of_the_match_player_translations_field_position_ru` | String |  |
| `player_of_the_match_player_translations_field_position_zh` | String |  |
| `player_of_the_match_player_translations_field_position_ar` | String |  |
| `player_of_the_match_player_translations_last_name_en` | String |  |
| `player_of_the_match_player_translations_last_name_fr` | String |  |
| `player_of_the_match_player_translations_last_name_de` | String |  |
| `player_of_the_match_player_translations_last_name_es` | String |  |
| `player_of_the_match_player_translations_last_name_pt` | String |  |
| `player_of_the_match_player_translations_last_name_it` | String |  |
| `player_of_the_match_player_translations_last_name_ru` | String |  |
| `player_of_the_match_player_translations_last_name_zh` | String |  |
| `player_of_the_match_player_translations_last_name_ar` | String |  |
| `player_of_the_match_player_translations_name_en` | String |  |
| `player_of_the_match_player_translations_name_fr` | String |  |
| `player_of_the_match_player_translations_name_de` | String |  |
| `player_of_the_match_player_translations_name_es` | String |  |
| `player_of_the_match_player_translations_name_pt` | String |  |
| `player_of_the_match_player_translations_name_it` | String |  |
| `player_of_the_match_player_translations_name_ru` | String |  |
| `player_of_the_match_player_translations_name_zh` | String |  |
| `player_of_the_match_player_translations_name_ar` | String |  |
| `player_of_the_match_player_translations_national_field_position_en` | String |  |
| `player_of_the_match_player_translations_national_field_position_fr` | String |  |
| `player_of_the_match_player_translations_national_field_position_de` | String |  |
| `player_of_the_match_player_translations_national_field_position_es` | String |  |
| `player_of_the_match_player_translations_national_field_position_pt` | String |  |
| `player_of_the_match_player_translations_national_field_position_it` | String |  |
| `player_of_the_match_player_translations_national_field_position_ru` | String |  |
| `player_of_the_match_player_translations_national_field_position_zh` | String |  |
| `player_of_the_match_player_translations_national_field_position_ar` | String |  |
| `player_of_the_match_player_translations_short_name_en` | String |  |
| `player_of_the_match_player_translations_short_name_fr` | String |  |
| `player_of_the_match_player_translations_short_name_de` | String |  |
| `player_of_the_match_player_translations_short_name_es` | String |  |
| `player_of_the_match_player_translations_short_name_pt` | String |  |
| `player_of_the_match_player_translations_short_name_it` | String |  |
| `player_of_the_match_player_translations_short_name_ru` | String |  |
| `player_of_the_match_player_translations_short_name_zh` | String |  |
| `player_of_the_match_player_translations_short_name_ar` | String |  |
| `player_of_the_match_team_id` | String |  |
| `round_active` | Boolean |  |
| `round_bench_gk_count` | Int64 |  |
| `round_bench_players_count` | Int64 |  |
| `round_bench_staff_count` | Int64 |  |
| `round_coefficient_winner_bonus` | Float64 |  |
| `round_competition_id` | String |  |
| `round_date_from` | String |  |
| `round_date_to` | String |  |
| `round_field_players_count` | Int64 |  |
| `round_group_count` | Int64 |  |
| `round_id` | String | Composite id of the round. |
| `round_meta_data_name` | String |  |
| `round_meta_data_type` | String |  |
| `round_mode` | String |  |
| `round_mode_detail` | String |  |
| `round_order_in_competition` | Int64 |  |
| `round_phase` | String |  |
| `round_season_year` | String |  |
| `round_secondary_type` | String |  |
| `round_stadium_name_type` | String |  |
| `round_status` | String |  |
| `round_substitution_count` | Int64 |  |
| `round_team_count` | Int64 |  |
| `round_teams` | String |  |
| `round_translations_abbreviation_en` | String |  |
| `round_translations_abbreviation_fr` | String |  |
| `round_translations_abbreviation_de` | String |  |
| `round_translations_abbreviation_es` | String |  |
| `round_translations_abbreviation_pt` | String |  |
| `round_translations_abbreviation_it` | String |  |
| `round_translations_abbreviation_ru` | String |  |
| `round_translations_abbreviation_zh` | String |  |
| `round_translations_abbreviation_ar` | String |  |
| `round_translations_name_en` | String |  |
| `round_translations_name_fr` | String |  |
| `round_translations_name_de` | String |  |
| `round_translations_name_es` | String |  |
| `round_translations_name_pt` | String |  |
| `round_translations_name_it` | String |  |
| `round_translations_name_ru` | String |  |
| `round_translations_name_zh` | String |  |
| `round_translations_name_ar` | String |  |
| `round_translations_short_name_en` | String |  |
| `round_translations_short_name_fr` | String |  |
| `round_translations_short_name_de` | String |  |
| `round_translations_short_name_es` | String |  |
| `round_translations_short_name_pt` | String |  |
| `round_translations_short_name_it` | String |  |
| `round_translations_short_name_ru` | String |  |
| `round_translations_short_name_zh` | String |  |
| `round_translations_short_name_ar` | String |  |
| `score_penalty_away` | Int64 |  |
| `score_penalty_home` | Int64 |  |
| `score_regular_away` | Int64 |  |
| `score_regular_home` | Int64 |  |
| `score_total_away` | Int64 |  |
| `score_total_home` | Int64 |  |
| `stadium_address` | String | Stadium: street address of the stadium. |
| `stadium_capacity` | Int64 | Stadium: seating capacity of the stadium. |
| `stadium_city_country_code` | String |  |
| `stadium_city_id` | String |  |
| `stadium_city_translations_name_en` | String |  |
| `stadium_city_translations_name_fr` | String |  |
| `stadium_city_translations_name_de` | String |  |
| `stadium_city_translations_name_es` | String |  |
| `stadium_city_translations_name_pt` | String |  |
| `stadium_city_translations_name_it` | String |  |
| `stadium_city_translations_name_ru` | String |  |
| `stadium_city_translations_name_zh` | String |  |
| `stadium_city_translations_name_ar` | String |  |
| `stadium_country_code` | String | Stadium: ISO country code. |
| `stadium_geolocation_latitude` | Float64 |  |
| `stadium_geolocation_longitude` | Float64 |  |
| `stadium_id` | String | Stadium: provider identifier for the entity (Utf8 join key). |
| `stadium_images_medium_wide` | String |  |
| `stadium_images_large_ultra_wide` | String |  |
| `stadium_opening_date` | String |  |
| `stadium_pitch_length` | Int64 |  |
| `stadium_pitch_width` | Int64 |  |
| `stadium_translations_media_name_en` | String |  |
| `stadium_translations_media_name_fr` | String |  |
| `stadium_translations_media_name_de` | String |  |
| `stadium_translations_media_name_es` | String |  |
| `stadium_translations_media_name_pt` | String |  |
| `stadium_translations_media_name_it` | String |  |
| `stadium_translations_media_name_ru` | String |  |
| `stadium_translations_media_name_zh` | String |  |
| `stadium_translations_media_name_ar` | String |  |
| `stadium_translations_name_en` | String |  |
| `stadium_translations_name_fr` | String |  |
| `stadium_translations_name_de` | String |  |
| `stadium_translations_name_es` | String |  |
| `stadium_translations_name_pt` | String |  |
| `stadium_translations_name_it` | String |  |
| `stadium_translations_name_ru` | String |  |
| `stadium_translations_name_zh` | String |  |
| `stadium_translations_name_ar` | String |  |
| `stadium_translations_official_name_en` | String |  |
| `stadium_translations_official_name_fr` | String |  |
| `stadium_translations_official_name_de` | String |  |
| `stadium_translations_official_name_es` | String |  |
| `stadium_translations_official_name_pt` | String |  |
| `stadium_translations_official_name_it` | String |  |
| `stadium_translations_official_name_ru` | String |  |
| `stadium_translations_official_name_zh` | String |  |
| `stadium_translations_official_name_ar` | String |  |
| `stadium_translations_special_events_name_en` | String |  |
| `stadium_translations_special_events_name_fr` | String |  |
| `stadium_translations_special_events_name_de` | String |  |
| `stadium_translations_special_events_name_es` | String |  |
| `stadium_translations_special_events_name_pt` | String |  |
| `stadium_translations_special_events_name_it` | String |  |
| `stadium_translations_special_events_name_ru` | String |  |
| `stadium_translations_special_events_name_zh` | String |  |
| `stadium_translations_special_events_name_ar` | String |  |
| `stadium_translations_sponsor_name_en` | String |  |
| `stadium_translations_sponsor_name_fr` | String |  |
| `stadium_translations_sponsor_name_de` | String |  |
| `stadium_translations_sponsor_name_es` | String |  |
| `stadium_translations_sponsor_name_pt` | String |  |
| `stadium_translations_sponsor_name_it` | String |  |
| `stadium_translations_sponsor_name_ru` | String |  |
| `stadium_translations_sponsor_name_zh` | String |  |
| `stadium_translations_sponsor_name_ar` | String |  |
| `winner_match_reason` | String |  |
| `winner_match_team_association_id` | String | Provider identifier of the national association that the match-winning team belongs to (e.g., "200039"). |
| `winner_match_team_association_logo_url` | String | URL of the logo of the match-winning team's national association. |
| `winner_match_team_big_logo_url` | String | URL of the match-winning team's large (700x700) logo. |
| `winner_match_team_confederation_type` | String | Confederation of the match-winning team (e.g., "UEFA"). |
| `winner_match_team_country_code` | String | Three-letter country code of the match-winning team (e.g., "ENG"). |
| `winner_match_team_id` | String | Provider identifier of the team that won the match, stored as text. |
| `winner_match_team_id_provider` | String | Source system of the match-winning team's identifier (e.g., "FAME"). |
| `winner_match_team_international_name` | String | International name of the match-winning team (e.g., "Arsenal"). |
| `winner_match_team_is_place_holder` | Boolean | Whether the match-winning team node is a placeholder rather than a confirmed team. |
| `winner_match_team_logo_url` | String | URL of the match-winning team's small (70x70) logo. |
| `winner_match_team_medium_logo_url` | String | URL of the match-winning team's medium (240x240) logo. |
| `winner_match_team_organization_id` | String | Provider organization identifier of the match-winning team. |
| `winner_match_team_team_code` | String | Three-letter code of the match-winning team (e.g., "ARS"). |
| `winner_match_team_team_type_detail` | String | Detailed team-type category of the match-winning team (e.g., "DOMESTIC_MEN_TEAM_A"). |
| `winner_match_team_translations_country_name_en` | String | English name of the match-winning team's country. |
| `winner_match_team_translations_country_name_fr` | String | French name of the match-winning team's country. |
| `winner_match_team_translations_country_name_de` | String | German name of the match-winning team's country. |
| `winner_match_team_translations_country_name_es` | String | Spanish name of the match-winning team's country. |
| `winner_match_team_translations_country_name_pt` | String | Portuguese name of the match-winning team's country. |
| `winner_match_team_translations_country_name_it` | String | Italian name of the match-winning team's country. |
| `winner_match_team_translations_country_name_ru` | String | Russian name of the match-winning team's country. |
| `winner_match_team_translations_country_name_zh` | String | Chinese name of the match-winning team's country. |
| `winner_match_team_translations_country_name_ar` | String | Arabic name of the match-winning team's country. |
| `winner_match_team_translations_display_name_en` | String | English display name of the match-winning team. |
| `winner_match_team_translations_display_name_fr` | String | French display name of the match-winning team. |
| `winner_match_team_translations_display_name_de` | String | German display name of the match-winning team. |
| `winner_match_team_translations_display_name_es` | String | Spanish display name of the match-winning team. |
| `winner_match_team_translations_display_name_pt` | String | Portuguese display name of the match-winning team. |
| `winner_match_team_translations_display_name_it` | String | Italian display name of the match-winning team. |
| `winner_match_team_translations_display_name_ru` | String | Russian display name of the match-winning team. |
| `winner_match_team_translations_display_name_zh` | String | Chinese display name of the match-winning team. |
| `winner_match_team_translations_display_name_ar` | String | Arabic display name of the match-winning team. |
| `winner_match_team_translations_display_official_name_en` | String |  |
| `winner_match_team_translations_display_official_name_fr` | String |  |
| `winner_match_team_translations_display_official_name_de` | String |  |
| `winner_match_team_translations_display_official_name_es` | String |  |
| `winner_match_team_translations_display_official_name_pt` | String |  |
| `winner_match_team_translations_display_official_name_it` | String |  |
| `winner_match_team_translations_display_official_name_ru` | String |  |
| `winner_match_team_translations_display_official_name_zh` | String |  |
| `winner_match_team_translations_display_official_name_ar` | String |  |
| `winner_match_team_translations_display_team_code_en` | String |  |
| `winner_match_team_translations_display_team_code_fr` | String |  |
| `winner_match_team_translations_display_team_code_de` | String |  |
| `winner_match_team_translations_display_team_code_es` | String |  |
| `winner_match_team_translations_display_team_code_pt` | String |  |
| `winner_match_team_translations_display_team_code_it` | String |  |
| `winner_match_team_translations_display_team_code_ru` | String |  |
| `winner_match_team_translations_display_team_code_zh` | String |  |
| `winner_match_team_translations_display_team_code_ar` | String |  |
| `winner_match_team_translations_short_name_en` | String |  |
| `winner_match_team_translations_short_name_fr` | String |  |
| `winner_match_team_translations_short_name_de` | String |  |
| `winner_match_team_translations_short_name_es` | String |  |
| `winner_match_team_translations_short_name_pt` | String |  |
| `winner_match_team_translations_short_name_it` | String |  |
| `winner_match_team_translations_short_name_ru` | String |  |
| `winner_match_team_translations_short_name_zh` | String |  |
| `winner_match_team_translations_short_name_ar` | String |  |
| `winner_match_team_type_is_national` | Boolean |  |
| `winner_match_team_type_team` | String |  |
| `winner_match_translations_reason_text_ru` | String |  |
| `winner_match_translations_reason_text_de` | String |  |
| `winner_match_translations_reason_text_pt` | String |  |
| `winner_match_translations_reason_text_es` | String |  |
| `winner_match_translations_reason_text_it` | String |  |
| `winner_match_translations_reason_text_en` | String |  |
| `winner_match_translations_reason_text_zh` | String |  |
| `winner_match_translations_reason_text_ar` | String |  |
| `winner_match_translations_reason_text_fr` | String |  |
| `winner_match_translations_reason_text_abbr_ru` | String |  |
| `winner_match_translations_reason_text_abbr_de` | String |  |
| `winner_match_translations_reason_text_abbr_pt` | String |  |
| `winner_match_translations_reason_text_abbr_es` | String |  |
| `winner_match_translations_reason_text_abbr_it` | String |  |
| `winner_match_translations_reason_text_abbr_en` | String |  |
| `winner_match_translations_reason_text_abbr_zh` | String |  |
| `winner_match_translations_reason_text_abbr_ar` | String |  |
| `winner_match_translations_reason_text_abbr_fr` | String |  |
| `related_matches` | String |  |
| `condition_humidity` | Int64 |  |
| `condition_pitch_condition` | String |  |
| `condition_temperature` | Int64 |  |
| `condition_translations_pitch_condition_name_en` | String |  |
| `condition_translations_pitch_condition_name_fr` | String |  |
| `condition_translations_pitch_condition_name_de` | String |  |
| `condition_translations_pitch_condition_name_es` | String |  |
| `condition_translations_pitch_condition_name_pt` | String |  |
| `condition_translations_pitch_condition_name_it` | String |  |
| `condition_translations_pitch_condition_name_ru` | String |  |
| `condition_translations_pitch_condition_name_zh` | String |  |
| `condition_translations_pitch_condition_name_ar` | String |  |
| `condition_translations_weather_condition_name_en` | String |  |
| `condition_translations_weather_condition_name_fr` | String |  |
| `condition_translations_weather_condition_name_de` | String |  |
| `condition_translations_weather_condition_name_es` | String |  |
| `condition_translations_weather_condition_name_pt` | String |  |
| `condition_translations_weather_condition_name_it` | String |  |
| `condition_translations_weather_condition_name_ru` | String |  |
| `condition_translations_weather_condition_name_zh` | String |  |
| `condition_translations_weather_condition_name_ar` | String |  |
| `condition_weather_condition` | String |  |
| `condition_wind_speed` | Int64 |  |
| `leg_date_time_from` | String |  |
| `leg_date_time_to` | String |  |
| `leg_number` | Int64 | Ordinal of this leg within a multi-leg tie, counting from 1. |
| `leg_translations_name_en` | String |  |
| `leg_translations_name_fr` | String |  |
| `leg_translations_name_de` | String |  |
| `leg_translations_name_es` | String |  |
| `leg_translations_name_pt` | String |  |
| `leg_translations_name_it` | String |  |
| `leg_translations_name_ru` | String |  |
| `leg_translations_name_zh` | String |  |
| `leg_translations_name_ar` | String |  |
| `player_of_the_match_player_translations_first_name_en` | String |  |
| `player_of_the_match_player_translations_first_name_fr` | String |  |
| `player_of_the_match_player_translations_first_name_de` | String |  |
| `player_of_the_match_player_translations_first_name_es` | String |  |
| `player_of_the_match_player_translations_first_name_pt` | String |  |
| `player_of_the_match_player_translations_first_name_it` | String |  |
| `player_of_the_match_player_translations_first_name_ru` | String |  |
| `player_of_the_match_player_translations_first_name_zh` | String |  |
| `player_of_the_match_player_translations_first_name_ar` | String |  |
| `score_aggregate_away` | Int64 |  |
| `score_aggregate_home` | Int64 |  |
| `winner_aggregate_reason` | String |  |
| `winner_aggregate_team_association_id` | String | Provider identifier of the national association of the team that won the tie on aggregate (e.g., "200039"). |
| `winner_aggregate_team_association_logo_url` | String | URL of the national-association logo (SVG) of the team that won the tie on aggregate. |
| `winner_aggregate_team_big_logo_url` | String | URL of the large (700x700 PNG) crest of the team that won the tie on aggregate. |
| `winner_aggregate_team_confederation_type` | String | Continental confederation of the team that won the tie on aggregate (e.g., "UEFA"). |
| `winner_aggregate_team_country_code` | String | Three-letter country code of the team that won the tie on aggregate (e.g., "ENG"). |
| `winner_aggregate_team_id` | String | Provider identifier of the team that won the tie on aggregate, stored as text. |
| `winner_aggregate_team_id_provider` | String | Source system that issued the id of the team that won the tie on aggregate (e.g., "FAME"). |
| `winner_aggregate_team_international_name` | String | International name of the team that won the tie on aggregate (e.g., "Arsenal"). |
| `winner_aggregate_team_is_place_holder` | Boolean | Whether the aggregate-winner team entry is a placeholder rather than a confirmed team. |
| `winner_aggregate_team_logo_url` | String | URL of the small (70x70 PNG) crest of the team that won the tie on aggregate. |
| `winner_aggregate_team_medium_logo_url` | String | URL of the medium (240x240 PNG) crest of the team that won the tie on aggregate. |
| `winner_aggregate_team_organization_id` | String | Provider organization identifier of the team that won the tie on aggregate (e.g., "252280"). |
| `winner_aggregate_team_team_code` | String | Three-letter code of the team that won the tie on aggregate (e.g., "ARS"). |
| `winner_aggregate_team_team_type_detail` | String | Detailed team type of the team that won the tie on aggregate (e.g., "DOMESTIC_MEN_TEAM_A"). |
| `winner_aggregate_team_translations_country_name_en` | String | English country name of the team that won the tie on aggregate. |
| `winner_aggregate_team_translations_country_name_fr` | String | French country name of the team that won the tie on aggregate. |
| `winner_aggregate_team_translations_country_name_de` | String | German country name of the team that won the tie on aggregate. |
| `winner_aggregate_team_translations_country_name_es` | String | Spanish country name of the team that won the tie on aggregate. |
| `winner_aggregate_team_translations_country_name_pt` | String | Portuguese country name of the team that won the tie on aggregate. |
| `winner_aggregate_team_translations_country_name_it` | String | Italian country name of the team that won the tie on aggregate. |
| `winner_aggregate_team_translations_country_name_ru` | String | Russian country name of the team that won the tie on aggregate. |
| `winner_aggregate_team_translations_country_name_zh` | String | Chinese country name of the team that won the tie on aggregate. |
| `winner_aggregate_team_translations_country_name_ar` | String | Arabic country name of the team that won the tie on aggregate. |
| `winner_aggregate_team_translations_display_name_en` | String | English display name of the team that won the tie on aggregate. |
| `winner_aggregate_team_translations_display_name_fr` | String | French display name of the team that won the tie on aggregate. |
| `winner_aggregate_team_translations_display_name_de` | String | German display name of the team that won the tie on aggregate. |
| `winner_aggregate_team_translations_display_name_es` | String | Spanish display name of the team that won the tie on aggregate. |
| `winner_aggregate_team_translations_display_name_pt` | String | Portuguese display name of the team that won the tie on aggregate. |
| `winner_aggregate_team_translations_display_name_it` | String | Italian display name of the team that won the tie on aggregate. |
| `winner_aggregate_team_translations_display_name_ru` | String | Russian display name of the team that won the tie on aggregate. |
| `winner_aggregate_team_translations_display_name_zh` | String | Chinese display name of the team that won the tie on aggregate. |
| `winner_aggregate_team_translations_display_name_ar` | String | Arabic display name of the team that won the tie on aggregate. |
| `winner_aggregate_team_translations_display_official_name_en` | String |  |
| `winner_aggregate_team_translations_display_official_name_fr` | String |  |
| `winner_aggregate_team_translations_display_official_name_de` | String |  |
| `winner_aggregate_team_translations_display_official_name_es` | String |  |
| `winner_aggregate_team_translations_display_official_name_pt` | String |  |
| `winner_aggregate_team_translations_display_official_name_it` | String |  |
| `winner_aggregate_team_translations_display_official_name_ru` | String |  |
| `winner_aggregate_team_translations_display_official_name_zh` | String |  |
| `winner_aggregate_team_translations_display_official_name_ar` | String |  |
| `winner_aggregate_team_translations_display_team_code_en` | String |  |
| `winner_aggregate_team_translations_display_team_code_fr` | String |  |
| `winner_aggregate_team_translations_display_team_code_de` | String |  |
| `winner_aggregate_team_translations_display_team_code_es` | String |  |
| `winner_aggregate_team_translations_display_team_code_pt` | String |  |
| `winner_aggregate_team_translations_display_team_code_it` | String |  |
| `winner_aggregate_team_translations_display_team_code_ru` | String |  |
| `winner_aggregate_team_translations_display_team_code_zh` | String |  |
| `winner_aggregate_team_translations_display_team_code_ar` | String |  |
| `winner_aggregate_team_translations_short_name_en` | String |  |
| `winner_aggregate_team_translations_short_name_fr` | String |  |
| `winner_aggregate_team_translations_short_name_de` | String |  |
| `winner_aggregate_team_translations_short_name_es` | String |  |
| `winner_aggregate_team_translations_short_name_pt` | String |  |
| `winner_aggregate_team_translations_short_name_it` | String |  |
| `winner_aggregate_team_translations_short_name_ru` | String |  |
| `winner_aggregate_team_translations_short_name_zh` | String |  |
| `winner_aggregate_team_translations_short_name_ar` | String |  |
| `winner_aggregate_team_type_is_national` | Boolean |  |
| `winner_aggregate_team_type_team` | String |  |
| `winner_aggregate_translations_reason_text_abbr_ru` | String |  |
| `winner_aggregate_translations_reason_text_abbr_de` | String |  |
| `winner_aggregate_translations_reason_text_abbr_pt` | String |  |
| `winner_aggregate_translations_reason_text_abbr_es` | String |  |
| `winner_aggregate_translations_reason_text_abbr_it` | String |  |
| `winner_aggregate_translations_reason_text_abbr_en` | String |  |
| `winner_aggregate_translations_reason_text_abbr_zh` | String |  |
| `winner_aggregate_translations_reason_text_abbr_ar` | String |  |
| `winner_aggregate_translations_reason_text_abbr_fr` | String |  |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#uefa_matches-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The UEFA host answered 404 (unknown id or route). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. The UEFA host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. The fetch failed (a non-2xx answer or a connection failure after retries, e.g. a 403 from the edge, 429 or 5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#uefa_matches-example}

```python
uefa_matches(competition_id='1', limit='3', offset='0', season_year='2026')
```
