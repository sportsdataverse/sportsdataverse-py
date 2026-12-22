---
title: "Soccer (all) — UEFA front-end APIs (comp/match/standings/matchstats.uefa.com) — Other: players–teams"
sidebar_label: "Other: players–teams"
sidebar_position: 2
description: "Soccer (all) — UEFA front-end APIs (comp/match/standings/matchstats.uefa.com) — Other: players–teams — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# Soccer (all) — UEFA front-end APIs (comp/match/standings/matchstats.uefa.com) — Other: players–teams

**See also** (this API family):

- [UEFA.com](https://www.uefa.com/) — the public site these keyless front-end hosts render
- [uefa-api](https://github.com/ErikMichelson/uefa-api) — community TypeScript wrapper over the same hosts

## uefa_players

Players registered in a UEFA competition season.

**Endpoint URL:** `GET https://comp.uefa.com/v2/players`

**Valid URL:** [https://comp.uefa.com/v2/players?competitionId=1&seasonYear=2026&limit=3&offset=0](https://comp.uefa.com/v2/players?competitionId=1&seasonYear=2026&limit=3&offset=0)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `competitionId` | `competition_id` |  |  | `Y` | Required. 1 = Champions League, 3 = Europa League, 2019 = Conference League (see /v2/competitions). |
| `seasonYear` | `season_year` |  |  | `Y` | The season's end year (2026 = 2025-26). |
| `limit` | `limit` |  |  | `Y` | Rows per page. UEFA answers 404 when limit or offset is missing. |
| `offset` | `offset` |  |  | `Y` | Rows to skip. For more than 500 rows call again with offset 500, 1000, and so on. |

### Returns {#uefa_players-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `age` | String | Player's age in years at capture (string), where the source lists it. |
| `birth_date` | String | Player's date of birth (YYYY-MM-DD), where the source lists it. |
| `club_jersey_number` | String | Player's shirt number at his club, as a string (e.g., "4"). |
| `club_shirt_name` | String | Name printed on the player's club shirt; empty string when the source does not set one. |
| `country_code` | String | ISO country code. |
| `detailed_field_position` | String | Finer-grained playing position code for the player; "UNKNOWN" when the source does not assign one. |
| `gender` | String | Player's gender as the source lists it (e.g. 'MALE'). |
| `height` | Int64 | Player's height as the source encodes it (PFF uses feet and inches without a separator, 602 = 6'02"; others use inches or centimeters). |
| `id` | String | Provider identifier for the entity (Utf8 join key). |
| `image_url` | String | URL of the player's headshot on the source CDN. |
| `international_name` | String | Player's display name in international (Latin-script) form (e.g., "Atli Gregersen"). |
| `national_jersey_number` | String | Player's shirt number for his national team, as a string. |
| `national_shirt_name` | String | Name printed on the player's national-team shirt; empty string when the source does not set one. |
| `national_team_id` | String | Provider identifier of the player's national team, stored as text. |
| `weight` | Int64 | Player's weight as the source lists it (pounds for US sources). |
| `translations_country_name_en` | String | Name of the player's country in English. |
| `translations_country_name_fr` | String | Name of the player's country in French. |
| `translations_country_name_de` | String | Name of the player's country in German. |
| `translations_country_name_es` | String | Name of the player's country in Spanish. |
| `translations_country_name_pt` | String | Name of the player's country in Portuguese. |
| `translations_country_name_it` | String | Name of the player's country in Italian. |
| `translations_country_name_ru` | String | Name of the player's country in Russian (Cyrillic script). |
| `translations_country_name_zh` | String | Name of the player's country in Chinese characters. |
| `translations_country_name_ar` | String | Name of the player's country in Arabic script. |
| `translations_first_name_en` | String | Player's first name as rendered in English. |
| `translations_first_name_fr` | String | Player's first name as rendered in French. |
| `translations_first_name_de` | String | Player's first name as rendered in German. |
| `translations_first_name_es` | String | Player's first name as rendered in Spanish. |
| `translations_first_name_pt` | String | Player's first name as rendered in Portuguese. |
| `translations_first_name_it` | String | Player's first name as rendered in Italian. |
| `translations_first_name_ru` | String | Player's first name transliterated into Russian (Cyrillic script). |
| `translations_first_name_zh` | String | Player's first name transliterated into Chinese characters. |
| `translations_first_name_ar` | String | Player's first name as rendered for the Arabic locale; it may stay in Latin script. |
| `translations_last_name_en` | String | Player's last name as rendered in English. |
| `translations_last_name_fr` | String | Player's last name as rendered in French. |
| `translations_last_name_de` | String | Player's last name as rendered in German. |
| `translations_last_name_es` | String | Player's last name as rendered in Spanish. |
| `translations_last_name_pt` | String | Player's last name as rendered in Portuguese. |
| `translations_last_name_it` | String | Player's last name as rendered in Italian. |
| `translations_last_name_ru` | String | Player's last name transliterated into Russian (Cyrillic script). |
| `translations_last_name_zh` | String | Player's last name transliterated into Chinese characters. |
| `translations_last_name_ar` | String | Player's last name as rendered for the Arabic locale; it may stay in Latin script. |
| `translations_name_en` | String | Player's full name as rendered in English. |
| `translations_name_fr` | String | Player's full name as rendered in French. |
| `translations_name_de` | String | Player's full name as rendered in German. |
| `translations_name_es` | String | Player's full name as rendered in Spanish. |
| `translations_name_pt` | String | Player's full name as rendered in Portuguese. |
| `translations_name_it` | String | Player's full name as rendered in Italian. |
| `translations_name_ru` | String | Player's full name transliterated into Russian (Cyrillic script). |
| `translations_name_zh` | String | Player's full name transliterated into Chinese characters. |
| `translations_name_ar` | String | Player's full name as rendered for the Arabic locale; it may stay in Latin script. |
| `translations_short_name_en` | String | Player's abbreviated name in English, usually first initial plus last name. |
| `translations_short_name_fr` | String | Player's abbreviated name in French, usually first initial plus last name. |
| `translations_short_name_de` | String | Player's abbreviated name in German, usually first initial plus last name. |
| `translations_short_name_es` | String | Player's abbreviated name in Spanish, usually first initial plus last name. |
| `translations_short_name_pt` | String | Player's abbreviated name in Portuguese, usually first initial plus last name. |
| `translations_short_name_it` | String | Player's abbreviated name in Italian, usually first initial plus last name. |
| `translations_short_name_ru` | String | Player's abbreviated name in Russian (Cyrillic script), usually first initial plus last name. |
| `translations_short_name_zh` | String | Player's abbreviated name in Chinese characters, often the transliterated surname alone. |
| `translations_short_name_ar` | String | Player's abbreviated name for the Arabic locale, usually first initial plus last name. |
| `club_id` | String | Provider identifier for the entity (Utf8 join key). |
| `field_position` | String | Ball spot expressed on Yahoo's 0-100 field scale, measured toward the offense's target goal line. |
| `national_field_position` | String | Player's broad playing position with his national team as an uppercase code (e.g., "DEFENDER"). |
| `translations_field_position_en` | String | Player's broad club playing position, in English. |
| `translations_field_position_fr` | String | Player's broad club playing position, in French. |
| `translations_field_position_de` | String | Player's broad club playing position, in German. |
| `translations_field_position_es` | String | Player's broad club playing position, in Spanish. |
| `translations_field_position_pt` | String | Player's broad club playing position, in Portuguese. |
| `translations_field_position_it` | String | Player's broad club playing position, in Italian. |
| `translations_field_position_ru` | String | Player's broad club playing position, in Russian (Cyrillic script). |
| `translations_field_position_zh` | String | Player's broad club playing position, in Chinese characters. |
| `translations_field_position_ar` | String | Player's broad club playing position, in Arabic script. |
| `translations_national_field_position_en` | String | Player's broad national-team playing position, in English. |
| `translations_national_field_position_fr` | String | Player's broad national-team playing position, in French. |
| `translations_national_field_position_de` | String | Player's broad national-team playing position, in German. |
| `translations_national_field_position_es` | String | Player's broad national-team playing position, in Spanish. |
| `translations_national_field_position_pt` | String | Player's broad national-team playing position, in Portuguese. |
| `translations_national_field_position_it` | String | Player's broad national-team playing position, in Italian. |
| `translations_national_field_position_ru` | String | Player's broad national-team playing position, in Russian (Cyrillic script). |
| `translations_national_field_position_zh` | String | Player's broad national-team playing position, in Chinese characters. |
| `translations_national_field_position_ar` | String | Player's broad national-team playing position, in Arabic script. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#uefa_players-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The UEFA host answered 404 (unknown id or route). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. The UEFA host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. The fetch failed (a non-2xx answer or a connection failure after retries, e.g. a 403 from the edge, 429 or 5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#uefa_players-example}

```python
uefa_players(competition_id='1', limit='3', offset='0', season_year='2026')
```

## uefa_standings

Group / league-phase standings of a UEFA competition season.

**Endpoint URL:** `GET https://standings.uefa.com/v1/standings`

**Valid URL:** [https://standings.uefa.com/v1/standings?competitionId=1&seasonYear=2026](https://standings.uefa.com/v1/standings?competitionId=1&seasonYear=2026)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `competitionId` | `competition_id` |  |  | `Y` | Required. 1 = Champions League, 3 = Europa League, 2019 = Conference League (see /v2/competitions). |
| `seasonYear` | `season_year` |  |  | `Y` | The season's end year (2026 = 2025-26). |

### Returns {#uefa_standings-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `items` | String |  |
| `qualification_labels` | String |  |
| `status` | String | UEFA standings status (e.g. 'FINISHED', 'OFFICIAL'). |
| `group_competition_id` | String | Provider id of the competition the standings group belongs to (e.g., "1"). |
| `group_id` | String | UEFA group id the standings row belongs to; null for a league-phase table. |
| `group_meta_data_group_name` | String | Group name from the group's metadata block (e.g., "League"). |
| `group_meta_data_group_short_name` | String | Short group name from the group's metadata block (e.g., "League"). |
| `group_order` | Int64 |  |
| `group_phase` | String | Competition phase the group sits in (e.g., "TOURNAMENT"). |
| `group_round_id` | String | Id of the round that contains the group; it matches round_id. |
| `group_season_year` | String | Season-year label of the group as a string (e.g., "2026"). |
| `group_teams` | String | JSON-encoded list of the provider team ids assigned to the group. |
| `group_teams_qualified_number` | Int64 | Number of teams in the group that qualify for the next stage, as given by the provider (e.g., 24). |
| `group_translations_name_en` | String | English group name (e.g., "League"). |
| `group_translations_name_fr` | String | French translation of the group name. |
| `group_translations_name_de` | String | German translation of the group name. |
| `group_translations_name_es` | String | Spanish translation of the group name. |
| `group_translations_name_pt` | String | Portuguese translation of the group name. |
| `group_translations_name_it` | String | Italian translation of the group name. |
| `group_translations_name_ru` | String | Russian translation of the group name. |
| `group_translations_name_zh` | String | Chinese translation of the group name; may fall back to the English text. |
| `group_translations_name_ar` | String |  |
| `group_translations_short_name_en` | String | English short group name (e.g., "League"). |
| `group_translations_short_name_fr` | String | French translation of the short group name. |
| `group_translations_short_name_de` | String | German translation of the short group name. |
| `group_translations_short_name_es` | String | Spanish translation of the short group name. |
| `group_translations_short_name_pt` | String | Portuguese translation of the short group name. |
| `group_translations_short_name_it` | String | Italian translation of the short group name. |
| `group_translations_short_name_ru` | String | Russian translation of the short group name. |
| `group_translations_short_name_zh` | String | Chinese translation of the short group name; may fall back to the English text. |
| `group_translations_short_name_ar` | String | Arabic translation of the short group name. |
| `group_type` | String | Provider classification of the group (e.g., "STANDARD"). |
| `round_active` | Boolean | Whether the round is currently in progress, per the provider flag. |
| `round_bench_gk_count` | Int64 | Number of bench goalkeepers configured for matches in the round (e.g., 12). |
| `round_bench_players_count` | Int64 | Number of bench players allowed per team in the round's matches (e.g., 12). |
| `round_bench_staff_count` | Int64 | Number of bench staff allowed per team in the round's matches (e.g., 15). |
| `round_coefficient_winner_bonus` | Float64 |  |
| `round_competition_id` | String | Provider id of the competition the round belongs to (e.g., "1"). |
| `round_date_from` | String | Start of the round as an ISO 8601 timestamp with UTC offset (e.g., "2025-09-15T22:00:00+0000"). |
| `round_date_to` | String | End of the round as an ISO 8601 timestamp with UTC offset (e.g., "2026-01-28T22:59:59+0000"). |
| `round_field_players_count` | Int64 | Number of on-field players per team in the round's matches (e.g., 11). |
| `round_group_count` | Int64 | Number of standings groups in the round; 1 for a single league-phase table. |
| `round_id` | String | Composite id of the round. |
| `round_meta_data_name` | String | Round name from the round's metadata block (e.g., "League Phase"). |
| `round_meta_data_type` | String | Round type from the round's metadata block (e.g., "GROUP_STANDINGS"). |
| `round_mode` | String | Format mode of the round (e.g., "GROUP"). |
| `round_mode_detail` | String | Detailed format mode of the round (e.g., "GROUP"). |
| `round_order_in_competition` | Int64 | Sequence position of the round among the competition's rounds (e.g., 5). |
| `round_phase` | String | Competition phase the round belongs to (e.g., "TOURNAMENT"). |
| `round_season_year` | String | Season-year label of the round as a string (e.g., "2026"). |
| `round_secondary_type` | String | Secondary classification of the round (e.g., "GROUP_PHASE"). |
| `round_stadium_name_type` | String | Which stadium-name variant the round uses for venues (e.g., "OFFICIAL_NAME"). |
| `round_standings_ranking_formula_id` | String | Id of the ranking formula used to order the round's standings (e.g., "590"). |
| `round_status` | String | Status of the round (e.g., "FINISHED"). |
| `round_substitution_count` | Int64 | Maximum substitutions allowed per team in the round's matches (e.g., 5). |
| `round_team_count` | Int64 | Number of teams taking part in the round (e.g., 36). |
| `round_teams` | String | JSON-encoded list of the provider team ids taking part in the round. |
| `round_translations_abbreviation_en` | String | English round abbreviation (e.g., "LP"). |
| `round_translations_abbreviation_fr` | String | French round abbreviation (e.g., "Ph. lig."). |
| `round_translations_abbreviation_de` | String | German round abbreviation (e.g., "GP"). |
| `round_translations_abbreviation_es` | String | Spanish round abbreviation (e.g., "FL"). |
| `round_translations_abbreviation_pt` | String | Portuguese round abbreviation (e.g., "FL"). |
| `round_translations_abbreviation_it` | String | Italian round abbreviation (e.g., "FC"). |
| `round_translations_abbreviation_ru` | String | Russian round abbreviation. |
| `round_translations_abbreviation_zh` | String | Chinese round abbreviation; may fall back to the English text. |
| `round_translations_abbreviation_ar` | String |  |
| `round_translations_name_en` | String | English round name (e.g., "League phase"). |
| `round_translations_name_fr` | String | French round name (e.g., "Phase de ligue"). |
| `round_translations_name_de` | String | German round name (e.g., "Ligaphase"). |
| `round_translations_name_es` | String | Spanish round name (e.g., "Fase liga"). |
| `round_translations_name_pt` | String | Portuguese round name (e.g., "Fase da Liga"). |
| `round_translations_name_it` | String | Italian round name (e.g., "Fase campionato"). |
| `round_translations_name_ru` | String |  |
| `round_translations_name_zh` | String | Chinese round name; may fall back to the English text. |
| `round_translations_name_ar` | String |  |
| `round_translations_short_name_en` | String | English short round name (e.g., "League phase"). |
| `round_translations_short_name_fr` | String | French short round name (e.g., "Phase de ligue"). |
| `round_translations_short_name_de` | String | German short round name (e.g., "Ligaphase"). |
| `round_translations_short_name_es` | String | Spanish short round name (e.g., "Fase liga"). |
| `round_translations_short_name_pt` | String | Portuguese short round name (e.g., "Fase da Liga"). |
| `round_translations_short_name_it` | String | Italian short round name (e.g., "Fase campionato"). |
| `round_translations_short_name_ru` | String | Russian short round name. |
| `round_translations_short_name_zh` | String | Chinese short round name; may fall back to the English text. |
| `round_translations_short_name_ar` | String | Arabic short round name. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#uefa_standings-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The UEFA host answered 404 (unknown id or route). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. The UEFA host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. The fetch failed (a non-2xx answer or a connection failure after retries, e.g. a 403 from the edge, 429 or 5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#uefa_standings-example}

```python
uefa_standings(competition_id='1', season_year='2026')
```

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
| `association_id` | String |  |
| `association_logo_url` | String |  |
| `big_logo_url` | String |  |
| `confederation_type` | String |  |
| `country_code` | String | ISO country code. |
| `id` | String | Provider identifier for the entity (Utf8 join key). |
| `id_provider` | String |  |
| `international_name` | String |  |
| `is_place_holder` | Boolean |  |
| `logo_url` | String | URL of the team's logo on the source CDN. |
| `medium_logo_url` | String |  |
| `organization_id` | String |  |
| `team_code` | String | Team's three-letter UEFA code (e.g. 'PSG'). |
| `team_type_detail` | String |  |
| `type_is_national` | Boolean |  |
| `type_team` | String |  |
| `translations_country_name_en` | String |  |
| `translations_country_name_fr` | String |  |
| `translations_country_name_de` | String |  |
| `translations_country_name_es` | String |  |
| `translations_country_name_pt` | String |  |
| `translations_country_name_it` | String |  |
| `translations_country_name_ru` | String |  |
| `translations_country_name_zh` | String |  |
| `translations_country_name_ar` | String |  |
| `translations_display_name_en` | String |  |
| `translations_display_name_fr` | String |  |
| `translations_display_name_de` | String |  |
| `translations_display_name_es` | String |  |
| `translations_display_name_pt` | String |  |
| `translations_display_name_it` | String |  |
| `translations_display_name_ru` | String |  |
| `translations_display_name_zh` | String |  |
| `translations_display_name_ar` | String |  |
| `translations_display_official_name_en` | String |  |
| `translations_display_official_name_fr` | String |  |
| `translations_display_official_name_de` | String |  |
| `translations_display_official_name_es` | String |  |
| `translations_display_official_name_pt` | String |  |
| `translations_display_official_name_it` | String |  |
| `translations_display_official_name_ru` | String |  |
| `translations_display_official_name_zh` | String |  |
| `translations_display_official_name_ar` | String |  |
| `translations_display_team_code_en` | String |  |
| `translations_display_team_code_fr` | String |  |
| `translations_display_team_code_de` | String |  |
| `translations_display_team_code_es` | String |  |
| `translations_display_team_code_pt` | String |  |
| `translations_display_team_code_it` | String |  |
| `translations_display_team_code_ru` | String |  |
| `translations_display_team_code_zh` | String |  |
| `translations_display_team_code_ar` | String |  |
| `translations_short_name_en` | String |  |
| `translations_short_name_fr` | String |  |
| `translations_short_name_de` | String |  |
| `translations_short_name_es` | String |  |
| `translations_short_name_pt` | String |  |
| `translations_short_name_it` | String |  |
| `translations_short_name_ru` | String |  |
| `translations_short_name_zh` | String |  |
| `translations_short_name_ar` | String |  |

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
