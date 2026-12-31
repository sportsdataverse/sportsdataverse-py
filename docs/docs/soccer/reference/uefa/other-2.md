---
title: "Soccer (all) — UEFA front-end APIs (comp/match/standings/matchstats.uefa.com) — Other: matches"
sidebar_label: "Other: matches"
sidebar_position: 3
description: "Soccer (all) — UEFA front-end APIs (comp/match/standings/matchstats.uefa.com) — Other: matches — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# Soccer (all) — UEFA front-end APIs (comp/match/standings/matchstats.uefa.com) — Other: matches

**See also** (this API family):

- [UEFA.com](https://www.uefa.com/) — the public site these keyless front-end hosts render
- [uefa-api](https://github.com/ErikMichelson/uefa-api) — community TypeScript wrapper over the same hosts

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
| `referees` | String | JSON-encoded list of the match's referees, with details such as image URLs for each. |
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
| `player_events_penalty_scorers` | String | JSON-encoded list of the match's penalty kicks, each with its type (e.g., "SCORED"), phase and player; null when there are none. |
| `player_events_scorers` | String | JSON-encoded list of the match's goalscoring events, each with an event id, a goal type such as SCORED and a phase. |
| `player_of_the_match_player_age` | String | Age of the player of the match, in years. |
| `player_of_the_match_player_birth_date` | String | Date of birth of the player of the match, in YYYY-MM-DD format. |
| `player_of_the_match_player_club_id` | String | UEFA identifier of the club the player of the match plays for, in the same id series as `away_team_id`. |
| `player_of_the_match_player_club_jersey_number` | String | Shirt number the player of the match wears for their club. |
| `player_of_the_match_player_club_shirt_name` | String | Name printed on the club shirt of the player of the match, such as VITINHA. |
| `player_of_the_match_player_country_code` | String | Three-letter country code of the player of the match, such as POR. |
| `player_of_the_match_player_detailed_field_position` | String | Detailed playing position code of the player of the match, with UNKNOWN when no specific position is given. |
| `player_of_the_match_player_field_position` | String | General playing position of the player of the match, such as MIDFIELDER or DEFENDER. |
| `player_of_the_match_player_gender` | String | Gender of the player of the match, such as MALE. |
| `player_of_the_match_player_id` | String | UEFA identifier of the player of the match. |
| `player_of_the_match_player_image_url` | String | URL of the 324x324 JPG image of the player of the match. |
| `player_of_the_match_player_international_name` | String | International name of the player of the match, such as Declan Rice. |
| `player_of_the_match_player_national_field_position` | String | General playing position of the player of the match for their national team, such as MIDFIELDER or DEFENDER. |
| `player_of_the_match_player_national_jersey_number` | String | Shirt number the player of the match wears for their national team. |
| `player_of_the_match_player_national_shirt_name` | String | Name printed on the national team shirt of the player of the match, such as Pacho. |
| `player_of_the_match_player_national_team_id` | String | UEFA identifier of the national team the player of the match plays for. |
| `player_of_the_match_player_translations_country_name_en` | String | Player of the match's country name in English, such as Ecuador. |
| `player_of_the_match_player_translations_country_name_fr` | String | Player of the match's country name in French, such as Équateur. |
| `player_of_the_match_player_translations_country_name_de` | String | Player of the match's country name in German, such as Ecuador. |
| `player_of_the_match_player_translations_country_name_es` | String | Player of the match's country name in Spanish, such as Inglaterra. |
| `player_of_the_match_player_translations_country_name_pt` | String | Player of the match's country name in Portuguese, such as Equador. |
| `player_of_the_match_player_translations_country_name_it` | String | Player of the match's country name in Italian, such as Portogallo. |
| `player_of_the_match_player_translations_country_name_ru` | String | Player of the match's country name in Russian, such as Португалия. |
| `player_of_the_match_player_translations_country_name_zh` | String | Player of the match's country name in Chinese, such as 葡萄牙. |
| `player_of_the_match_player_translations_country_name_ar` | String | Player of the match's country name in Arabic, such as البرتغال. |
| `player_of_the_match_player_translations_field_position_en` | String | Player of the match's playing position in English, such as Midfielder. |
| `player_of_the_match_player_translations_field_position_fr` | String | Player of the match's playing position in French, such as Milieu. |
| `player_of_the_match_player_translations_field_position_de` | String | Player of the match's playing position in German, such as Mittelfeldspieler. |
| `player_of_the_match_player_translations_field_position_es` | String | Player of the match's playing position in Spanish, such as Centrocampista. |
| `player_of_the_match_player_translations_field_position_pt` | String | Player of the match's playing position in Portuguese, such as Médio. |
| `player_of_the_match_player_translations_field_position_it` | String | Player of the match's playing position in Italian, such as Difensore. |
| `player_of_the_match_player_translations_field_position_ru` | String | Player of the match's playing position in Russian, such as Полузащитник. |
| `player_of_the_match_player_translations_field_position_zh` | String | Player of the match's playing position in Chinese, such as 中场球员. |
| `player_of_the_match_player_translations_field_position_ar` | String | Player of the match's playing position in Arabic, such as مدافع. |
| `player_of_the_match_player_translations_last_name_en` | String | Player of the match's last name in English, such as Rice. |
| `player_of_the_match_player_translations_last_name_fr` | String | Player of the match's last name in French, such as Pacho. |
| `player_of_the_match_player_translations_last_name_de` | String | Last name of the player of the match in German, such as Pacho. |
| `player_of_the_match_player_translations_last_name_es` | String | Last name of the player of the match in Spanish, such as Pacho. |
| `player_of_the_match_player_translations_last_name_pt` | String | Last name of the player of the match in Portuguese, such as Pacho. |
| `player_of_the_match_player_translations_last_name_it` | String | Last name of the player of the match in Italian, such as Pacho. |
| `player_of_the_match_player_translations_last_name_ru` | String | Last name of the player of the match in Russian, such as Райс. |
| `player_of_the_match_player_translations_last_name_zh` | String | Last name of the player of the match in Chinese, such as 赖斯. |
| `player_of_the_match_player_translations_last_name_ar` | String | Last name of the player of the match in Arabic, such as رايس. |
| `player_of_the_match_player_translations_name_en` | String | Name of the player of the match in English, such as Declan Rice. |
| `player_of_the_match_player_translations_name_fr` | String | Name of the player of the match in French, such as Declan Rice. |
| `player_of_the_match_player_translations_name_de` | String | Name of the player of the match in German, such as Declan Rice. |
| `player_of_the_match_player_translations_name_es` | String | Name of the player of the match in Spanish, such as Declan Rice. |
| `player_of_the_match_player_translations_name_pt` | String | Name of the player of the match in Portuguese, such as Declan Rice. |
| `player_of_the_match_player_translations_name_it` | String | Name of the player of the match in Italian, such as Declan Rice. |
| `player_of_the_match_player_translations_name_ru` | String | Name of the player of the match in Russian, such as Деклан Райс. |
| `player_of_the_match_player_translations_name_zh` | String | Name of the player of the match in Chinese, such as 德克兰·赖斯. |
| `player_of_the_match_player_translations_name_ar` | String | Name of the player of the match in Arabic, such as ديكلان رايس. |
| `player_of_the_match_player_translations_national_field_position_en` | String | National-team playing position of the player of the match in English, such as Midfielder. |
| `player_of_the_match_player_translations_national_field_position_fr` | String | National-team playing position of the player of the match in French, such as Milieu. |
| `player_of_the_match_player_translations_national_field_position_de` | String | National-team playing position of the player of the match in German, such as Mittelfeldspieler. |
| `player_of_the_match_player_translations_national_field_position_es` | String | National-team playing position of the player of the match in Spanish, such as Centrocampista. |
| `player_of_the_match_player_translations_national_field_position_pt` | String | Player of the match's national-team field position in Portuguese, such as Médio. |
| `player_of_the_match_player_translations_national_field_position_it` | String | Player of the match's national-team field position in Italian, such as Centrocampista. |
| `player_of_the_match_player_translations_national_field_position_ru` | String | Player of the match's national-team field position in Russian, such as Полузащитник. |
| `player_of_the_match_player_translations_national_field_position_zh` | String | Player of the match's national-team field position in Chinese, such as 中场球员. |
| `player_of_the_match_player_translations_national_field_position_ar` | String | Player of the match's national-team field position in Arabic, such as لاعب وسط. |
| `player_of_the_match_player_translations_short_name_en` | String | Player of the match's short name in English, such as Vitinha. |
| `player_of_the_match_player_translations_short_name_fr` | String | Player of the match's short name in French. |
| `player_of_the_match_player_translations_short_name_de` | String | Player of the match's short name in German. |
| `player_of_the_match_player_translations_short_name_es` | String | Player of the match's short name in Spanish. |
| `player_of_the_match_player_translations_short_name_pt` | String | Player of the match's short name in Portuguese. |
| `player_of_the_match_player_translations_short_name_it` | String | Player of the match's short name in Italian. |
| `player_of_the_match_player_translations_short_name_ru` | String | Player of the match's short name in Russian, such as Витинья. |
| `player_of_the_match_player_translations_short_name_zh` | String | Player of the match's short name in Chinese, such as 维蒂尼亚. |
| `player_of_the_match_player_translations_short_name_ar` | String | Player of the match's short name in Arabic, such as فيتينيا. |
| `player_of_the_match_team_id` | String | UEFA identifier of the team the player of the match played for, in the same format as `away_team_id`. |
| `round_active` | Boolean | Whether the round is currently in progress, per the provider flag. |
| `round_bench_gk_count` | Int64 | Number of bench goalkeepers configured for matches in the round (e.g., 12). |
| `round_bench_players_count` | Int64 | Number of bench players allowed per team in the round's matches (e.g., 12). |
| `round_bench_staff_count` | Int64 | Number of bench staff allowed per team in the round's matches (e.g., 15). |
| `round_coefficient_winner_bonus` | Float64 |  |
| `round_competition_id` | String | UEFA identifier of the competition the match's round belongs to. |
| `round_date_from` | String | Start of the round's date window, as an ISO-8601 timestamp with a UTC offset, such as 2026-05-30T06:00:00+0000. |
| `round_date_to` | String | End of the round's date window, as an ISO-8601 timestamp with a UTC offset, such as 2026-05-30T21:59:59+0000. |
| `round_field_players_count` | Int64 | Number of players each team fields at a time in the round's matches, goalkeeper included. |
| `round_group_count` | Int64 | Number of groups in the round, with each knockout tie counted as one group. |
| `round_id` | String | Composite id of the round. |
| `round_meta_data_name` | String | Name of the round in English, such as Semi-finals. |
| `round_meta_data_type` | String | Code for the round's stage in the competition, such as SEMIFINAL or FINAL. |
| `round_mode` | String | Code for the round's format, such as KNOCK_OUT or FINAL. |
| `round_mode_detail` | String | Detailed code for the round's format, giving the number of legs in a knockout tie, such as KNOCK_OUT_TWO_LEGS. |
| `round_order_in_competition` | Int64 | Position of the round in the competition's sequence of rounds, with later rounds numbered higher. |
| `round_phase` | String | Competition phase the round belongs to, such as TOURNAMENT (main draw). |
| `round_season_year` | String | Season year of the round as a string, such as 2026. |
| `round_secondary_type` | String | Secondary code classifying the round by broader stage, such as KNOCKOUT_PHASE for the semi-finals or FINALS for the final. |
| `round_stadium_name_type` | String | Code for which kind of stadium name applies to the round, such as OFFICIAL_NAME or SPECIAL_EVENTS_NAME. |
| `round_status` | String | Status code of the round, such as FINISHED. |
| `round_substitution_count` | Int64 | Number of substitutions each team is allowed per match in the round. |
| `round_team_count` | Int64 | Number of teams competing in the round. |
| `round_teams` | String | List of UEFA team identifiers attached to the round, whose length can differ from `round_team_count`. |
| `round_translations_abbreviation_en` | String | Abbreviated round name in English, such as SF for the semi-finals. |
| `round_translations_abbreviation_fr` | String | Abbreviated round name in French, such as DF for the semi-finals. |
| `round_translations_abbreviation_de` | String | Abbreviated name of the competition round in German, such as HF for the semi-finals. |
| `round_translations_abbreviation_es` | String | Abbreviated name of the competition round in Spanish, such as SF for the semi-finals. |
| `round_translations_abbreviation_pt` | String | Abbreviated name of the competition round in Portuguese, such as MF for the semi-finals. |
| `round_translations_abbreviation_it` | String | Abbreviated name of the competition round in Italian, such as SF for the semi-finals. |
| `round_translations_abbreviation_ru` | String | Abbreviated name of the competition round in Russian, such as 1/2 for the semi-finals. |
| `round_translations_abbreviation_zh` | String | Abbreviated name of the competition round for the Chinese locale, which can hold Latin-script text such as SF for the semi-finals. |
| `round_translations_abbreviation_ar` | String | Abbreviated name of the competition round for the Arabic locale, which can hold Latin-script text such as SF for the semi-finals. |
| `round_translations_name_en` | String | Name of the competition round in English, such as Semi-finals. |
| `round_translations_name_fr` | String | Name of the competition round in French, such as Demi-finales. |
| `round_translations_name_de` | String | Name of the competition round in German, such as Halbfinale. |
| `round_translations_name_es` | String | Name of the competition round in Spanish, such as Semifinales. |
| `round_translations_name_pt` | String | Name of the competition round in Portuguese, such as Meias-finais. |
| `round_translations_name_it` | String | Name of the competition round in Italian, such as Semifinali. |
| `round_translations_name_ru` | String | Name of the competition round in Russian, such as Полуфиналы. |
| `round_translations_name_zh` | String | Name of the competition round for the Chinese locale, which can hold English text such as Semi-finals. |
| `round_translations_name_ar` | String | Name of the competition round in Arabic, such as نصف النهائي. |
| `round_translations_short_name_en` | String | Short name of the competition round in English, such as Semi-finals. |
| `round_translations_short_name_fr` | String | Short name of the competition round in French, such as F for the final. |
| `round_translations_short_name_de` | String | Short name of the competition round in German, such as Halbfinale. |
| `round_translations_short_name_es` | String | Short name of the competition round in Spanish, such as Semifinales. |
| `round_translations_short_name_pt` | String | Short name of the competition round in Portuguese, such as Meias-finais. |
| `round_translations_short_name_it` | String | Short name of the competition round in Italian, such as Semifinali. |
| `round_translations_short_name_ru` | String | Short name of the competition round in Russian, such as 1/2 финала. |
| `round_translations_short_name_zh` | String | Short name of the competition round in Chinese, such as 半决赛, though some rounds carry a non-Chinese label such as Final. |
| `round_translations_short_name_ar` | String | Short name of the competition round in Arabic, such as نصف النهائي. |
| `score_penalty_away` | Int64 | Penalties the away team scored in the penalty shoot-out. |
| `score_penalty_home` | Int64 | Penalties the home team scored in the penalty shoot-out. |
| `score_regular_away` | Int64 | Goals credited to the away team in regular time. |
| `score_regular_home` | Int64 | Goals credited to the home team in regular time. |
| `score_total_away` | Int64 | Total goals credited to the away team in the match, excluding penalty shoot-out goals. |
| `score_total_home` | Int64 | Total goals credited to the home team in the match, excluding penalty shoot-out goals. |
| `stadium_address` | String | Stadium: street address of the stadium. |
| `stadium_capacity` | Int64 | Stadium: seating capacity of the stadium. |
| `stadium_city_country_code` | String | Three-letter code of the country where the stadium's city is located, such as HUN. |
| `stadium_city_id` | String | UEFA identifier of the city where the stadium is located. |
| `stadium_city_translations_name_en` | String | Name of the stadium's city in English, such as Munich. |
| `stadium_city_translations_name_fr` | String | Name of the stadium's city in French, such as Londres. |
| `stadium_city_translations_name_de` | String | Name of the stadium's city in German, such as München. |
| `stadium_city_translations_name_es` | String | Name of the stadium's city in Spanish, such as Múnich. |
| `stadium_city_translations_name_pt` | String | Name of the stadium's city in Portuguese, such as Munique. |
| `stadium_city_translations_name_it` | String | Name of the stadium's city in Italian, such as Monaco di Baviera. |
| `stadium_city_translations_name_ru` | String | Name of the stadium's city in Russian, such as Мюнхен. |
| `stadium_city_translations_name_zh` | String | Name in Chinese of the city where the stadium is located, such as 慕尼黑. |
| `stadium_city_translations_name_ar` | String | Name in Arabic of the city where the stadium is located, such as لندن. |
| `stadium_country_code` | String | Stadium: ISO country code. |
| `stadium_geolocation_latitude` | Float64 | Latitude of the stadium in decimal degrees, such as 48.2187944. |
| `stadium_geolocation_longitude` | Float64 | Longitude of the stadium in decimal degrees, with negative values west of Greenwich. |
| `stadium_id` | String | Stadium: provider identifier for the entity (Utf8 join key). |
| `stadium_images_medium_wide` | String | URL of the medium wide-format JPG image of the stadium. |
| `stadium_images_large_ultra_wide` | String | URL of the large ultra-wide JPG image of the stadium. |
| `stadium_opening_date` | String | Opening date of the stadium as a YYYY-MM-DD string, such as 2005-01-01. |
| `stadium_pitch_length` | Int64 | Length of the stadium's pitch in meters, such as 105. |
| `stadium_pitch_width` | Int64 | Width of the stadium's pitch in meters, such as 68. |
| `stadium_translations_media_name_en` | String | Media name of the stadium in English, such as Arsenal Stadium. |
| `stadium_translations_media_name_fr` | String | Media name of the stadium in French, such as Arsenal Stadium. |
| `stadium_translations_media_name_de` | String | Media name of the stadium in German, such as Fußball Arena München. |
| `stadium_translations_media_name_es` | String | Media name of the stadium in Spanish, such as Arsenal Stadium. |
| `stadium_translations_media_name_pt` | String | Media name of the stadium in Portuguese, such as Arsenal Stadium. |
| `stadium_translations_media_name_it` | String | Media name of the stadium in Italian, such as Arsenal Stadium. |
| `stadium_translations_media_name_ru` | String | Media name of the stadium in Russian, such as Арена Мюнхен. |
| `stadium_translations_media_name_zh` | String | Media name of the stadium in Chinese, though some names appear in Latin script, such as Arsenal Stadium. |
| `stadium_translations_media_name_ar` | String | Media name of the stadium in Arabic, such as استاد أرسنال. |
| `stadium_translations_name_en` | String | Name of the stadium in English, such as Arsenal Stadium. |
| `stadium_translations_name_fr` | String | Name of the stadium in French, such as Arsenal Stadium. |
| `stadium_translations_name_de` | String | Stadium name in German, such as Fußball Arena München. |
| `stadium_translations_name_es` | String | Stadium name in Spanish, such as Puskás Aréna. |
| `stadium_translations_name_pt` | String | Stadium name in Portuguese, such as Puskás Aréna. |
| `stadium_translations_name_it` | String | Stadium name in Italian, such as Puskás Aréna. |
| `stadium_translations_name_ru` | String | Stadium name in Russian, such as Пушкаш Арена. |
| `stadium_translations_name_zh` | String | Stadium name in Chinese, such as 普斯卡什竞技场; some values are in Latin script, such as Arsenal Stadium. |
| `stadium_translations_name_ar` | String | Stadium name in Arabic, such as بوشكاش أرينا. |
| `stadium_translations_official_name_en` | String | Official stadium name in English, such as Arsenal Stadium. |
| `stadium_translations_official_name_fr` | String | Official stadium name in French, such as Puskás Aréna. |
| `stadium_translations_official_name_de` | String | Official stadium name in German, such as Fußball Arena München. |
| `stadium_translations_official_name_es` | String | Official stadium name in Spanish, such as Puskás Aréna. |
| `stadium_translations_official_name_pt` | String | Official stadium name in Portuguese, such as Puskás Aréna. |
| `stadium_translations_official_name_it` | String | Official stadium name in Italian, such as Puskás Aréna. |
| `stadium_translations_official_name_ru` | String | Official stadium name in Russian, such as Пушкаш Арена. |
| `stadium_translations_official_name_zh` | String | Official stadium name in Chinese, such as 普斯卡什竞技场; some values are in Latin script, such as Arsenal Stadium. |
| `stadium_translations_official_name_ar` | String | Official stadium name in Arabic, such as بوشكاش أرينا. |
| `stadium_translations_special_events_name_en` | String | Stadium name used for special events, in English, such as Munich Football Arena. |
| `stadium_translations_special_events_name_fr` | String | Stadium name used for special events, French version, such as Munich Football Arena. |
| `stadium_translations_special_events_name_de` | String | Stadium name used for special events, German version, such as Munich Football Arena. |
| `stadium_translations_special_events_name_es` | String | Stadium name used for special events, Spanish version, such as Munich Football Arena. |
| `stadium_translations_special_events_name_pt` | String | Special-events name of the match stadium in Portuguese, which can differ from its sponsor name. |
| `stadium_translations_special_events_name_it` | String | Special-events name of the match stadium in Italian, which can differ from its sponsor name. |
| `stadium_translations_special_events_name_ru` | String | Special-events name of the match stadium in Russian, which can differ from its sponsor name. |
| `stadium_translations_special_events_name_zh` | String | Special-events name of the match stadium in Chinese, though some values are in Latin script. |
| `stadium_translations_special_events_name_ar` | String | Special-events name of the match stadium in Arabic, which can differ from its sponsor name. |
| `stadium_translations_sponsor_name_en` | String | Sponsor name of the match stadium in English, such as Allianz Arena. |
| `stadium_translations_sponsor_name_fr` | String | Sponsor name of the match stadium in French, such as Allianz Arena. |
| `stadium_translations_sponsor_name_de` | String | Sponsor name of the match stadium in German, such as Allianz Arena. |
| `stadium_translations_sponsor_name_es` | String | Sponsor name of the match stadium in Spanish, such as Allianz Arena. |
| `stadium_translations_sponsor_name_pt` | String | Sponsor name of the match stadium in Portuguese, such as Allianz Arena. |
| `stadium_translations_sponsor_name_it` | String | Sponsor name of the match stadium in Italian, such as Allianz Arena. |
| `stadium_translations_sponsor_name_ru` | String | Sponsor name of the match stadium in Russian, such as Allianz Арена. |
| `stadium_translations_sponsor_name_zh` | String | Sponsor name of the match stadium in Chinese, though some values are in Latin script. |
| `stadium_translations_sponsor_name_ar` | String | Sponsor name of the match stadium in Arabic, such as أليانز أرينا. |
| `winner_match_reason` | String | Code for how the match was decided, such as WIN_REGULAR or WIN_ON_PENALTIES, or DRAW when it had no winner. |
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
| `winner_match_team_translations_display_official_name_en` | String | Official name of the match-winning team in English, such as Arsenal FC; null when the match was drawn. |
| `winner_match_team_translations_display_official_name_fr` | String | Official name of the match-winning team in French, such as Arsenal FC; null when the match was drawn. |
| `winner_match_team_translations_display_official_name_de` | String | Official name of the match-winning team in German, such as Arsenal FC; null when the match was drawn. |
| `winner_match_team_translations_display_official_name_es` | String | Official name of the match-winning team in Spanish, such as Arsenal FC; null when the match was drawn. |
| `winner_match_team_translations_display_official_name_pt` | String | Official name of the match-winning team in Portuguese, such as Arsenal FC; null when the match was drawn. |
| `winner_match_team_translations_display_official_name_it` | String | Official name of the match-winning team in Italian, such as Paris Saint-Germain. |
| `winner_match_team_translations_display_official_name_ru` | String | Official name of the match-winning team in Russian, such as Пари Сен-Жермен. |
| `winner_match_team_translations_display_official_name_zh` | String | Official name of the match-winning team in Chinese, such as 巴黎圣日耳曼. |
| `winner_match_team_translations_display_official_name_ar` | String | Official name of the match-winning team in Arabic, such as باريس سان جيرمان. |
| `winner_match_team_translations_display_team_code_en` | String | Three-letter display code of the match-winning team for English, such as PSG. |
| `winner_match_team_translations_display_team_code_fr` | String | Three-letter display code of the match-winning team for French, such as PSG. |
| `winner_match_team_translations_display_team_code_de` | String | Three-letter display code of the match-winning team for German, such as PSG. |
| `winner_match_team_translations_display_team_code_es` | String | Three-letter display code of the match-winning team for Spanish, such as PSG. |
| `winner_match_team_translations_display_team_code_pt` | String | Three-letter display code of the match-winning team for Portuguese, such as PSG. |
| `winner_match_team_translations_display_team_code_it` | String | Three-letter display code of the match-winning team for Italian, such as PSG. |
| `winner_match_team_translations_display_team_code_ru` | String | Three-letter display code of the match-winning team for Russian, in Latin letters, such as PSG. |
| `winner_match_team_translations_display_team_code_zh` | String | Three-letter display code of the match-winning team for Chinese, in Latin letters, such as PSG. |
| `winner_match_team_translations_display_team_code_ar` | String | Three-letter display code of the match-winning team for Arabic, in Latin letters, such as PSG. |
| `winner_match_team_translations_short_name_en` | String | Short name of the match-winning team in English, such as Paris. |
| `winner_match_team_translations_short_name_fr` | String | Short name of the match-winning team in French, such as Paris. |
| `winner_match_team_translations_short_name_de` | String | Short name of the match-winning team in German, such as Paris. |
| `winner_match_team_translations_short_name_es` | String | Short name of the match-winning team in Spanish, such as Paris. |
| `winner_match_team_translations_short_name_pt` | String | Short name of the match-winning team in Portuguese, such as Paris. |
| `winner_match_team_translations_short_name_it` | String | Short name of the match-winning team in Italian, such as Paris. |
| `winner_match_team_translations_short_name_ru` | String | Short name of the match-winning team in Russian, such as ПСЖ. |
| `winner_match_team_translations_short_name_zh` | String | Short name of the match-winning team in the provider's Chinese translation, which can be in Latin script, such as Arsenal. |
| `winner_match_team_translations_short_name_ar` | String | Short name of the match-winning team in Arabic, such as باريس. |
| `winner_match_team_type_is_national` | Boolean | True when the match-winning team is a national team rather than a club. |
| `winner_match_team_type_team` | String | Team type of the match-winning team, such as DOMESTIC for a club side. |
| `winner_match_translations_reason_text_ru` | String | Russian text saying which team won the match and how, such as ПСЖ побеждает по пенальти. |
| `winner_match_translations_reason_text_de` | String | German text saying which team won the match and how, such as Paris gewinnt im Elfmeterschießen. |
| `winner_match_translations_reason_text_pt` | String | Portuguese text saying which team won the match and how, such as Paris vence nos penalties. |
| `winner_match_translations_reason_text_es` | String | Spanish text saying which team won the match and how, such as Paris gana en los penaltis. |
| `winner_match_translations_reason_text_it` | String | Italian text saying which team won the match and how, such as Paris vince ai rigori. |
| `winner_match_translations_reason_text_en` | String | English text saying which team won the match and how, such as Paris win on penalties. |
| `winner_match_translations_reason_text_zh` | String | Chinese text saying which team won the match and how, such as 巴黎圣日耳曼 点球大战取胜. |
| `winner_match_translations_reason_text_ar` | String | Arabic text saying which team won the match and how, such as فاز باريس بركلات الترجيح. |
| `winner_match_translations_reason_text_fr` | String | French text saying which team won the match and how, such as Paris: victoire aux tirs au but. |
| `winner_match_translations_reason_text_abbr_ru` | String | Russian text for the abbreviated version of how the match was won, which can match the full text, such as ПСЖ побеждает по пенальти. |
| `winner_match_translations_reason_text_abbr_de` | String | Abbreviated German text saying which team won the match and how, such as Paris i.E. for a win on penalties. |
| `winner_match_translations_reason_text_abbr_pt` | String | Abbreviated Portuguese text saying which team won the match and how, such as Paris ap for a win on penalties. |
| `winner_match_translations_reason_text_abbr_es` | String | Abbreviated Spanish text saying which team won the match and how, such as Paris gana en penaltis. |
| `winner_match_translations_reason_text_abbr_it` | String | Abbreviated Italian text saying which team won the match and how, such as Paris dcr for a win on penalties. |
| `winner_match_translations_reason_text_abbr_en` | String | Abbreviated English text saying which team won the match and how, such as Paris ap for a win on penalties. |
| `winner_match_translations_reason_text_abbr_zh` | String | Abbreviated Chinese text saying which team won the match and how, such as 巴黎圣日耳曼 ap for a win on penalties. |
| `winner_match_translations_reason_text_abbr_ar` | String | Abbreviated Arabic text stating how the match winner was decided or that the team advanced, such as تأهل باريس. |
| `winner_match_translations_reason_text_abbr_fr` | String | Abbreviated French text naming the match winner and how the win was decided, such as Paris: victoire aux t.a.b. |
| `related_matches` | String | JSON-style list of match records related to this match, each with nested details such as `awayTeam`. |
| `condition_humidity` | Int64 | Humidity recorded in the match conditions, as a whole number such as 86. |
| `condition_pitch_condition` | String | Provider code for the condition of the pitch for the match, such as EXCELLENT. |
| `condition_temperature` | Int64 | Temperature recorded in the match conditions, as a whole number such as 11. |
| `condition_translations_pitch_condition_name_en` | String | Pitch condition in English, such as excellent. |
| `condition_translations_pitch_condition_name_fr` | String | Pitch condition in French, such as impeccable. |
| `condition_translations_pitch_condition_name_de` | String | Pitch condition in German, such as exzellent. |
| `condition_translations_pitch_condition_name_es` | String | Pitch condition in Spanish, such as excelente. |
| `condition_translations_pitch_condition_name_pt` | String | Pitch condition in Portuguese, such as excelente. |
| `condition_translations_pitch_condition_name_it` | String | Pitch condition in Italian, such as eccellente. |
| `condition_translations_pitch_condition_name_ru` | String | Pitch condition in Russian, such as превосходное. |
| `condition_translations_pitch_condition_name_zh` | String | Pitch condition in Chinese, such as 非常好. |
| `condition_translations_pitch_condition_name_ar` | String | Pitch condition in Arabic, such as ممتاز. |
| `condition_translations_weather_condition_name_en` | String | Weather condition for the match in English, such as Partly cloudy night. |
| `condition_translations_weather_condition_name_fr` | String | Weather condition for the match in French, such as ciel nuageux. |
| `condition_translations_weather_condition_name_de` | String | Weather condition for the match in German, such as bewölkter Abend. |
| `condition_translations_weather_condition_name_es` | String | Weather condition for the match in Spanish, such as Noche nublada. |
| `condition_translations_weather_condition_name_pt` | String | Weather condition for the match in Portuguese, such as Noite nublada. |
| `condition_translations_weather_condition_name_it` | String | Weather condition for the match in Italian, such as Serata parzialmente nuvolosa. |
| `condition_translations_weather_condition_name_ru` | String | Weather condition for the match in Russian, such as Частично облачный вечер. |
| `condition_translations_weather_condition_name_zh` | String | Weather condition for the match in Chinese, such as 部分多云夜晚. |
| `condition_translations_weather_condition_name_ar` | String | Weather condition for the match in Arabic, such as ليلة غائمة جزئياً. |
| `condition_weather_condition` | String | Weather condition code for the match, such as PARTLY_CLOUDY_NIGHT. |
| `condition_wind_speed` | Int64 | Wind speed for the match as a whole number, in a unit the provider does not state. |
| `leg_date_time_from` | String | ISO-8601 UTC timestamp of the start of the date window for the leg the match belongs to, such as 2026-05-05T06:00:00Z. |
| `leg_date_time_to` | String | ISO-8601 UTC timestamp of the end of the date window for the leg the match belongs to, such as 2026-05-06T21:59:59Z. |
| `leg_number` | Int64 | Ordinal of this leg within a multi-leg tie, counting from 1. |
| `leg_translations_name_en` | String | Name in English of the leg of the tie the match belongs to, such as 2nd leg. |
| `leg_translations_name_fr` | String | Name in French of the leg of the tie the match belongs to, such as retour. |
| `leg_translations_name_de` | String | Name in German of the leg of the tie the match belongs to, such as Rückspiel. |
| `leg_translations_name_es` | String | Name in Spanish of the leg of the tie the match belongs to, such as Partido de vuelta. |
| `leg_translations_name_pt` | String | Name in Portuguese of the leg of the tie the match belongs to, such as 2ª mão. |
| `leg_translations_name_it` | String | Name in Italian of the leg of the tie the match belongs to, such as ritorno. |
| `leg_translations_name_ru` | String | Name in Russian of the leg of the tie the match belongs to, such as 2-й матч. |
| `leg_translations_name_zh` | String | Name in Chinese of the leg of the tie the match belongs to, such as 次回合. |
| `leg_translations_name_ar` | String | Name in Arabic of the leg of the tie the match belongs to, such as الإياب. |
| `player_of_the_match_player_translations_first_name_en` | String | First name in English of the player of the match, such as Declan. |
| `player_of_the_match_player_translations_first_name_fr` | String | First name in French of the player of the match, such as Declan. |
| `player_of_the_match_player_translations_first_name_de` | String | First name in German of the player of the match, such as Declan. |
| `player_of_the_match_player_translations_first_name_es` | String | Player of the match's first name in Spanish. |
| `player_of_the_match_player_translations_first_name_pt` | String | Player of the match's first name in Portuguese. |
| `player_of_the_match_player_translations_first_name_it` | String | Player of the match's first name in Italian. |
| `player_of_the_match_player_translations_first_name_ru` | String | Player of the match's first name in Russian, such as Виллиан. |
| `player_of_the_match_player_translations_first_name_zh` | String | Player of the match's first name in Chinese, such as 威廉. |
| `player_of_the_match_player_translations_first_name_ar` | String | Player of the match's first name in Arabic, such as ويليام. |
| `score_aggregate_away` | Int64 | Aggregate goals across the two-legged tie for the team playing away in this match. |
| `score_aggregate_home` | Int64 | Aggregate goals across the two-legged tie for the team playing at home in this match. |
| `winner_aggregate_reason` | String | Reason code for how the winner of the two-legged tie was decided, such as WIN_ON_AGGREGATE. |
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
| `winner_aggregate_team_translations_display_official_name_en` | String | Official name in English of the team that won the two-legged tie on aggregate, such as Paris Saint-Germain. |
| `winner_aggregate_team_translations_display_official_name_fr` | String | Official name in French of the team that won the two-legged tie on aggregate. |
| `winner_aggregate_team_translations_display_official_name_de` | String | Official name in German of the team that won the two-legged tie on aggregate. |
| `winner_aggregate_team_translations_display_official_name_es` | String | Official name in Spanish of the team that won the two-legged tie on aggregate. |
| `winner_aggregate_team_translations_display_official_name_pt` | String | Official name in Portuguese of the team that won the two-legged tie on aggregate. |
| `winner_aggregate_team_translations_display_official_name_it` | String | Official name in Italian of the team that won the two-legged tie on aggregate. |
| `winner_aggregate_team_translations_display_official_name_ru` | String | Official name in Russian of the team that won the two-legged tie on aggregate, such as Пари Сен-Жермен. |
| `winner_aggregate_team_translations_display_official_name_zh` | String | Official name in Chinese of the team that won the two-legged tie on aggregate, such as 巴黎圣日耳曼. |
| `winner_aggregate_team_translations_display_official_name_ar` | String | Official name in Arabic of the team that won the two-legged tie on aggregate, such as باريس سان جيرمان. |
| `winner_aggregate_team_translations_display_team_code_en` | String | Three-letter display code in English of the team that won the two-legged tie on aggregate, such as PSG. |
| `winner_aggregate_team_translations_display_team_code_fr` | String | Three-letter display code in French of the team that won the two-legged tie on aggregate, such as PSG. |
| `winner_aggregate_team_translations_display_team_code_de` | String | German-language display code of the team that won on aggregate, such as PSG. |
| `winner_aggregate_team_translations_display_team_code_es` | String | Spanish-language display code of the team that won on aggregate, such as PSG. |
| `winner_aggregate_team_translations_display_team_code_pt` | String | Portuguese-language display code of the team that won on aggregate, such as PSG. |
| `winner_aggregate_team_translations_display_team_code_it` | String | Italian-language display code of the team that won on aggregate, such as PSG. |
| `winner_aggregate_team_translations_display_team_code_ru` | String | Russian-language display code of the team that won on aggregate, such as PSG. |
| `winner_aggregate_team_translations_display_team_code_zh` | String | Chinese-language display code of the team that won on aggregate, such as PSG. |
| `winner_aggregate_team_translations_display_team_code_ar` | String | Arabic-language display code of the team that won on aggregate, such as PSG. |
| `winner_aggregate_team_translations_short_name_en` | String | Short name in English of the team that won on aggregate, such as Paris. |
| `winner_aggregate_team_translations_short_name_fr` | String | Short name in French of the team that won on aggregate, such as Paris. |
| `winner_aggregate_team_translations_short_name_de` | String | Short name in German of the team that won on aggregate, such as Paris. |
| `winner_aggregate_team_translations_short_name_es` | String | Short name in Spanish of the team that won on aggregate, such as Paris. |
| `winner_aggregate_team_translations_short_name_pt` | String | Short name in Portuguese of the team that won on aggregate, such as Paris. |
| `winner_aggregate_team_translations_short_name_it` | String | Short name in Italian of the team that won on aggregate, such as Paris. |
| `winner_aggregate_team_translations_short_name_ru` | String | Short name in Russian of the team that won on aggregate, such as ПСЖ. |
| `winner_aggregate_team_translations_short_name_zh` | String | Short name for Chinese-language display of the team that won on aggregate, which can be in Latin script, such as Paris. |
| `winner_aggregate_team_translations_short_name_ar` | String | Short name in Arabic of the team that won on aggregate, such as باريس. |
| `winner_aggregate_team_type_is_national` | Boolean | True when the team that won on aggregate is a national team rather than a club. |
| `winner_aggregate_team_type_team` | String | Team-type code of the team that won on aggregate, such as DOMESTIC for a club side. |
| `winner_aggregate_translations_reason_text_abbr_ru` | String | Abbreviated Russian text stating which team won on aggregate, such as ПСЖ побеждает. |
| `winner_aggregate_translations_reason_text_abbr_de` | String | Abbreviated German text stating which team won on aggregate, such as Paris gewinnt. |
| `winner_aggregate_translations_reason_text_abbr_pt` | String | Abbreviated Portuguese text naming the team that won the tie on aggregate, such as `Paris vence`. |
| `winner_aggregate_translations_reason_text_abbr_es` | String | Abbreviated Spanish text naming the team that won the tie on aggregate, such as `Gana Paris`. |
| `winner_aggregate_translations_reason_text_abbr_it` | String | Abbreviated Italian text naming the team that won the tie on aggregate, such as `Paris vince`. |
| `winner_aggregate_translations_reason_text_abbr_en` | String | Abbreviated English text naming the team that won the tie on aggregate, such as `Paris win`. |
| `winner_aggregate_translations_reason_text_abbr_zh` | String | Abbreviated Chinese text naming the team that won the tie on aggregate, such as `阿森纳 总比分取胜`. |
| `winner_aggregate_translations_reason_text_abbr_ar` | String | Abbreviated Arabic text naming the team that won the tie on aggregate, such as `فاز باريس بمجموع المباراتين`. |
| `winner_aggregate_translations_reason_text_abbr_fr` | String | Abbreviated French text naming the team that won the tie on aggregate, such as `Paris: vainqueur`. |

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
