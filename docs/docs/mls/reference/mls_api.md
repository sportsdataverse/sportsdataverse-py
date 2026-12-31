---
title: MLS — MLS official web API (mlssoccer.com)
sidebar_label: MLS official web API (mlssoccer.com)
description: "MLS — MLS official web API (mlssoccer.com) — endpoint reference in sdv-py, the SportsDataverse Python package."
sidebar_position: 10
toc_max_heading_level: 2
---
# MLS — MLS official web API (mlssoccer.com)

`sportsdataverse.soccer.mls` — 14 endpoints.

**See also** (this API family):

- [MLS](https://www.mlssoccer.com/) — the public site these hosts render
- [American Soccer Analysis](https://www.americansocceranalysis.com/) — advanced MLS xG / g+ metrics (`asa_*` wrappers)

## mls_club

Single club detail (stats-api).

**Endpoint URL:** `GET https://stats-api.mlssoccer.com/clubs/{club_id}`

**Valid URL:** [https://stats-api.mlssoccer.com/clubs/MLS-CLU-000001](https://stats-api.mlssoccer.com/clubs/MLS-CLU-000001)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `club_id` | `club_id` |  | `Y` |  | club_id path parameter. |

### Returns {#mls_club-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `club_id` | String | Sportec club id |
| `club_name` | String | Full club name |
| `three_letter_code` | String | 3-letter code |
| `short_name` | String | Short name |
| `club_short_name` | String | Alternate short name |
| `club_three_letter_code` | String | Alternate 3-letter code |
| `city` | String | Home city |
| `country` | String | Country |
| `long_name` | String | Long/legal club name |
| `founded` | String | Year founded |
| `stadium_id` | String | Stadium id |
| `stadium_name` | String | Stadium name |
| `club_color_one_club_color` | String | Primary club color: club color name. |
| `club_color_one_club_color_rgb` | String | Primary club color: club color as an RGB hex string. |
| `club_color_two_club_color` | String | Secondary club color: club color name. |
| `club_color_two_club_color_rgb` | String | Secondary club color: club color as an RGB hex string. |
| `club_color_three_club_color` | String | Tertiary club color: club color name. |
| `club_color_three_club_color_rgb` | String | Tertiary club color: club color as an RGB hex string. |
| `shirt_one_shirt_main_color` | String | First-choice kit: main shirt color name. |
| `shirt_one_shirt_main_color_rgb` | String | First-choice kit: main shirt color as an RGB hex string. |
| `shirt_one_shirt_secondary_color` | String | First-choice kit: secondary shirt color name. |
| `shirt_one_shirt_secondary_color_rgb` | String | First-choice kit: secondary shirt color as an RGB hex string. |
| `shirt_one_shirt_number_color` | String | First-choice kit: shirt-number color name. |
| `shirt_one_shirt_number_color_rgb` | String | First-choice kit: shirt-number color as an RGB hex string. |
| `shirt_two_shirt_main_color` | String | Second-choice kit: main shirt color name. |
| `shirt_two_shirt_main_color_rgb` | String | Second-choice kit: main shirt color as an RGB hex string. |
| `shirt_two_shirt_secondary_color` | String | Second-choice kit: secondary shirt color name. |
| `shirt_two_shirt_secondary_color_rgb` | String | Second-choice kit: secondary shirt color as an RGB hex string. |
| `shirt_two_shirt_number_color` | String | Second-choice kit: shirt-number color name. |
| `shirt_two_shirt_number_color_rgb` | String | Second-choice kit: shirt-number color as an RGB hex string. |
| `shirt_three_shirt_main_color` | String | Third-choice kit: main shirt color name. |
| `shirt_three_shirt_main_color_rgb` | String | Third-choice kit: main shirt color as an RGB hex string. |
| `shirt_three_shirt_secondary_color` | String | Third-choice kit: secondary shirt color name. |
| `shirt_three_shirt_secondary_color_rgb` | String | Third-choice kit: secondary shirt color as an RGB hex string. |
| `shirt_three_shirt_number_color` | String | Third-choice kit: shirt-number color name. |
| `shirt_three_shirt_number_color_rgb` | String | Third-choice kit: shirt-number color as an RGB hex string. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#mls_club-raises}

| Exception | Description |
|---|---|
| `sportsdataverse.errors.NoESPNDataError` | The host answered 404 -- the requested resource does not exist. The MLS host returned 404 (unknown id, or an unplayed match on `/matches/{matchId}`). On the season-addressable stats-api endpoints (`season_matches`, `standings`, `competition_seasons`) a season before 2024 has no addressable id -- the stats-api serves 2024+ only. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#mls_club-example}

```python
mls_club(club_id='MLS-CLU-000001')
```

## mls_competition_seasons

List seasons for a competition (stats-api).

**Endpoint URL:** `GET https://stats-api.mlssoccer.com/competitions/{competition_id}/seasons`

**Valid URL:** [https://stats-api.mlssoccer.com/competitions/MLS-COM-000001/seasons](https://stats-api.mlssoccer.com/competitions/MLS-COM-000001/seasons)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `competition_id` | `competition_id` |  | `Y` |  | competition_id path parameter. |

### Returns {#mls_competition_seasons-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season_id` | String | Sportec season id |
| `season` | Int64 | Season year |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#mls_competition_seasons-raises}

| Exception | Description |
|---|---|
| `sportsdataverse.errors.NoESPNDataError` | The host answered 404 -- the requested resource does not exist. The MLS host returned 404 (unknown id, or an unplayed match on `/matches/{matchId}`). On the season-addressable stats-api endpoints (`season_matches`, `standings`, `competition_seasons`) a season before 2024 has no addressable id -- the stats-api serves 2024+ only. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#mls_competition_seasons-example}

```python
mls_competition_seasons(competition_id='MLS-COM-000001')
```

## mls_competitions

List competitions (stats-api).

**Endpoint URL:** `GET https://stats-api.mlssoccer.com/competitions`

**Valid URL:** [https://stats-api.mlssoccer.com/competitions](https://stats-api.mlssoccer.com/competitions)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|

### Returns {#mls_competitions-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `competition_id` | String | Sportec competition id |
| `competition_name` | String | Competition display name |
| `competition_name_french` | String | French competition name |
| `country` | String | Country |
| `competition_type` | String | `League` or `Tournament` |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#mls_competitions-raises}

| Exception | Description |
|---|---|
| `sportsdataverse.errors.NoESPNDataError` | The host answered 404 -- the requested resource does not exist. The MLS host returned 404 (unknown id, or an unplayed match on `/matches/{matchId}`). On the season-addressable stats-api endpoints (`season_matches`, `standings`, `competition_seasons`) a season before 2024 has no addressable id -- the stats-api serves 2024+ only. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#mls_competitions-example}

```python
mls_competitions()
```

## mls_content_season

Season content entity by slug (dapi / Contentful).

**Endpoint URL:** `GET https://dapi.mlssoccer.com/v2/content/en-us/seasons/{slug}`

**Valid URL:** [https://dapi.mlssoccer.com/v2/content/en-us/seasons/mls-regular-season-2026](https://dapi.mlssoccer.com/v2/content/en-us/seasons/mls-regular-season-2026)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `slug` | `slug` |  | `Y` |  | slug path parameter. |

### Returns {#mls_content_season-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `type` | String | Type discriminator for the record. |
| `_translation_id` | String | Contentful translation-group id shared by every locale of this entry. |
| `_entity_id` | String | Contentful entity id for the content entry. |
| `self_url` | String | Canonical API URL of this content entry. |
| `slug` | String | URL slug. |
| `title` | String | Display title. |
| `tags` | String | Content tags, JSON-encoded. |
| `relations` | String | Related content entries, JSON-encoded. |
| `created_by` | String | User or service that created the content entry. |
| `last_updated_by` | String | User or service that last updated the content entry. |
| `last_updated_date` | String | Timestamp of the last content update (ISO 8601). |
| `content_date` | String | Editorial content date (ISO 8601). |
| `featured` | Int64 | Whether the entry is flagged as featured (1 = featured). |
| `entity_code` | String | Contentful entity-type code. |
| `_list_availability` | Int64 | Contentful flag controlling whether the entry appears in listings. |
| `references_list_of_clubs_clinched_x` | String | Contentful reference list: reference list of clubs that have clinched, list variant x. |
| `references_list_of_clubs_clinched_e` | String | Contentful reference list: reference list of clubs that have clinched, list variant e. |
| `references_list_of_clubs_clinched_s` | String | Contentful reference list: reference list of clubs that have clinched, list variant s. |
| `references_list_of_clubs_clinched_y` | String | Contentful reference list: reference list of clubs that have clinched, list variant y. |
| `fields_opta_id` | String | Season content field: parallel Opta integer id for the entity. |
| `fields_sportec_id` | String | Season content field: Sportec opaque id for the entity (Utf8 join key, never numeric). |
| `fields_name` | String | Season content field: display name. |
| `fields_competition_opta_id` | String | Season content field: parallel Opta integer id of the competition. |
| `fields_competition_sportec_id` | String | Season content field: Sportec opaque id of the competition (Utf8 join key). |
| `fields_standings_legend` | String | Season content field: prose legend explaining the standings qualification bands. |
| `fields_top_clubs` | Int64 | Season content field: number of clubs qualifying from the top of the table. |
| `fields_top_clubs_legend` | String | Season content field: prose legend explaining the top-clubs cut line. |
| `fields_home_advantage` | Int64 | Season content field: points of home advantage applied by the playoff seeding rules. |
| `fields_home_advantage_legend` | String | Season content field: prose legend explaining the home-advantage rule. |
| `fields_playoff_qualified_east_conference` | Int64 | Season content field: count of Eastern Conference clubs that have clinched a playoff berth. |
| `fields_playoff_qualified_west_conference` | Int64 | Season content field: count of Western Conference clubs that have clinched a playoff berth. |
| `fields_competition_sportec_id_overwrite` | Boolean | Season content field: competition: whether the season's Sportec id is manually overridden in the CMS. |
| `fields_third_block_clubs` | Int64 | Number of clubs in the standings' third highlighted block. |
| `fields_third_block_clubs_legend` | String | Legend for the standings' third highlighted block. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#mls_content_season-raises}

| Exception | Description |
|---|---|
| `sportsdataverse.errors.NoESPNDataError` | The host answered 404 -- the requested resource does not exist. The MLS host returned 404 (unknown id, or an unplayed match on `/matches/{matchId}`). On the season-addressable stats-api endpoints (`season_matches`, `standings`, `competition_seasons`) a season before 2024 has no addressable id -- the stats-api serves 2024+ only. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#mls_content_season-example}

```python
mls_content_season(slug='mls-regular-season-2026')
```

## mls_content_seasons

Query season content entities (dapi / Contentful).

**Endpoint URL:** `GET https://dapi.mlssoccer.com/v2/content/en-us/seasons`

**Valid URL:** [https://dapi.mlssoccer.com/v2/content/en-us/seasons](https://dapi.mlssoccer.com/v2/content/en-us/seasons)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `fields.competitionSportecId` | `competition_sportec_id` |  |  | `Y` | Filter by competition Sportec id (indexed field) |
| `fields.sportecId` | `sportec_id` |  |  | `Y` | Filter by season Sportec id (indexed field) |

### Returns {#mls_content_seasons-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `type` | String | Type discriminator for the record. |
| `_translation_id` | String | Contentful translation-group id shared by every locale of this entry. |
| `_entity_id` | String | Contentful entity id for the content entry. |
| `self_url` | String | Canonical API URL of this content entry. |
| `slug` | String | URL slug. |
| `title` | String | Display title. |
| `tags` | String | Content tags, JSON-encoded. |
| `created_by` | String | User or service that created the content entry. |
| `last_updated_by` | String | User or service that last updated the content entry. |
| `last_updated_date` | String | Timestamp of the last content update (ISO 8601). |
| `content_date` | String | Editorial content date (ISO 8601). |
| `featured` | Int64 | Whether the entry is flagged as featured (1 = featured). |
| `entity_code` | String | Contentful entity-type code. |
| `fields_opta_id` | String | Season content field: parallel Opta integer id for the entity. |
| `fields_sportec_id` | String | Season content field: Sportec opaque id for the entity (Utf8 join key, never numeric). |
| `fields_name` | String | Season content field: display name. |
| `fields_competition_opta_id` | String | Season content field: parallel Opta integer id of the competition. |
| `fields_competition_sportec_id` | String | Season content field: Sportec opaque id of the competition (Utf8 join key). |
| `fields_standings_legend` | String | Season content field: prose legend explaining the standings qualification bands. |
| `fields_top_clubs` | Int64 | Season content field: number of clubs qualifying from the top of the table. |
| `fields_top_clubs_legend` | String | Season content field: prose legend explaining the top-clubs cut line. |
| `fields_home_advantage` | Int64 | Season content field: points of home advantage applied by the playoff seeding rules. |
| `fields_home_advantage_legend` | String | Season content field: prose legend explaining the home-advantage rule. |
| `fields_playoff_qualified_east_conference` | Int64 | Season content field: count of Eastern Conference clubs that have clinched a playoff berth. |
| `fields_playoff_qualified_west_conference` | Int64 | Season content field: count of Western Conference clubs that have clinched a playoff berth. |
| `fields_competition_sportec_id_overwrite` | Boolean | Season content field: competition: whether the season's Sportec id is manually overridden in the CMS. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#mls_content_seasons-raises}

| Exception | Description |
|---|---|
| `sportsdataverse.errors.NoESPNDataError` | The host answered 404 -- the requested resource does not exist. The MLS host returned 404 (unknown id, or an unplayed match on `/matches/{matchId}`). On the season-addressable stats-api endpoints (`season_matches`, `standings`, `competition_seasons`) a season before 2024 has no addressable id -- the stats-api serves 2024+ only. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#mls_content_seasons-example}

```python
mls_content_seasons()
```

## mls_match

Single match detail incl. lineups + referees (stats-api).

**Endpoint URL:** `GET https://stats-api.mlssoccer.com/matches/{match_id}`

**Valid URL:** [https://stats-api.mlssoccer.com/matches/MLS-MAT-0009H8](https://stats-api.mlssoccer.com/matches/MLS-MAT-0009H8)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `match_id` | `match_id` |  | `Y` |  | match_id path parameter. |

### Returns {#mls_match-returns}

**`return_parsed=True`** (default) — a dict of `polars.DataFrame`s (one table per documented key below); pass `return_as_pandas=True` for a dict of `pandas.DataFrame`s (same keys).

**match_information**

| col_name | type | description |
|---|---|---|
| `competition_id` | String | Sportec competition id |
| `competition_name` | String | Competition display name |
| `away_team_goals` | Int64 | Away goals |
| `home_team_goals` | Int64 | Home goals |
| `kickoff_time` | String | Actual kickoff timestamp (ISO 8601) |
| `match_day` | Int64 | Matchday / round number |
| `match_id` | String | Sportec match id (MLS-MAT-*) |
| `match_title` | String | Home:Away title, e.g. `CF Montréal:Toronto FC` |
| `planned_kickoff_time` | String | Scheduled kickoff timestamp (ISO 8601) |
| `result` | String | Final score string, e.g. `0:0` |
| `season` | Int64 | Season year |
| `season_id` | String | Sportec season id |
| `competition_type` | String | `League` or `Tournament` |
| `section_name` | String | Season section / phase |
| `competition_label` | String | Short competition label |
| `series_type` | String | Series type (e.g. regular) |
| `total_time_first_half` | Int64 | Elapsed time of the first half, in milliseconds. |
| `total_time_second_half` | Int64 | Elapsed time of the second half, in milliseconds. |
| `playing_time_first_half` | Int64 | Time the ball was in play in the first half, in milliseconds. |
| `playing_time_second_half` | Int64 | Time the ball was in play in the second half, in milliseconds. |
| `total_time_first_half_extra` | Int64 | Stoppage time of the first half. |
| `total_time_second_half_extra` | Int64 | Stoppage time of the second half. |
| `total_time_penalty` | Int64 | Elapsed time of the penalty shootout. |
| `playing_time_penalty` | Int64 | Playing time of the penalty shootout. |
| `other_information` | String | Free-form notes |
| `match_type` | String | Match classification |
| `match_scheduled` | Boolean | Whether kickoff is scheduled |
| `date_quality` | String | Confidence of the match date |
| `end_date` | String | Match end date |
| `sub_league` | String | Sub-league grouping |
| `group` | String | Group name (tournaments) |
| `competition_name_french` | String | French competition name |
| `match_status` | String | Status (e.g. `Live`, `FullTime`) |
| `minute_of_play` | String | Current minute (live) |

**environment**

| col_name | type | description |
|---|---|---|
| `air_humidity` | Int64 | Relative humidity at the stadium, in percent. |
| `air_pressure` | Int64 | Air pressure at the stadium, in hPa. |
| `country` | String | Country |
| `floodlight` | String | Whether the floodlights were on (on or off). |
| `pitch_erosion` | String | Reported wear of the pitch, e.g. none. |
| `pitch_x` | Float64 | Pitch length in meters. |
| `pitch_y` | Float64 | Pitch width in meters. |
| `precipitation` | String | Rain or snow during the match, e.g. none. |
| `roof` | String | State of the stadium roof, e.g. open. |
| `sold_out` | Boolean | Whether the match was sold out. |
| `stadium_address` | String | Stadium: street address of the stadium. |
| `stadium_capacity` | Int64 | Stadium: seating capacity of the stadium. |
| `stadium_id` | String | Stadium id |
| `stadium_name` | String | Stadium name |
| `temperature` | Int64 | Air temperature at the stadium, in degrees Celsius. |
| `number_of_spectators` | Int64 | Attendance. |
| `house_number` | String | Street number of the stadium's address. |
| `street` | String | Street of the stadium's address. |
| `city` | String | Home city |

**teams**

| col_name | type | description |
|---|---|---|
| `side` | String | home or away. |
| `initial_line_up` | String | Starting formation (e.g. `4-3-3`) |
| `latest_line_up` | String | Current formation |
| `player_shirt_main_color` | String | Kit main color |
| `player_shirt_number_color` | String | Kit number color |
| `player_shirt_secondary_color` | String | Kit secondary color |
| `player_shirt_type` | String | Kit type |
| `role` | String | `home` / `away` |
| `team_id` | String | Sportec club id |
| `team_name` | String | Club name |
| `team_short_name` | String | Short club name |
| `team_three_letter_code` | String | 3-letter club code |
| `official_staff` | String | Officials listed with the team, stringified; null when the feed sends none. |

**players**

| col_name | type | description |
|---|---|---|
| `side` | String | home or away. |
| `team_id` | String | Sportec club id |
| `team_name` | String | Club name |
| `first_name` | String | First name |
| `last_name` | String | Last name |
| `person_id` | String | Sportec id of the person (MLS-OBJ-...). |
| `playing_position` | String | Position code in the lineup, e.g. CDM. |
| `shirt_number` | Int64 | Shirt number. |
| `short_name` | String | Short name |
| `starting` | String | Whether the player started, as the text true or false. |
| `team_leader` | Boolean | Whether the player is the captain. |
| `is_on_field` | String | Whether the player is on the field, as the text true or false. |

**staff**

| col_name | type | description |
|---|---|---|
| `side` | String | home or away. |
| `team_id` | String | Sportec club id |
| `team_name` | String | Club name |
| `staff_group` | String | Group the staff member belongs to, e.g. trainer_staff. |
| `first_name` | String | First name |
| `last_name` | String | Last name |
| `person_id` | String | Sportec id of the person (MLS-OBJ-...). |
| `role` | String | Job of the staff member, e.g. headcoach. |
| `short_name` | String | Short name |

**referees**

| col_name | type | description |
|---|---|---|
| `first_name` | String | First name |
| `last_name` | String | Last name |
| `person_id` | String | Sportec id of the person (MLS-OBJ-...). |
| `role` | String | Job of the official, e.g. videoRefereeAssistant. |
| `short_name` | String | Short name |

**last_matches**

| col_name | type | description |
|---|---|---|
| `match_date` | String | Date of the match (YYYY-MM-DD). |
| `home_team_id` | String | Home Sportec club id |
| `home_team_name` | String | Home club name |
| `home_team_short_name` | String | Home short name |
| `home_team_three_letter_code` | String | Home 3-letter code |
| `away_team_id` | String | Away Sportec club id |
| `away_team_name` | String | Away club name |
| `away_team_short_name` | String | Away short name |
| `away_team_three_letter_code` | String | Away 3-letter code |
| `home_team_goals` | Int64 | Home goals |
| `away_team_goals` | Int64 | Away goals |
| `match_id` | String | Sportec match id (MLS-MAT-*) |
| `season_id` | String | Sportec season id |
| `competition_id` | String | Sportec competition id |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#mls_match-raises}

| Exception | Description |
|---|---|
| `sportsdataverse.errors.NoESPNDataError` | The host answered 404 -- the requested resource does not exist. The MLS host returned 404 (unknown id, or an unplayed match on `/matches/{matchId}`). On the season-addressable stats-api endpoints (`season_matches`, `standings`, `competition_seasons`) a season before 2024 has no addressable id -- the stats-api serves 2024+ only. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#mls_match-example}

```python
mls_match(match_id='MLS-MAT-0009H8')
```

## mls_match_commentary

Text commentary of one match, one item per event (stats-api).

**Endpoint URL:** `GET https://stats-api.mlssoccer.com/matches/{match_id}/commentary`

**Valid URL:** [https://stats-api.mlssoccer.com/matches/MLS-MAT-0009HM/commentary?per_page=1000](https://stats-api.mlssoccer.com/matches/MLS-MAT-0009HM/commentary?per_page=1000)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `match_id` | `match_id` |  | `Y` |  | match_id path parameter. |
| `per_page` | `per_page` |  |  | `Y` | Items per page; 1000 returns a whole match |
| `page_token` | `page_token` |  |  | `Y` | `next_page_token` of the previous page |

### Returns {#mls_match_commentary-returns}

**`return_parsed=True`** (default) — a dict of `polars.DataFrame`s (one table per documented key below); pass `return_as_pandas=True` for a dict of `pandas.DataFrame`s (same keys).

**match_info**

| col_name | type | description |
|---|---|---|
| `competition_name` | String | Name of the competition. |
| `competition_id` | String | Sportec competition id |
| `match_day` | Int64 | Match day number within the season. |
| `match_day_id` | String | Sportec id of the match day (MLS-DAY-...). |
| `season` | Int64 | Season year |
| `season_id` | String | Sportec season id |
| `created` | String | When the feed last wrote this record (UTC). |
| `match_id` | String | Sportec match id (MLS-MAT-*) |
| `match_title` | String | Home and away team names, joined by a colon. |
| `match_status` | String | State of the match, e.g. finalWhistle. |
| `data_status` | String | State of the data, e.g. postmatch. |
| `kickoff_time` | String | Actual kick-off time (UTC). |
| `planned_kickoff_time` | String | Scheduled kick-off time (UTC). |
| `minute_of_play` | String | Last minute played, e.g. 90+9. |
| `result` | String | Score, home first, e.g. 3:2. |

**commentary**

| col_name | type | description |
|---|---|---|
| `event_id` | String | Id of the event in the feed, the same as in the events of mls_match_events. |
| `event_type` | String | Kind of item, e.g. Goal, ShotAtGoal, Foul, Caution, Substitution or Lineups. |
| `sub_type` | String | The feed's finer kind, e.g. SavedShot, OwnGoal or Yellow; null for most kinds. |
| `game_section` | String | Period of the item: firstHalf or secondHalf in the matches read. |
| `minute` | Int64 | Match minute; 45 or 90 in stoppage time, 0 before the kick-off. |
| `stoppage_minute` | Int64 | Minute of stoppage time, 2 for 45+2; null outside it. |
| `clock_seconds` | Int64 | Seconds on the running clock, 2700 at the start of the second half. |
| `event_time` | String | Time of day of the item (UTC). |
| `team_id` | String | Sportec id of the item's team: the fouling team of a foul, the conceding one of an own goal. |
| `team_name` | String | Short name of the item's team, e.g. Miami. |
| `team_abbreviation` | String | Three-letter code of the item's team, e.g. MIA. |
| `player_id` | String | Sportec id of the main player: shooter, fouler, booked player, player coming on. |
| `other_player_id` | String | Sportec id of the second player: fouled player or player going off. |
| `commentary` | String | The sentence MLS shows for the item, in English. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#mls_match_commentary-raises}

| Exception | Description |
|---|---|
| `sportsdataverse.errors.NoESPNDataError` | The host answered 404 -- the requested resource does not exist. The MLS host returned 404 (unknown match id). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#mls_match_commentary-example}

```python
mls_match_commentary(match_id='MLS-MAT-0009HM')
```

## mls_match_events

Key events of one match: shots with location and xG, fouls, cards, substitutions (stats-api).

**Endpoint URL:** `GET https://stats-api.mlssoccer.com/matches/{match_id}/key_events`

**Valid URL:** [https://stats-api.mlssoccer.com/matches/MLS-MAT-0009HM/key_events?per_page=1000](https://stats-api.mlssoccer.com/matches/MLS-MAT-0009HM/key_events?per_page=1000)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `match_id` | `match_id` |  | `Y` |  | match_id path parameter. |
| `per_page` | `per_page` |  |  | `Y` | Events per page; 1000 returns a whole match |
| `page_token` | `page_token` |  |  | `Y` | `next_page_token` of the previous page |

### Returns {#mls_match_events-returns}

**`return_parsed=True`** (default) — a dict of `polars.DataFrame`s (one table per documented key below); pass `return_as_pandas=True` for a dict of `pandas.DataFrame`s (same keys).

**match_info**

| col_name | type | description |
|---|---|---|
| `match_id` | String | Sportec match id (MLS-MAT-*) |
| `game_title` | String | Home and away team names, joined by a colon. |
| `planned_kick_off` | String | Scheduled kick-off time (UTC). |
| `kick_off` | String | Actual kick-off time (UTC). |
| `competition` | String | Name of the competition. |
| `competition_id` | String | Sportec competition id |
| `match_day` | Int64 | Match day number within the season. |
| `match_day_id` | String | Sportec id of the match day (MLS-DAY-...). |
| `season` | Int64 | Season year |
| `season_id` | String | Sportec season id |
| `creation_date` | String | When the feed last wrote this record (UTC). |
| `match_status` | String | State of the match, e.g. finalWhistle. |
| `data_status` | String | State of the data, e.g. postmatch. |
| `minute_of_play` | String | Last minute played, e.g. 90+9. |
| `result` | String | Score, home first, e.g. 3:2; a shootout's kicks are added to it. |
| `home_team_goals` | Int64 | Goals of the home team, with its shootout kicks when there was one. |
| `away_team_goals` | Int64 | Goals of the away team, with its shootout kicks when there was one. |
| `home_team_id` | String | Home Sportec club id |
| `home_team_name` | String | Home club name |
| `away_team_id` | String | Away Sportec club id |
| `away_team_name` | String | Away club name |
| `game_section` | String | JSON list of the periods, each with its score, kick-off and final whistle. |

**shots**

| col_name | type | description |
|---|---|---|
| `event_id` | String | Id of the event in the feed. |
| `game_section` | String | Period: firstHalf, secondHalf, penalty (the shootout), half or afterMatch. |
| `minute` | Int64 | Match minute; 45 or 90 in stoppage time. Null in the shootout. |
| `stoppage_minute` | Int64 | Minute of stoppage time, 2 for 45+2; null outside it. |
| `event_time` | String | Time of day of the event (UTC). |
| `side` | String | home or away: the shooting team. |
| `team_id` | String | Sportec id of the shooting team (MLS-CLU-...). |
| `team_name` | String | Name of the shooting team. |
| `player_id` | String | Sportec id of the shooter (MLS-OBJ-...). |
| `player_name` | String | Name of the shooter. |
| `assist_player_id` | String | Sportec id of the player who set up the shot; the shot need not score. |
| `assist_player_name` | String | Name of the player who set up the shot; the shot need not score. |
| `second_assist_player_id` | String | Sportec id of the player who passed to the assister. |
| `second_assist_player_name` | String | Name of the player who passed to the assister. |
| `assist_type` | String | How the shot was set up: direct, indirect, freekick or others. |
| `shot_type` | String | Part of the body: leftLeg, rightLeg, head or noHeader. |
| `origin` | String | What the shot came from: Other (open play), FreeKick or Penalty. |
| `chance_evaluation` | String | Quality of the chance: none, chance or sitter. |
| `shot_result` | String | SuccessfulShot (a goal), SavedShot, BlockedShot, ShotWide, ShotWoodWork or OtherShot. |
| `is_goal` | Boolean | Whether the shot scored. |
| `is_penalty` | Boolean | Whether the shot was a penalty kick, shootout kicks included. |
| `is_shootout` | Boolean | Whether the shot was a kick of the penalty shootout, which no goal total counts. |
| `xg` | Float64 | Expected goals of the shot, from the feed; null outside the MLS regular season. |
| `x` | Float64 | Meters toward the goal the team attacks: 0 is its own goal line, 105 the opponent's. |
| `y` | Float64 | Meters across the pitch, 0 to 68; higher is the attacking team's left, 34 the middle. |
| `distance_to_goal` | Float64 | Distance to the goal in meters, as the feed gives it; it can differ from x and y by a few meters. |
| `inside_box` | Boolean | Whether the shot was taken inside the penalty area. |
| `goal_mouth_y` | Float64 | Meters from the middle of the goal where the ball crossed the goal line, positive to the shooter's right; null when it never got there. |
| `goal_mouth_z` | Float64 | Height in meters where the ball crossed the goal line; null when it never got there. |
| `woodwork_location` | String | Part of the frame the ball hit: leftPost, rightPost or crossBar. |
| `shot_speed` | Float64 | Speed of the shot as the feed gives it, about 70 to 130 (it reads as km/h); mostly null. |
| `position_x` | Float64 | The feed's own x in meters, 0 to 105, on the pitch as it lies. |
| `position_y` | Float64 | The feed's own y in meters, 0 to 68, on the pitch as it lies. |
| `result` | String | Score after a goal or at a period's end, home first, e.g. 1:0; null otherwise. |

**events**

| col_name | type | description |
|---|---|---|
| `event_id` | String | Id of the event in the feed. |
| `event_type` | String | Kind of event, e.g. shot_at_goals, fouls, cards. penalties_not_successful repeats a miss already listed under penalties. |
| `sub_type` | String | The feed's finer kind, e.g. goals on a shot that scored. |
| `game_section` | String | Period: firstHalf, secondHalf, penalty (the shootout), half or afterMatch. |
| `minute` | Int64 | Match minute; 45 or 90 in stoppage time. Null in the shootout. |
| `stoppage_minute` | Int64 | Minute of stoppage time, 2 for 45+2; null outside it. |
| `event_time` | String | Time of day of the event (UTC). |
| `side` | String | home or away: the event's team. |
| `team_id` | String | Sportec id of the event's team: the fouling team of a foul, the conceding one of an own goal. |
| `team_name` | String | Name of the event's team. |
| `player_id` | String | Sportec id of the main person: shooter, fouler, booked player or coach, player coming on. |
| `player_name` | String | Name of the main person: shooter, fouler, booked player or coach, player coming on. |
| `other_player_id` | String | Sportec id of the second person: assister, fouled player, player going off. |
| `other_player_name` | String | Name of the second person: assister, fouled player, player going off. |
| `card_color` | String | Color of a card: yellow, red or yellowRed (a second yellow). |
| `foul_type` | String | Kind of foul: foul, handBall, lackOfSportsmanship or other. |
| `corner_side` | String | Side of the pitch a corner was taken from: left or right. |
| `result` | String | Score after a goal or at a period's end, home first, e.g. 1:0; null otherwise. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#mls_match_events-raises}

| Exception | Description |
|---|---|
| `sportsdataverse.errors.NoESPNDataError` | The host answered 404 -- the requested resource does not exist. The MLS host returned 404 (unknown match id). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#mls_match_events-example}

```python
mls_match_events(match_id='MLS-MAT-0009HM')
```

## mls_season_matches

List matches in a season, date-windowed (stats-api).

**Endpoint URL:** `GET https://stats-api.mlssoccer.com/matches/seasons/{season_id}`

**Valid URL:** [https://stats-api.mlssoccer.com/matches/seasons/MLS-SEA-0001KA](https://stats-api.mlssoccer.com/matches/seasons/MLS-SEA-0001KA)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season_id` | `season_id` |  | `Y` |  | season_id path parameter. |
| `match_date[gte]` | `match_date_gte` |  |  | `Y` | Window start date (YYYY-MM-DD) |
| `match_date[lte]` | `match_date_lte` |  |  | `Y` | Window end date (YYYY-MM-DD) |
| `competition_id` | `competition_id` |  |  | `Y` | Filter by competition id |
| `per_page` | `per_page` |  |  | `Y` | Page size |
| `sort` | `sort` |  |  | `Y` | Sort spec, e.g. planned_kickoff_time:asc,home_team_name:asc |
| `series_name` | `series_name` |  |  | `Y` | Filter by series/round name |

### Returns {#mls_season_matches-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `competition_id` | String | Sportec competition id |
| `competition_name` | String | Competition display name |
| `competition_type` | String | `League` or `Tournament` |
| `end_date` | String | Match end date |
| `away_team_id` | String | Away Sportec club id |
| `away_team_name` | String | Away club name |
| `home_team_id` | String | Home Sportec club id |
| `home_team_name` | String | Home club name |
| `home_team_short_name` | String | Home short name |
| `home_team_three_letter_code` | String | Home 3-letter code |
| `away_team_short_name` | String | Away short name |
| `away_team_three_letter_code` | String | Away 3-letter code |
| `match_scheduled` | Boolean | Whether kickoff is scheduled |
| `match_day` | Int64 | Matchday / round number |
| `match_day_id` | String | Sportec matchday id |
| `match_id` | String | Sportec match id (MLS-MAT-*) |
| `match_type` | String | Match classification |
| `planned_kickoff_time` | String | Scheduled kickoff timestamp (ISO 8601) |
| `season` | Int64 | Season year |
| `season_id` | String | Sportec season id |
| `stadium_id` | String | Stadium id |
| `stadium_name` | String | Stadium name |
| `neutral_venue` | Boolean | Neutral-venue flag |
| `start_date` | String | Match start date |
| `sub_league` | String | Sub-league grouping |
| `group` | String | Group name (tournaments) |
| `date_quality` | String | Confidence of the match date |
| `official_information` | String | Officiating notes |
| `match_date_time_status` | String | Kickoff time status |
| `section_name` | String | Season section / phase |
| `competition_label` | String | Short competition label |
| `series_type` | String | Series type (e.g. regular) |
| `competition_name_french` | String | French competition name |
| `result` | String | Final score string, e.g. `0:0` |
| `away_team_goals` | Int64 | Away goals |
| `home_team_goals` | Int64 | Home goals |
| `match_status` | String | Status (e.g. `Live`, `FullTime`) |
| `minute_of_play` | String | Current minute (live) |
| `stadium_city` | String | Stadium city |
| `stadium_country` | String | Stadium country |
| `bracket_structure_id` | String | Identifier of the playoff bracket structure. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#mls_season_matches-raises}

| Exception | Description |
|---|---|
| `sportsdataverse.errors.NoESPNDataError` | The host answered 404 -- the requested resource does not exist. The MLS host returned 404 (unknown id, or an unplayed match on `/matches/{matchId}`). On the season-addressable stats-api endpoints (`season_matches`, `standings`, `competition_seasons`) a season before 2024 has no addressable id -- the stats-api serves 2024+ only. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#mls_season_matches-example}

```python
mls_season_matches(season_id='MLS-SEA-0001KA')
```

## mls_sportapi_club_players

Club roster with player Sportec ids (sportapi).

**Endpoint URL:** `GET https://sportapi.mlssoccer.com/api/players/byClub/{club_id}`

**Valid URL:** [https://sportapi.mlssoccer.com/api/players/byClub/MLS-CLU-000001](https://sportapi.mlssoccer.com/api/players/byClub/MLS-CLU-000001)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `club_id` | `club_id` |  | `Y` |  | club_id path parameter. |
| `culture` | `culture` |  |  | `Y` | Locale, e.g. en-us |

### Returns {#mls_sportapi_club_players-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `opta_id` | String | Parallel Opta integer id for the entity. |
| `full_name` | String | Full name |
| `first_name` | String | First name |
| `last_name` | String | Last name |
| `known_name` | String | Known / display name |
| `on_loan` | Boolean | On-loan flag |
| `club_opta_id` | String | Club Opta id |
| `club_sportec_id` | String | Club Sportec id |
| `sportec_id` | String | Sportec opaque id for the entity (Utf8 join key, never numeric). |
| `height` | String | Height |
| `weight` | String | Weight |
| `position` | String | Table position/rank |
| `roster_category` | String | Roster category |
| `player_categories` | String | Roster category tags |
| `jersey_number` | String | Jersey number |
| `player_status_list` | String | Status tags (e.g. `Loaned Out`) |
| `date_of_birth` | String | Birth date |
| `player_slug` | String | URL slug |
| `thumbnail_slug` | String | Player thumbnail image: URL slug. |
| `thumbnail_self_url` | String | Player thumbnail image: canonical API URL of this content entry. |
| `thumbnail_title` | String | Player thumbnail image: display title. |
| `thumbnail_template_url` | String | Player thumbnail image: templated image URL with substitutable size tokens. |
| `thumbnail_thumbnail_url` | String | Player thumbnail image: URL of the rendered thumbnail image. |
| `thumbnail_format` | String | Player thumbnail image: image format of the asset. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#mls_sportapi_club_players-raises}

| Exception | Description |
|---|---|
| `sportsdataverse.errors.NoESPNDataError` | The host answered 404 -- the requested resource does not exist. The MLS host returned 404 (unknown id, or an unplayed match on `/matches/{matchId}`). On the season-addressable stats-api endpoints (`season_matches`, `standings`, `competition_seasons`) a season before 2024 has no addressable id -- the stats-api serves 2024+ only. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#mls_sportapi_club_players-example}

```python
mls_sportapi_club_players(club_id='MLS-CLU-000001')
```

## mls_sportapi_clubs_by_sportec_ids

Batch club detail by Sportec ids (sportapi).

**Endpoint URL:** `GET https://sportapi.mlssoccer.com/api/clubs/bySportecIds/{ids}`

**Valid URL:** [https://sportapi.mlssoccer.com/api/clubs/bySportecIds/MLS-MAT-0009H8](https://sportapi.mlssoccer.com/api/clubs/bySportecIds/MLS-MAT-0009H8)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `ids` | `ids` |  | `Y` |  | ids path parameter. |

### Returns {#mls_sportapi_clubs_by_sportec_ids-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `opta_id` | String | Parallel Opta integer id for the entity. |
| `sportec_id` | String | Sportec opaque id for the entity (Utf8 join key, never numeric). |
| `full_name` | String | Full name |
| `slug` | String | URL slug. |
| `short_name` | String | Short name |
| `abbreviation` | String | Club's abbreviation (e.g., "LAFC"). |
| `background_color` | String | Brand background color (hex). |
| `logo_bw_slug` | String | Asset slug for the black-and-white logo. |
| `logo_color_slug` | String | Asset slug for the full-color logo. |
| `logo_color_url` | String | URL of the full-color logo asset. |
| `crest_color_slug` | String | Asset slug for the full-color club crest. |
| `ecal_widget_id` | String | Identifier of the eCal calendar-subscription widget. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#mls_sportapi_clubs_by_sportec_ids-raises}

| Exception | Description |
|---|---|
| `sportsdataverse.errors.NoESPNDataError` | The host answered 404 -- the requested resource does not exist. The MLS host returned 404 (unknown id, or an unplayed match on `/matches/{matchId}`). On the season-addressable stats-api endpoints (`season_matches`, `standings`, `competition_seasons`) a season before 2024 has no addressable id -- the stats-api serves 2024+ only. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#mls_sportapi_clubs_by_sportec_ids-example}

```python
mls_sportapi_clubs_by_sportec_ids(ids='MLS-MAT-0009H8')
```

## mls_sportapi_match

Single match detail (sportapi / .NET).

**Endpoint URL:** `GET https://sportapi.mlssoccer.com/api/matches/{match_id}`

**Valid URL:** [https://sportapi.mlssoccer.com/api/matches/MLS-MAT-0009H8](https://sportapi.mlssoccer.com/api/matches/MLS-MAT-0009H8)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `match_id` | `match_id` |  | `Y` |  | match_id path parameter. |

### Returns {#mls_sportapi_match-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `opta_id` | String | Parallel Opta integer id for the entity. |
| `sportec_id` | String | Sportec opaque id for the entity (Utf8 join key, never numeric). |
| `slug` | String | URL slug. |
| `league_match_title` | String | Home:Away match title as rendered in league listings. |
| `broadcasters` | String | Broadcast listings for the match, JSON-encoded. |
| `match_date` | String | Scheduled kickoff timestamp (ISO 8601). |
| `tags` | String | Content tags, JSON-encoded. |
| `home_club_broadcasters` | String | Home club: club-specific broadcast listings, JSON-encoded. |
| `away_club_broadcasters` | String | Away club: club-specific broadcast listings, JSON-encoded. |
| `club_broadcasters` | String | Club-specific broadcast listings, JSON-encoded. |
| `is_time_tbd` | Boolean | Whether the kickoff time is still to be confirmed. |
| `mgm_id` | String | MGM sportsbook partner identifier. |
| `apple_stream_url` | String | Apple broadcast: Apple TV stream URL for the match. |
| `apple_subscription_tier` | String | Apple broadcast: Apple subscription tier required to watch. |
| `apple_advertisement_category` | String | Apple broadcast: Apple advertising category for the stream. |
| `round_name` | String | Name of the round or series this match belongs to. |
| `competition_phase` | String | Competition: competition phase of the match (regular season, playoffs, ...). |
| `home_club_rank` | String | Home club: club's standings rank at the time of the request. |
| `away_club_rank` | String | Away club: club's standings rank at the time of the request. |
| `round_number` | Int64 | Round number; 0 for a regular-season match. |
| `round_group` | String | Group label within the round (tournaments). |
| `match_day` | String | Matchday / round number |
| `calendar_url` | String | Calendar (.ics) subscription URL for the match. |
| `delayed_match` | Boolean | Whether the match is flagged as delayed. |
| `priority_match_date_to` | String | Priority-match window: end of the display window (ISO 8601). |
| `priority_match_sponsor` | String | Priority-match window: sponsor name attached to the priority match. |
| `home_opta_id` | String | Home club: parallel Opta integer id for the entity. |
| `home_sportec_id` | String | Home club: Sportec opaque id for the entity (Utf8 join key, never numeric). |
| `home_full_name` | String | Home club: full name |
| `home_slug` | String | Home club: URL slug. |
| `home_short_name` | String | Home club: short name |
| `home_abbreviation` | String | Home club abbreviation, e.g. MTL. |
| `home_background_color` | String | Home club: brand background color (hex). |
| `home_logo_bw_slug` | String | Home club: asset slug for the black-and-white logo. |
| `home_logo_color_slug` | String | Home club: asset slug for the full-color logo. |
| `home_logo_color_url` | String | Home club: URL of the full-color logo asset. |
| `home_crest_color_slug` | String | Home club: asset slug for the full-color club crest. |
| `home_ecal_widget_id` | String | Home club: identifier of the eCal calendar-subscription widget. |
| `away_opta_id` | String | Away club: parallel Opta integer id for the entity. |
| `away_sportec_id` | String | Away club: Sportec opaque id for the entity (Utf8 join key, never numeric). |
| `away_full_name` | String | Away club: full name |
| `away_slug` | String | Away club: URL slug. |
| `away_short_name` | String | Away club: short name |
| `away_abbreviation` | String | Away club abbreviation, e.g. TOR. |
| `away_background_color` | String | Away club: brand background color (hex). |
| `away_logo_bw_slug` | String | Away club: asset slug for the black-and-white logo. |
| `away_logo_color_slug` | String | Away club: asset slug for the full-color logo. |
| `away_logo_color_url` | String | Away club: URL of the full-color logo asset. |
| `away_crest_color_slug` | String | Away club: asset slug for the full-color club crest. |
| `away_ecal_widget_id` | String | Away club: identifier of the eCal calendar-subscription widget. |
| `venue_venue_sportec_id` | String | Venue: Sportec opaque id of the venue (Utf8 join key). |
| `venue_background_image_slug` | String | Venue: asset slug for the background image. |
| `venue_name` | String | Venue: display name. |
| `venue_city` | String | Venue: home city |
| `season_slug` | String | Season: URL slug. |
| `season_opta_id` | String | Season: parallel Opta integer id for the entity. |
| `season_sportec_id` | String | Season: Sportec opaque id for the entity (Utf8 join key, never numeric). |
| `season_competition_opta_id` | String | Season: parallel Opta integer id of the competition. |
| `season_name` | String | Season: display name. |
| `competition_opta_id` | String | Parallel Opta integer id of the competition. |
| `competition_sportec_id` | String | Sportec opaque id of the competition (Utf8 join key). |
| `competition_name` | String | Competition display name |
| `competition_widget_id` | String | Competition: identifier of the embedded provider widget. |
| `competition_slug` | String | Competition: URL slug. |
| `competition_short_name` | String | Competition: short name |
| `competition_match_type` | String | Competition: Match classification |
| `competition_logo_light_slug` | String | Competition light-theme logo: URL slug. |
| `competition_logo_dark_slug` | String | Competition dark-theme logo: URL slug. |
| `competition_block_header_name` | String | Competition: header label used for this competition on the site. |
| `competition_mgm_id` | String | Competition: MGM sportsbook partner identifier. |
| `competition_nextgen_ecal_match_hub_display` | Boolean | Competition: whether the match hub shows the eCal subscribe control. |
| `competition_player_headshot_thumbnail_field` | String | Competition: content field the site reads player headshots from. |
| `league_promo_image_asset_url` | String | League promo image: URL of the image asset. |
| `first_party_tickets_display_text` | String | MLS-operated ticketing link: button label for the ticketing link. |
| `first_party_tickets_accessible_text` | String | MLS-operated ticketing link: accessible (screen-reader) label for the ticketing link. |
| `first_party_tickets_url` | String | MLS-operated ticketing link: link URL. |
| `first_party_tickets_open_in_new_tab` | Boolean | MLS-operated ticketing link: whether the link opens in a new tab. |
| `first_party_tickets_is_visible` | Boolean | MLS-operated ticketing link: whether the link is shown. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#mls_sportapi_match-raises}

| Exception | Description |
|---|---|
| `sportsdataverse.errors.NoESPNDataError` | The host answered 404 -- the requested resource does not exist. The MLS host returned 404 (unknown id, or an unplayed match on `/matches/{matchId}`). On the season-addressable stats-api endpoints (`season_matches`, `standings`, `competition_seasons`) a season before 2024 has no addressable id -- the stats-api serves 2024+ only. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#mls_sportapi_match-example}

```python
mls_sportapi_match(match_id='MLS-MAT-0009H8')
```

## mls_sportapi_matches_by_sportec_ids

Batch match detail by Sportec ids (sportapi).

**Endpoint URL:** `GET https://sportapi.mlssoccer.com/api/matches/bySportecIds/{ids}`

**Valid URL:** [https://sportapi.mlssoccer.com/api/matches/bySportecIds/MLS-MAT-0009H8](https://sportapi.mlssoccer.com/api/matches/bySportecIds/MLS-MAT-0009H8)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `ids` | `ids` |  | `Y` |  | ids path parameter. |

### Returns {#mls_sportapi_matches_by_sportec_ids-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `opta_id` | String | Parallel Opta integer id for the entity. |
| `sportec_id` | String | Sportec opaque id for the entity (Utf8 join key, never numeric). |
| `slug` | String | URL slug. |
| `league_match_title` | String | Home:Away match title as rendered in league listings. |
| `broadcasters` | String | Broadcast listings for the match, JSON-encoded. |
| `match_date` | String | Scheduled kickoff timestamp (ISO 8601). |
| `tags` | String | Content tags, JSON-encoded. |
| `home_club_broadcasters` | String | Home club: club-specific broadcast listings, JSON-encoded. |
| `away_club_broadcasters` | String | Away club: club-specific broadcast listings, JSON-encoded. |
| `club_broadcasters` | String | Club-specific broadcast listings, JSON-encoded. |
| `is_time_tbd` | Boolean | Whether the kickoff time is still to be confirmed. |
| `mgm_id` | String | MGM sportsbook partner identifier. |
| `apple_stream_url` | String | Apple broadcast: Apple TV stream URL for the match. |
| `apple_subscription_tier` | String | Apple broadcast: Apple subscription tier required to watch. |
| `apple_advertisement_category` | String | Apple broadcast: Apple advertising category for the stream. |
| `round_name` | String | Name of the round or series this match belongs to. |
| `competition_phase` | String | Competition: competition phase of the match (regular season, playoffs, ...). |
| `home_club_rank` | String | Home club: club's standings rank at the time of the request. |
| `away_club_rank` | String | Away club: club's standings rank at the time of the request. |
| `round_number` | Int64 | Round number; 0 for a regular-season match. |
| `round_group` | String | Group label within the round (tournaments). |
| `match_day` | String | Matchday / round number |
| `calendar_url` | String | Calendar (.ics) subscription URL for the match. |
| `hide_promotional_sponsor_branded_image_on_match_hub` | Boolean | Site display flag: hide the sponsor's image on the match page. |
| `delayed_match` | Boolean | Whether the match is flagged as delayed. |
| `priority_match_date_to` | String | Priority-match window: end of the display window (ISO 8601). |
| `priority_match_sponsor` | String | Priority-match window: sponsor name attached to the priority match. |
| `home_opta_id` | String | Home club: parallel Opta integer id for the entity. |
| `home_sportec_id` | String | Home club: Sportec opaque id for the entity (Utf8 join key, never numeric). |
| `home_full_name` | String | Home club: full name |
| `home_slug` | String | Home club: URL slug. |
| `home_short_name` | String | Home club: short name |
| `home_abbreviation` | String | Home club abbreviation, e.g. MTL. |
| `home_background_color` | String | Home club: brand background color (hex). |
| `home_logo_bw_slug` | String | Home club: asset slug for the black-and-white logo. |
| `home_logo_color_slug` | String | Home club: asset slug for the full-color logo. |
| `home_logo_color_url` | String | Home club: URL of the full-color logo asset. |
| `home_crest_color_slug` | String | Home club: asset slug for the full-color club crest. |
| `home_ecal_widget_id` | String | Home club: identifier of the eCal calendar-subscription widget. |
| `away_opta_id` | String | Away club: parallel Opta integer id for the entity. |
| `away_sportec_id` | String | Away club: Sportec opaque id for the entity (Utf8 join key, never numeric). |
| `away_full_name` | String | Away club: full name |
| `away_slug` | String | Away club: URL slug. |
| `away_short_name` | String | Away club: short name |
| `away_abbreviation` | String | Away club abbreviation, e.g. TOR. |
| `away_background_color` | String | Away club: brand background color (hex). |
| `away_logo_bw_slug` | String | Away club: asset slug for the black-and-white logo. |
| `away_logo_color_slug` | String | Away club: asset slug for the full-color logo. |
| `away_logo_color_url` | String | Away club: URL of the full-color logo asset. |
| `away_crest_color_slug` | String | Away club: asset slug for the full-color club crest. |
| `away_ecal_widget_id` | String | Away club: identifier of the eCal calendar-subscription widget. |
| `venue_venue_sportec_id` | String | Venue: Sportec opaque id of the venue (Utf8 join key). |
| `venue_name` | String | Venue: display name. |
| `venue_city` | String | Venue: home city |
| `season_slug` | String | Season: URL slug. |
| `season_opta_id` | String | Season: parallel Opta integer id for the entity. |
| `season_sportec_id` | String | Season: Sportec opaque id for the entity (Utf8 join key, never numeric). |
| `season_competition_slug` | String | Season: competition: URL slug. |
| `season_competition_opta_id` | String | Season: parallel Opta integer id of the competition. |
| `season_name` | String | Season: display name. |
| `competition_opta_id` | String | Parallel Opta integer id of the competition. |
| `competition_sportec_id` | String | Sportec opaque id of the competition (Utf8 join key). |
| `competition_name` | String | Competition display name |
| `competition_widget_id` | String | Competition: identifier of the embedded provider widget. |
| `competition_slug` | String | Competition: URL slug. |
| `competition_short_name` | String | Competition: short name |
| `competition_match_type` | String | Competition: Match classification |
| `competition_logo_light_slug` | String | Competition light-theme logo: URL slug. |
| `competition_logo_dark_slug` | String | Competition dark-theme logo: URL slug. |
| `competition_block_header_name` | String | Competition: header label used for this competition on the site. |
| `competition_mgm_id` | String | Competition: MGM sportsbook partner identifier. |
| `competition_nextgen_ecal_match_hub_display` | Boolean | Competition: whether the match hub shows the eCal subscribe control. |
| `competition_player_headshot_thumbnail_field` | String | Competition: content field the site reads player headshots from. |
| `league_promo_image_asset_url` | String | League promo image: URL of the image asset. |
| `first_party_tickets_display_text` | String | MLS-operated ticketing link: button label for the ticketing link. |
| `first_party_tickets_accessible_text` | String | MLS-operated ticketing link: accessible (screen-reader) label for the ticketing link. |
| `first_party_tickets_url` | String | MLS-operated ticketing link: link URL. |
| `first_party_tickets_open_in_new_tab` | Boolean | MLS-operated ticketing link: whether the link opens in a new tab. |
| `first_party_tickets_is_visible` | Boolean | MLS-operated ticketing link: whether the link is shown. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#mls_sportapi_matches_by_sportec_ids-raises}

| Exception | Description |
|---|---|
| `sportsdataverse.errors.NoESPNDataError` | The host answered 404 -- the requested resource does not exist. The MLS host returned 404 (unknown id, or an unplayed match on `/matches/{matchId}`). On the season-addressable stats-api endpoints (`season_matches`, `standings`, `competition_seasons`) a season before 2024 has no addressable id -- the stats-api serves 2024+ only. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#mls_sportapi_matches_by_sportec_ids-example}

```python
mls_sportapi_matches_by_sportec_ids(ids='MLS-MAT-0009H8')
```

## mls_standings

Standings table for a competition season (stats-api).

**Endpoint URL:** `GET https://stats-api.mlssoccer.com/competitions/{competition_id}/seasons/{season_id}/standings`

**Valid URL:** [https://stats-api.mlssoccer.com/competitions/MLS-COM-000001/seasons/MLS-SEA-0001KA/standings](https://stats-api.mlssoccer.com/competitions/MLS-COM-000001/seasons/MLS-SEA-0001KA/standings)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `competition_id` | `competition_id` |  | `Y` |  | competition_id path parameter. |
| `season_id` | `season_id` |  | `Y` |  | season_id path parameter. |
| `category` | `category` |  |  | `Y` | Standings grouping: conference \| overall |
| `type` | `standings_type` |  |  | `Y` | home \| away split (optional) |
| `is_live` | `is_live` |  |  | `Y` | Include live in-progress results |

### Returns {#mls_standings-returns}

**`return_parsed=True`** (default) — a dict of `polars.DataFrame`s (one table per documented key below); pass `return_as_pandas=True` for a dict of `pandas.DataFrame`s (same keys).

**tables**

| col_name | type | description |
|---|---|---|
| `type` | String | Type discriminator for the record. |
| `competition_id` | String | Sportec competition id |
| `competition` | String | Name of the competition. |
| `group` | String | Conference or group the table ranks, e.g. EASTERN CONFERENCE. |
| `leagues_cup_group` | String | Leagues Cup group; empty outside that competition. |
| `category` | String | Kind of table, e.g. conference. |
| `time_scope` | String | Whether the table is live or a past match day's, e.g. live. |
| `season_id` | String | Sportec season id |
| `season` | Int64 | Season year |
| `match_day_id` | String | Sportec matchday id |
| `match_day` | Int64 | Matchday / round number |

**entries**

| col_name | type | description |
|---|---|---|
| `competition_id` | String | Sportec competition id |
| `season_id` | String | Sportec season id |
| `group` | String | Conference or group the club is ranked in, e.g. EASTERN CONFERENCE. |
| `category` | String | Kind of table, e.g. conference. |
| `type` | String | Type discriminator for the record. |
| `position` | Int64 | Table position/rank |
| `club` | String | Club full name |
| `club_id` | String | Sportec club id |
| `team` | String | Team name |
| `team_id` | String | Sportec club id |
| `team_short_name` | String | Short club name |
| `team_three_letter_code` | String | 3-letter club code |
| `games_played` | Int64 | Matches played |
| `wins` | Int64 | Wins |
| `draws` | Int64 | Draws |
| `losses` | Int64 | Losses |
| `goals_scored` | Int64 | Goals for |
| `goals_against` | Int64 | Goals against |
| `goals_difference` | Int64 | Goal differential |
| `points` | Int64 | Points |
| `qualification` | String | Playoff/qualification marker |
| `tendency` | String | Movement vs prior matchday |
| `points_per_game` | Float64 | Points per game |
| `goals_scored_per_game` | Float64 | Goals-for per game |
| `goals_against_per_game` | Float64 | Goals-against per game |
| `goals_difference_per_game` | Float64 | Goal-diff per game |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#mls_standings-raises}

| Exception | Description |
|---|---|
| `sportsdataverse.errors.NoESPNDataError` | The host answered 404 -- the requested resource does not exist. The MLS host returned 404 (unknown id, or an unplayed match on `/matches/{matchId}`). On the season-addressable stats-api endpoints (`season_matches`, `standings`, `competition_seasons`) a season before 2024 has no addressable id -- the stats-api serves 2024+ only. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#mls_standings-example}

```python
mls_standings(competition_id='MLS-COM-000001', season_id='MLS-SEA-0001KA')
```
