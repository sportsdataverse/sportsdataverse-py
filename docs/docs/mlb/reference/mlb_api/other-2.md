---
title: "MLB — MLB Stats API — Other: sport_players–stats_metrics"
sidebar_label: "Other: sport_players–stats_metrics"
sidebar_position: 9
description: "MLB — MLB Stats API — Other: sport_players–stats_metrics — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# MLB — MLB Stats API — Other: sport_players–stats_metrics

## mlb_sport_players

GET /api/v1/sports/{sportId}/players — every player in a sport for a season.

**Endpoint URL:** `GET https://statsapi.mlb.com/api/v1/sports/{sport_id}/players`

**Valid URL:** [https://statsapi.mlb.com/api/v1/sports/1/players](https://statsapi.mlb.com/api/v1/sports/1/players)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `sport_id` | `sport_id` |  |  | `Y` | sport_id path parameter. |
| `season` | `season` |  |  | `Y` | Season year (e.g. 2024). |
| `hydrate` | `hydrate` |  |  | `Y` | hydrate query parameter. |
| `fields` | `fields` |  |  | `Y` | fields query parameter. |

### Returns {#mlb_sport_players-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `id` | Int64 | Id. |
| `full_name` | String | Player's full name. |
| `link` | String | API link to the game feed. |
| `first_name` | String | Player first name. |
| `last_name` | String | Player last name. |
| `primary_number` | String | Player uniform number. |
| `birth_date` | String | Date of birth (YYYY-MM-DD). |
| `current_age` | Int64 | Current age in years. |
| `birth_city` | String | City of birth. |
| `birth_state_province` | String | State or province of birth. |
| `birth_country` | String | Country of birth. |
| `height` | String | Height (feet and inches). |
| `weight` | Int64 | Weight in pounds. |
| `active` | Boolean | Whether the player is currently active. |
| `use_name` | String | Preferred first name. |
| `use_last_name` | String | Preferred last name. |
| `middle_name` | String | Player middle name. |
| `boxscore_name` | String | Name as shown in box scores. |
| `gender` | String | Player gender. |
| `is_player` | Boolean | Whether the person is a player. |
| `is_verified` | Boolean | Whether the player profile is verified. |
| `draft_year` | Int64 | Year the player was drafted. |
| `mlb_debut_date` | String | MLB debut date (YYYY-MM-DD). |
| `name_first_last` | String | Name in first-last order. |
| `name_slug` | String | URL-friendly name slug. |
| `first_last_name` | String | First and last name. |
| `last_first_name` | String | Name in last, first order. |
| `last_init_name` | String | Last name with first initial. |
| `init_last_name` | String | First initial with last name. |
| `full_fml_name` | String | Full name (first-middle-last). |
| `full_lfm_name` | String | Full name (last-first-middle). |
| `strike_zone_top` | Float64 | Top of the player's strike zone (feet). |
| `strike_zone_bottom` | Float64 | Bottom of the player's strike zone (feet). |
| `current_team_id` | Int64 | Current team MLBAM ID. |
| `current_team_name` | String | Current team name. |
| `current_team_link` | String | API link to the current team. |
| `primary_position_code` | String | Primary position code. |
| `primary_position_name` | String | Primary fielding position name. |
| `primary_position_type` | String | Primary position type (e.g. Infielder). |
| `primary_position_abbreviation` | String | Primary position abbreviation. |
| `bat_side_code` | String | Batting side code (L/R/S). |
| `bat_side_description` | String | Batting side description. |
| `pitch_hand_code` | String | Throwing hand code (L/R). |
| `pitch_hand_description` | String | Throwing hand description. |
| `name_matrilineal` | String | Maternal family name. |
| `nick_name` | String | Player nickname. |
| `pronunciation` | String | Phonetic name pronunciation. |
| `last_played_date` | String | Date of last MLB game played. |
| `name_title` | String | Name title. |
| `name_suffix` | String | Name suffix (e.g. Jr., Sr., III). |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#mlb_sport_players-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#mlb_sport_players-example}

```python
mlb_sport_players()
```

## mlb_sports

GET /api/v1/sports — list known sports (MLB, MiLB, KBO, NPB, …).

**Endpoint URL:** `GET https://statsapi.mlb.com/api/v1/sports`

**Valid URL:** [https://statsapi.mlb.com/api/v1/sports](https://statsapi.mlb.com/api/v1/sports)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `sportId` | `sport_id` |  |  | `Y` | sportId query parameter. |

### Returns {#mlb_sports-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `id` | Int64 | Id. |
| `code` | String | Fielder detail type code. |
| `link` | String | API link to the game feed. |
| `name` | String | Display name. |
| `abbreviation` | String | Short abbreviation. |
| `sort_order` | Int64 | Display sort order for the sport. |
| `active_status` | Boolean | Whether the sport/level is active. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#mlb_sports-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#mlb_sports-example}

```python
mlb_sports()
```

## mlb_leagues

GET /api/v1/leagues — list leagues.

**Endpoint URL:** `GET https://statsapi.mlb.com/api/v1/leagues`

**Valid URL:** [https://statsapi.mlb.com/api/v1/leagues?sportId=1](https://statsapi.mlb.com/api/v1/leagues?sportId=1)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `sportId` | `sport_id` |  |  | `Y` | sportId query parameter. |
| `season` | `season` |  |  | `Y` | Season year (e.g. 2024). |
| `leagueIds` | `league_ids` |  |  | `Y` | leagueIds query parameter. |

### Returns {#mlb_leagues-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `id` | Int64 | Numeric league id from the source API (PFF: 1 = NFL). |
| `name` | String | League display name as the source lists it (PFF: 'Pro Football'). |
| `link` | String | API link to the game feed. |
| `abbreviation` | String | League abbreviation as the source lists it (e.g. NFL). |
| `name_short` | String | Short form of the league name, such as American. |
| `season_state` | String | A string describing the current phase of the league's season (e.g., 'inProgress', 'offseason', 'preseason'). |
| `has_wild_card` | Boolean | Boolean flag indicating whether this league includes a wild card playoff format for postseason eligibility. |
| `has_split_season` | Boolean | Boolean flag indicating whether this league divides its season into two halves with separate standings (as used historically in some minor leagues). |
| `num_games` | Int64 | The total number of regular-season games scheduled per team in this league for the given season. |
| `has_playoff_points` | Boolean | Boolean flag indicating whether this league uses a playoff points system to determine postseason seeding. |
| `num_teams` | Int64 | Number of teams the player appeared for. |
| `num_wildcard_teams` | Int64 | The number of wild card berths available for postseason entry in this league for the given season. |
| `season` | String | Season year. |
| `org_code` | String | The organizational code identifying the parent body (e.g., 'MLB') governing this league within the MLB Stats API hierarchy. |
| `conferences_in_use` | Boolean | True when the league uses conferences to group its teams. |
| `divisions_in_use` | Boolean | True when the league uses divisions to group its teams. |
| `sort_order` | Int64 | Display sort order for the sport. |
| `active` | Boolean | Whether the player is currently active. |
| `season_date_info_season_id` | String | Season identifier for the date info block. |
| `season_date_info_pre_season_start_date` | String | Preseason start date (YYYY-MM-DD). |
| `season_date_info_pre_season_end_date` | String | Preseason end date (YYYY-MM-DD). |
| `season_date_info_season_start_date` | String | Season start date (YYYY-MM-DD). |
| `season_date_info_spring_start_date` | String | Spring training start date (YYYY-MM-DD). |
| `season_date_info_spring_end_date` | String | Spring training end date (YYYY-MM-DD). |
| `season_date_info_regular_season_start_date` | String | Regular season start date (YYYY-MM-DD). |
| `season_date_info_last_date1st_half` | String | Last date of the first half (YYYY-MM-DD). |
| `season_date_info_all_star_date` | String | All-Star Game date (YYYY-MM-DD). |
| `season_date_info_first_date2nd_half` | String | First date of the second half (YYYY-MM-DD). |
| `season_date_info_regular_season_end_date` | String | Regular season end date (YYYY-MM-DD). |
| `season_date_info_post_season_start_date` | String | Postseason start date (YYYY-MM-DD). |
| `season_date_info_post_season_end_date` | String | Postseason end date (YYYY-MM-DD). |
| `season_date_info_season_end_date` | String | Season end date (YYYY-MM-DD). |
| `season_date_info_offseason_start_date` | String | Offseason start date (YYYY-MM-DD). |
| `season_date_info_off_season_end_date` | String | Offseason end date (YYYY-MM-DD). |
| `season_date_info_season_level_gameday_type` | String | Season-level Gameday data type code. |
| `season_date_info_game_level_gameday_type` | String | Game-level Gameday data type code. |
| `season_date_info_qualifier_plate_appearances` | Float64 | Plate appearances per game needed to qualify. |
| `season_date_info_qualifier_outs_pitched` | Float64 | Outs pitched per game needed to qualify. |
| `sport_id` | Int64 | Sport MLBAM ID. |
| `sport_link` | String | API link to the sport. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#mlb_leagues-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#mlb_leagues-example}

```python
mlb_leagues()
```

## mlb_season

GET /api/v1/seasons/{seasonId} — single season detail.

**Endpoint URL:** `GET https://statsapi.mlb.com/api/v1/seasons/{season_id}`

**Valid URL:** [https://statsapi.mlb.com/api/v1/seasons/X?sportId=1](https://statsapi.mlb.com/api/v1/seasons/X?sportId=1)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season_id` | `season_id` |  | `Y` |  | season_id path parameter. |
| `sportId` | `sport_id` |  |  | `Y` | sportId query parameter. |

### Returns {#mlb_season-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season_id` | String | stats.ncaa.org season identifier. |
| `has_wildcard` | Boolean | Whether the season has a wild card round. |
| `pre_season_start_date` | String | Pre-season start date. |
| `pre_season_end_date` | String | Pre-season end date. |
| `season_start_date` | String | Season start date. |
| `spring_start_date` | String | Spring training start date. |
| `spring_end_date` | String | Spring training end date. |
| `regular_season_start_date` | String | Regular season start date. |
| `last_date1st_half` | String | Last date of the first half. |
| `all_star_date` | String | All-Star Game date. |
| `first_date2nd_half` | String | First date of the second half. |
| `regular_season_end_date` | String | Regular season end date. |
| `post_season_start_date` | String | Post-season start date. |
| `post_season_end_date` | String | Post-season end date. |
| `season_end_date` | String | Season end date. |
| `offseason_start_date` | String | Off-season start date. |
| `off_season_end_date` | String | Off-season end date. |
| `season_level_gameday_type` | String | Season-level Gameday data feed type. |
| `game_level_gameday_type` | String | Game-level Gameday data feed type. |
| `qualifier_plate_appearances` | Float64 | Plate appearances per team game to qualify. |
| `qualifier_outs_pitched` | Float64 | Outs pitched per team game to qualify. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#mlb_season-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#mlb_season-example}

```python
mlb_season(season_id='X')
```

## mlb_venues

GET /api/v1/venues — list venues.

**Endpoint URL:** `GET https://statsapi.mlb.com/api/v1/venues`

**Valid URL:** [https://statsapi.mlb.com/api/v1/venues](https://statsapi.mlb.com/api/v1/venues)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  |  | `Y` | Season year (e.g. 2024). |
| `sportIds` | `sport_ids` |  |  | `Y` | sportIds query parameter. |
| `hydrate` | `hydrate` |  |  | `Y` | hydrate query parameter. |
| `venueIds` | `venue_ids` |  |  | `Y` | Ids of the ballparks to keep. |

### Returns {#mlb_venues-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `id` | Int64 | Id. |
| `name` | String | Display name. |
| `link` | String | API link to the game feed. |
| `active` | Boolean | Whether the player is currently active. |
| `season` | String | Season year. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#mlb_venues-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#mlb_venues-example}

```python
mlb_venues()
```

## mlb_venue

GET /api/v1/venues/{venueId} — single venue detail.

**Endpoint URL:** `GET https://statsapi.mlb.com/api/v1/venues/{venue_id}`

**Valid URL:** [https://statsapi.mlb.com/api/v1/venues/15](https://statsapi.mlb.com/api/v1/venues/15)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `venue_id` | `venue_id` |  | `Y` |  | venue_id path parameter. |
| `season` | `season` |  |  | `Y` | Season year (e.g. 2024). |
| `hydrate` | `hydrate` |  |  | `Y` | hydrate query parameter. |

### Returns {#mlb_venue-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `id` | Int64 | Numeric identifier of the venue in the source's own id system. |
| `name` | String | Display name. |
| `link` | String | API link to the game feed. |
| `active` | Boolean | Whether the player is currently active. |
| `season` | String | Season year. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#mlb_venue-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#mlb_venue-example}

```python
mlb_venue(venue_id=15)
```

## mlb_meta

GET /api/v1/{metaType} — enum lookup (the API's self-describing surface).

**Endpoint URL:** `GET https://statsapi.mlb.com/api/v1/{meta_type}`

**Valid URL:** [https://statsapi.mlb.com/api/v1/leagueLeaderTypes](https://statsapi.mlb.com/api/v1/leagueLeaderTypes)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `meta_type` | `meta_type` |  | `Y` |  | meta_type path parameter. |

### Returns {#mlb_meta-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `id` | String | Id. |
| `description` | String | Long-form description text. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#mlb_meta-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#mlb_meta-example}

```python
mlb_meta(meta_type='leagueLeaderTypes')
```

## mlb_awards

GET /api/v1/awards — list award IDs (call with no params to enumerate).

**Endpoint URL:** `GET https://statsapi.mlb.com/api/v1/awards`

**Valid URL:** [https://statsapi.mlb.com/api/v1/awards](https://statsapi.mlb.com/api/v1/awards)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `sportId` | `sport_id` |  |  | `Y` | sportId query parameter. |

### Returns {#mlb_awards-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `id` | String | Id. |
| `name` | String | Display name. |
| `description` | String | Long-form description text. |
| `sort_order` | Int64 | Display sort order for the sport. |
| `active` | Boolean | Whether the player is currently active. |
| `sport_id` | Int64 | Sport MLBAM ID. |
| `sport_link` | String | API link to the sport. |
| `league_id` | Int64 | League MLBAM ID. |
| `league_link` | String | API link to the league. |
| `notes` | String | Notes. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#mlb_awards-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#mlb_awards-example}

```python
mlb_awards()
```

## mlb_award_recipients

GET /api/v1/awards/{awardId}/recipients — historical winners of one award.

**Endpoint URL:** `GET https://statsapi.mlb.com/api/v1/awards/{award_id}/recipients`

**Valid URL:** [https://statsapi.mlb.com/api/v1/awards/MLBHOF/recipients?sportId=1](https://statsapi.mlb.com/api/v1/awards/MLBHOF/recipients?sportId=1)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `award_id` | `award_id` |  | `Y` |  | award_id path parameter. |
| `season` | `season` |  |  | `Y` | Season year (e.g. 2024). |
| `sportId` | `sport_id` |  |  | `Y` | sportId query parameter. |
| `hydrate` | `hydrate` |  |  | `Y` | hydrate query parameter. |

### Returns {#mlb_award_recipients-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `id` | String | Id. |
| `name` | String | Display name. |
| `date` | String | Date in YYYY-MM-DD format. |
| `season` | String | Season year. |
| `team_id` | Int64 | Unique ESPN team identifier. |
| `team_link` | String | API link to the team. |
| `player_id` | Int64 | stats.ncaa.org player identifier. |
| `player_link` | String | API relative link to the player. |
| `player_primary_position_code` | String | Recipient primary fielding position code. |
| `player_primary_position_name` | String | Recipient primary fielding position name. |
| `player_primary_position_type` | String | Participant primary position type (e.g. 'Hitter'). |
| `player_primary_position_abbreviation` | String | Participant primary position abbreviation (e.g. 'DH'). |
| `player_name_first_last` | String | Participant name in first-last order. |
| `votes` | Int64 | Number of votes received. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#mlb_award_recipients-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#mlb_award_recipients-example}

```python
mlb_award_recipients(award_id='MLBHOF')
```

## mlb_umpires

GET /api/v1/jobs/umpires — current umpire crew assignments.

**Endpoint URL:** `GET https://statsapi.mlb.com/api/v1/jobs/umpires`

**Valid URL:** [https://statsapi.mlb.com/api/v1/jobs/umpires](https://statsapi.mlb.com/api/v1/jobs/umpires)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `sportId` | `sport_id` |  |  | `Y` | Level the umpires work at: 1 is MLB (the default), 11 Triple-A, 12 Double-A, 13 High-A, 14 Single-A, 16 Rookie. |
| `date` | `date` |  |  | `Y` | Day of the assignments, as `YYYY-MM-DD`; today by default. |

### Returns {#mlb_umpires-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `jersey_number` | String | Jersey number worn (often blank for non-uniformed roles). |
| `job` | String | Job title (e.g. 'Umpire'). |
| `job_id` | String | Job code identifier. |
| `title` | String | Specific role title for the assignment. |
| `person_id` | Int64 | MLB player ID. |
| `person_full_name` | String | Player full name. |
| `person_link` | String | API relative link to the person. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#mlb_umpires-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#mlb_umpires-example}

```python
mlb_umpires()
```

## mlb_conferences

View all PCL conferences.

**Endpoint URL:** `GET https://statsapi.mlb.com/api/v1/conferences`

**Valid URL:** [https://statsapi.mlb.com/api/v1/conferences](https://statsapi.mlb.com/api/v1/conferences)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `conferenceId` | `conference_id` |  |  | `Y` | conferenceId query parameter. |
| `season` | `season` |  |  | `Y` | Season year (e.g. 2024). |
| `fields` | `fields` |  |  | `Y` | fields query parameter. |

### Returns {#mlb_conferences-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `id` | Int64 | Id. |
| `name` | String | Name of the conference or division group. |
| `link` | String | API link to the game feed. |
| `abbreviation` | String | Short abbreviation of the conference or division group. |
| `has_wildcard` | Boolean | Whether the season has a wild card round. |
| `name_short` | String | Short name of the conference, such as PCL American. |
| `league_id` | Int64 | League MLBAM ID. |
| `league_link` | String | API link to the league. |
| `sport_id` | Int64 | Sport MLBAM ID. |
| `sport_link` | String | API link to the sport. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#mlb_conferences-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#mlb_conferences-example}

```python
mlb_conferences()
```

## mlb_conference

View PCL conferences by conferenceId.

**Endpoint URL:** `GET https://statsapi.mlb.com/api/v1/conferences/{conference_id}`

**Valid URL:** [https://statsapi.mlb.com/api/v1/conferences/301](https://statsapi.mlb.com/api/v1/conferences/301)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `conference_id` | `conference_id` |  | `Y` |  | conference_id path parameter. |
| `season` | `season` |  |  | `Y` | Season year (e.g. 2024). |
| `fields` | `fields` |  |  | `Y` | fields query parameter. |

### Returns {#mlb_conference-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `id` | Int64 | Id. |
| `name` | String | Display name. |
| `link` | String | API link to the game feed. |
| `abbreviation` | String | Short abbreviation. |
| `has_wildcard` | Boolean | Whether the season has a wild card round. |
| `name_short` | String | Short name of the conference, such as PCL American. |
| `league_id` | Int64 | League MLBAM ID. |
| `league_link` | String | API link to the league. |
| `sport_id` | Int64 | Sport MLBAM ID. |
| `sport_link` | String | API link to the sport. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#mlb_conference-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#mlb_conference-example}

```python
mlb_conference(conference_id=301)
```

## mlb_analytics_games

Deprecated, removed in 0.4.0. View timestamps of most recent data corrections made to games.

**Endpoint URL:** `GET https://statsapi.mlb.com/api/v1/game/analytics/game`

**Valid URL:** [https://statsapi.mlb.com/api/v1/game/analytics/game](https://statsapi.mlb.com/api/v1/game/analytics/game)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `gameModeId` | `game_mode_id` |  |  | `Y` | gameModeId query parameter. |
| `timecode` | `timecode` |  |  | `Y` | timecode query parameter. |
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |
| `sortBy` | `sort_by` |  |  | `Y` | sortBy query parameter. |
| `isNonStatcast` | `is_non_statcast` |  |  | `Y` | isNonStatcast query parameter. |
| `offset` | `offset` |  |  | `Y` | offset query parameter. |
| `fields` | `fields` |  |  | `Y` | fields query parameter. |

### Returns {#mlb_analytics_games-returns}

**`return_parsed=True`** (default) — the output of `parse_mlb_api_list`; pass `return_as_pandas=True` for a `pandas.DataFrame`.

No returns table is published for this endpoint: deprecated: statsapi.mlb.com answers 404 direct from a residential IP (2026-12-15); the wrapper warns (no replacement route).

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#mlb_analytics_games-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#mlb_analytics_games-example}

```python
mlb_analytics_games()
```

## mlb_analytics_guids

Deprecated, removed in 0.4.0. View timestamps of most recent data corrections made to GUIDs.

**Endpoint URL:** `GET https://statsapi.mlb.com/api/v1/game/analytics/guids`

**Valid URL:** [https://statsapi.mlb.com/api/v1/game/analytics/guids](https://statsapi.mlb.com/api/v1/game/analytics/guids)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `gameModeId` | `game_mode_id` |  |  | `Y` | gameModeId query parameter. |
| `timecode` | `timecode` |  |  | `Y` | timecode query parameter. |
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |
| `sortBy` | `sort_by` |  |  | `Y` | sortBy query parameter. |
| `isNonStatcast` | `is_non_statcast` |  |  | `Y` | isNonStatcast query parameter. |
| `offset` | `offset` |  |  | `Y` | offset query parameter. |
| `fields` | `fields` |  |  | `Y` | fields query parameter. |

### Returns {#mlb_analytics_guids-returns}

**`return_parsed=True`** (default) — the output of `parse_mlb_api_list`; pass `return_as_pandas=True` for a `pandas.DataFrame`.

No returns table is published for this endpoint: deprecated: statsapi.mlb.com answers 401 'Please Login' direct from a residential IP (2026-12-15); the wrapper warns (no replacement route).

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#mlb_analytics_guids-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#mlb_analytics_guids-example}

```python
mlb_analytics_guids()
```

## mlb_high_low

View high/low stats by player or team.

**Endpoint URL:** `GET https://statsapi.mlb.com/api/v1/highLow/{org_type}`

**Valid URL:** [https://statsapi.mlb.com/api/v1/highLow/player?statGroup=hitting&sortStat=homeRuns&season=2023](https://statsapi.mlb.com/api/v1/highLow/player?statGroup=hitting&sortStat=homeRuns&season=2023)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `org_type` | `org_type` |  | `Y` |  | org_type path parameter. |
| `statGroup` | `stat_group` |  |  | `Y` | statGroup query parameter. |
| `sortStat` | `sort_stat` |  |  | `Y` | sortStat query parameter. |
| `season` | `season` |  |  | `Y` | Season year (e.g. 2024). |
| `gameType` | `game_type` |  |  | `Y` | gameType query parameter. |
| `teamId` | `team_id` |  |  | `Y` | teamId query parameter. |
| `leagueId` | `league_id` |  |  | `Y` | leagueId query parameter. |
| `sportIds` | `sport_ids` |  |  | `Y` | sportIds query parameter. |
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |
| `fields` | `fields` |  |  | `Y` | fields query parameter. |

### Returns {#mlb_high_low-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `total_splits` | Int64 | Total number of splits in the leaderboard. |
| `exemptions` | String | Serialized list of exemption codes or player IDs excluded from the high/low statistical split calculation. |
| `splits` | String | Splits. |
| `splits_tied_with_offset` | String | Players tied at the offset boundary. |
| `splits_tied_with_limit` | String | Players tied at the limit boundary. |
| `season` | String | Season year. |
| `combined_stats` | Boolean | Whether the stat combines multiple split sources. |
| `group_display_name` | String | Stat group display name. |
| `game_type_id` | String | Game type code (e.g., R for regular season). |
| `game_type_description` | String | Game type description. |
| `sort_stat_name` | String | Snake-case name of the sorted statistic (e.g. 'at_bats'). |
| `sort_stat_lookup_param` | String | API lookup parameter for the sorted statistic (e.g. 'atBats'). |
| `sort_stat_is_counting` | Boolean | Whether the sorted statistic is a counting stat. |
| `sort_stat_label` | String | Human-readable label of the sorted statistic (e.g. 'At bats'). |
| `sort_stat_stat_groups` | String | Serialized list of statistical group identifiers (e.g., hitting, pitching) used to filter this high/low query. |
| `sort_stat_org_types` | String | Serialized list of organization types (e.g., MLB, MiLB) in scope for this high/low stat sort. |
| `sort_stat_high_low_types` | String | Serialized list of high/low result type codes (e.g., high, low) applicable to this stat leader query. |
| `sort_stat_streak_levels` | String | Serialized list of streak level codes defining the streak lengths tracked in this high/low query. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#mlb_high_low-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#mlb_high_low-example}

```python
mlb_high_low(org_type='player', stat_group='hitting', sort_stat='homeRuns', season='2023')
```

## mlb_free_agents

View biographical information and stats for Free Agents.

**Endpoint URL:** `GET https://statsapi.mlb.com/api/v1/people/freeAgents`

**Valid URL:** [https://statsapi.mlb.com/api/v1/people/freeAgents?season=2023](https://statsapi.mlb.com/api/v1/people/freeAgents?season=2023)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  |  | `Y` | Season year (e.g. 2024). |
| `order` | `order` |  |  | `Y` | order query parameter. |
| `hydrate` | `hydrate` |  |  | `Y` | hydrate query parameter. |
| `fields` | `fields` |  |  | `Y` | fields query parameter. |

### Returns {#mlb_free_agents-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `notes` | String | Notes. |
| `date_declared` | String | Date the player declared free agency (YYYY-MM-DD). |
| `player_id` | Int64 | stats.ncaa.org player identifier. |
| `player_full_name` | String | Player full name. |
| `player_link` | String | API relative link to the player. |
| `original_team_id` | Int64 | Team id the player left. |
| `original_team_name` | String | Name of the team the player left. |
| `original_team_link` | String | API relative link to the original team. |
| `new_team_link` | String | API relative link to the new team. |
| `position_code` | String | Numeric scorekeeping position code. |
| `position_name` | String | Position name. |
| `position_type` | String | Position category (e.g. 'Pitcher', 'Infielder'). |
| `position_abbreviation` | String | Position abbreviation. |
| `date_signed` | String | Date the player signed a new contract (YYYY-MM-DD). |
| `new_team_id` | Int64 | Team id the player signed with. |
| `new_team_name` | String | Name of the team the player signed with. |
| `sort_order` | Int64 | Display sort order for the sport. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#mlb_free_agents-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#mlb_free_agents-example}

```python
mlb_free_agents(season='2023')
```

## mlb_jobs

View directory by jobType.

**Endpoint URL:** `GET https://statsapi.mlb.com/api/v1/jobs`

**Valid URL:** [https://statsapi.mlb.com/api/v1/jobs?jobType=UMPR](https://statsapi.mlb.com/api/v1/jobs?jobType=UMPR)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `jobType` | `job_type` |  |  | `Y` | jobType query parameter. |
| `sportId` | `sport_id` |  |  | `Y` | sportId query parameter. |
| `date` | `date` |  |  | `Y` | date query parameter. |
| `fields` | `fields` |  |  | `Y` | fields query parameter. |

### Returns {#mlb_jobs-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `jersey_number` | String | Jersey number worn (often blank for non-uniformed roles). |
| `job` | String | Job title (e.g. 'Umpire'). |
| `job_id` | String | Job code identifier. |
| `title` | String | Specific role title for the assignment. |
| `person_id` | Int64 | MLB player ID. |
| `person_full_name` | String | Player full name. |
| `person_link` | String | API relative link to the person. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#mlb_jobs-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#mlb_jobs-example}

```python
mlb_jobs(job_type='UMPR')
```

## mlb_datacasters

View datacasters directory.

**Endpoint URL:** `GET https://statsapi.mlb.com/api/v1/jobs/datacasters`

**Valid URL:** [https://statsapi.mlb.com/api/v1/jobs/datacasters](https://statsapi.mlb.com/api/v1/jobs/datacasters)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `sportId` | `sport_id` |  |  | `Y` | sportId query parameter. |
| `date` | `date` |  |  | `Y` | date query parameter. |
| `hydrate` | `hydrate` |  |  | `Y` | hydrate query parameter. |
| `fields` | `fields` |  |  | `Y` | fields query parameter. |

### Returns {#mlb_datacasters-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `jersey_number` | String | Jersey number worn (often blank for non-uniformed roles). |
| `job` | String | Job title (e.g. 'Umpire'). |
| `job_id` | String | Job code identifier. |
| `title` | String | Specific role title for the assignment. |
| `person_id` | Int64 | MLB player ID. |
| `person_full_name` | String | Player full name. |
| `person_link` | String | API relative link to the person. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#mlb_datacasters-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#mlb_datacasters-example}

```python
mlb_datacasters()
```

## mlb_official_scorers

View official scorer directory.

**Endpoint URL:** `GET https://statsapi.mlb.com/api/v1/jobs/officialScorers`

**Valid URL:** [https://statsapi.mlb.com/api/v1/jobs/officialScorers](https://statsapi.mlb.com/api/v1/jobs/officialScorers)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `sportId` | `sport_id` |  |  | `Y` | sportId query parameter. |
| `date` | `date` |  |  | `Y` | date query parameter. |
| `hydrate` | `hydrate` |  |  | `Y` | hydrate query parameter. |
| `fields` | `fields` |  |  | `Y` | fields query parameter. |

### Returns {#mlb_official_scorers-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `jersey_number` | String | Jersey number worn (often blank for non-uniformed roles). |
| `job` | String | Job title (e.g. 'Umpire'). |
| `job_id` | String | Job code identifier. |
| `title` | String | Specific role title for the assignment. |
| `person_id` | Int64 | MLB player ID. |
| `person_full_name` | String | Player full name. |
| `person_link` | String | API relative link to the person. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#mlb_official_scorers-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#mlb_official_scorers-example}

```python
mlb_official_scorers()
```

## mlb_umpire_games

Deprecated, removed in 0.4.0. Get umpires and associated game for umpireId.

**Endpoint URL:** `GET https://statsapi.mlb.com/api/v1/jobs/umpires/games/{umpire_id}`

**Valid URL:** [https://statsapi.mlb.com/api/v1/jobs/umpires/games/596809?season=2023](https://statsapi.mlb.com/api/v1/jobs/umpires/games/596809?season=2023)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `umpire_id` | `umpire_id` |  | `Y` |  | umpire_id path parameter. |
| `season` | `season` |  |  | `Y` | Season year (e.g. 2024). |
| `hydrate` | `hydrate` |  |  | `Y` | hydrate query parameter. |
| `fields` | `fields` |  |  | `Y` | fields query parameter. |

### Returns {#mlb_umpire_games-returns}

**`return_parsed=True`** (default) — the output of `parse_mlb_api_list`; pass `return_as_pandas=True` for a `pandas.DataFrame`.

No returns table is published for this endpoint: deprecated: statsapi.mlb.com answers 401 'Please Login' direct from a residential IP (2026-12-15); the wrapper warns (no replacement route).

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#mlb_umpire_games-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#mlb_umpire_games-example}

```python
mlb_umpire_games(umpire_id=596809, season='2023')
```

## mlb_seasons_all

View information for all seasons based on id.

**Endpoint URL:** `GET https://statsapi.mlb.com/api/v1/seasons/all`

**Valid URL:** [https://statsapi.mlb.com/api/v1/seasons/all?sportId=1](https://statsapi.mlb.com/api/v1/seasons/all?sportId=1)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `divisionId` | `division_id` |  |  | `Y` | divisionId query parameter. |
| `leagueId` | `league_id` |  |  | `Y` | leagueId query parameter. |
| `withGameTypeDates` | `with_game_type_dates` |  |  | `Y` | withGameTypeDates query parameter. |
| `sportId` | `sport_id` |  |  | `Y` | sportId query parameter. |
| `fields` | `fields` |  |  | `Y` | fields query parameter. |

### Returns {#mlb_seasons_all-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season_id` | String | stats.ncaa.org season identifier. |
| `has_wildcard` | Boolean | Whether the season has a wild card round. |
| `pre_season_start_date` | String | Pre-season start date. |
| `season_start_date` | String | Season start date. |
| `regular_season_start_date` | String | Regular season start date. |
| `regular_season_end_date` | String | Regular season end date. |
| `season_end_date` | String | Season end date. |
| `offseason_start_date` | String | Off-season start date. |
| `off_season_end_date` | String | Off-season end date. |
| `season_level_gameday_type` | String | Season-level Gameday data feed type. |
| `game_level_gameday_type` | String | Game-level Gameday data feed type. |
| `qualifier_plate_appearances` | Float64 | Plate appearances per team game to qualify. |
| `qualifier_outs_pitched` | Float64 | Outs pitched per team game to qualify. |
| `post_season_start_date` | String | Post-season start date. |
| `post_season_end_date` | String | Post-season end date. |
| `last_date1st_half` | String | Last date of the first half. |
| `all_star_date` | String | All-Star Game date. |
| `first_date2nd_half` | String | First date of the second half. |
| `pre_season_end_date` | String | Pre-season end date. |
| `spring_start_date` | String | Spring training start date. |
| `spring_end_date` | String | Spring training end date. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#mlb_seasons_all-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#mlb_seasons_all-example}

```python
mlb_seasons_all(sport_id=1)
```

## mlb_sport

View information for any given sportId.

**Endpoint URL:** `GET https://statsapi.mlb.com/api/v1/sports/{sport_id}`

**Valid URL:** [https://statsapi.mlb.com/api/v1/sports/1](https://statsapi.mlb.com/api/v1/sports/1)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `sport_id` | `sport_id` |  | `Y` |  | sport_id path parameter. |
| `fields` | `fields` |  |  | `Y` | fields query parameter. |

### Returns {#mlb_sport-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `id` | Int64 | Id. |
| `code` | String | Fielder detail type code. |
| `link` | String | API link to the game feed. |
| `name` | String | Display name. |
| `abbreviation` | String | Short abbreviation. |
| `sort_order` | Int64 | Display sort order for the sport. |
| `active_status` | Boolean | Whether the sport/level is active. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#mlb_sport-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#mlb_sport-example}

```python
mlb_sport(sport_id=1)
```

## mlb_stats_metrics

Deprecated, removed in 0.4.0. View Statcast stats.

**Endpoint URL:** `GET https://statsapi.mlb.com/api/v1/stats/metrics`

**Valid URL:** [https://statsapi.mlb.com/api/v1/stats/metrics](https://statsapi.mlb.com/api/v1/stats/metrics)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `stats` | `stats` |  |  | `Y` | stats query parameter. |
| `group` | `group` |  |  | `Y` | Conference or group id filter (e.g. an ESPN conference id). |
| `gameType` | `game_type` |  |  | `Y` | gameType query parameter. |
| `season` | `season` |  |  | `Y` | Season year (e.g. 2024). |
| `startDate` | `start_date` |  |  | `Y` | startDate query parameter. |
| `endDate` | `end_date` |  |  | `Y` | endDate query parameter. |
| `venueId` | `venue_id` |  |  | `Y` | venueId query parameter. |
| `minOccurrences` | `min_occurrences` |  |  | `Y` | minOccurrences query parameter. |
| `percentile` | `percentile` |  |  | `Y` | percentile query parameter. |
| `personId` | `person_id` |  |  | `Y` | personId query parameter. |
| `teamId` | `team_id` |  |  | `Y` | teamId query parameter. |
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |
| `offset` | `offset` |  |  | `Y` | offset query parameter. |
| `hydrate` | `hydrate` |  |  | `Y` | hydrate query parameter. |
| `fields` | `fields` |  |  | `Y` | fields query parameter. |

### Returns {#mlb_stats_metrics-returns}

**`return_parsed=True`** (default) — the output of `parse_mlb_api_list`; pass `return_as_pandas=True` for a `pandas.DataFrame`.

No returns table is published for this endpoint: deprecated: statsapi.mlb.com answers 401 'Please Login' direct from a residential IP (2026-12-15); the wrapper warns (no replacement route).

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#mlb_stats_metrics-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#mlb_stats_metrics-example}

```python
mlb_stats_metrics()
```
