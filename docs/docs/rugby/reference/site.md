---
title: Rugby union — ESPN site API (v2)
sidebar_label: ESPN site API (v2)
description: "Rugby union — ESPN site API (v2) — endpoint reference in sdv-py, the SportsDataverse Python package."
sidebar_position: 20
toc_max_heading_level: 2
---
# Rugby union — ESPN site API (v2)

`sportsdataverse.rugby` — 7 endpoints.

## espn_rugby_scoreboard

Scoreboard.

**Endpoint URL:** `GET https://site.api.espn.com/apis/site/v2/sports/rugby/180659/scoreboard`

**Valid URL:** [https://site.api.espn.com/apis/site/v2/sports/rugby/180659/scoreboard?dates=20260314&limit=500](https://site.api.espn.com/apis/site/v2/sports/rugby/180659/scoreboard?dates=20260314&limit=500)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `180659` (required; no default). ESPN's league number, as text: `180659` Six Nations, `271937` Champions Cup, `289262` Major League Rugby, `164205` Rugby World Cup, `242041` Super Rugby Pacific, `267979` Premiership, `270557` United Rugby Championship, `270559` Top 14, `244293` Rugby Championship. https://sports.core.api.espn.com/v2/sports/rugby/leagues lists all 25. |
| `dates` | `dates` |  |  | `Y` | One day (YYYYMMDD), a month (YYYYMM) or a season (YYYY). ESPN refuses a range of days with HTTP 400 (ValueError). |
| `week` | `week` |  |  | `Y` | Not a rugby filter: any week returns no matches. |
| `seasontype` | `season_type` |  |  | `Y` | Season phase: 1=preseason, 2=regular season, 3=postseason. |
| `groups` | `groups` |  |  | `Y` | Conference or group id filter (e.g. an ESPN conference id). |
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |

### Returns {#espn_rugby_scoreboard-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | ESPN event id. |
| `uid` | String | ESPN universal event identifier in the form s:sport~l:league~e:event (e.g., "s:20~l:23~e:401636892"). |
| `date` | String | Match start timestamp (ISO 8601, UTC). |
| `name` | String | Full event name (e.g. 'Team A at Team B'). |
| `short_name` | String | Abbreviated event name (e.g. 'TA @ TB'). |
| `season_year` | Int64 | Integer season year ESPN assigns the event (e.g. 2025 for the 2025-26 season). |
| `season_type` | Int64 | ESPN season-type id of the event's season: 1 preseason, 2 regular season, 3 postseason, 4 offseason for the US leagues; soccer competitions carry their own competition-specific ids (e.g. 13481). |
| `season_slug` | String | ESPN slug of the event's season type (e.g. 'regular-season', 'post-season'; soccer competitions use their own, such as 'final' or 'torneo-apertura'). |
| `status_type_id` | Int64 | ESPN status-type id for the game's state, stored as an integer (e.g., 3 for final). |
| `status_type_name` | String | ESPN status-type constant name (e.g., "STATUS_FINAL"). |
| `status_type_state` | String | Coarse game state: "pre" before the game starts, "in" while it is live, "post" once it is finished. |
| `status_type_completed` | Boolean | Whether the game has finished (TRUE once the status is final). |
| `status_type_description` | String | Short human-readable status label (e.g., "Final"). |
| `status_type_detail` | String | Full status text shown for the game (e.g., "Final"); while live it carries the clock and period. |
| `status_type_short_detail` | String | Abbreviated status text shown on the scoreboard (e.g., "Final"). |
| `status_clock` | Float64 | Game clock in seconds as ESPN reports it: time remaining in the period for clock sports, elapsed seconds for soccer (e.g. 5400.0 at full time); 0.0 once a game has ended. |
| `status_display_clock` | String | Game clock as ESPN displays it: minutes and seconds in most sports (e.g., "0:00"), seconds with a decimal late in a basketball period (e.g., "0.0"), or elapsed minutes with stoppage time in soccer (e.g., "90'+12'"). |
| `status_period` | Int64 | Current or final period number (quarter, half, inning or period, depending on the sport). |
| `neutral_site` | Boolean | Whether the match is played at a neutral venue. |
| `conference_competition` | Boolean | Whether the game is played between teams of the same conference. |
| `attendance` | Int64 | Reported attendance at the game, as an integer count of people (e.g., 45310). |
| `venue_id` | Int64 | ESPN identifier of the venue where the game is played. |
| `venue_full_name` | String | Full name of the stadium or venue (e.g., "Mountain America Stadium"). |
| `venue_city` | String | City where the venue is located (e.g., "Tempe"). |
| `venue_state` | String | State abbreviation of the venue's address (e.g., "AZ"). |
| `venue_indoor` | Boolean | Whether the venue is indoors (TRUE) or outdoors (FALSE). |
| `broadcast` | String | Every network name of the competition in feed order, deduped and ", "-joined (an entry with no names gives its market); "" when the game lists no broadcast. |
| `note` | String | Event note text from the competition (e.g. a series or game label such as 'World Series - Game 1', or a shootout result); an empty string when there is none. |
| `home_id` | Int64 | ESPN team id of the home team (e.g., 9). |
| `home_name` | String | Nickname of the home team without its location (e.g., "Sun Devils"). |
| `home_abbreviation` | String | Abbreviation of the home team (e.g., "ASU"). |
| `home_display_name` | String | Full display name of the home team, location plus nickname (e.g., "Arizona State Sun Devils"). |
| `home_location` | String | Location or school name of the home team (e.g., "Arizona State"). |
| `home_color` | String | Primary team color of the home team as a hex RGB string without the leading hash (e.g., "ffc627"). |
| `home_alternate_color` | String | Alternate team color of the home team as a hex RGB string without the leading hash (e.g., "8c1d40"). |
| `home_logo` | String | URL of the home team's logo image (e.g., "https://a.espncdn.com/i/teamlogos/ncaa/500/9.png"). |
| `home_score` | String | Home team's score. For cricket, the innings string (e.g. '161/5 (18/20 ov, target 156)'). |
| `home_winner` | Boolean | Whether the home team won the game; TRUE for the winner. |
| `home_rank` | String | Home team's current curated ranking (e.g., AP/CFP poll position); ESPN uses 99 for unranked teams. |
| `away_id` | Int64 | ESPN team id of the away team. |
| `away_name` | String | Nickname of the away team without its location (e.g., "Utes"). |
| `away_abbreviation` | String | Abbreviation of the away team (e.g., "UTAH"). |
| `away_display_name` | String | Full display name of the away team, location plus nickname (e.g., "Utah Utes"). |
| `away_location` | String | Location or school name of the away team (e.g., "Utah"). |
| `away_color` | String | Primary team color of the away team as a hex RGB string without the leading hash. |
| `away_alternate_color` | String | Alternate team color of the away team as a hex RGB string without the leading hash. |
| `away_logo` | String | URL of the away team's logo image. |
| `away_score` | String | Away team's score. For cricket, the innings string. |
| `away_winner` | Boolean | Whether the away team won the game; TRUE for the winner. |
| `away_rank` | String | Away team's current curated ranking (e.g., AP/CFP poll position); ESPN uses 99 for unranked teams. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_rugby_scoreboard-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_rugby_scoreboard-example}

```python
espn_rugby_scoreboard(league='180659', dates='20260314')
```

## espn_rugby_summary

Summary.

**Endpoint URL:** `GET https://site.api.espn.com/apis/site/v2/sports/rugby/180659/summary`

**Valid URL:** [https://site.api.espn.com/apis/site/v2/sports/rugby/180659/summary?event=602514](https://site.api.espn.com/apis/site/v2/sports/rugby/180659/summary?event=602514)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `180659` (required; no default). ESPN's league number, as text: `180659` Six Nations, `271937` Champions Cup, `289262` Major League Rugby, `164205` Rugby World Cup, `242041` Super Rugby Pacific, `267979` Premiership, `270557` United Rugby Championship, `270559` Top 14, `244293` Rugby Championship. https://sports.core.api.espn.com/v2/sports/rugby/leagues lists all 25. |
| `event` | `event_id` |  |  | `Y` | event query parameter. |

### Returns {#espn_rugby_summary-returns}

**`return_parsed=True`** (default) — a dict of `polars.DataFrame`s keyed by summary section (one table per documented key below); pass `return_as_pandas=True` for a dict of `pandas.DataFrame`s (same keys).

**boxscore_player**

| col_name | type | description |
|---|---|---|
| `team_id` | Int64 | Team id. |
| `team_abbreviation` | String | Team abbreviation. |
| `team_display_name` | String | Team display name. |
| `team_location` | String | Team location. |
| `athlete_id` | Int64 | Athlete id. |
| `athlete_display_name` | String | Athlete display name. |
| `athlete_short_name` | String | Athlete short name. |
| `athlete_jersey` | String | Athlete jersey. |
| `athlete_position` | String | Athlete position. |
| `starter` | Boolean | Starter. |
| `active` | Boolean | Active. |
| `did_not_play` | Boolean | Did not play. |
| `ejected` | Boolean | Ejected. |
| `reason` | String | Reason. |
| `minutes` | String | Minutes. |
| `points` | String | Points. |
| `field_goals_made_field_goals_attempted` | String | Field goals made field goals attempted. |
| `three_point_field_goals_made_three_point_field_goals_attempted` | String | Three point field goals made three point field goals attempted. |
| `free_throws_made_free_throws_attempted` | String | Free throws made free throws attempted. |
| `rebounds` | String | Rebounds. |
| `assists` | String | Assists. |
| `turnovers` | String | Turnovers. |
| `steals` | String | Steals. |
| `blocks` | String | Blocks. |
| `offensive_rebounds` | String | Offensive rebounds. |
| `defensive_rebounds` | String | Defensive rebounds. |
| `fouls` | String | Fouls. |
| `plus_minus` | String | Plus minus. |

**boxscore_team**

| col_name | type | description |
|---|---|---|
| `team_id` | Int64 | Team id. |
| `team_abbreviation` | String | Team abbreviation. |
| `team_display_name` | String | Team display name. |
| `home_away` | String | Home away. |
| `display_order` | Int64 | Display order. |
| `stat_name` | String | Stat name. |
| `stat_label` | String | Stat label. |
| `stat_display_value` | String | Stat display value. |
| `stat_value` | String | Stat value. |

**plays**

| col_name | type | description |
|---|---|---|
| `id` | Int64 | Id. |
| `sequence_number` | String | Sequence number. |
| `text` | String | Text. |
| `away_score` | Int64 | Away score. |
| `home_score` | Int64 | Home score. |
| `scoring_play` | Boolean | Scoring play. |
| `score_value` | Int64 | Score value. |
| `participants` | String | Participants. |
| `wallclock` | String | Wallclock. |
| `shooting_play` | Boolean | Shooting play. |
| `points_attempted` | Int64 | Points attempted. |
| `short_description` | String | Short description. |
| `type_id` | Int64 | Type id. |
| `type_text` | String | Type text. |
| `period_number` | Int64 | Period number. |
| `period_display_value` | String | Period display value. |
| `clock_display_value` | String | Clock display value. |
| `team_id` | Int64 | Team id. |
| `coordinate_x` | Int64 | Coordinate x. |
| `coordinate_y` | Int64 | Coordinate y. |

**winprobability**

| col_name | type | description |
|---|---|---|
| `home_win_percentage` | Float64 | Home win percentage. |
| `tie_percentage` | Float64 | Tie percentage. |
| `play_id` | Int64 | Play id. |

**leaders**

| col_name | type | description |
|---|---|---|
| `team_id` | Int64 | Team id. |
| `team_abbreviation` | String | Team abbreviation. |
| `category_name` | String | Category name. |
| `category_display_name` | String | Category display name. |
| `athlete_id` | Int64 | Athlete id. |
| `athlete_display_name` | String | Athlete display name. |
| `athlete_position` | String | Athlete position. |
| `value` | Float64 | Value. |
| `display_value` | String | Display value. |
| `main_stat` | String | Main stat. |
| `summary` | String | Summary. |

**game_info**

| col_name | type | description |
|---|---|---|
| `attendance` | Int64 | Attendance. |
| `venue_id` | Int64 | Venue id. |
| `venue_guid` | String | Venue guid. |
| `venue_full_name` | String | Venue full name. |
| `venue_short_name` | String | Venue short name. |
| `venue_address_city` | String | Venue address city. |
| `venue_address_state` | String | Venue address state. |
| `venue_grass` | Boolean | Venue grass. |

**officials**

| col_name | type | description |
|---|---|---|
| `full_name` | String | Full name. |
| `display_name` | String | Display name. |
| `order` | Int64 | Order. |
| `position_name` | String | Position name. |
| `position_display_name` | String | Position display name. |
| `position_id` | Int64 | Position id. |

**header**

| col_name | type | description |
|---|---|---|
| `id` | Int64 | Id. |
| `uid` | String | Uid. |
| `time_valid` | Boolean | Time valid. |
| `competitions` | String | Competitions. |
| `links` | String | Links. |
| `season_year` | Int64 | Season year. |
| `season_current` | Boolean | Season current. |
| `season_type` | Int64 | Season type. |
| `league_id` | Int64 | League id. |
| `league_uid` | String | League uid. |
| `league_name` | String | League name. |
| `league_abbreviation` | String | League abbreviation. |
| `league_slug` | String | League slug. |
| `league_is_tournament` | Boolean | League is tournament. |
| `league_links` | String | League links. |
| `league_logos` | String | League logos. |

**season_series**

| col_name | type | description |
|---|---|---|
| `type` | String | Type. |
| `title` | String | Title. |
| `description` | String | Description. |
| `summary` | String | Summary. |
| `completed` | Boolean | Completed. |
| `total_competitions` | Int64 | Total competitions. |
| `series_label` | String | Series label. |
| `series_score` | String | Series score. |
| `short_summary` | String | Short summary. |
| `events` | String | Events. |

**standings**

| col_name | type | description |
|---|---|---|
| `group_header` | String | Group header. |
| `conference_header` | String | Conference header. |
| `division_header` | String | Division header. |
| `team_id` | Int64 | Team id. |
| `team_uid` | String | Team uid. |
| `team_location` | String | Team location. |
| `games_behind` | String | Games behind. |
| `losses` | String | Losses. |
| `streak` | String | Streak. |
| `win_percent` | String | Win percent. |
| `wins` | String | Wins. |

**format**

| col_name | type | description |
|---|---|---|
| `regulation_periods` | Int64 | Regulation periods. |
| `regulation_display_name` | String | Regulation display name. |
| `regulation_slug` | String | Regulation slug. |
| `regulation_clock` | Float64 | Regulation clock. |
| `overtime_display_name` | String | Overtime display name. |
| `overtime_slug` | String | Overtime slug. |
| `overtime_clock` | Float64 | Overtime clock. |

**article**

| col_name | type | description |
|---|---|---|
| `id` | Int64 | Id. |
| `now_id` | String | Now id. |
| `content_key` | String | Content key. |
| `data_source_identifier` | String | Data source identifier. |
| `publishedkey` | String | Publishedkey. |
| `type` | String | Type. |
| `game_id` | Int64 | Game id. |
| `headline` | String | Headline. |
| `description` | String | Description. |
| `link_text` | String | Link text. |
| `categorized` | String | Categorized. |
| `originally_posted` | String | Originally posted. |
| `last_modified` | String | Last modified. |
| `published` | String | Published. |
| `section` | String | Section. |
| `source` | String | Source. |
| `images` | String | Images. |
| `video` | String | Video. |
| `categories` | String | Categories. |
| `keywords` | String | Keywords. |
| `story` | String | Story. |
| `premium` | Boolean | Premium. |
| `is_live_blog` | Boolean | Is live blog. |
| `allow_comments` | Boolean | Allow comments. |
| `allow_search` | Boolean | Allow search. |
| `allow_content_reactions` | Boolean | Allow content reactions. |
| `links_web_href` | String | Links web href. |
| `links_mobile_href` | String | Links mobile href. |
| `links_api_self_href` | String | Links api self href. |
| `links_app_sportscenter_href` | String | Links app sportscenter href. |

**injuries**

| col_name | type | description |
|---|---|---|
| `injuries` | String | Injuries. |
| `team_id` | Int64 | Team id. |
| `team_uid` | String | Team uid. |
| `team_display_name` | String | Team display name. |
| `team_abbreviation` | String | Team abbreviation. |
| `team_links` | String | Team links. |
| `team_logo` | String | Team logo. |
| `team_logos` | String | Team logos. |

**news**

| col_name | type | description |
|---|---|---|
| `id` | Int64 | Id. |
| `now_id` | String | Now id. |
| `content_key` | String | Content key. |
| `data_source_identifier` | String | Data source identifier. |
| `type` | String | Type. |
| `headline` | String | Headline. |
| `description` | String | Description. |
| `last_modified` | String | Last modified. |
| `published` | String | Published. |
| `images` | String | Images. |
| `categories` | String | Categories. |
| `premium` | Boolean | Premium. |
| `byline` | String | Byline. |
| `links_web_href` | String | Links web href. |
| `links_mobile_href` | String | Links mobile href. |
| `links_api_self_href` | String | Links api self href. |
| `links_app_sportscenter_href` | String | Links app sportscenter href. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_rugby_summary-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_rugby_summary-example}

```python
espn_rugby_summary(league='180659', event_id='602514')
```

## espn_rugby_news

News.

**Endpoint URL:** `GET https://site.api.espn.com/apis/site/v2/sports/rugby/180659/news`

**Valid URL:** [https://site.api.espn.com/apis/site/v2/sports/rugby/180659/news?limit=50](https://site.api.espn.com/apis/site/v2/sports/rugby/180659/news?limit=50)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `180659` (required; no default). ESPN's league number, as text: `180659` Six Nations, `271937` Champions Cup, `289262` Major League Rugby, `164205` Rugby World Cup, `242041` Super Rugby Pacific, `267979` Premiership, `270557` United Rugby Championship, `270559` Top 14, `244293` Rugby Championship. https://sports.core.api.espn.com/v2/sports/rugby/leagues lists all 25. |
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |
| `team` | `team` |  |  | `Y` | ESPN team id; only that team's articles. Omitted, the whole league's feed. |

### Returns {#espn_rugby_news-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `id` | Int64 | ESPN numeric identifier for the article. |
| `now_id` | String | ESPN 'now' feed id. |
| `content_key` | String | Internal content key. |
| `data_source_identifier` | String | Source-system identifier. |
| `headline` | String | Article headline. |
| `description` | String | Article summary/description. |
| `images` | String | Article images (list, stringified). |
| `links_api_self_href` | String | ESPN API canonical self-link for the article resource. |
| `links_app_sportscenter_href` | String | SportsCenter app deep link. |
| `links_mobile_href` | String | Mobile article URL. |
| `links_web_href` | String | Web article URL. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_rugby_news-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_rugby_news-example}

```python
espn_rugby_news(league='180659')
```

## espn_rugby_conferences

Conferences.

**Endpoint URL:** `GET https://site.api.espn.com/apis/site/v2/sports/rugby/180659/groups`

**Valid URL:** [https://site.api.espn.com/apis/site/v2/sports/rugby/180659/groups](https://site.api.espn.com/apis/site/v2/sports/rugby/180659/groups)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `180659` (required; no default). ESPN's league number, as text: `180659` Six Nations, `271937` Champions Cup, `289262` Major League Rugby, `164205` Rugby World Cup, `242041` Super Rugby Pacific, `267979` Premiership, `270557` United Rugby Championship, `270559` Top 14, `244293` Rugby Championship. https://sports.core.api.espn.com/v2/sports/rugby/leagues lists all 25. |

### Returns {#espn_rugby_conferences-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `group_id` | Int64 |  |
| `name` | String | Name of the conference or division group. |
| `abbreviation` | String | Short abbreviation of the conference or division group. |
| `short_name` | String | ESPN's short name for the conference or division. |
| `is_conference` | Boolean | True when the group is a conference, false when it is a division within one. |
| `parent_group_id` | Int64 |  |
| `depth` | Int64 | Level of the group in the conference hierarchy, with 0 for a top-level conference and 1 for a division beneath it. |
| `children_count` | Int64 | Number of groups directly beneath this one in the hierarchy, with 0 when there are none. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_rugby_conferences-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_rugby_conferences-example}

```python
espn_rugby_conferences(league='180659')
```

## espn_rugby_teams_site

Teams site.

**Endpoint URL:** `GET https://site.api.espn.com/apis/site/v2/sports/rugby/180659/teams`

**Valid URL:** [https://site.api.espn.com/apis/site/v2/sports/rugby/180659/teams?limit=1000](https://site.api.espn.com/apis/site/v2/sports/rugby/180659/teams?limit=1000)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `180659` (required; no default). ESPN's league number, as text: `180659` Six Nations, `271937` Champions Cup, `289262` Major League Rugby, `164205` Rugby World Cup, `242041` Super Rugby Pacific, `267979` Premiership, `270557` United Rugby Championship, `270559` Top 14, `244293` Rugby Championship. https://sports.core.api.espn.com/v2/sports/rugby/leagues lists all 25. |
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |

### Returns {#espn_rugby_teams_site-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `team_abbreviation` | String | Team abbreviation. |
| `team_color` | String | Main team color, as a hex code without the #. |
| `team_display_name` | String | Team name as ESPN shows it. |
| `team_id` | Int64 | ESPN numeric identifier for the team. |
| `team_is_active` | Boolean | True while ESPN lists the team as active. |
| `team_is_all_star` | Boolean | ESPN's flag for an all-star team. |
| `team_logos` | String | JSON-encoded list of the team's logo images. |
| `team_name` | String | Name of the team as ESPN lists it. |
| `team_short_display_name` | String | Team name shortened for narrow tables. |
| `team_slug` | String | URL slug of the team. |
| `team_uid` | String | ESPN uid of the team. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_rugby_teams_site-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_rugby_teams_site-example}

```python
espn_rugby_teams_site(league='180659')
```

### See Also {#espn_rugby_teams_site-see-also}

- [`espn_rugby_teams_core`](core/other.md#espn_rugby_teams_core) — the Core v2 index of team `$ref` pointers.


## espn_rugby_team

Team.

**Endpoint URL:** `GET https://site.api.espn.com/apis/site/v2/sports/rugby/180659/teams/{team_id}`

**Valid URL:** [https://site.api.espn.com/apis/site/v2/sports/rugby/180659/teams/3](https://site.api.espn.com/apis/site/v2/sports/rugby/180659/teams/3)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `180659` (required; no default). ESPN's league number, as text: `180659` Six Nations, `271937` Champions Cup, `289262` Major League Rugby, `164205` Rugby World Cup, `242041` Super Rugby Pacific, `267979` Premiership, `270557` United Rugby Championship, `270559` Top 14, `244293` Rugby Championship. https://sports.core.api.espn.com/v2/sports/rugby/leagues lists all 25. |
| `team_id` | `team_id` |  | `Y` |  | team_id path parameter. |

### Returns {#espn_rugby_team-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `team_abbreviation` | String | Short uppercase team code used by ESPN (e.g., "CHI"). |
| `team_color` | String | Primary team color as a hex RGB string without the leading hash (e.g., "ce1141"). |
| `team_display_name` | String | Full team name including location and nickname (e.g., "Chicago Bulls"). |
| `team_id` | Int64 | ESPN numeric identifier of the team (e.g., 4). |
| `team_is_active` | Boolean | Whether the team is currently active in the league. |
| `team_links` | String | JSON-encoded list of ESPN web links for the team (e.g., clubhouse), each with href, rel, text and language. |
| `team_logos` | String | JSON-encoded list of team logo image nodes, each with href, width, height, rel and last-updated timestamp. |
| `team_name` | String | Team nickname without the location. |
| `team_short_display_name` | String | Shortened team display name, typically the nickname (e.g., "Bulls"). |
| `team_slug` | String | Lowercase hyphenated URL slug for the team (e.g., "chicago-bulls"). |
| `team_standing_summary` | String | Text summary of the team's current standing, such as its rank within its division or conference. |
| `team_uid` | String | ESPN universal identifier string for the team, composed of sport, league and team ids (e.g., "s:40~l:46~t:4"). |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_rugby_team-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_rugby_team-example}

```python
espn_rugby_team(league='180659', team_id='3')
```

### See Also {#espn_rugby_team-see-also}

- [`espn_rugby_team_core`](core/other.md#espn_rugby_team_core) — the same team from Core v2.


## espn_rugby_standings

Standings.

**Endpoint URL:** `GET https://site.api.espn.com/apis/v2/sports/rugby/180659/standings`

**Valid URL:** [https://site.api.espn.com/apis/v2/sports/rugby/180659/standings](https://site.api.espn.com/apis/v2/sports/rugby/180659/standings)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `180659` (required; no default). ESPN's league number, as text: `180659` Six Nations, `271937` Champions Cup, `289262` Major League Rugby, `164205` Rugby World Cup, `242041` Super Rugby Pacific, `267979` Premiership, `270557` United Rugby Championship, `270559` Top 14, `244293` Rugby Championship. https://sports.core.api.espn.com/v2/sports/rugby/leagues lists all 25. |
| `season` | `season` |  |  | `Y` | Season year (e.g. 2024). |
| `group` | `group` |  |  | `Y` | Conference or group id filter (e.g. an ESPN conference id). |
| `type` | `standings_type` |  |  | `Y` | Standings variant (e.g. 'by-division' or 'by-conference'). |

### Returns {#espn_rugby_standings-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `group_name` | String | Table the team is in (e.g. "Six Nations"). |
| `group_abbreviation` | String | Table abbreviation. |
| `team_id` | Int64 | ESPN numeric identifier for the team. |
| `team_name` | String | Name of the team as ESPN lists it. |
| `team_abbreviation` | String | Team abbreviation. |
| `team_display_name` | String | Team name as ESPN shows it. |
| `team_location` | String | Team location; null when ESPN sends none. |
| `team_logo` | String | URL of the team logo; null when ESPN sends none. |
| `ot_losses` | Float64 | Number of games the team has lost in overtime, as published in the standings stats. |
| `ot_wins` | Float64 | Number of games the team has won in overtime, as published in the standings stats. |
| `avg_points_against` | Float64 | Average points conceded per game; 0 when ESPN does not fill it. |
| `avg_points_for` | Float64 | Average points scored per game; 0 when ESPN does not fill it. |
| `differential` | Float64 | Average margin per game; 0 when ESPN does not fill it. |
| `division_win_percent` | Float64 | Share of division games won, 0 to 1; 0 when ESPN does not fill it. |
| `games_behind` | Float64 | Games behind the leader. |
| `games_played` | Float64 | Matches played. |
| `league_win_percent` | Float64 | Share of conference or league games won, 0 to 1. |
| `games_lost` | Float64 | Matches the team has lost this season. |
| `playoff_seed` | Float64 | Place in the table. |
| `points_difference` | Float64 | Points scored minus points conceded. |
| `points` | Float64 | Competition points. |
| `points_against` | Float64 | Goals conceded. |
| `points_for` | Float64 | Goals (or runs) scored by the team. |
| `streak` | Float64 | Current run: wins in a row, negative for losses. |
| `games_drawn` | Float64 | Matches the team has drawn this season. |
| `win_percent` | Float64 | Share of games won, 0 to 1. |
| `games_won` | Float64 | Matches the team has won this season. |
| `bonus_points` | Float64 | Table points earned as bonuses on top of the results. |
| `games_bye` | Float64 | Rounds in which the team had a bye. |
| `bonus_points_losing` | Float64 | Bonus points for losing by a small margin. |
| `rank` | Float64 | Position within the group/table. |
| `tries_against` | Float64 | Tries conceded. |
| `bonus_points_try` | Float64 | Bonus points for scoring enough tries. |
| `tries_difference` | Float64 | Tries scored minus tries conceded. |
| `tries_for` | Float64 | Tries the team has scored this season. |
| `overall` | String | Overall record summary as published by ESPN. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_rugby_standings-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_rugby_standings-example}

```python
espn_rugby_standings(league='180659')
```
