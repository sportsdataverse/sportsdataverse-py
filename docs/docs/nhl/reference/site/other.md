---
title: "NHL — ESPN site API (v2) — Other"
sidebar_label: "Other"
sidebar_position: 2
description: "NHL — ESPN site API (v2) — Other — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# NHL — ESPN site API (v2) — Other

## espn_nhl_scoreboard

Scoreboard.

**Endpoint URL:** `GET https://site.api.espn.com/apis/site/v2/sports/hockey/nhl/scoreboard`

**Valid URL:** [https://site.api.espn.com/apis/site/v2/sports/hockey/nhl/scoreboard?dates=20240115&limit=500](https://site.api.espn.com/apis/site/v2/sports/hockey/nhl/scoreboard?dates=20240115&limit=500)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `dates` | `dates` |  |  | `Y` | One day (YYYYMMDD) or one calendar year (YYYY). A range (YYYYMMDD-YYYYMMDD) is rejected with HTTP 400; request each day, or use the Core v2 ``events`` wrapper. |
| `week` | `week` |  |  | `Y` | Week number within the season. |
| `seasontype` | `season_type` |  |  | `Y` | Season phase: 1=preseason, 2=regular season, 3=postseason. |
| `groups` | `groups` |  |  | `Y` | Conference or group id filter (e.g. an ESPN conference id). |
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |

### Returns {#espn_nhl_scoreboard-returns}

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
| `conference_competition` | String | Whether the game is played between teams of the same conference. |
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
| `home_rank` | Int64 | Home team's current curated ranking (e.g., AP/CFP poll position); ESPN uses 99 for unranked teams. |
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
| `away_rank` | Int64 | Away team's current curated ranking (e.g., AP/CFP poll position); ESPN uses 99 for unranked teams. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_nhl_scoreboard-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_nhl_scoreboard-example}

```python
espn_nhl_scoreboard(dates='20240115')
```

## espn_nhl_summary

Summary.

**Endpoint URL:** `GET https://site.api.espn.com/apis/site/v2/sports/hockey/nhl/summary`

**Valid URL:** [https://site.api.espn.com/apis/site/v2/sports/hockey/nhl/summary](https://site.api.espn.com/apis/site/v2/sports/hockey/nhl/summary)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `event` | `event_id` |  |  | `Y` | event query parameter. |

### Returns {#espn_nhl_summary-returns}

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
| `starter` | String | Starter. |
| `active` | String | Active. |
| `did_not_play` | String | Did not play. |
| `ejected` | String | Ejected. |
| `reason` | String | Reason. |
| `blocked_shots` | String | Blocked shots. |
| `hits` | String | Hits. |
| `takeaways` | String | Takeaways. |
| `plus_minus` | String | Plus minus. |
| `time_on_ice` | String | Time on ice in seconds. |
| `power_play_time_on_ice` | String | Total time the player spent on the ice during power-play situations in the game. |
| `short_handed_time_on_ice` | String | Total time the player spent on the ice while the team was at a numerical disadvantage (shorthanded) in the game. |
| `even_strength_time_on_ice` | String | Total time the player spent on the ice during even-strength situations in the game. |
| `shifts` | String | Number of shifts. |
| `goals` | String | Goals scored. |
| `ytd_goals` | String | Year-to-date goal total for the player entering or through this game. |
| `assists` | String | Assists. |
| `shots_total` | String | Shots on goal. |
| `shots_missed` | String | Number of shots taken by the player that did not result in a goal or save attempt in the game. |
| `shootout_goals` | String | Shootout goals. |
| `faceoffs_won` | String | Faceoffs won in the season. |
| `faceoffs_lost` | String | Faceoffs lost in the season. |
| `faceoff_percent` | String | Faceoff win percentage. |
| `giveaways` | String | Giveaways. |
| `penalties` | String | Penalty count. |
| `penalty_minutes` | String | Penalty minutes. |
| `goals_against` | String | Goals against. |
| `shots_against` | String | Shots faced. |
| `shootout_saves` | String | Shootout saves made. |
| `shootout_shots_against` | String | Number of shootout attempts faced by the goaltender in the game's shootout. |
| `saves` | String | Saves made. |
| `save_pct` | String | Save percentage. |
| `even_strength_saves` | String | Number of saves made by the goaltender during even-strength play in the game. |
| `power_play_saves` | String | Number of saves made by the goaltender during power-play situations in the game. |
| `short_handed_saves` | String | Number of saves made by the goaltender while the team was shorthanded in the game. |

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
| `modified` | String | UTC timestamp of the play record's last modification (e.g., "2025-01-21T04:28Z"). |
| `wallclock` | String | Wallclock. |
| `shooting_play` | Boolean | Shooting play. |
| `type_id` | Int64 | Type id. |
| `type_text` | String | Type text. |
| `type_abbreviation` | String | Play type abbreviation. |
| `period_number` | Int64 | Period number. |
| `period_display_value` | String | Period display value. |
| `clock_display_value` | String | Clock display value. |
| `participants` | String | Participants. |
| `team_id` | Int64 | Team id. |
| `strength_id` | Int64 | Strength situation id (e.g. even strength, PP, SH). |
| `strength_text` | String | Strength situation (e.g. "Even Strength", "Power Play"). |
| `strength_abbreviation` | String | Abbreviated label for the strength-of-play situation at the time of the scoring event (e.g., even strength, power play). |
| `coordinate_x` | Float64 | Coordinate x. |
| `coordinate_y` | Float64 | Coordinate y. |
| `shot_info_id` | Int64 | Shot type identifier. |
| `shot_info_text` | String | Shot type text (e.g. "Wrist Shot"). |
| `shot_info_abbreviation` | String | Abbreviated description of the shot type associated with a scoring event in the box score. |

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
| `venue_address_city` | String | Venue address city. |
| `venue_address_state` | String | Venue address state. |
| `venue_address_country` | String | Country of the venue where the game was played. |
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
| `game_note` | String | Optional editorial note or context annotation attached to the game in the header. |
| `standings` | String | Condensed standings reference or link included in the game header for the relevant league. |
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
| `round` | String | Shootout round number. |

**standings**

| col_name | type | description |
|---|---|---|
| `group_header` | String | Group header. |
| `conference_header` | String | Conference header. |
| `division_header` | String | Division header. |
| `team_id` | Int64 | Team id. |
| `team_uid` | String | Team uid. |
| `team_location` | String | Team location. |
| `ot_losses` | String | Overtime losses. |
| `losses` | String | Losses. |
| `points` | String | Points. |
| `wins` | String | Wins. |

**broadcasts**

| col_name | type | description |
|---|---|---|
| `station` | String | Broadcast station or feed as the payload names it: a network or streaming name for most feeds (e.g., "ESPN+"), a numeric feed id for some radio feeds. |
| `lang` | String | Language code of the broadcast (e.g., "en"). |
| `region` | String | Broadcast region (e.g. "us"). |
| `is_national` | Boolean | Boolean flag indicating whether the broadcast is a nationally distributed feed. |
| `type_id` | Int64 | Type id. |
| `type_short_name` | String | Short label for the broadcast medium (e.g., "TV", "Radio"). |
| `type_long_name` | String | Full label for the broadcast medium (e.g., "Radio"). |
| `type_slug` | String | URL-style slug for the broadcast medium (e.g., "radio"). |
| `market_id` | Int64 | Market identifier. |
| `market_type` | String | Market type. |
| `media_call_letters` | String | Call letters of the broadcast outlet (e.g., "ERADM"). |
| `media_name` | String | Name of the broadcast outlet or network (e.g., "ESPN Radio"). |
| `media_short_name` | String | Short name of the broadcast outlet or network (e.g., "ESPN"). |

**format**

| col_name | type | description |
|---|---|---|
| `regulation_periods` | Int64 | Regulation periods. |
| `regulation_display_name` | String | Regulation display name. |
| `regulation_slug` | String | Regulation slug. |
| `regulation_clock` | Float64 | Regulation clock. |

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

### Raises {#espn_nhl_summary-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_nhl_summary-example}

```python
espn_nhl_summary()
```

## espn_nhl_calendar

Calendar.

**Endpoint URL:** `GET https://site.api.espn.com/apis/site/v2/sports/hockey/nhl/calendar`

**Valid URL:** [https://site.api.espn.com/apis/site/v2/sports/hockey/nhl/calendar](https://site.api.espn.com/apis/site/v2/sports/hockey/nhl/calendar)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|

### Returns {#espn_nhl_calendar-returns}

**`return_parsed=True`** (default) — the output of `parse_items`; pass `return_as_pandas=True` for a `pandas.DataFrame`.

No returns table is published for this endpoint: no capture: 404 in nba, nfl, mlb, nhl, wnba, cfb, mbb, wbb with the documented example arguments (2026-10-07).

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_nhl_calendar-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_nhl_calendar-example}

```python
espn_nhl_calendar()
```

## espn_nhl_news

News.

**Endpoint URL:** `GET https://site.api.espn.com/apis/site/v2/sports/hockey/nhl/news`

**Valid URL:** [https://site.api.espn.com/apis/site/v2/sports/hockey/nhl/news?limit=50](https://site.api.espn.com/apis/site/v2/sports/hockey/nhl/news?limit=50)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |
| `team` | `team` |  |  | `Y` | ESPN team id; only that team's articles. Omitted, the whole league's feed. |

### Returns {#espn_nhl_news-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `id` | Int64 | ESPN numeric identifier for the article. |
| `now_id` | String | ESPN 'now' feed id. |
| `content_key` | String | Internal content key. |
| `data_source_identifier` | String | Source-system identifier. |
| `type` | String | Article type (Story, Media, HeadlineNews, etc.). |
| `headline` | String | Article headline. |
| `description` | String | Article summary/description. |
| `last_modified` | String | Last-modified timestamp (ISO 8601). |
| `published` | String | Publish timestamp (ISO 8601). |
| `images` | String | Article images (list, stringified). |
| `categories` | String | Article categories (list, stringified). |
| `premium` | Boolean | Whether the article is premium/paywalled. |
| `links_web_href` | String | Web article URL. |
| `links_mobile_href` | String | Mobile article URL. |
| `links_api_self_href` | String | ESPN API canonical self-link for the article resource. |
| `links_app_sportscenter_href` | String | SportsCenter app deep link. |
| `byline` | String | Author byline string as published by ESPN. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_nhl_news-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_nhl_news-example}

```python
espn_nhl_news()
```

## espn_nhl_injuries

Injuries.

**Endpoint URL:** `GET https://site.api.espn.com/apis/site/v2/sports/hockey/nhl/injuries`

**Valid URL:** [https://site.api.espn.com/apis/site/v2/sports/hockey/nhl/injuries](https://site.api.espn.com/apis/site/v2/sports/hockey/nhl/injuries)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|

### Returns {#espn_nhl_injuries-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `id` | Int64 | ESPN numeric identifier for the team. |
| `display_name` | String | Team's full display name as shown on ESPN (e.g., "Atlanta Hawks"); each row is one team. |
| `injuries` | String | Injury entries for the team's athletes (list of dicts, stringified): each names the athlete and carries status, type, details, dates and ESPN's comments. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_nhl_injuries-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_nhl_injuries-example}

```python
espn_nhl_injuries()
```

### See Also {#espn_nhl_injuries-see-also}

- [`espn_nhl_player_injuries`](../core/player.md#espn_nhl_player_injuries) — one player's current injury report (Core v2).

## espn_nhl_transactions

Transactions.

**Endpoint URL:** `GET https://site.api.espn.com/apis/site/v2/sports/hockey/nhl/transactions`

**Valid URL:** [https://site.api.espn.com/apis/site/v2/sports/hockey/nhl/transactions?limit=500](https://site.api.espn.com/apis/site/v2/sports/hockey/nhl/transactions?limit=500)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |

### Returns {#espn_nhl_transactions-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `date` | String | Timestamp of the transaction in UTC ISO 8601 form (e.g., "2026-10-06T07:00Z"). |
| `description` | String | Text summary of the roster move, including the action, player position and player name (e.g., "Waived G Terrell Brown Jr."). |
| `team_abbreviation` | String | Short abbreviation of the team involved in the transaction (e.g., "UTAH"). |
| `team_alternate_color` | String | Secondary brand color of the team as a hex RGB string without the leading hash (e.g., "79a3dc"). |
| `team_color` | String | Primary brand color of the team as a hex RGB string without the leading hash (e.g., "4e008e"). |
| `team_display_name` | String | Full display name of the team involved in the transaction, including location and nickname (e.g., "Utah Jazz"). |
| `team_id` | Int64 | ESPN numeric identifier of the team involved in the transaction (e.g., 26). |
| `team_links` | String | JSON-encoded list of ESPN web link nodes for the team, such as its clubhouse page, each with href, text, language and rel. |
| `team_location` | String | Location portion of the team's name, usually the city or state (e.g., "Utah"). |
| `team_logos` | String | JSON-encoded list of logo image nodes for the team, each with href, width, height, rel and last-updated timestamp. |
| `team_name` | String | Nickname of the team without the location (e.g., "Jazz"). |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_nhl_transactions-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_nhl_transactions-example}

```python
espn_nhl_transactions()
```

## espn_nhl_conferences

Conferences.

**Endpoint URL:** `GET https://site.api.espn.com/apis/site/v2/sports/hockey/nhl/groups`

**Valid URL:** [https://site.api.espn.com/apis/site/v2/sports/hockey/nhl/groups](https://site.api.espn.com/apis/site/v2/sports/hockey/nhl/groups)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|

### Returns {#espn_nhl_conferences-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `group_id` | Int64 | Group id (echoed from arg). |
| `name` | String | Name of the conference or division group. |
| `abbreviation` | String | Short abbreviation of the conference or division group. |
| `short_name` | String | Short game name. |
| `is_conference` | Boolean | Whether this group is a conference (vs. division). |
| `parent_group_id` | Int64 |  |
| `depth` | Int64 |  |
| `children_count` | Int64 |  |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_nhl_conferences-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_nhl_conferences-example}

```python
espn_nhl_conferences()
```

## espn_nhl_statistics_league

Statistics league.

**Endpoint URL:** `GET https://site.api.espn.com/apis/site/v2/sports/hockey/nhl/statistics`

**Valid URL:** [https://site.api.espn.com/apis/site/v2/sports/hockey/nhl/statistics](https://site.api.espn.com/apis/site/v2/sports/hockey/nhl/statistics)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|

### Returns {#espn_nhl_statistics_league-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season of the leaderboard (payload season.year; the NBA 2026-27 season is 2027). |
| `season_type` | Int64 | Season type of the leaderboard (payload season.type; 2 regular season, 3 postseason, 4 off season; soccer gives its competition-season id instead, e.g., 14308 for the 2026-27 Premier League). |
| `split_name` | String | Name of the stats split the leaderboard covers (e.g., "TOTAL", "Season"); null for soccer, which sends no split. |
| `category_name` | String | ESPN stat key of the leaderboard (e.g., "passingYards", "goals"). |
| `category_display_name` | String | Full name of the leaderboard (e.g., "Passing Yards"). |
| `category_short_display_name` | String | Short name of the leaderboard (e.g., "PYDS"). |
| `category_abbreviation` | String | Abbreviation of the leaderboard's stat (e.g., "YDS"). |
| `sort_order` | Int64 | Place of the leader in the category's list, from 1 (up to 50 a category); a position, not a rank, so tied values still count up. |
| `athlete_id` | Int64 | ESPN athlete id of the leader. |
| `athlete_display_name` | String | Full name of the leader (e.g., "Lamar Jackson"). |
| `athlete_short_name` | String | Short name of the leader (e.g., "L. Jackson"). |
| `athlete_jersey` | String | Jersey number of the leader as text; null where ESPN gives none. |
| `team_id` | Int64 | ESPN team id of the leader's team; null where ESPN lists no team on the leader or the athlete (WNBA free agents in the off season). |
| `team_abbreviation` | String | Abbreviation of the leader's team (e.g., "BAL"). |
| `team_display_name` | String | Full name of the leader's team (e.g., "Baltimore Ravens"). |
| `value` | Float64 | The leader's value of the category's stat. |
| `display_value` | String | The value as ESPN displays it (e.g., "509"; MLB batting lines read like "2-2, HR, 3 RBI, R"). |
| `short_display_value` | String | Short form of the soccer summary (e.g., "M: 15, G: 13: A: 0"); soccer only, null elsewhere. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_nhl_statistics_league-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_nhl_statistics_league-example}

```python
espn_nhl_statistics_league()
```

## espn_nhl_draft

Draft.

**Endpoint URL:** `GET https://site.api.espn.com/apis/site/v2/sports/hockey/nhl/draft`

**Valid URL:** [https://site.api.espn.com/apis/site/v2/sports/hockey/nhl/draft?season=2025](https://site.api.espn.com/apis/site/v2/sports/hockey/nhl/draft?season=2025)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  |  | `Y` | Season year (e.g. 2024). |

### Returns {#espn_nhl_draft-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `year` | Int64 | Year of the draft (e.g., 2024). |
| `round` | Int64 | Round of the pick. |
| `pick` | Int64 | Pick number within the round. |
| `overall` | Int64 | Overall pick number across every round. |
| `team_id` | Int64 | ESPN team id of the team holding the pick. |
| `team_abbreviation` | String | Abbreviation of the team holding the pick (e.g., "ATL"), looked up from the payload's teams list. |
| `team_display_name` | String | Full name of the team holding the pick (e.g., "Atlanta Hawks"). |
| `traded` | Boolean | Whether the pick changed hands before it was made. |
| `trade_note` | String | ESPN's note on a traded pick (e.g., "From CAR"); null when the pick was not traded. |
| `pick_status` | String | State of the pick (e.g., "SELECTION_MADE", "ON_THE_CLOCK"). |
| `athlete_id` | Int64 | ESPN athlete id of the drafted player (the athlete's alternativeId, else read from its uid), the id every other ESPN route takes; null before the pick is made, and on every NHL pick (ESPN lists NHL picks without the athlete). |
| `prospect_id` | Int64 | ESPN's id for the draft-prospect record, which differs from athlete_id. |
| `athlete_display_name` | String | Full name of the drafted player. |
| `position_id` | Int64 | ESPN position id of the drafted player. |
| `position_abbreviation` | String | Abbreviation of the drafted player's position (e.g., "PG", "QB"), looked up from the payload's positions list. |
| `athlete_height` | String | Height of the drafted player as ESPN displays it (e.g., 6'9"). |
| `athlete_weight` | String | Weight of the drafted player as ESPN displays it (e.g., "195 lbs"); null where ESPN gives none. |
| `prior_team_abbreviation` | String | Abbreviation of the player's team before the draft (a college, club or country, e.g., "USC"). |
| `prior_team_location` | String | Location name of the player's pre-draft team (e.g., "Iowa"). |
| `prior_team_name` | String | Name of the player's pre-draft team (e.g., "Hawkeyes"). |
| `league_affiliation` | String | League or country the player came from when not a US college (e.g., "France", "G League Ignite"). |
| `position_rank` | Int64 | ESPN's pre-draft rank of the player among prospects at the position. |
| `overall_rank` | Int64 | ESPN's pre-draft overall rank of the player among prospects. |
| `grade` | Int64 | ESPN's pre-draft scouting grade of the player (NFL; rare elsewhere). |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_nhl_draft-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_nhl_draft-example}

```python
espn_nhl_draft(season=2025)
```

## espn_nhl_player_info

Athlete info.

**Endpoint URL:** `GET https://site.api.espn.com/apis/site/v2/sports/hockey/nhl/athletes/{athlete_id}`

**Valid URL:** [https://site.api.espn.com/apis/site/v2/sports/hockey/nhl/athletes/4239](https://site.api.espn.com/apis/site/v2/sports/hockey/nhl/athletes/4239)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `athlete_id` | `athlete_id` |  | `Y` |  | athlete_id path parameter. |

### Returns {#espn_nhl_player_info-returns}

**`return_parsed=True`** (default) — the output of `parse_single_entity`; pass `return_as_pandas=True` for a `pandas.DataFrame`.

No returns table is published for this endpoint: no capture: 404 in nba, nfl, mlb, nhl, wnba, cfb, mbb, wbb with the documented example arguments (2026-10-07).

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_nhl_player_info-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_nhl_player_info-example}

```python
espn_nhl_player_info(athlete_id='4239')
```

## espn_nhl_player_bio

Athlete bio.

**Endpoint URL:** `GET https://site.api.espn.com/apis/site/v2/sports/hockey/nhl/athletes/{athlete_id}/bio`

**Valid URL:** [https://site.api.espn.com/apis/site/v2/sports/hockey/nhl/athletes/4239/bio](https://site.api.espn.com/apis/site/v2/sports/hockey/nhl/athletes/4239/bio)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `athlete_id` | `athlete_id` |  | `Y` |  | athlete_id path parameter. |

### Returns {#espn_nhl_player_bio-returns}

**`return_parsed=True`** (default) — the output of `parse_single_entity`; pass `return_as_pandas=True` for a `pandas.DataFrame`.

No returns table is published for this endpoint: no capture: 404 in nba, nfl, mlb, nhl, wnba, cfb, mbb, wbb with the documented example arguments (2026-10-07).

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_nhl_player_bio-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_nhl_player_bio-example}

```python
espn_nhl_player_bio(athlete_id='4239')
```

## espn_nhl_player_news

Deprecated, removed in 0.4.0; use `espn_nhl_player_overview` instead. ESPN answers this athlete route with no news of the athlete. The overview's parsed frame has no news either: call the overview with `return_parsed=False` and read the payload's `news` list.

**Endpoint URL:** `GET https://site.api.espn.com/apis/site/v2/sports/hockey/nhl/athletes/{athlete_id}/news`

**Valid URL:** [https://site.api.espn.com/apis/site/v2/sports/hockey/nhl/athletes/4239/news](https://site.api.espn.com/apis/site/v2/sports/hockey/nhl/athletes/4239/news)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `athlete_id` | `athlete_id` |  | `Y` |  | athlete_id path parameter. |

### Returns {#espn_nhl_player_news-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `id` | Int64 | ESPN numeric identifier for the article. |
| `now_id` | String | ESPN 'now' feed id. |
| `content_key` | String | Internal content key. |
| `data_source_identifier` | String | Source-system identifier. |
| `type` | String | Article type (Story, Media, HeadlineNews, etc.). |
| `headline` | String | Article headline. |
| `description` | String | Article summary/description. |
| `last_modified` | String | Last-modified timestamp (ISO 8601). |
| `published` | String | Publish timestamp (ISO 8601). |
| `images` | String | Article images (list, stringified). |
| `categories` | String | Article categories (list, stringified). |
| `premium` | Boolean | Whether the article is premium/paywalled. |
| `links_web_href` | String | Web article URL. |
| `links_mobile_href` | String | Mobile article URL. |
| `links_api_self_href` | String | ESPN API canonical self-link for the article resource. |
| `links_app_sportscenter_href` | String | SportsCenter app deep link. |
| `byline` | String | Author byline string as published by ESPN. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_nhl_player_news-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_nhl_player_news-example}

```python
espn_nhl_player_news(athlete_id='4239')
```

### See Also {#espn_nhl_player_news-see-also}

- [`espn_nhl_player_overview`](../web.md#espn_nhl_player_overview) — its replacement; this wrapper is deprecated.

## espn_nhl_standings

Standings.

**Endpoint URL:** `GET https://site.api.espn.com/apis/v2/sports/hockey/nhl/standings`

**Valid URL:** [https://site.api.espn.com/apis/v2/sports/hockey/nhl/standings](https://site.api.espn.com/apis/v2/sports/hockey/nhl/standings)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  |  | `Y` | Season year (e.g. 2024). |
| `group` | `group` |  |  | `Y` | Conference or group id filter (e.g. an ESPN conference id). |
| `type` | `standings_type` |  |  | `Y` | Standings variant (e.g. 'by-division' or 'by-conference'). |

### Returns {#espn_nhl_standings-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `group_name` | String | Group name. |
| `group_abbreviation` | String | Group abbreviation. |
| `team_id` | Int64 | Team id. |
| `team_name` | String | Team name. |
| `team_abbreviation` | String | Team abbreviation. |
| `team_display_name` | String | Team display name. |
| `team_location` | String | Team location. |
| `team_logo` | String | Team logo. |
| `ot_losses` | Float64 | Number of games the team has lost in overtime, as published in the standings stats. |
| `clincher` | Float64 | Clincher. |
| `differential` | Float64 | Differential. |
| `games_behind` | Float64 | Games behind. |
| `games_played` | Float64 | Matches played. |
| `losses` | Float64 | Losses. |
| `playoff_seed` | Float64 | Playoff seed. |
| `point_differential` | Float64 | Point differential. |
| `points` | Float64 | Points. |
| `points_against` | Float64 | Points against. |
| `points_for` | Float64 | Points for. |
| `streak` | Float64 | Streak. |
| `wins` | Float64 | Wins. |
| `overtime_losses` | Float64 | Total overtime losses. |
| `overtime_wins` | Float64 | Overtime wins. |
| `points_diff` | Float64 | Difference between total points scored for and against the team across all games played. |
| `reg_losses` | Float64 | Number of losses the team has suffered in regulation time (excluding overtime and shootout losses). |
| `reg_wins` | Float64 | Number of wins the team has earned in regulation time (excluding overtime and shootout wins). |
| `rot_losses` | Float64 | Number of losses the team has suffered in overtime or the shootout (non-regulation losses). |
| `rot_wins` | Float64 | Number of wins the team has earned in overtime or the shootout (non-regulation wins). |
| `shootout_losses` | Float64 | Shootout losses. |
| `shootout_wins` | Float64 | Shootout wins. |
| `overall` | String | Overall. |
| `home` | String | Home. |
| `road` | String | Road. |
| `last ten games` | String | Last ten games. |
| `vs. div.` | String | Vs. div.. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_nhl_standings-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_nhl_standings-example}

```python
espn_nhl_standings()
```

### See Also {#espn_nhl_standings-see-also}

- [`espn_nhl_standings_core`](../core/other.md#espn_nhl_standings_core) — the Core v2 `$ref` pointer to the current standings.
