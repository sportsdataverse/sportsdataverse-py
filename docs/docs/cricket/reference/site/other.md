---
title: "Cricket — ESPN site API (v2) — Other"
sidebar_label: "Other"
sidebar_position: 2
description: "Cricket — ESPN site API (v2) — Other — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# Cricket — ESPN site API (v2) — Other

## espn_cricket_scoreboard

Scoreboard.

**Endpoint URL:** `GET https://site.api.espn.com/apis/site/v2/sports/cricket/8048/scoreboard`

**Valid URL:** [https://site.api.espn.com/apis/site/v2/sports/cricket/8048/scoreboard?limit=500](https://site.api.espn.com/apis/site/v2/sports/cricket/8048/scoreboard?limit=500)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `8048` (required; no default). ESPN names cricket leagues by number (`'8048'`, the IPL, is the one this family's Site v2 routes are verified on). No ESPN route lists them all; https://site.api.espn.com/apis/site/v2/sports/cricket/scorepanel lists those in play, each with its numeric `slug` (when that is empty, its `id`, which works the same). |
| `dates` | `dates` |  |  | `Y` | One day (YYYYMMDD) or one calendar year (YYYY). A range (YYYYMMDD-YYYYMMDD) is rejected with HTTP 400; request each day, or use the Core v2 ``events`` wrapper. |
| `week` | `week` |  |  | `Y` | Week number within the season. |
| `seasontype` | `season_type` |  |  | `Y` | Season phase: 1=preseason, 2=regular season, 3=postseason. |
| `groups` | `groups` |  |  | `Y` | Conference or group id filter (e.g. an ESPN conference id). |
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |

### Returns {#espn_cricket_scoreboard-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `event_id` | String | ESPN event id for the match. |
| `date` | String | Match start timestamp (ISO 8601, UTC). |
| `name` | String | Full event name (e.g. 'Team A at Team B'). |
| `short_name` | String | Abbreviated event name (e.g. 'TA @ TB'). |
| `home_team` | String | Home team display name. |
| `home_team_id` | String | Home team ESPN id. |
| `home_score` | String | Home team's score. For cricket, the innings string (e.g. '161/5 (18/20 ov, target 156)'). |
| `away_team` | String | Away team display name. |
| `away_team_id` | String | Away team ESPN id. |
| `away_score` | String | Away team's score. For cricket, the innings string. |
| `status` | String | Status type name (e.g. STATUS_FINAL, STATUS_SCHEDULED, STATUS_IN_PROGRESS). |
| `status_detail` | String | Human-readable status detail (e.g. 'Final', the over/innings summary). |
| `venue` | String | Full name of the venue where the match was played. |
| `neutral_site` | Boolean | Whether the match is played at a neutral venue. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_cricket_scoreboard-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_cricket_scoreboard-example}

```python
espn_cricket_scoreboard(league='8048')
```

## espn_cricket_summary

Summary.

**Endpoint URL:** `GET https://site.api.espn.com/apis/site/v2/sports/cricket/8048/summary`

**Valid URL:** [https://site.api.espn.com/apis/site/v2/sports/cricket/8048/summary](https://site.api.espn.com/apis/site/v2/sports/cricket/8048/summary)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `8048` (required; no default). ESPN names cricket leagues by number (`'8048'`, the IPL, is the one this family's Site v2 routes are verified on). No ESPN route lists them all; https://site.api.espn.com/apis/site/v2/sports/cricket/scorepanel lists those in play, each with its numeric `slug` (when that is empty, its `id`, which works the same). |
| `event` | `event_id` |  |  | `Y` | event query parameter. |

### Returns {#espn_cricket_summary-returns}

**`return_parsed=True`** (default) — a dict of `polars.DataFrame`s keyed by summary section (one table per documented key below); pass `return_as_pandas=True` for a dict of `pandas.DataFrame`s (same keys).

**header**

| col_name | type | description |
|---|---|---|
| `id` | String | ESPN event identifier for the game. |
| `uid` | String | ESPN universal identifier for the game event, composed of sport, league and event ids (e.g., "s:20~l:23~e:401677192"). |
| `time_valid` | Boolean | Whether ESPN considers the game's scheduled time valid (true) or still tentative (false). |
| `season_year` | Int64 | Calendar year in which the season starts (e.g., 2024). |
| `season_type` | Int64 | ESPN season-phase numeric code (1=pre-season, 2=regular season, 3=postseason, 4=off-season). |
| `season_slug` | String |  |
| `league_id` | String | ESPN numeric identifier for the league or competition. |
| `league_name` | String | Full name of the league or competition the game belongs to. |
| `league_abbreviation` | String | Abbreviation for the league or competition the game belongs to. |
| `competition_id` | String | ESPN numeric identifier for the primary competition (game) in the header. |
| `competition_date` | String | Date and time of the competition as recorded in the game header. |
| `neutral_site` | Boolean | Whether the game was played at a neutral site rather than a team's home venue. |
| `status_name` | String | ESPN status code for the game's current state (e.g., "STATUS_FINAL"). |
| `status_description` | String | Short human-readable description of the game status (e.g., "Final"). |
| `is_final` | String | Boolean flag indicating whether the game has reached a final or completed status. |

**matchcards_batting**

| col_name | type | description |
|---|---|---|
| `innings_number` | String | Innings number within the match to which this batting or bowling entry belongs. |
| `team_name` | String | Full display name of the team. |
| `total` | String |  |
| `runs_total` | String | Total runs scored by the team or batting side in this innings. |
| `extras` | String | Additional runs awarded to the batting side from wides, no-balls, byes, or leg byes in this innings. |
| `player_id` | String |  |
| `player_name` | String |  |
| `dismissal` | String | Method by which the batter was dismissed in this innings (e.g., caught, bowled, run out). |
| `runs` | String |  |
| `balls_faced` | String | Total number of balls faced by the batter during their innings. |
| `fours` | String | Number of boundaries hit for four runs by the batter in this innings. |
| `sixes` | String | Number of boundaries hit for six runs by the batter in this innings. |

**matchcards_bowling**

| col_name | type | description |
|---|---|---|
| `innings_number` | String | Innings number within the match to which this batting or bowling entry belongs. |
| `team_name` | String | Full display name of the team. |
| `player_id` | String |  |
| `player_name` | String |  |
| `overs` | String | Number of overs bowled by the bowler in this innings. |
| `maidens` | String | Number of maiden overs bowled by the bowler in this innings, in which no runs were conceded. |
| `conceded` | String | Total runs conceded by the bowler during their spell in this innings. |
| `wickets` | String | Number of wickets taken by the bowler in this innings. |
| `economy_rate` | String | Average runs conceded per over by the bowler in this innings. |
| `nbw` | String | Combined no-balls and wides bowled by the bowler in this innings. |

**matchcards_partnerships**

| col_name | type | description |
|---|---|---|
| `innings_number` | String | Innings number within the match to which this batting or bowling entry belongs. |
| `team_name` | String | Full display name of the team. |
| `partnership_runs` | String | Total runs scored during the batting partnership for this fall-of-wicket record. |
| `partnership_overs` | String | Number of overs faced during the batting partnership for this fall-of-wicket record. |
| `wicket_name` | String | Name or label identifying the wicket at which this batting partnership ended. |
| `fow_type` | String | Type classification for this fall-of-wicket entry (e.g., caught, bowled, run out). |
| `player1_name` | String | Name of the first batter in the batting partnership for this fall-of-wicket entry. |
| `player1_runs` | String | Runs contributed by the first player in the batting partnership. |
| `player2_name` | String | Name of the second batter in the batting partnership for this fall-of-wicket entry. |
| `player2_runs` | String | Runs contributed by the second player in the batting partnership. |

**rosters**

| col_name | type | description |
|---|---|---|
| `team_id` | String |  |
| `home_away` | String |  |
| `winner` | Boolean |  |
| `athlete_id` | String |  |
| `athlete` | String | Reference or identifier string for the athlete associated with this row in the box score. |
| `jersey` | String |  |
| `starter` | Boolean |  |
| `position` | String |  |
| `captain` | Boolean | Indicates whether the player was designated as a team captain for this game. |

**game_info**

| col_name | type | description |
|---|---|---|
| `venue_id` | String | ESPN identifier for the venue where the game was played (e.g., "5348"). |
| `venue_full_name` | String | Full name of the venue where the game was played. |
| `venue_short_name` | String | Abbreviated or shortened display name for the venue where the game was played. |
| `venue_city` | String | City where the venue is located (e.g., "Atlanta"). |
| `venue_country` | String | Country name for the venue where the game was played. |
| `attendance` | Int64 | Reported attendance at the game, as a head count. |
| `officials` | String |  |

**standings**

| col_name | type | description |
|---|---|---|
| `group` | String |  |
| `team` | String | Display name of the team in the standings entry (e.g., "Indiana"). |
| `team_id` | String | ESPN team identifier for the standings entry (e.g., "84"). |
| `rank` | Int64 |  |
| `matches_played` | Int64 | Total number of matches played by the team in the current stage or competition group. |
| `matches_won` | Int64 | Total number of matches won by the team in the current stage or competition group. |
| `matches_lost` | Int64 | Total number of matches lost by the team in the current stage or competition group. |
| `noresult` | Int64 | Number of matches that ended without a result (e.g., rain-affected or abandoned) for the team. |
| `match_points` | Int64 | Total competition points accumulated by the team based on match outcomes in the group or stage. |
| `qualified` | Int64 | Boolean qualification flag indicating whether the team has secured advancement from the current group or stage. |
| `netrr` | Float64 | Net Run Rate for the team, a tiebreaker metric used in cricket group standings. |
| `for` | Float64 | Total runs or score accumulated by the team across all matches in the group or stage. |
| `against` | Float64 | Total runs or score conceded by the team across all matches in the group or stage. |
| `total` | String |  |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_cricket_summary-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_cricket_summary-example}

```python
espn_cricket_summary(league='8048')
```

## espn_cricket_calendar

Calendar.

**Endpoint URL:** `GET https://site.api.espn.com/apis/site/v2/sports/cricket/8048/calendar`

**Valid URL:** [https://site.api.espn.com/apis/site/v2/sports/cricket/8048/calendar](https://site.api.espn.com/apis/site/v2/sports/cricket/8048/calendar)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `8048` (required; no default). ESPN names cricket leagues by number (`'8048'`, the IPL, is the one this family's Site v2 routes are verified on). No ESPN route lists them all; https://site.api.espn.com/apis/site/v2/sports/cricket/scorepanel lists those in play, each with its numeric `slug` (when that is empty, its `id`, which works the same). |

### Returns {#espn_cricket_calendar-returns}

**`return_parsed=True`** (default) — the output of `parse_items`; pass `return_as_pandas=True` for a `pandas.DataFrame`.

No returns table is published for this endpoint: no capture: 404 in nba, nfl, mlb, nhl, wnba, cfb, mbb, wbb with the documented example arguments (2026-10-07).

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_cricket_calendar-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_cricket_calendar-example}

```python
espn_cricket_calendar(league='8048')
```

## espn_cricket_news

News.

**Endpoint URL:** `GET https://site.api.espn.com/apis/site/v2/sports/cricket/8048/news`

**Valid URL:** [https://site.api.espn.com/apis/site/v2/sports/cricket/8048/news?limit=50](https://site.api.espn.com/apis/site/v2/sports/cricket/8048/news?limit=50)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `8048` (required; no default). ESPN names cricket leagues by number (`'8048'`, the IPL, is the one this family's Site v2 routes are verified on). No ESPN route lists them all; https://site.api.espn.com/apis/site/v2/sports/cricket/scorepanel lists those in play, each with its numeric `slug` (when that is empty, its `id`, which works the same). |
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |
| `team` | `team` |  |  | `Y` | ESPN team id; only that team's articles. Omitted, the whole league's feed. |

### Returns {#espn_cricket_news-returns}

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
| `byline` | String | Author byline string as published by ESPN. |
| `links_web_href` | String | Web article URL. |
| `links_mobile_href` | String | Mobile article URL. |
| `links_api_self_href` | String | ESPN API canonical self-link for the article resource. |
| `links_app_sportscenter_href` | String | SportsCenter app deep link. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_cricket_news-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_cricket_news-example}

```python
espn_cricket_news(league='8048')
```

## espn_cricket_injuries

Injuries.

**Endpoint URL:** `GET https://site.api.espn.com/apis/site/v2/sports/cricket/8048/injuries`

**Valid URL:** [https://site.api.espn.com/apis/site/v2/sports/cricket/8048/injuries](https://site.api.espn.com/apis/site/v2/sports/cricket/8048/injuries)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `8048` (required; no default). ESPN names cricket leagues by number (`'8048'`, the IPL, is the one this family's Site v2 routes are verified on). No ESPN route lists them all; https://site.api.espn.com/apis/site/v2/sports/cricket/scorepanel lists those in play, each with its numeric `slug` (when that is empty, its `id`, which works the same). |

### Returns {#espn_cricket_injuries-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `id` | Int64 | ESPN numeric identifier for the team. |
| `display_name` | String | Team's full display name as shown on ESPN (e.g., "Atlanta Hawks"); each row is one team. |
| `injuries` | String | Injury entries for the team's athletes (list of dicts, stringified): each names the athlete and carries status, type, details, dates and ESPN's comments. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_cricket_injuries-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_cricket_injuries-example}

```python
espn_cricket_injuries(league='8048')
```

## espn_cricket_transactions

Transactions.

**Endpoint URL:** `GET https://site.api.espn.com/apis/site/v2/sports/cricket/8048/transactions`

**Valid URL:** [https://site.api.espn.com/apis/site/v2/sports/cricket/8048/transactions?limit=500](https://site.api.espn.com/apis/site/v2/sports/cricket/8048/transactions?limit=500)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `8048` (required; no default). ESPN names cricket leagues by number (`'8048'`, the IPL, is the one this family's Site v2 routes are verified on). No ESPN route lists them all; https://site.api.espn.com/apis/site/v2/sports/cricket/scorepanel lists those in play, each with its numeric `slug` (when that is empty, its `id`, which works the same). |
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |

### Returns {#espn_cricket_transactions-returns}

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

### Raises {#espn_cricket_transactions-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_cricket_transactions-example}

```python
espn_cricket_transactions(league='8048')
```

## espn_cricket_conferences

Conferences.

**Endpoint URL:** `GET https://site.api.espn.com/apis/site/v2/sports/cricket/8048/groups`

**Valid URL:** [https://site.api.espn.com/apis/site/v2/sports/cricket/8048/groups](https://site.api.espn.com/apis/site/v2/sports/cricket/8048/groups)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `8048` (required; no default). ESPN names cricket leagues by number (`'8048'`, the IPL, is the one this family's Site v2 routes are verified on). No ESPN route lists them all; https://site.api.espn.com/apis/site/v2/sports/cricket/scorepanel lists those in play, each with its numeric `slug` (when that is empty, its `id`, which works the same). |

### Returns {#espn_cricket_conferences-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `group_id` | Int64 |  |
| `name` | String | Name of the conference or division group. |
| `abbreviation` | String | Short abbreviation of the conference or division group. |
| `short_name` | String |  |
| `is_conference` | Boolean |  |
| `parent_group_id` | Int64 |  |
| `depth` | Int64 |  |
| `children_count` | Int64 |  |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_cricket_conferences-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_cricket_conferences-example}

```python
espn_cricket_conferences(league='8048')
```

## espn_cricket_statistics_league

Statistics league.

**Endpoint URL:** `GET https://site.api.espn.com/apis/site/v2/sports/cricket/8048/statistics`

**Valid URL:** [https://site.api.espn.com/apis/site/v2/sports/cricket/8048/statistics](https://site.api.espn.com/apis/site/v2/sports/cricket/8048/statistics)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `8048` (required; no default). ESPN names cricket leagues by number (`'8048'`, the IPL, is the one this family's Site v2 routes are verified on). No ESPN route lists them all; https://site.api.espn.com/apis/site/v2/sports/cricket/scorepanel lists those in play, each with its numeric `slug` (when that is empty, its `id`, which works the same). |

### Returns {#espn_cricket_statistics_league-returns}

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

### Raises {#espn_cricket_statistics_league-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_cricket_statistics_league-example}

```python
espn_cricket_statistics_league(league='8048')
```

## espn_cricket_draft

Draft.

**Endpoint URL:** `GET https://site.api.espn.com/apis/site/v2/sports/cricket/8048/draft`

**Valid URL:** [https://site.api.espn.com/apis/site/v2/sports/cricket/8048/draft?season=2024](https://site.api.espn.com/apis/site/v2/sports/cricket/8048/draft?season=2024)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `8048` (required; no default). ESPN names cricket leagues by number (`'8048'`, the IPL, is the one this family's Site v2 routes are verified on). No ESPN route lists them all; https://site.api.espn.com/apis/site/v2/sports/cricket/scorepanel lists those in play, each with its numeric `slug` (when that is empty, its `id`, which works the same). |
| `season` | `season` |  |  | `Y` | Season year (e.g. 2024). |

### Returns {#espn_cricket_draft-returns}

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

### Raises {#espn_cricket_draft-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_cricket_draft-example}

```python
espn_cricket_draft(league='8048', season=2024)
```

## espn_cricket_player_info

Athlete info.

**Endpoint URL:** `GET https://site.api.espn.com/apis/site/v2/sports/cricket/8048/athletes/{athlete_id}`

**Valid URL:** [https://site.api.espn.com/apis/site/v2/sports/cricket/8048/athletes/4239](https://site.api.espn.com/apis/site/v2/sports/cricket/8048/athletes/4239)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `8048` (required; no default). ESPN names cricket leagues by number (`'8048'`, the IPL, is the one this family's Site v2 routes are verified on). No ESPN route lists them all; https://site.api.espn.com/apis/site/v2/sports/cricket/scorepanel lists those in play, each with its numeric `slug` (when that is empty, its `id`, which works the same). |
| `athlete_id` | `athlete_id` |  | `Y` |  | athlete_id path parameter. |

### Returns {#espn_cricket_player_info-returns}

**`return_parsed=True`** (default) — the output of `parse_single_entity`; pass `return_as_pandas=True` for a `pandas.DataFrame`.

No returns table is published for this endpoint: no capture: 404 in nba, nfl, mlb, nhl, wnba, cfb, mbb, wbb with the documented example arguments (2026-10-07).

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_cricket_player_info-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_cricket_player_info-example}

```python
espn_cricket_player_info(league='8048', athlete_id='4239')
```

## espn_cricket_player_bio

Athlete bio.

**Endpoint URL:** `GET https://site.api.espn.com/apis/site/v2/sports/cricket/8048/athletes/{athlete_id}/bio`

**Valid URL:** [https://site.api.espn.com/apis/site/v2/sports/cricket/8048/athletes/4239/bio](https://site.api.espn.com/apis/site/v2/sports/cricket/8048/athletes/4239/bio)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `8048` (required; no default). ESPN names cricket leagues by number (`'8048'`, the IPL, is the one this family's Site v2 routes are verified on). No ESPN route lists them all; https://site.api.espn.com/apis/site/v2/sports/cricket/scorepanel lists those in play, each with its numeric `slug` (when that is empty, its `id`, which works the same). |
| `athlete_id` | `athlete_id` |  | `Y` |  | athlete_id path parameter. |

### Returns {#espn_cricket_player_bio-returns}

**`return_parsed=True`** (default) — the output of `parse_single_entity`; pass `return_as_pandas=True` for a `pandas.DataFrame`.

No returns table is published for this endpoint: no capture: 404 in nba, nfl, mlb, nhl, wnba, cfb, mbb, wbb with the documented example arguments (2026-10-07).

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_cricket_player_bio-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_cricket_player_bio-example}

```python
espn_cricket_player_bio(league='8048', athlete_id='4239')
```

## espn_cricket_player_news

Deprecated, removed in 0.4.0; use `espn_cricket_player_overview` instead. ESPN answers this athlete route with no news of the athlete. The overview's parsed frame has no news either: call the overview with `return_parsed=False` and read the payload's `news` list.

**Endpoint URL:** `GET https://site.api.espn.com/apis/site/v2/sports/cricket/8048/athletes/{athlete_id}/news`

**Valid URL:** [https://site.api.espn.com/apis/site/v2/sports/cricket/8048/athletes/4239/news](https://site.api.espn.com/apis/site/v2/sports/cricket/8048/athletes/4239/news)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `8048` (required; no default). ESPN names cricket leagues by number (`'8048'`, the IPL, is the one this family's Site v2 routes are verified on). No ESPN route lists them all; https://site.api.espn.com/apis/site/v2/sports/cricket/scorepanel lists those in play, each with its numeric `slug` (when that is empty, its `id`, which works the same). |
| `athlete_id` | `athlete_id` |  | `Y` |  | athlete_id path parameter. |

### Returns {#espn_cricket_player_news-returns}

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
| `byline` | String | Author byline string as published by ESPN. |
| `links_web_href` | String | Web article URL. |
| `links_mobile_href` | String | Mobile article URL. |
| `links_api_self_href` | String | ESPN API canonical self-link for the article resource. |
| `links_app_sportscenter_href` | String | SportsCenter app deep link. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_cricket_player_news-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_cricket_player_news-example}

```python
espn_cricket_player_news(league='8048', athlete_id='4239')
```

### See Also {#espn_cricket_player_news-see-also}

- [`espn_cricket_player_overview`](../web.md#espn_cricket_player_overview) — its replacement; this wrapper is deprecated.

## espn_cricket_standings

Standings.

**Endpoint URL:** `GET https://site.api.espn.com/apis/v2/sports/cricket/8048/standings`

**Valid URL:** [https://site.api.espn.com/apis/v2/sports/cricket/8048/standings](https://site.api.espn.com/apis/v2/sports/cricket/8048/standings)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `8048` (required; no default). ESPN names cricket leagues by number (`'8048'`, the IPL, is the one this family's Site v2 routes are verified on). No ESPN route lists them all; https://site.api.espn.com/apis/site/v2/sports/cricket/scorepanel lists those in play, each with its numeric `slug` (when that is empty, its `id`, which works the same). |
| `season` | `season` |  |  | `Y` | Season year (e.g. 2024). |
| `group` | `group` |  |  | `Y` | Conference or group id filter (e.g. an ESPN conference id). |
| `type` | `standings_type` |  |  | `Y` | Standings variant (e.g. 'by-division' or 'by-conference'). |

### Returns {#espn_cricket_standings-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `group` | String | Conference/group/table the row belongs to, flattened from the standings children hierarchy. |
| `team` | String | Display name of the team in this standings row. |
| `team_id` | String | ESPN numeric identifier for the team. |
| `team_abbreviation` | String | Team abbreviation. |
| `rank` | Int64 | Position within the group/table. |
| `matches_played` | Int64 | Matches played (cricket). |
| `matches_won` | Int64 | Matches won (cricket). |
| `matches_lost` | Int64 | Matches lost (cricket). |
| `noresult` | Int64 | Matches with no result (cricket). |
| `match_points` | Int64 | Competition points (cricket). |
| `qualified` | Int64 | Qualification flag (cricket). |
| `netrr` | Float64 | Net run rate (cricket). |
| `for` | Float64 | Runs/goals for. |
| `against` | Float64 | Runs/goals against. |
| `total` | String | Aggregate/summary value as published by ESPN. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_cricket_standings-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_cricket_standings-example}

```python
espn_cricket_standings(league='8048')
```
