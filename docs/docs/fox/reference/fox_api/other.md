---
title: "Fox Sports — Fox Sports API (api.foxsports.com) — Other"
sidebar_label: "Other"
sidebar_position: 4
description: "Fox Sports — Fox Sports API (api.foxsports.com) — Other — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# Fox Sports — Fox Sports API (api.foxsports.com) — Other

**See also** (this API family):

- [Fox Sports](https://www.foxsports.com/) — the public site this API renders
- [sdv-swagger Fox Sports OpenAPI](https://github.com/sportsdataverse/sdv-swagger) — the endpoint spec these wrappers were cleaned from

## fox_api_scoreboard

GET /bifrost/v1/{sport}/scoreboard/main -- Fox Sports API scoreboard.

**Endpoint URL:** `GET https://api.foxsports.com/bifrost/v1/{sport}/scoreboard/main`

**Valid URL:** [https://api.foxsports.com/bifrost/v1/nfl/scoreboard/main?apikey=jE7yBJVRNAwdDesMgTzTXUUSx1It41Fq&api-version=1.1](https://api.foxsports.com/bifrost/v1/nfl/scoreboard/main?apikey=jE7yBJVRNAwdDesMgTzTXUUSx1It41Fq&api-version=1.1)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `sport` | `sport` |  | `Y` |  | Fox sport/league slug as used in foxsports.com URLs, e.g. ``nfl``, ``cfb``, ``nba``, ``cbk``, ``wcbk``, ``mlb``, ``nhl``. |
| `apikey` | `apikey` |  |  | `Y` | Public Fox Sports data-tier key shipped in the foxsports.com web bundle (not a secret); override only if Fox rotates it. |
| `api-version` | `api_version` |  |  | `Y` | Fox API version (``api-version`` query key). |
| `groupId` | `group_id` |  |  | `Y` | Conference / group id filter. |

### Returns {#fox_api_scoreboard-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `id` | String | Fox Sports identifier for the scoreboard segment, such as 2026-1-1, whose first two parts are the season year and week number. |
| `parameters_season_type` | String | Season type code for the scoreboard segment, such as reg for the regular season. |
| `parameters_week` | String | Week number of the scoreboard segment within the season type, stored as text. |
| `subtitle` | String | Date range the scoreboard week covers, as abbreviated month and day without a year, such as Sep 9 - Sep 14. |
| `title` | String | Display name of the scoreboard week, such as Week 1. |
| `uri` | String | Full Fox Sports API URL for the scoreboard segment identified by `id`. |
| `web_url` | String | Relative path to the scores page for the week, with season type and week as query parameters. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#fox_api_scoreboard-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#fox_api_scoreboard-example}

```python
fox_api_scoreboard(sport='nfl')
```

## fox_api_scorechip

GET /bifrost/v1/{sport}/scorechip/{chip_id} -- one game's score chip (this route 400s if api-version is sent).

**Endpoint URL:** `GET https://api.foxsports.com/bifrost/v1/{sport}/scorechip/{chip_id}`

**Valid URL:** [https://api.foxsports.com/bifrost/v1/nfl/scorechip/nfl11195?apikey=jE7yBJVRNAwdDesMgTzTXUUSx1It41Fq](https://api.foxsports.com/bifrost/v1/nfl/scorechip/nfl11195?apikey=jE7yBJVRNAwdDesMgTzTXUUSx1It41Fq)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `sport` | `sport` |  | `Y` |  | Fox sport/league slug as used in foxsports.com URLs, e.g. ``nfl``, ``cfb``, ``nba``, ``cbk``, ``wcbk``, ``mlb``, ``nhl``. |
| `chip_id` | `chip_id` |  | `Y` |  | Score-chip id: the league slug plus the numeric game id, e.g. ``nfl11195``. |
| `apikey` | `apikey` |  |  | `Y` | Public Fox Sports data-tier key shipped in the foxsports.com web bundle (not a secret); override only if Fox rotates it. |

### Returns {#fox_api_scorechip-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `alt_sort_key` | String |  |
| `content_type` | String | Type of Fox Sports content the score chip refers to, such as event. |
| `content_uri` | String | Fox Sports URI path identifying the game, such as football/nfl/events/11195. |
| `entity_link_analytics_sport` | String | Lowercase sport or league label for analytics in the score chip's link, such as nfl. |
| `entity_link_content_type` | String | Type of Fox Sports content the score chip's link points to, such as event. |
| `entity_link_content_uri` | String | Fox Sports URI path of the game the score chip links to, such as football/nfl/events/11195. |
| `entity_link_layout_path` | String | Relative Fox Sports path, with query string, for the page layout of the linked game. |
| `entity_link_layout_tokens_away_uri` | String | Fox Sports URI path of the away team, such as football/nfl/teams/25. |
| `entity_link_layout_tokens_event_uri` | String | Fox Sports URI path of the game, supplied as a token for the linked page layout. |
| `entity_link_layout_tokens_home_uri` | String | Fox Sports URI path of the home team, such as football/nfl/teams/22. |
| `entity_link_layout_tokens_id` | String | Fox Sports id of the game, supplied as a token for the linked page layout. |
| `entity_link_type` | String | Kind of link attached to the score chip, such as entity. |
| `entity_link_web_url` | String | Relative URL of the game's box score page on the Fox Sports website. |
| `event_headline` | String | Headline text summarizing the game. |
| `event_status` | Int64 |  |
| `event_time` | String | Scheduled start date and time of the game in UTC, as an ISO 8601 string. |
| `favorite_entities` | String | JSON array of Fox Sports URI paths for the two teams in the game. |
| `id` | String | Fox Sports id of the score chip, made of the league code and the game id, such as nfl11195. |
| `importance` | Int64 |  |
| `is_tba` | Boolean |  |
| `league` | String | Abbreviation of the league the game belongs to, such as NFL. |
| `lower_team_alternate_logo_url` | String | URL of the alternate logo image for the team listed in the lower position on the score chip. |
| `lower_team_has_possession` | Boolean | True when the team listed in the lower position on the score chip has possession of the ball. |
| `lower_team_image_alt_text` | String | Alt text for the lower-listed team's logo image, giving the full team name, such as Green Bay Packers. |
| `lower_team_image_type` | String | Fox Sports label for the kind of image supplied for the lower-listed team, such as image-logo. |
| `lower_team_is_loser` | Boolean | True when the team listed in the lower position on the score chip lost the game. |
| `lower_team_logo_url` | String | URL of the logo image for the team listed in the lower position on the score chip. |
| `lower_team_long_name` | String | Nickname of the lower-listed team without its location, such as Packers. |
| `lower_team_name` | String | Abbreviated name of the team listed in the lower position on the score chip, such as GB. |
| `lower_team_record` | String | Win-loss record of the lower-listed team, written as wins then losses, such as 1-2. |
| `lower_team_score` | Int64 | Points scored in the game by the team listed in the lower position on the score chip. |
| `lower_team_stacked_name_bottom` | String | Bottom line of the lower-listed team's name when shown on two lines, holding the nickname, such as Packers. |
| `lower_team_stacked_name_top` | String | Top line of the lower-listed team's name when shown on two lines, holding the location, such as Green Bay. |
| `lower_team_uri` | String | Fox Sports resource path for the lower-listed team, ending in its Fox team id, such as football/nfl/teams/22. |
| `odds_line` | String | Point spread text for the game, giving a team abbreviation and its spread in points, such as ATL +4.5. |
| `over_under_line` | String | Over/under result for a finished game: OVER or UNDER, the side the combined score landed on, followed by the betting total, such as OVER 43.5. |
| `sort_key` | String | Fox Sports key string for ordering score chips, with the game's UTC date and time and its event id embedded in the digits. |
| `status_line` | String | Game status text shown on the score chip, such as FINAL. |
| `template` | String | Name of the Fox Sports display template used for the score chip, such as scores-team. |
| `upper_team_alternate_logo_url` | String | URL of the alternate logo image for the team listed in the upper position on the score chip. |
| `upper_team_has_possession` | Boolean | True when the team in the upper slot of the score chip has possession of the ball. |
| `upper_team_image_alt_text` | String | Alternative text for the upper team's image, giving the full team name, such as Atlanta Falcons. |
| `upper_team_image_type` | String | Fox Sports type label for the upper team's image, such as image-logo. |
| `upper_team_is_loser` | Boolean | True when the team in the upper slot of the score chip lost the game. |
| `upper_team_logo_url` | String | URL of the logo image for the team in the upper slot of the score chip. |
| `upper_team_long_name` | String | Nickname of the team in the upper slot of the score chip, without the location, such as Falcons. |
| `upper_team_name` | String | Abbreviated name of the team in the upper slot of the score chip, such as ATL. |
| `upper_team_record` | String | Win-loss record of the team in the upper slot of the score chip, wins first, such as 1-2. |
| `upper_team_score` | Int64 | Points scored in the game by the team in the upper slot of the score chip. |
| `upper_team_stacked_name_bottom` | String | Bottom line of the upper team's name when shown on two lines, holding the nickname, such as Falcons. |
| `upper_team_stacked_name_top` | String | Top line of the upper team's name when shown on two lines, holding the location, such as Atlanta. |
| `upper_team_uri` | String | Fox Sports content URI of the team in the upper slot of the score chip, ending in its team id, such as football/nfl/teams/25. |
| `uri` | String | Full Fox Sports API URL of this game's score chip, ending in the chip `id`. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#fox_api_scorechip-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#fox_api_scorechip-example}

```python
fox_api_scorechip(sport='nfl', chip_id='nfl11195')
```

## fox_api_topevents_scoreboard_segment

GET /bifrost/v1/topevents/scoreboard/segment/{segment} -- Fox Sports API topevents scoreboard segment.

**Endpoint URL:** `GET https://api.foxsports.com/bifrost/v1/topevents/scoreboard/segment/{segment}`

**Valid URL:** [https://api.foxsports.com/bifrost/v1/topevents/scoreboard/segment/1?apikey=jE7yBJVRNAwdDesMgTzTXUUSx1It41Fq&api-version=1.1](https://api.foxsports.com/bifrost/v1/topevents/scoreboard/segment/1?apikey=jE7yBJVRNAwdDesMgTzTXUUSx1It41Fq&api-version=1.1)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `segment` | `segment` |  | `Y` |  | Top-events scoreboard segment id (``0`` / ``1`` ... as listed by ``topevents/scoreboard/main``); NOT a league ``<season>-<week>-<type>`` id. |
| `apikey` | `apikey` |  |  | `Y` | Public Fox Sports data-tier key shipped in the foxsports.com web bundle (not a secret); override only if Fox rotates it. |
| `api-version` | `api_version` |  |  | `Y` | Fox API version (``api-version`` query key). |

### Returns {#fox_api_topevents_scoreboard_segment-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `segment_id` | String |  |
| `section_id` | String | Fox Sports identifier of the scoreboard section the game is listed under, made of `sport_` and the section title, such as sport_MLB. |
| `section_title` | String | Title of the scoreboard section the game is listed under, naming the league or sport, such as COLLEGE FOOTBALL. |
| `game_id` | String | Fox Sports identifier for the game, without the league prefix used in `chip_id`. |
| `chip_id` | String | Fox Sports identifier for the game's scoreboard chip, made of the lowercase league code and `game_id`, such as cfb43536. |
| `league` | String | Abbreviation of the league the game belongs to, such as MLB or CFB for college football. |
| `date` | String | Scheduled start date and time of the game in UTC, in ISO 8601 format. |
| `event_status` | Int64 | Fox Sports code for the state of the game, where 1 is a game in progress and 2 is a game that has not started. |
| `status` | String | Live progress text for a game under way, giving the period and clock or the inning and outs, such as 1ST 8:02. |
| `tv_station` | String | TV network or streaming service carrying the game, such as ESPN2 or Peacock. |
| `headline` | String | Short preview headline for the game, describing the matchup or a player to watch. |
| `odds_line` | String | First betting line shown for the game, a team abbreviation with its point spread or its American moneyline odds, such as FIU -6.5 or TB +143. |
| `over_under_line` | String | Second betting line shown for the game, either the over/under total, such as TOTAL 46.5, or a team's American moneyline odds, such as NYY -176. |
| `home_team` | String | Full name of the home team, such as Atlanta Braves. |
| `home_team_id` | String | Fox Sports identifier for the home team. |
| `home_score` | Int64 | Points, runs or goals scored so far by the home team, null when the game has not started. |
| `home_record` | String | Home team's win-loss record, written as wins-losses, with overtime losses as a third number for NHL teams. |
| `away_team` | String | Full name of the away team, such as Cleveland Guardians. |
| `away_team_id` | String | Fox Sports identifier for the away team. |
| `away_score` | Int64 | Points, runs or goals scored so far by the away team, null when the game has not started. |
| `away_record` | String | Away team's win-loss record, written as wins-losses, with overtime losses as a third number for NHL teams. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#fox_api_topevents_scoreboard_segment-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#fox_api_topevents_scoreboard_segment-example}

```python
fox_api_topevents_scoreboard_segment(segment='1')
```

## fox_api_explore_browse

GET /bifrost/v1/explore/browse/{section}/main -- Fox Sports API explore browse.

**Endpoint URL:** `GET https://api.foxsports.com/bifrost/v1/explore/browse/{section}/main`

**Valid URL:** [https://api.foxsports.com/bifrost/v1/explore/browse/sports/main?apikey=jE7yBJVRNAwdDesMgTzTXUUSx1It41Fq&api-version=1.1](https://api.foxsports.com/bifrost/v1/explore/browse/sports/main?apikey=jE7yBJVRNAwdDesMgTzTXUUSx1It41Fq&api-version=1.1)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `section` | `section` |  | `Y` |  | Browse section: ``sports``, ``players``, ``shows``, ``personalities`` or ``topics``. |
| `apikey` | `apikey` |  |  | `Y` | Public Fox Sports data-tier key shipped in the foxsports.com web bundle (not a secret); override only if Fox rotates it. |
| `api-version` | `api_version` |  |  | `Y` | Fox API version (``api-version`` query key). |

### Returns {#fox_api_explore_browse-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `group` | String | Heading of the browse group the entry is listed under, such as SPORTS. |
| `fox_id` | String | Fox Sports id of the league, matching the number at the end of `content_uri` and not unique across sports. |
| `abbreviation` | String | Short display name of the league or sport, such as NFL, which can be a full name when no abbreviation is used. |
| `name` | String | Full name of the league, sport or event, such as National Football League. |
| `content_uri` | String | Fox Sports content path for the league, made up of sport, league, content type and id, such as fighting/ufc/league/1. |
| `content_type` | String | Type of Fox Sports content the entry points to, such as league. |
| `web_url` | String | Relative path of the league or sport page on the Fox Sports website, such as /nfl. |
| `color` | String | Color for the entry as four comma-separated numbers, an apparent alpha of 1 followed by red, green and blue from 0 to 255, such as 1, 71, 36, 104. |
| `logo_url` | String | URL of the league or sport logo image hosted by Fox Sports. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#fox_api_explore_browse-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#fox_api_explore_browse-example}

```python
fox_api_explore_browse(section='sports')
```

## fox_api_explore_odds

GET /bifrost/v1/explore/odds/main -- Fox Sports API explore odds.

**Endpoint URL:** `GET https://api.foxsports.com/bifrost/v1/explore/odds/main`

**Valid URL:** [https://api.foxsports.com/bifrost/v1/explore/odds/main?apikey=jE7yBJVRNAwdDesMgTzTXUUSx1It41Fq&api-version=1.1](https://api.foxsports.com/bifrost/v1/explore/odds/main?apikey=jE7yBJVRNAwdDesMgTzTXUUSx1It41Fq&api-version=1.1)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `apikey` | `apikey` |  |  | `Y` | Public Fox Sports data-tier key shipped in the foxsports.com web bundle (not a secret); override only if Fox rotates it. |
| `api-version` | `api_version` |  |  | `Y` | Fox API version (``api-version`` query key). |

### Returns {#fox_api_explore_odds-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `external_id` | String | Provider-side identifier for the media item, matching the play id it accompanies. |
| `external_uri` | String | Fox Sports resource path for the topic, league or team the tag refers to, such as `football/nfl/teams/20`; an empty string when the tag has none. |
| `isa_value` | String |  |
| `path` | String | Fox Sports tag path, made of the `fs/` prefix followed by the tag's `slug`, such as `fs/chicago-bears`. |
| `short_title` | String | Short display name of the tag, such as `Bears` for a team or `NFL` for the league; an empty string when the tag has none. |
| `slug` | String | Lowercase, hyphenated text identifier for the tag, such as `chicago-bears`. |
| `spark_id` | String | Fox Sports unique identifier for the tag, in UUID format. |
| `tag_type` | String | Kind of subject the tag covers: `team`, `league`, `topic` or `keyword`. |
| `title` | String | Full display name of the tag, such as `Chicago Bears` or `National Football League`. |
| `type` | String | Fox Sports tag category, either `external_tags` or `spark_tags`. |
| `uuidv5` | String | Version 5 UUID identifying the tag in Fox Sports data, shown with the same value as `spark_id`. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#fox_api_explore_odds-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#fox_api_explore_odds-example}

```python
fox_api_explore_odds()
```

## fox_api_search_content

GET /bifrost/v1/search/content -- Fox Sports API search content.

**Endpoint URL:** `GET https://api.foxsports.com/bifrost/v1/search/content`

**Valid URL:** [https://api.foxsports.com/bifrost/v1/search/content?apikey=jE7yBJVRNAwdDesMgTzTXUUSx1It41Fq&api-version=1.1&text=mahomes](https://api.foxsports.com/bifrost/v1/search/content?apikey=jE7yBJVRNAwdDesMgTzTXUUSx1It41Fq&api-version=1.1&text=mahomes)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `apikey` | `apikey` |  |  | `Y` | Public Fox Sports data-tier key shipped in the foxsports.com web bundle (not a secret); override only if Fox rotates it. |
| `api-version` | `api_version` |  |  | `Y` | Fox API version (``api-version`` query key). |
| `text` | `text` |  |  | `Y` | Search text. |

### Returns {#fox_api_search_content-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `group` | String | Search results section the item falls under, such as PLAYERS, TEAMS or STORIES. |
| `type` | String | Broad kind of search result, either `entity`, as used for players, or `content`. |
| `entity_id` | String | Composite Yahoo id this editorial row was keyed under, surfaced from the collection map key (e.g., "ncaaf.g.202509200023" for a game, "ncaaf.t.29" for a team); always carried as Utf8. |
| `title` | String | Display title of the search result, such as a player name, a team name or a story or video headline. |
| `subtitle` | String | Secondary display text for the search result, such as the player's team in capitals; null when none is given. |
| `content_type` | String | Fox Sports label for the specific kind of item returned, such as athlete, team, league or live_blog_entry. |
| `content_uri` | String | Fox Sports resource path for the league, team or player, ending in its id, such as football/nfl/athletes/13107. |
| `web_url` | String | Relative path of the result's page on the Fox Sports website, such as /nfl/josh-allen-2-player. |
| `analytics_name` | String | Lowercase, hyphenated name of the player, team or league, such as patrick-mahomes. |
| `image_url` | String | URL of the image for the search result, such as a player headshot or team logo. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#fox_api_search_content-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#fox_api_search_content-example}

```python
fox_api_search_content(text='mahomes')
```

## fox_api_search_entities

GET /bifrost/v1/search/entities -- Fox Sports API search entities.

**Endpoint URL:** `GET https://api.foxsports.com/bifrost/v1/search/entities`

**Valid URL:** [https://api.foxsports.com/bifrost/v1/search/entities?apikey=jE7yBJVRNAwdDesMgTzTXUUSx1It41Fq&api-version=1.1&text=mahomes](https://api.foxsports.com/bifrost/v1/search/entities?apikey=jE7yBJVRNAwdDesMgTzTXUUSx1It41Fq&api-version=1.1&text=mahomes)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `apikey` | `apikey` |  |  | `Y` | Public Fox Sports data-tier key shipped in the foxsports.com web bundle (not a secret); override only if Fox rotates it. |
| `api-version` | `api_version` |  |  | `Y` | Fox API version (``api-version`` query key). |
| `text` | `text` |  |  | `Y` | Search text. |

### Returns {#fox_api_search_entities-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `group` | String | Heading of the search results section the row belongs to, in capitals, such as `TEAMS` or `PLAYERS`. |
| `type` | String | Kind of search result the row holds, given as `entity` for athletes, teams, leagues and topics. |
| `entity_id` | String | Composite Yahoo id this editorial row was keyed under, surfaced from the collection map key (e.g., "ncaaf.g.202509200023" for a game, "ncaaf.t.29" for a team); always carried as Utf8. |
| `title` | String | Display name of the athlete, team, league or topic returned by the search, such as Patrick Mahomes. |
| `subtitle` | String | Secondary line shown with the result in capitals, giving context such as an athlete's team or a league's sport. |
| `content_type` | String | Kind of entity the result refers to: `athlete`, `team`, `league` or `topic`. |
| `content_uri` | String | Fox Sports content path for the entity, made up of segments such as sport, league, entity type and id, such as football/nfl/teams/11. |
| `web_url` | String | Relative path of the entity's Fox Sports web page, without the domain, such as /nfl/denver-broncos-team. |
| `analytics_name` | String | Lowercase, hyphenated form of the entity's name, such as kansas-city-chiefs. |
| `image_url` | String | URL of the image for the entity, such as an athlete's headshot or a team or league logo. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#fox_api_search_entities-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#fox_api_search_entities-example}

```python
fox_api_search_entities(text='mahomes')
```

## fox_api_search_popular

GET /bifrost/v1/search/popular -- Fox Sports API search popular.

**Endpoint URL:** `GET https://api.foxsports.com/bifrost/v1/search/popular`

**Valid URL:** [https://api.foxsports.com/bifrost/v1/search/popular?apikey=jE7yBJVRNAwdDesMgTzTXUUSx1It41Fq&api-version=1.1](https://api.foxsports.com/bifrost/v1/search/popular?apikey=jE7yBJVRNAwdDesMgTzTXUUSx1It41Fq&api-version=1.1)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `apikey` | `apikey` |  |  | `Y` | Public Fox Sports data-tier key shipped in the foxsports.com web bundle (not a secret); override only if Fox rotates it. |
| `api-version` | `api_version` |  |  | `Y` | Fox API version (``api-version`` query key). |

### Returns {#fox_api_search_popular-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `group` | String |  |
| `type` | String |  |
| `entity_id` | String | Composite Yahoo id this editorial row was keyed under, surfaced from the collection map key (e.g., "ncaaf.g.202509200023" for a game, "ncaaf.t.29" for a team); always carried as Utf8. |
| `title` | String | Display name of the popular search item, a league or team, such as Dallas Cowboys. |
| `subtitle` | String | Secondary text for the item in capitals, giving the league for a team and the sport for a league. |
| `content_type` | String | Kind of item the row refers to, such as team or league. |
| `content_uri` | String | Fox Sports content path for the item, made up of sport, league, item kind and id, such as football/nfl/teams/15. |
| `web_url` | String | Relative path of the item's Fox Sports web page, without the domain, such as /nfl/dallas-cowboys-team. |
| `analytics_name` | String | Lowercase, hyphenated form of the item's name, such as dallas-cowboys. |
| `image_url` | String | URL of the logo image for the league or team. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#fox_api_search_popular-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#fox_api_search_popular-example}

```python
fox_api_search_popular()
```

## fox_api_trending_articles

GET /bifrost/v1/general/trending/articles -- Fox Sports API trending articles.

**Endpoint URL:** `GET https://api.foxsports.com/bifrost/v1/general/trending/articles`

**Valid URL:** [https://api.foxsports.com/bifrost/v1/general/trending/articles?apikey=SuNgfBgmTGS2xozZbnV6FcjGGRQrR8cg&api-version=1.1&duration=4](https://api.foxsports.com/bifrost/v1/general/trending/articles?apikey=SuNgfBgmTGS2xozZbnV6FcjGGRQrR8cg&api-version=1.1&duration=4)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `apikey` | `apikey` |  |  | `Y` | Public Fox Sports feed-tier key shipped in the foxsports.com web bundle (not a secret); override only if Fox rotates it. |
| `api-version` | `api_version` |  |  | `Y` | Fox API version (``api-version`` query key). |
| `duration` | `duration` |  |  | `Y` | Trending look-back window. |
| `tags` | `tags` |  |  | `Y` | Comma-separated tag filter. |

### Returns {#fox_api_trending_articles-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `id` | String | Unique identifier (UUID) for the article, issued by Fox Sports. |
| `spark_id` | String | Fox Sports Spark identifier (UUID) for the article, matching the format of `id`. |
| `title` | String | Headline of the article. |
| `description` | String | Short summary text describing the article. |
| `content_type` | String | Fox Sports content type label for the item, such as `spark_post`. |
| `component_type` | String | Fox Sports component type label for the item, such as `news_article`. |
| `publication_date` | String | Date and time the article was published, in ISO 8601 format with a UTC offset. |
| `last_published_date` | String | Date and time the article was most recently published, in ISO 8601 format with a UTC offset. |
| `canonical_url` | String | Canonical web address of the article on foxsports.com, given without the `https://` prefix. |
| `thumbnail_url` | String | URL of the article's thumbnail image, hosted by Fox Sports. |
| `playback_url` | String |  |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#fox_api_trending_articles-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#fox_api_trending_articles-example}

```python
fox_api_trending_articles()
```

## fox_api_trending_videos

GET /bifrost/v1/general/trending/videos -- Fox Sports API trending videos.

**Endpoint URL:** `GET https://api.foxsports.com/bifrost/v1/general/trending/videos`

**Valid URL:** [https://api.foxsports.com/bifrost/v1/general/trending/videos?apikey=SuNgfBgmTGS2xozZbnV6FcjGGRQrR8cg&api-version=1.1&duration=4&maxItems=12](https://api.foxsports.com/bifrost/v1/general/trending/videos?apikey=SuNgfBgmTGS2xozZbnV6FcjGGRQrR8cg&api-version=1.1&duration=4&maxItems=12)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `apikey` | `apikey` |  |  | `Y` | Public Fox Sports feed-tier key shipped in the foxsports.com web bundle (not a secret); override only if Fox rotates it. |
| `api-version` | `api_version` |  |  | `Y` | Fox API version (``api-version`` query key). |
| `duration` | `duration` |  |  | `Y` | Trending look-back window. |
| `maxItems` | `max_items` |  |  | `Y` | Maximum items to return. |

### Returns {#fox_api_trending_videos-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `id` | String | Fox Sports unique identifier for the video, in UUID format. |
| `spark_id` | String | Fox Sports Spark identifier for the video, a UUID matching `id`. |
| `title` | String | Headline of the video, summarizing the play or topic it covers. |
| `description` | String | Short text summary of what the video shows. |
| `content_type` | String | Fox Sports content category label for the item, such as external_media_cloud. |
| `component_type` | String | Type of content component the item is, such as video. |
| `publication_date` | String | Date and time the video was published, in UTC as an ISO 8601 string ending in Z. |
| `last_published_date` | String | Date and time the video was most recently published, in UTC as an ISO 8601 string with a +00:00 offset. |
| `canonical_url` | String | Address of the video's watch page on foxsports.com, given without the https:// prefix. |
| `thumbnail_url` | String | URL of the video's thumbnail image, hosted on Fox's static media server. |
| `playback_url` | String | URL of the media used to play the video, hosted on a CloudFront address. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#fox_api_trending_videos-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#fox_api_trending_videos-example}

```python
fox_api_trending_videos()
```

## fox_api_foxpolls

GET /foxpolls/v1/polls -- Fox Sports API foxpolls.

**Endpoint URL:** `GET https://api.foxsports.com/foxpolls/v1/polls`

**Valid URL:** [https://api.foxsports.com/foxpolls/v1/polls?apikey=SuNgfBgmTGS2xozZbnV6FcjGGRQrR8cg&includeAnswers=true](https://api.foxsports.com/foxpolls/v1/polls?apikey=SuNgfBgmTGS2xozZbnV6FcjGGRQrR8cg&includeAnswers=true)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `apikey` | `apikey` |  |  | `Y` | Public Fox Sports feed-tier key shipped in the foxsports.com web bundle (not a secret); override only if Fox rotates it. |
| `associatedEntityIds` | `associated_entity_ids` |  |  | `Y` | Comma-separated Fox entity ids the polls are associated with. |
| `includeAnswers` | `include_answers` |  |  | `Y` | Include poll answer options. |

### Returns {#fox_api_foxpolls-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `poll_id` | Int64 | Unique identifier for the poll, issued by Fox Sports. |
| `uri` | String | Fox Sports relative resource path for the poll, made of `polls/` and the `poll_id`, such as polls/188. |
| `title` | String | Question the poll asks, such as `Which is the bigger upset?`. |
| `type` | String | Kind of item; "Poll" on every captured row. |
| `background_image_url` | String | URL of the background image for the poll. |
| `background_image_version` | Int64 |  |
| `background_image_type` | String |  |
| `background_image_alt_text` | String | Alternative text for the poll's background image. |
| `background_image_additional_urls` | String |  |
| `min_submissions_needed` | Int64 | Smallest number of submissions the poll needs; 1 on every captured poll. |
| `max_submissions_allowed` | Int64 | Largest number of submissions the poll allows; 1 on every captured poll. |
| `max_votes_per_user` | Int64 | Maximum number of votes one user can cast in the poll. |
| `cta_text` | String | Text of the call-to-action link shown with the poll, such as MLB Power Rankings. |
| `cta_url` | String | URL that the poll's call-to-action link opens, paired with the label in `cta_text`. |
| `results_display_type` | String | Setting for when the poll's results are shown, such as Immediately or SpecifiedDate. |
| `results_display_text` | String | Text message that accompanies the display of the poll's results. |
| `results_commentary` | String |  |
| `results_displayed_at` | String | Date and time set for displaying the poll's results, as an ISO 8601 UTC timestamp. |
| `authorization_type` | String |  |
| `starts_at` | String | Date and time the poll opens, as an ISO 8601 UTC timestamp. |
| `ends_at` | String |  |
| `locks_at` | String | Date and time the poll locks, as an ISO 8601 UTC timestamp. |
| `answers` | String | JSON-encoded list of the poll's answer choices, with fields such as `number`, `title`, `subtitle` and `image`. |
| `votes` | Int64 | Total number of votes cast in the poll. |
| `min_votes_to_display_post_lock` | Int64 | Minimum number of votes the poll needs for its votes to be displayed after the poll locks. |
| `ads_enabled` | Boolean | True when ads are enabled for the poll. |
| `background_image_additional_urls_resized_url` | String | URL of the resized version of the poll's background image. |
| `background_image` | String |  |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#fox_api_foxpolls-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#fox_api_foxpolls-example}

```python
fox_api_foxpolls()
```
