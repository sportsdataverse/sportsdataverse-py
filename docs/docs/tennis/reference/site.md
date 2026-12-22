---
title: Tennis — ESPN site API (v2)
sidebar_label: ESPN site API (v2)
description: "Tennis — ESPN site API (v2) — endpoint reference in sdv-py, the SportsDataverse Python package."
sidebar_position: 20
toc_max_heading_level: 2
---
# Tennis — ESPN site API (v2)

`sportsdataverse.tennis` — 4 endpoints.

## espn_tennis_scoreboard

Scoreboard.

**Endpoint URL:** `GET https://site.api.espn.com/apis/site/v2/sports/tennis/atp/scoreboard`

**Valid URL:** [https://site.api.espn.com/apis/site/v2/sports/tennis/atp/scoreboard?dates=20260913&limit=500](https://site.api.espn.com/apis/site/v2/sports/tennis/atp/scoreboard?dates=20260913&limit=500)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `atp` (required; no default). `atp` (men) or `wta` (women): the two https://sports.core.api.espn.com/v2/sports/tennis/leagues lists. For a tournament both tours play, the scoreboard returns every draw under either; the `espn_tennis_game*` functions return the asked tour's draws and mixed doubles. |
| `dates` | `dates` |  |  | `Y` | One day (YYYYMMDD), a month (YYYYMM) or a season (YYYY): every tournament under way then, with all its matches, back to at least 2010. A range (YYYYMMDD-YYYYMMDD) returns only the tournaments that start or end inside it, so one that runs through the whole range is left out. |
| `week` | `week` |  |  | `Y` | Not a tennis filter; use ``dates``. |
| `seasontype` | `season_type` |  |  | `Y` | Not a tennis filter; ESPN ignores it. |
| `groups` | `groups` |  |  | `Y` | Not a tennis filter; ESPN answers HTTP 400. |
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |

### Returns {#espn_tennis_scoreboard-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `event_id` | String | ESPN event id, the tournament in one season, as text: "<tournament id>-<season>" (e.g. "189-2026"). |
| `tournament_id` | Int64 | ESPN tournament id, the same every season (e.g. 189, the US Open); the number event_id starts with. |
| `event_name` | String | Tournament name (e.g. "US Open"). |
| `event_date` | String | Start of the tournament, qualifying included, as ESPN sends it (ISO 8601, UTC). |
| `event_end_date` | String | End of the tournament as ESPN sends it (ISO 8601, UTC). |
| `event_status` | String | Tournament status name (e.g. "STATUS_FINAL", "STATUS_IN_PROGRESS", "STATUS_SCHEDULED"). |
| `season` | Int64 | Season the tournament belongs to (e.g. 2026). |
| `major` | Boolean | True for a Grand Slam tournament. |
| `match_id` | Int64 | ESPN competition id of the match; the wrappers' cid argument. |
| `match_date` | String | Scheduled start of the match as ESPN sends it (ISO 8601, UTC). |
| `time_valid` | Boolean | False when match_date is a placeholder because the start time is not set. |
| `draw` | String | Draw the match belongs to: "mens-singles", "womens-singles", "mens-doubles", "womens-doubles" or "mixed-doubles". Majors through the 2010s also have junior and senior draws (e.g. "boys-singles"). |
| `round_id` | Int64 | ESPN's number for the round (e.g. 11 for the first qualifying round). |
| `round` | String | Round name (e.g. "Round of 16", "Qualifying Final"). |
| `venue` | String | City and country of the tournament, as ESPN writes them (e.g. "New York, USA"). |
| `court` | String | Court the match is assigned to (e.g. "Court 5"); null when ESPN names none. |
| `match_status` | String | Match status name (e.g. "STATUS_FINAL", "STATUS_RETIRED", "STATUS_WALKOVER", "STATUS_SCHEDULED"). |
| `completed` | Boolean | True once the match is over, a retirement or walkover included. |
| `was_suspended` | Boolean | True when play was suspended and resumed later. |
| `winner` | Int64 | Side that won: 1 for the player_1 columns, 2 for player_2. Null before a result, and for the few walkovers ESPN completes without flagging a winner (score names one). |
| `score` | String | Result in one line, winner first (e.g. "Aneta Kucmova (CZE) bt Min Liu (CHN) 6-2 6-4"); it ends "ret" for a retirement and "w/o" for a walkover. Null before a result. A few finished matches from the 2010s keep a mid-match line ("leads 6-1 5-1"): the set columns are the result. |
| `broadcast` | String | Broadcaster ESPN lists for the match (e.g. "ESPN+"); null when it lists none. |
| `player_1_id` | Int64 | ESPN athlete id of the first side's player (the first of a doubles pair). Null while the side is undecided, and for a bye. |
| `player_1_name` | String | Name of the first side's player (the first of a doubles pair). "TBD" while undecided, "Bye" for a bye. |
| `player_1_country` | String | Country the first side's player represents, from the flag ESPN shows. |
| `player_1_partner_id` | Int64 | ESPN athlete id of the first side's second player in doubles; null in singles. |
| `player_1_partner_name` | String | Name of the first side's second player in doubles; null in singles. |
| `player_1_partner_country` | String | Country the first side's second player represents; null in singles. |
| `player_1_seed` | Int64 | Seed of the first side in this draw; null when unseeded. |
| `player_1_sets_won` | Int64 | Sets the first side won. Null for a match with no set played (a walkover, or one not started). |
| `player_1_set_1` | Int64 | Games the first side won in set 1; null when the set was not played. |
| `player_1_set_2` | Int64 | Games the first side won in set 2; null when the set was not played. |
| `player_1_set_3` | Int64 | Games the first side won in set 3; null when the set was not played. ESPN writes a doubles match tiebreak as 1-0 with its points in the tiebreak columns, or as the points themselves (10-7). |
| `player_1_set_4` | Int64 | Games the first side won in set 4; null when the set was not played. |
| `player_1_set_5` | Int64 | Games the first side won in set 5; null when the set was not played. |
| `player_1_set_1_tiebreak` | Int64 | Points the first side won in the set 1 tiebreak; null when the set had none. |
| `player_1_set_2_tiebreak` | Int64 | Points the first side won in the set 2 tiebreak; null when the set had none. |
| `player_1_set_3_tiebreak` | Int64 | Points the first side won in the set 3 tiebreak; null when the set had none. |
| `player_1_set_4_tiebreak` | Int64 | Points the first side won in the set 4 tiebreak; null when the set had none. |
| `player_1_set_5_tiebreak` | Int64 | Points the first side won in the set 5 tiebreak; null when the set had none. |
| `player_2_id` | Int64 | ESPN athlete id of the second side's player (the first of a doubles pair). Null while the side is undecided, and for a bye. |
| `player_2_name` | String | Name of the second side's player (the first of a doubles pair). "TBD" while undecided, "Bye" for a bye. |
| `player_2_country` | String | Country the second side's player represents, from the flag ESPN shows. |
| `player_2_partner_id` | Int64 | ESPN athlete id of the second side's second player in doubles; null in singles. |
| `player_2_partner_name` | String | Name of the second side's second player in doubles; null in singles. |
| `player_2_partner_country` | String | Country the second side's second player represents; null in singles. |
| `player_2_seed` | Int64 | Seed of the second side in this draw; null when unseeded. |
| `player_2_sets_won` | Int64 | Sets the second side won. Null for a match with no set played (a walkover, or one not started). |
| `player_2_set_1` | Int64 | Games the second side won in set 1; null when the set was not played. |
| `player_2_set_2` | Int64 | Games the second side won in set 2; null when the set was not played. |
| `player_2_set_3` | Int64 | Games the second side won in set 3; null when the set was not played. ESPN writes a doubles match tiebreak as 1-0 with its points in the tiebreak columns, or as the points themselves (10-7). |
| `player_2_set_4` | Int64 | Games the second side won in set 4; null when the set was not played. |
| `player_2_set_5` | Int64 | Games the second side won in set 5; null when the set was not played. |
| `player_2_set_1_tiebreak` | Int64 | Points the second side won in the set 1 tiebreak; null when the set had none. |
| `player_2_set_2_tiebreak` | Int64 | Points the second side won in the set 2 tiebreak; null when the set had none. |
| `player_2_set_3_tiebreak` | Int64 | Points the second side won in the set 3 tiebreak; null when the set had none. |
| `player_2_set_4_tiebreak` | Int64 | Points the second side won in the set 4 tiebreak; null when the set had none. |
| `player_2_set_5_tiebreak` | Int64 | Points the second side won in the set 5 tiebreak; null when the set had none. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_tennis_scoreboard-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_tennis_scoreboard-example}

```python
espn_tennis_scoreboard(league='atp', dates='20260913')
```

## espn_tennis_news

News.

**Endpoint URL:** `GET https://site.api.espn.com/apis/site/v2/sports/tennis/atp/news`

**Valid URL:** [https://site.api.espn.com/apis/site/v2/sports/tennis/atp/news?limit=50](https://site.api.espn.com/apis/site/v2/sports/tennis/atp/news?limit=50)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `atp` (required; no default). `atp` (men) or `wta` (women): the two https://sports.core.api.espn.com/v2/sports/tennis/leagues lists. For a tournament both tours play, the scoreboard returns every draw under either; the `espn_tennis_game*` functions return the asked tour's draws and mixed doubles. |
| `limit` | `limit` |  |  | `Y` | Maximum number of items to return. |
| `team` | `team` |  |  | `Y` | Not a tennis filter; a player's id returns no articles. |

### Returns {#espn_tennis_news-returns}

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
| `links_api_self_href` | String | ESPN API canonical self-link for the article resource. |
| `links_app_sportscenter_href` | String | SportsCenter app deep link. |
| `links_mobile_href` | String | Mobile article URL. |
| `links_web_href` | String | Web article URL. |
| `byline` | String | Author byline string as published by ESPN. |
| `links_api_artwork_href` | String | ESPN API URL for the artwork image associated with this news article. |
| `links_sportscenter_href` | String | Deep-link URL to this news article within the ESPN SportsCenter app or web experience. |
| `links_web_self_href` | String | Primary canonical web URL for this news article on ESPN.com. |
| `links_web_self_dsi_href` | String | Alternate canonical web URL for this news article using ESPN's DSI routing. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_tennis_news-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_tennis_news-example}

```python
espn_tennis_news(league='atp')
```

## espn_tennis_rankings

Rankings.

**Endpoint URL:** `GET https://site.api.espn.com/apis/site/v2/sports/tennis/atp/rankings`

**Valid URL:** [https://site.api.espn.com/apis/site/v2/sports/tennis/atp/rankings](https://site.api.espn.com/apis/site/v2/sports/tennis/atp/rankings)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `atp` (required; no default). `atp` (men) or `wta` (women): the two https://sports.core.api.espn.com/v2/sports/tennis/leagues lists. For a tournament both tours play, the scoreboard returns every draw under either; the `espn_tennis_game*` functions return the asked tour's draws and mixed doubles. |

### Returns {#espn_tennis_rankings-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `ranking_id` | Int64 | ESPN ranking id: 1 for the ATP singles ranking, 2 for the WTA one. |
| `ranking_name` | String | Ranking name ("ATP" or "WTA"). |
| `last_updated` | String | When ESPN last updated the ranking (ISO 8601, UTC). |
| `rank` | Int64 | Place in the ranking, 1 the best. |
| `previous_rank` | Int64 | Place in the ranking before this update. |
| `points` | Float64 | Ranking points. |
| `trend` | String | Places gained or lost since the last update, as ESPN writes it (e.g. "+2"); "-" for no change. |
| `player_id` | Int64 | ESPN athlete id of the ranked player. |
| `player_name` | String | Name of the ranked player. |
| `player_short_name` | String | Player's short name (e.g. "A. Zverev"). |
| `country` | String | Country the player represents. |
| `age` | Int64 | Player's age in years on the day of the request. |
| `birth_place` | String | Place of birth, as city and country. |
| `active` | Boolean | True while ESPN lists the player as active. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_tennis_rankings-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_tennis_rankings-example}

```python
espn_tennis_rankings(league='atp')
```

## espn_tennis_tourschedule

Tour calendar: every tournament of one season, with its champions.

**Endpoint URL:** `GET https://site.api.espn.com/apis/site/v2/sports/tennis/atp/tourschedule`

**Valid URL:** [https://site.api.espn.com/apis/site/v2/sports/tennis/atp/tourschedule?season=2026](https://site.api.espn.com/apis/site/v2/sports/tennis/atp/tourschedule?season=2026)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `atp` (required; no default). `atp` (men) or `wta` (women): the two https://sports.core.api.espn.com/v2/sports/tennis/leagues lists. For a tournament both tours play, the scoreboard returns every draw under either; the `espn_tennis_game*` functions return the asked tour's draws and mixed doubles. |
| `season` | `season` |  |  | `Y` | Season (YYYY); omitted, the latest season ESPN lists, which can be one not yet played. |

### Returns {#espn_tennis_tourschedule-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season of the calendar (e.g. 2026). |
| `event_id` | String | ESPN event id, the tournament in one season, as text: "<tournament id>-<season>" (e.g. "189-2026"). |
| `tournament_id` | Int64 | ESPN tournament id, the same every season (e.g. 189, the US Open); the number event_id starts with. |
| `event_name` | String | Tournament name (e.g. "ASB Classic"). |
| `start_date` | String | First day of the tournament as ESPN sends it (ISO 8601, UTC). |
| `end_date` | String | Last day of the tournament as ESPN sends it (ISO 8601, UTC). |
| `location` | String | Host city and country; several places are joined with " / ". |
| `major` | Boolean | True for a Grand Slam tournament. |
| `event_status` | String | Tournament status name (e.g. "STATUS_FINAL"). |
| `mens_singles_champion` | String | Men's singles champion. Null when the draw is not held or not finished. |
| `mens_singles_champion_id` | Int64 | ESPN athlete id of mens_singles_champion. |
| `womens_singles_champion` | String | Women's singles champion. Null when the draw is not held or not finished. |
| `womens_singles_champion_id` | Int64 | ESPN athlete id of womens_singles_champion. |
| `mens_doubles_champion` | String | Men's doubles champion, first player of the pair. Null when the draw is not held or not finished. |
| `mens_doubles_champion_id` | Int64 | ESPN athlete id of mens_doubles_champion. |
| `mens_doubles_champion_partner` | String | Men's doubles champion, second player of the pair. |
| `mens_doubles_champion_partner_id` | Int64 | ESPN athlete id of mens_doubles_champion_partner. |
| `womens_doubles_champion` | String | Women's doubles champion, first player of the pair. Null when the draw is not held or not finished. |
| `womens_doubles_champion_id` | Int64 | ESPN athlete id of womens_doubles_champion. |
| `womens_doubles_champion_partner` | String | Women's doubles champion, second player of the pair. |
| `womens_doubles_champion_partner_id` | Int64 | ESPN athlete id of womens_doubles_champion_partner. |
| `mixed_doubles_champion` | String | Mixed doubles champion, first player of the pair. Null when the draw is not held or not finished. |
| `mixed_doubles_champion_id` | Int64 | ESPN athlete id of mixed_doubles_champion. |
| `mixed_doubles_champion_partner` | String | Mixed doubles champion, second player of the pair. |
| `mixed_doubles_champion_partner_id` | Int64 | ESPN athlete id of mixed_doubles_champion_partner. |
| `mens_singles_defending_champion` | String | Men's singles defending champion (the previous edition's winner). Null when ESPN names none. |
| `mens_singles_defending_champion_id` | Int64 | ESPN athlete id of mens_singles_defending_champion. |
| `womens_singles_defending_champion` | String | Women's singles defending champion (the previous edition's winner). Null when ESPN names none. |
| `womens_singles_defending_champion_id` | Int64 | ESPN athlete id of womens_singles_defending_champion. |
| `mens_doubles_defending_champion` | String | Men's doubles defending champion (the previous edition's winner), first player of the pair. Null when ESPN names none. |
| `mens_doubles_defending_champion_id` | Int64 | ESPN athlete id of mens_doubles_defending_champion. |
| `mens_doubles_defending_champion_partner` | String | Men's doubles defending champion (the previous edition's winner), second player of the pair. |
| `mens_doubles_defending_champion_partner_id` | Int64 | ESPN athlete id of mens_doubles_defending_champion_partner. |
| `womens_doubles_defending_champion` | String | Women's doubles defending champion (the previous edition's winner), first player of the pair. Null when ESPN names none. |
| `womens_doubles_defending_champion_id` | Int64 | ESPN athlete id of womens_doubles_defending_champion. |
| `womens_doubles_defending_champion_partner` | String | Women's doubles defending champion (the previous edition's winner), second player of the pair. |
| `womens_doubles_defending_champion_partner_id` | Int64 | ESPN athlete id of womens_doubles_defending_champion_partner. |
| `mixed_doubles_defending_champion` | String | Mixed doubles defending champion (the previous edition's winner), first player of the pair. Null when ESPN names none. |
| `mixed_doubles_defending_champion_id` | Int64 | ESPN athlete id of mixed_doubles_defending_champion. |
| `mixed_doubles_defending_champion_partner` | String | Mixed doubles defending champion (the previous edition's winner), second player of the pair. |
| `mixed_doubles_defending_champion_partner_id` | Int64 | ESPN athlete id of mixed_doubles_defending_champion_partner. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_tennis_tourschedule-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_tennis_tourschedule-example}

```python
espn_tennis_tourschedule(league='atp', season=2026)
```
