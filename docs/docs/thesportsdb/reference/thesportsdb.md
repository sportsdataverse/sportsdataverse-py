---
title: TheSportsDB — TheSportsDB API v1 (thesportsdb.com; free test key by default, $THESPORTSDB_API_KEY to use your own)
sidebar_label: TheSportsDB API v1 (thesportsdb.com; free test key by default, $THESPORTSDB_API_KEY to use your own)
description: "TheSportsDB — TheSportsDB API v1 (thesportsdb.com; free test key by default, $THESPORTSDB_API_KEY to use your own) — endpoint reference in sdv-py, the SportsDataverse Python package."
sidebar_position: 10
toc_max_heading_level: 2
---
# TheSportsDB — TheSportsDB API v1 (thesportsdb.com; free test key by default, $THESPORTSDB_API_KEY to use your own)

`sportsdataverse.providers.thesportsdb` — 12 endpoints.

**See also** (this API family):

- [TheSportsDB API docs](https://www.thesportsdb.com/free_sports_api) — free test key 123 is the default (it returns a capped sample of each list); set $THESPORTSDB_API_KEY to use your own

## thesportsdb_event

One event.

**Endpoint URL:** `GET https://www.thesportsdb.com/api/v1/json/123/lookupevent.php`

**Valid URL:** [https://www.thesportsdb.com/api/v1/json/123/lookupevent.php?id=2267073](https://www.thesportsdb.com/api/v1/json/123/lookupevent.php?id=2267073)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `id` | `id` |  | `Y` |  | Required. Event id (idEvent from /eventsseason.php). |

### Returns {#thesportsdb_event-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `id_event` | String | Provider event identifier, stored as text (e.g., "2267073"). |
| `id_ap_ifootball` | String | Cross-reference id for the same fixture in API-Football, stored as text (e.g., "1378969"). |
| `str_timestamp` | String | Scheduled start of the event as an ISO 8601 date-time string without a time zone (e.g., "2025-08-15T19:00:00"). |
| `str_event` | String | Event name in home-vs-away form (e.g., "Liverpool vs Bournemouth"). |
| `str_event_alternate` | String | Alternate event name in away-at-home form (e.g., "Bournemouth @ Liverpool"). |
| `str_filename` | String | Provider filename-style label combining league, date and matchup (e.g., "English Premier League 2025-08-15 Liverpool vs Bournemouth"). |
| `str_sport` | String | Sport the event belongs to (e.g., "Soccer"). |
| `id_league` | String | Provider identifier of the event's league, stored as text (e.g., "4328"). |
| `str_league` | String | Name of the event's league (e.g., "English Premier League"). |
| `str_league_badge` | String | URL of the league's badge image. |
| `str_season` | String | Season label of the event (e.g., "2025-2026"). |
| `str_description_en` | String | English-language event description. Often an empty string. |
| `str_home_team` | String | Name of the home team (e.g., "Liverpool"). |
| `str_away_team` | String | Name of the away team (e.g., "Bournemouth"). |
| `int_home_score` | String | Home team's score, stored as text (e.g., "4"); null for events not yet played. |
| `int_home_score_extra` | String |  |
| `int_away_score_extra` | String |  |
| `int_round` | String | Round or matchweek number of the event within the season, stored as text (e.g., "1"). |
| `int_away_score` | String | Away team's score, stored as text (e.g., "2"); null for events not yet played. |
| `int_spectators` | String | Reported attendance, stored as text. Null when not recorded. |
| `str_official` | String | Name of the match official, when recorded. Often an empty string. |
| `str_weather` | String | Weather conditions recorded for the event. Usually null. |
| `date_event` | String | Event date in UTC as a YYYY-MM-DD string (e.g., "2025-08-15"); date_event_local holds the local date. |
| `date_event_local` | String | Event date in the venue's local time zone, as a YYYY-MM-DD string. |
| `str_time` | String | Scheduled start time in UTC as an HH:MM:SS string (e.g., "19:00:00"); str_time_local holds the local time. |
| `str_time_local` | String | Scheduled start time in the venue's local time zone, as an HH:MM:SS string (e.g., "20:00:00"). |
| `str_group` | String |  |
| `id_home_team` | String | Provider identifier of the home team, stored as text (e.g., "133602"). |
| `str_home_team_badge` | String | URL of the home team's badge image. |
| `id_away_team` | String | Provider identifier of the away team, stored as text (e.g., "134301"). |
| `str_away_team_badge` | String | URL of the away team's badge image. |
| `int_score` | String |  |
| `int_score_votes` | String |  |
| `str_result` | String |  |
| `id_venue` | String | Provider identifier of the venue, stored as text (e.g., "15407"). |
| `str_venue` | String | Name of the venue (e.g., "Anfield"). |
| `str_country` | String | Country where the event takes place (e.g., "England"). |
| `str_city` | String | City where the event takes place. Often an empty string. |
| `str_poster` | String | URL of the event's poster image. |
| `str_square` | String | URL of the event's square artwork image. |
| `str_fanart` | String | URL of the event's fan-art image. Null when none exists. |
| `str_thumb` | String | URL of the event's thumbnail image. |
| `str_banner` | String | URL of the event's banner image. |
| `str_map` | String |  |
| `str_tweet1` | String | Linked social-media post for the event. Often an empty string. |
| `str_video` | String | URL of a highlight video for the event (e.g., a YouTube link). |
| `str_status` | String | Event status code (e.g., "FT" for full time). |
| `str_postponed` | String | Whether the event was postponed, e.g. "no". |
| `str_locked` | String | Lock state of the event record on TheSportsDB (e.g., "unlocked"). |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#thesportsdb_event-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. TheSportsDB answered 404 (unknown id or route). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#thesportsdb_event-example}

```python
thesportsdb_event(id='2267073')
```

## thesportsdb_league

One league.

**Endpoint URL:** `GET https://www.thesportsdb.com/api/v1/json/123/lookupleague.php`

**Valid URL:** [https://www.thesportsdb.com/api/v1/json/123/lookupleague.php?id=4328](https://www.thesportsdb.com/api/v1/json/123/lookupleague.php?id=4328)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `id` | `id` |  | `Y` |  | Required. League id (idLeague from /all_leagues.php). |

### Returns {#thesportsdb_league-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `id_league` | String | TheSportsDB's identifier for the league. |
| `id_ap_ifootball` | String | API-Football's identifier for the league. |
| `id_ap_ifootballv3` | String | Identifier for the league in version 3 of API-Football. |
| `str_sport` | String | Sport the league plays, such as Soccer. |
| `str_league` | String | Name of the league, such as English Premier League. |
| `str_league_alternate` | String | Alternate names and related search terms for the league, separated by commas. |
| `int_division` | String |  |
| `id_cup` | String |  |
| `str_current_season` | String | Season label the provider lists as the league's current season. |
| `int_formed_year` | String | Year the league was founded. |
| `date_first_event` | String | Date of the league's first recorded event. |
| `str_gender` | String | Gender category of the competition, as labeled by the provider. |
| `str_country` | String | Country the league is based in or associated with. |
| `str_website` | String | Official website address of the league. |
| `str_facebook` | String | Address of the league's Facebook page. |
| `str_instagram` | String | Address of the league's Instagram account. |
| `str_twitter` | String | Address of the league's Twitter/X account. |
| `str_youtube` | String | Address of the league's YouTube channel. |
| `str_rss` | String | Address of an RSS news feed for the league. |
| `str_description_en` | String | Descriptive text about the league in English. |
| `str_description_de` | String | Descriptive text about the league in German. |
| `str_description_fr` | String | Descriptive text about the league in French. |
| `str_description_it` | String | Descriptive text about the league in Italian. |
| `str_description_cn` | String | Descriptive text about the league in Chinese. |
| `str_description_jp` | String | Descriptive text about the league in Japanese. |
| `str_description_ru` | String | Descriptive text about the league in Russian. |
| `str_description_es` | String | Descriptive text about the league in Spanish. |
| `str_description_pt` | String | Descriptive text about the league in Portuguese. |
| `str_description_se` | String | Descriptive text about the league in Swedish. |
| `str_description_nl` | String | Descriptive text about the league in Dutch. |
| `str_description_hu` | String | Descriptive text about the league in Hungarian. |
| `str_description_no` | String | Descriptive text about the league in Norwegian. |
| `str_description_pl` | String | Descriptive text about the league in Polish. |
| `str_description_il` | String | Descriptive text about the league in Hebrew. |
| `str_tv_rights` | String | Free-text list of the league's television broadcasters by country or region, with the years covered given for some. |
| `str_fanart1` | String | Link to the first fan-art image for the league. |
| `str_fanart2` | String | Link to the second fan-art image for the league. |
| `str_fanart3` | String | Link to the third fan-art image for the league. |
| `str_fanart4` | String | Link to the fourth fan-art image for the league. |
| `str_banner` | String | Link to the league's banner image. |
| `str_badge` | String | Link to the league's badge image. |
| `str_logo` | String | Link to the league's logo image. |
| `str_poster` | String | Link to the league's poster image. |
| `str_trophy` | String | Link to an image of the league's trophy. |
| `str_naming` | String | Template for building event names in the league, with placeholders in braces for values such as the home and away team names. |
| `str_complete` | String |  |
| `str_locked` | String | Lock status the provider gives the league's record, such as unlocked. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#thesportsdb_league-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. TheSportsDB answered 404 (unknown id or route). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#thesportsdb_league-example}

```python
thesportsdb_league(id='4328')
```

## thesportsdb_league_next_events

Next 15 events of a league.

**Endpoint URL:** `GET https://www.thesportsdb.com/api/v1/json/123/eventsnextleague.php`

**Valid URL:** [https://www.thesportsdb.com/api/v1/json/123/eventsnextleague.php?id=4328](https://www.thesportsdb.com/api/v1/json/123/eventsnextleague.php?id=4328)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `id` | `id` |  | `Y` |  | Required. League id (idLeague from /all_leagues.php). |

### Returns {#thesportsdb_league_next_events-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `id_event` | String | TheSportsDB event identifier, as a numeric string (e.g., "2494052"). |
| `id_ap_ifootball` | String | Cross-reference fixture identifier from the API-Football provider, as a numeric string; null when no mapping exists. |
| `str_timestamp` | String | Scheduled start as an ISO 8601 date-time string without an offset (e.g., "2026-10-10T11:30:00"). |
| `str_event` | String | Event title in "Home vs Away" form (e.g., "Arsenal vs Leeds United"). |
| `str_event_alternate` | String | Alternate event title in "Away @ Home" form (e.g., "Leeds United @ Arsenal"). |
| `str_filename` | String | Descriptive file-style name combining league, date and matchup (e.g., "English Premier League 2026-10-10 Arsenal vs Leeds United"). |
| `str_sport` | String | Sport the event belongs to (e.g., "Soccer"). |
| `id_league` | String | TheSportsDB league identifier, as a numeric string (e.g., "4328"). |
| `str_league` | String | Name of the league the event is played in (e.g., "English Premier League"). |
| `str_league_badge` | String | URL of the league's badge image on TheSportsDB's media host. |
| `str_season` | String | Season label for the event (e.g., "2026-2027"). |
| `str_description_en` | String |  |
| `str_home_team` | String | Name of the home team. |
| `str_away_team` | String | Name of the away team. |
| `int_home_score` | String | Home team's score as a numeric string; null for events not yet played. |
| `int_home_score_extra` | String |  |
| `int_away_score_extra` | String |  |
| `int_round` | String | Round or matchweek number within the season, as a numeric string (e.g., "6"). |
| `int_away_score` | String | Away team's score as a numeric string; null for events not yet played. |
| `int_spectators` | String | Reported attendance as a numeric string; null when not recorded. |
| `str_official` | String | Name of the match official; an empty string when none is listed. |
| `str_weather` | String |  |
| `date_event` | String | Scheduled event date as a YYYY-MM-DD string (e.g., "2026-10-10"). |
| `date_event_local` | String | Scheduled event date in local time, as a YYYY-MM-DD string. |
| `str_time` | String | Scheduled start time as an HH:MM:SS string, matching the time part of the timestamp. |
| `str_time_local` | String | Scheduled start time in local time, as an HH:MM:SS string. |
| `str_group` | String |  |
| `id_home_team` | String | TheSportsDB team identifier of the home team, as a numeric string. |
| `str_home_team_badge` | String | URL of the home team's badge image on TheSportsDB's media host. |
| `id_away_team` | String | TheSportsDB team identifier of the away team, as a numeric string. |
| `str_away_team_badge` | String | URL of the away team's badge image on TheSportsDB's media host. |
| `int_score` | String |  |
| `int_score_votes` | String |  |
| `str_result` | String |  |
| `id_venue` | String | TheSportsDB venue identifier, as a numeric string. |
| `str_venue` | String | Name of the venue hosting the event (e.g., "Emirates Stadium"). |
| `str_country` | String | Country associated with the event (e.g., "England"). |
| `str_city` | String |  |
| `str_poster` | String | URL of the event's poster artwork image; null when none exists. |
| `str_square` | String | URL of the event's square artwork image; null when none exists. |
| `str_fanart` | String |  |
| `str_thumb` | String | URL of the event's thumbnail image; null when none exists. |
| `str_banner` | String | URL of the event's banner image; null when none exists. |
| `str_map` | String |  |
| `str_tweet1` | String |  |
| `str_video` | String | URL of a YouTube video for the event. |
| `str_status` | String | Short event status code (e.g., "NS" for not started). |
| `str_postponed` | String | Whether the event has been postponed, as "yes" or "no". |
| `str_locked` | String | Lock state of the event record on TheSportsDB (e.g., "unlocked"). |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#thesportsdb_league_next_events-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. TheSportsDB answered 404 (unknown id or route). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#thesportsdb_league_next_events-example}

```python
thesportsdb_league_next_events(id='4328')
```

## thesportsdb_league_teams

Teams in a league (by league name).

**Endpoint URL:** `GET https://www.thesportsdb.com/api/v1/json/123/search_all_teams.php`

**Valid URL:** [https://www.thesportsdb.com/api/v1/json/123/search_all_teams.php?l=English+Premier+League](https://www.thesportsdb.com/api/v1/json/123/search_all_teams.php?l=English+Premier+League)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `l` | `league_name` |  | `Y` |  | Required. League name as spelled in strLeague. |

### Returns {#thesportsdb_league_teams-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `id_team` | String | TheSportsDB identifier of the team, stored as text. |
| `id_espn` | String | ESPN identifier of the team as cross-referenced by TheSportsDB, stored as text; null when unmapped. |
| `id_ap_ifootball` | String | API-Football identifier of the team as cross-referenced by TheSportsDB, stored as text; null when unmapped. |
| `int_loved` | String | Number of TheSportsDB users who have marked the team as loved, stored as text (e.g., "10"). |
| `str_team` | String | Full team name (e.g., "Arsenal"). |
| `str_team_alternate` | String | Comma-separated alternate names and aliases for the team. |
| `str_team_short` | String | Short team abbreviation (e.g., "ARS"). |
| `int_formed_year` | String | Year the team was founded, stored as a string (e.g., "1892"). |
| `str_sport` | String | Sport the team plays (e.g., "Soccer"). |
| `str_league` | String | Name of the team's primary league. |
| `id_league` | String | Identifier of the team's primary league, stored as a string. |
| `str_league2` | String | Name of the second competition the team is linked to, such as a domestic cup; null when absent. |
| `id_league2` | String | Identifier of the second competition the team is linked to; null when absent. |
| `str_league3` | String | Name of the third competition the team is linked to; null when absent. |
| `id_league3` | String | Identifier of the third competition the team is linked to; null when absent. |
| `str_league4` | String | Name of the fourth competition the team is linked to; null when absent. |
| `id_league4` | String | Identifier of the fourth competition the team is linked to; null when absent. |
| `str_league5` | String | Name of the fifth competition the team is linked to; null when absent. |
| `id_league5` | String | Identifier of the fifth competition the team is linked to; null when absent. |
| `str_league6` | String | Name of the sixth competition the team is linked to; null when absent. |
| `id_league6` | String | Identifier of the sixth competition the team is linked to; null when absent. |
| `str_league7` | String | Name of the seventh competition the team is linked to; null when absent. |
| `id_league7` | String | Identifier of the seventh competition the team is linked to; null when absent. |
| `str_division` | String | Division or conference the team belongs to within its league; often null. |
| `id_venue` | String | Identifier of the team's home venue, stored as a string. |
| `str_stadium` | String | Name of the team's home stadium (e.g., "Emirates Stadium"). |
| `str_keywords` | String | Comma-separated nicknames and search keywords associated with the team. |
| `str_rss` | String | URL of an RSS news feed for the team; often an empty string. |
| `str_location` | String | Free-text home location of the team, typically district, city and country. |
| `str_website` | String | Official team website address, usually without a URL scheme (e.g., "www.arsenal.com"). |
| `str_facebook` | String | Team Facebook page address, usually without a URL scheme. |
| `str_twitter` | String | Team Twitter/X profile address, usually without a URL scheme. |
| `str_instagram` | String | Team Instagram profile address, usually without a URL scheme. |
| `str_description_en` | String | Long-form English description of the team's history and profile. |
| `str_description_de` | String | Long-form German description of the team; null when not translated. |
| `str_description_fr` | String | Long-form French description of the team; null when not translated. |
| `str_description_cn` | String | Long-form Chinese description of the team; null when not translated. |
| `str_description_it` | String | Long-form Italian description of the team; null when not translated. |
| `str_description_jp` | String | Long-form Japanese description of the team; null when not translated. |
| `str_description_ru` | String | Long-form Russian description of the team; null when not translated. |
| `str_description_es` | String | Long-form Spanish description of the team; null when not translated. |
| `str_description_pt` | String | Long-form Portuguese description of the team; null when not translated. |
| `str_description_se` | String | Long-form Swedish description of the team; null when not translated. |
| `str_description_nl` | String | Long-form Dutch description of the team; null when not translated. |
| `str_description_hu` | String | Long-form Hungarian description of the team; null when not translated. |
| `str_description_no` | String | Long-form Norwegian description of the team; null when not translated. |
| `str_description_il` | String | Hebrew-language text description of the team; null when no Hebrew text exists. |
| `str_description_pl` | String | Long-form Polish description of the team; null when not translated. |
| `str_colour1` | String | Primary team color as a hex RGB string with leading hash (e.g., "#EF0107"). |
| `str_colour2` | String | Secondary team color as a hex RGB string with leading hash. |
| `str_colour3` | String | Tertiary team color as a hex RGB string with leading hash. |
| `str_gender` | String | Gender category of the team (e.g., "Male"). |
| `str_country` | String | Country the team is based in (e.g., "England"). |
| `str_badge` | String | URL of the team's badge/crest image (PNG). |
| `str_logo` | String | URL of the team's logo image (PNG). |
| `str_fanart1` | String | URL of the first fan-art background image for the team. |
| `str_fanart2` | String | URL of the second fan-art background image for the team. |
| `str_fanart3` | String | URL of the third fan-art background image for the team. |
| `str_fanart4` | String | URL of the fourth fan-art background image for the team. |
| `str_banner` | String | URL of the team's wide banner image. |
| `str_equipment` | String | URL of an image of the team's kit or uniform. |
| `str_youtube` | String | Team YouTube channel address, usually without a URL scheme. |
| `str_locked` | String | Editing lock status of the team record (e.g., "unlocked"). |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#thesportsdb_league_teams-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. TheSportsDB answered 404 (unknown id or route). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#thesportsdb_league_teams-example}

```python
thesportsdb_league_teams(league_name='English Premier League')
```

## thesportsdb_leagues

All leagues.

**Endpoint URL:** `GET https://www.thesportsdb.com/api/v1/json/123/all_leagues.php`

**Valid URL:** [https://www.thesportsdb.com/api/v1/json/123/all_leagues.php](https://www.thesportsdb.com/api/v1/json/123/all_leagues.php)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|

### Returns {#thesportsdb_leagues-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `id_league` | String | Unique league identifier issued by TheSportsDB, such as 4328. |
| `str_league` | String | Full name of the league, such as English Premier League. |
| `str_sport` | String | Name of the sport the league plays, such as Soccer. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#thesportsdb_leagues-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. TheSportsDB answered 404 (unknown id or route). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#thesportsdb_leagues-example}

```python
thesportsdb_leagues()
```

## thesportsdb_player

One player.

**Endpoint URL:** `GET https://www.thesportsdb.com/api/v1/json/123/lookupplayer.php`

**Valid URL:** [https://www.thesportsdb.com/api/v1/json/123/lookupplayer.php?id=34145937](https://www.thesportsdb.com/api/v1/json/123/lookupplayer.php?id=34145937)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `id` | `id` |  | `Y` |  | Required. Player id (idPlayer from /lookup_all_players.php). |

### Returns {#thesportsdb_player-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `id_player` | String | TheSportsDB unique identifier of the player, as a numeric string (e.g., "34145937"). |
| `id_team` | String | TheSportsDB identifier of the player's current primary team, as a numeric string. |
| `id_team2` | String | TheSportsDB identifier of a secondary team the player is attached to; null when there is none. |
| `id_team_national` | String | TheSportsDB identifier of the national team the player represents; null when not set. |
| `id_ap_ifootball` | String | Cross-reference identifier for the player in the API-Football service (e.g., "1917"). |
| `id_player_manager` | String | Cross-reference player-manager id the provider stores for the player; null when not set. |
| `id_wikidata` | String | Wikidata entity identifier for the player (e.g., "Q129700"). |
| `id_transfer_mkt` | String | Cross-reference identifier for the player on Transfermarkt. |
| `id_espn` | String | Cross-reference identifier for the player on ESPN. |
| `id_google` | String | Google Knowledge Graph identifier for the player, as a text path starting with `/g/`. |
| `str_nationality` | String | Player's nationality as a country name (e.g., "Italy"). |
| `str_player` | String | Player's full display name. |
| `str_player_alternate` | String | Alternate or fuller form of the player's name, such as a full birth name. |
| `str_team` | String | Name of the player's current team; free agents carry a placeholder such as "_Free Agent Soccer". |
| `str_team2` | String | Name of a secondary team the player is attached to; empty string or null when there is none. |
| `str_sport` | String | Sport the player competes in (e.g., "Soccer"). |
| `int_soccer_xml_team_id` | String | Cross-reference identifier for the player's team in the XMLSoccer data service, stored as text. |
| `date_born` | String | Player's date of birth as a YYYY-MM-DD string. |
| `date_died` | String | Player's date of death as a YYYY-MM-DD string; null for living players. |
| `str_number` | String | Player's shirt or jersey number, stored as text (e.g., "9"). |
| `date_signed` | String | Date the player signed with the current team, as a YYYY-MM-DD string. |
| `str_signing` | String | Transfer fee paid to sign the player, as free text with a currency symbol and amount; can be an empty string. |
| `str_wage` | String | Free-text wage or salary figure for the player; often empty. |
| `str_outfitter` | String | Apparel or boot sponsor the player is outfitted by; often empty. |
| `str_kit` | String | Brand and model of the boots the player wears, as free text; can be an empty string. |
| `str_agent` | String | Name of the player's agent or representative; often empty. |
| `str_birth_location` | String | Player's place of birth as free text (e.g., "Palermo, Italy"). |
| `str_death_location` | String | Player's place of death as free text; null for living players. |
| `str_ethnicity` | String | Player's ethnicity as recorded by TheSportsDB contributors. |
| `str_status` | String | Player's current career status (e.g., "Free Agent"). |
| `str_description_en` | String | English-language biography of the player as free text. |
| `str_description_de` | String | German-language biography of the player; null when no translation exists. |
| `str_description_fr` | String | French-language biography of the player; null when no translation exists. |
| `str_description_cn` | String | Chinese-language biography of the player; null when no translation exists. |
| `str_description_it` | String | Italian-language biography of the player; null when no translation exists. |
| `str_description_jp` | String | Japanese-language biography of the player; null when no translation exists. |
| `str_description_ru` | String | Russian-language biography of the player; null when no translation exists. |
| `str_description_es` | String | Spanish-language biography of the player; null when no translation exists. |
| `str_description_pt` | String | Portuguese-language biography of the player; null when no translation exists. |
| `str_description_se` | String | Swedish-language biography of the player; null when no translation exists. |
| `str_description_nl` | String | Dutch-language biography of the player; null when no translation exists. |
| `str_description_hu` | String | Hungarian-language biography of the player; null when no translation exists. |
| `str_description_no` | String | Norwegian-language biography of the player; null when no translation exists. |
| `str_description_il` | String | Hebrew-language biography of the player; null when no translation exists. |
| `str_description_pl` | String | Polish-language biography of the player; null when no translation exists. |
| `str_gender` | String | Player's gender (e.g., "Male"). |
| `str_side` | String | Player's preferred side (e.g., "Right"). |
| `str_position` | String | Player's playing position as free text (e.g., "Centre-Forward"). |
| `str_college` | String | College the player attended; null when not applicable or not recorded. |
| `str_facebook` | String | Player's Facebook page address, typically without the URL scheme. |
| `str_website` | String | Player's official website address; often empty. |
| `str_twitter` | String | Player's Twitter/X profile address, typically without the URL scheme. |
| `str_instagram` | String | Player's Instagram profile address, typically without the URL scheme. |
| `str_youtube` | String | Player's YouTube channel address; often empty. |
| `str_height` | String | Player's height as free text including its unit (e.g., "189 cm"). |
| `str_weight` | String | Player's weight as free text including its unit (e.g., "192 lbs"). |
| `int_loved` | String | Number of TheSportsDB users who have marked the player as loved, stored as text. |
| `str_thumb` | String | URL of the player's thumbnail headshot image on TheSportsDB. |
| `str_poster` | String | URL of the player's poster image on TheSportsDB; null when none exists. |
| `str_cutout` | String | URL of the player's cutout image (transparent-background PNG) on TheSportsDB. |
| `str_cartoon` | String | URL of the player's cartoon-style image on TheSportsDB; null when none exists. |
| `str_render` | String | URL of a render image of the player on TheSportsDB. |
| `str_banner` | String | URL of the player's banner image on TheSportsDB; null when none exists. |
| `str_fanart1` | String | URL of the first fan-art image for the player on TheSportsDB. |
| `str_fanart2` | String | URL of the second fan-art image for the player on TheSportsDB. |
| `str_fanart3` | String | URL of the third fan-art image for the player on TheSportsDB. |
| `str_fanart4` | String | URL of the fourth fan-art image for the player on TheSportsDB. |
| `str_creative_commons` | String | Flag indicating whether the player's image is Creative Commons licensed (e.g., "Yes"). |
| `str_creative_commons_attribution` | String | Attribution and license text for the Creative Commons player image, including author and source link. |
| `str_locked` | String | Edit-lock state of the player record on TheSportsDB (e.g., "unlocked"). |
| `str_last_name` | String | Player's last name (surname). |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#thesportsdb_player-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. TheSportsDB answered 404 (unknown id or route). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#thesportsdb_player-example}

```python
thesportsdb_player(id='34145937')
```

## thesportsdb_player_search

Search players by name.

**Endpoint URL:** `GET https://www.thesportsdb.com/api/v1/json/123/searchplayers.php`

**Valid URL:** [https://www.thesportsdb.com/api/v1/json/123/searchplayers.php?p=Danny+Welbeck](https://www.thesportsdb.com/api/v1/json/123/searchplayers.php?p=Danny+Welbeck)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `p` | `player_name` |  | `Y` |  | Required. Player name (substring search). |

### Returns {#thesportsdb_player_search-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `id_player` | String | Provider player identifier, stored as a numeric string (e.g., "34145395"). |
| `id_team` | String | Provider identifier of the player's team, stored as a numeric string (e.g., "133610"). |
| `str_player` | String | Full name of the player matched by the search (e.g., "Danny Welbeck"). |
| `str_team` | String | Name of the team the player is listed with (e.g., "Chelsea"). |
| `str_sport` | String | Sport the player competes in (e.g., "Soccer"). |
| `str_thumb` | String | URL of the player's thumbnail photo. |
| `str_cutout` | String | URL of the player's cutout image, a background-free PNG. |
| `str_nationality` | String | Country of nationality listed for the player (e.g., "England"). |
| `date_born` | String | Player's date of birth as a YYYY-MM-DD string. |
| `str_status` | String | Player's career status label (e.g., "Active"). |
| `str_gender` | String | Gender listed for the player (e.g., "Male"). |
| `str_position` | String | Playing position listed for the player (e.g., "Centre-Forward"). |
| `relevance` | String | Search relevance score for the match, stored as a decimal string (e.g., "30.17"). |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#thesportsdb_player_search-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. TheSportsDB answered 404 (unknown id or route). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#thesportsdb_player_search-example}

```python
thesportsdb_player_search(player_name='Danny Welbeck')
```

## thesportsdb_season_events

Events of a league-season.

**Endpoint URL:** `GET https://www.thesportsdb.com/api/v1/json/123/eventsseason.php`

**Valid URL:** [https://www.thesportsdb.com/api/v1/json/123/eventsseason.php?id=4328&s=2025-2026](https://www.thesportsdb.com/api/v1/json/123/eventsseason.php?id=4328&s=2025-2026)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `id` | `id` |  | `Y` |  | Required. League id (idLeague from /all_leagues.php). |
| `s` | `season` |  |  | `Y` | Season label, e.g. 2025-2026; omitted, the API answers the current season. |

### Returns {#thesportsdb_season_events-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `id_event` | String | TheSportsDB event identifier, stored as a numeric string (e.g., "2267073"). |
| `str_event` | String | Event title in home-vs-away form (e.g., "Liverpool vs Bournemouth"). |
| `str_event_alternate` | String | Alternate event title in away-at-home form (e.g., "Bournemouth @ Liverpool"). |
| `str_season` | String | Season label the event belongs to (e.g., "2025-2026"). |
| `id_league` | String | TheSportsDB league identifier, stored as a numeric string (e.g., "4328"). |
| `str_league` | String | Name of the league the event is played in (e.g., "English Premier League"). |
| `str_league_badge` | String | URL of the league's badge image. |
| `str_sport` | String | Sport of the event (e.g., "Soccer"). |
| `str_home_team` | String | Name of the home team (e.g., "Liverpool"). |
| `str_away_team` | String | Name of the away team (e.g., "Bournemouth"). |
| `id_home_team` | String | TheSportsDB team identifier of the home team, stored as a numeric string. |
| `id_away_team` | String | TheSportsDB team identifier of the away team, stored as a numeric string. |
| `int_round` | String | Round or matchday number of the event within the season, stored as a string (e.g., "1"). |
| `int_home_score` | String | Home team's final or current score, stored as a string. |
| `int_away_score` | String | Away team's final or current score, stored as a string. |
| `str_timestamp` | String | Scheduled start as an ISO 8601 date-time string without offset (e.g., "2025-08-15T19:00:00"); its date and time match date_event and str_time rather than the local fields. |
| `date_event` | String | Scheduled event date as a YYYY-MM-DD string, on the same clock as str_time rather than the local date. |
| `date_event_local` | String | Event date in the venue's local time zone as a YYYY-MM-DD string. |
| `str_time` | String | Scheduled start time as an HH:MM:SS string, on the same clock as date_event and str_timestamp; compare str_time_local for the venue's local time. |
| `str_time_local` | String | Scheduled start time in the venue's local time zone as an HH:MM:SS string (e.g., "20:00:00"). |
| `str_home_team_badge` | String | URL of the home team's badge image. |
| `str_away_team_badge` | String | URL of the away team's badge image. |
| `str_venue` | String | Name of the venue hosting the event (e.g., "Anfield"). |
| `str_country` | String | Country where the event is played (e.g., "England"). |
| `str_thumb` | String | URL of the event's thumbnail image. |
| `str_poster` | String | URL of the event's poster image. |
| `str_video` | String | URL of a video for the event, such as a YouTube link. |
| `str_postponed` | String | Whether the event was postponed, as a string such as "no". |
| `str_filename` | String | Descriptive file-name string combining league, date and matchup (e.g., "English Premier League 2025-08-15 Liverpool vs Bournemouth"). |
| `str_status` | String | Event status code (e.g., "FT" for full time). |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#thesportsdb_season_events-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. TheSportsDB answered 404 (unknown id or route). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#thesportsdb_season_events-example}

```python
thesportsdb_season_events(id='4328', season='2025-2026')
```

## thesportsdb_sports

All sports.

**Endpoint URL:** `GET https://www.thesportsdb.com/api/v1/json/123/all_sports.php`

**Valid URL:** [https://www.thesportsdb.com/api/v1/json/123/all_sports.php](https://www.thesportsdb.com/api/v1/json/123/all_sports.php)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|

### Returns {#thesportsdb_sports-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `id_sport` | String | TheSportsDB numeric identifier for the sport, stored as a string (e.g., "102"). |
| `str_sport` | String | Name of the sport as TheSportsDB labels it (e.g., "Soccer"). |
| `str_format` | String | Competition format of the sport, describing how participants face off (e.g., "TeamvsTeam"). |
| `str_sport_thumb` | String | URL of the sport's thumbnail image on TheSportsDB. |
| `str_sport_thumb_bw` | String | URL of the black-and-white version of the sport's thumbnail image on TheSportsDB. |
| `str_sport_icon_green` | String | URL of the sport's green PNG icon on TheSportsDB. |
| `str_sport_description` | String | Free-text prose description of the sport. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#thesportsdb_sports-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. TheSportsDB answered 404 (unknown id or route). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#thesportsdb_sports-example}

```python
thesportsdb_sports()
```

## thesportsdb_table

League table.

**Endpoint URL:** `GET https://www.thesportsdb.com/api/v1/json/123/lookuptable.php`

**Valid URL:** [https://www.thesportsdb.com/api/v1/json/123/lookuptable.php?l=4328&s=2025-2026](https://www.thesportsdb.com/api/v1/json/123/lookuptable.php?l=4328&s=2025-2026)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `l` | `league_id` |  | `Y` |  | Required. League id (idLeague from /all_leagues.php). |
| `s` | `season` |  |  | `Y` | Season label, e.g. 2025-2026; omitted, the API answers the current season. |

### Returns {#thesportsdb_table-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `id_standing` | String | Identifier of this standings-row record, stored as a string (e.g., "9765486"). |
| `int_rank` | String | Team's position in the table, as a string (e.g., "1"). |
| `id_team` | String | TheSportsDB identifier of the team in this standings row, stored as a string, such as 133604. |
| `str_team` | String | Name of the team in this standings row (e.g., "Arsenal"). |
| `str_badge` | String | URL of the team's badge image, served at the provider's "tiny" size. |
| `id_league` | String | Identifier of the league the table belongs to, stored as a string (e.g., "4328"). |
| `str_league` | String | Name of the league the table belongs to (e.g., "English Premier League"). |
| `str_season` | String | Season of the table in start-end year form (e.g., "2025-2026"). |
| `str_group` | String | Group or table name the row is listed under (e.g., "Premier League"). |
| `str_form` | String | Recent results as a string of W/D/L letters, one per match (e.g., "WWWWW"). |
| `str_description` | String | Qualification or relegation note attached to the table position (e.g., "Promotion - Champions League (League phase)"). |
| `int_played` | String | Matches played by the team, as a string. |
| `int_win` | String | Matches won by the team, as a string. |
| `int_loss` | String | Matches lost by the team, as a string. |
| `int_draw` | String | Matches drawn by the team, as a string. |
| `int_goals_for` | String | Goals scored by the team, as a string. |
| `int_goals_against` | String | Goals conceded by the team, as a string. |
| `int_goal_difference` | String | Goals scored minus goals conceded, as a string. |
| `int_points` | String | League points accumulated by the team, as a string. |
| `date_updated` | String | Date and time the standings data was last updated, as a `YYYY-MM-DD HH:MM:SS` string with no time zone given. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#thesportsdb_table-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. TheSportsDB answered 404 (unknown id or route). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#thesportsdb_table-example}

```python
thesportsdb_table(league_id='4328', season='2025-2026')
```

## thesportsdb_team

One team.

**Endpoint URL:** `GET https://www.thesportsdb.com/api/v1/json/123/lookupteam.php`

**Valid URL:** [https://www.thesportsdb.com/api/v1/json/123/lookupteam.php?id=133604](https://www.thesportsdb.com/api/v1/json/123/lookupteam.php?id=133604)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `id` | `id` |  | `Y` |  | Required. Team id (idTeam from /search_all_teams.php). |

### Returns {#thesportsdb_team-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `id_team` | String | TheSportsDB identifier of the team, stored as text (e.g., "133604"). |
| `id_espn` | String | ESPN identifier of the team as cross-referenced by TheSportsDB, stored as text (e.g., "359"). |
| `id_ap_ifootball` | String | API-Football identifier of the team as cross-referenced by TheSportsDB, stored as text (e.g., "42"). |
| `int_loved` | String | Number of TheSportsDB users who have marked the team as loved, stored as text (e.g., "10"). |
| `str_team` | String | Primary name of the team (e.g., "Arsenal"). |
| `str_team_alternate` | String | Comma-separated alternate names and aliases for the team (e.g., "Arsenal Football Club, AFC, Arsenal FC"). |
| `str_team_short` | String | Short abbreviation of the team name (e.g., "ARS"). |
| `int_formed_year` | String | Year the team was founded, stored as text (e.g., "1892"). |
| `str_sport` | String | Sport the team plays (e.g., "Soccer"). |
| `str_league` | String | Name of the team's primary league (e.g., "English Premier League"). |
| `id_league` | String | TheSportsDB identifier of the team's primary league, stored as text (e.g., "4328"). |
| `str_league2` | String | Name of the second league or competition the team is linked to (e.g., "FA Cup"); null or empty when there is none. |
| `id_league2` | String | TheSportsDB identifier of the team's second linked league or competition, stored as text; null or empty when there is none. |
| `str_league3` | String | Name of the third league or competition the team is linked to (e.g., "EFL Cup"); null or empty when there is none. |
| `id_league3` | String | TheSportsDB identifier of the team's third linked league or competition, stored as text; null or empty when there is none. |
| `str_league4` | String | Name of the fourth league or competition the team is linked to (e.g., "UEFA Champions League"); null or empty when there is none. |
| `id_league4` | String | TheSportsDB identifier of the team's fourth linked league or competition, stored as text; null or empty when there is none. |
| `str_league5` | String | Name of the fifth league or competition the team is linked to (e.g., "Emirates Cup"); null or empty when there is none. |
| `id_league5` | String | TheSportsDB identifier of the team's fifth linked league or competition, stored as text; null or empty when there is none. |
| `str_league6` | String | Name of the sixth league or competition the team is linked to (e.g., "Club Friendlies"); null or empty when there is none. |
| `id_league6` | String | TheSportsDB identifier of the team's sixth linked league or competition, stored as text; null or empty when there is none. |
| `str_league7` | String | Name of the seventh league or competition the team is linked to (e.g., "FA Community Shield"); null or empty when there is none. |
| `id_league7` | String | TheSportsDB identifier of the team's seventh linked league or competition, stored as text; null or empty when there is none. |
| `str_division` | String | Name of the division the team belongs to within its league; null when the team has no division. |
| `id_venue` | String | TheSportsDB identifier of the team's home venue, stored as text (e.g., "15528"). |
| `str_stadium` | String | Name of the team's home stadium (e.g., "Emirates Stadium"). |
| `str_keywords` | String | Comma-separated keywords and nicknames associated with the team (e.g., "Gunners, Gooners"). |
| `str_rss` | String | URL of an RSS news feed for the team; empty string when none is recorded. |
| `str_location` | String | Place where the team is based, as free text (e.g., "Holloway, London, England"). |
| `str_website` | String | Official website address of the team, usually without a scheme (e.g., "www.arsenal.com"). |
| `str_facebook` | String | Address of the team's Facebook page, usually without a scheme (e.g., "www.facebook.com/Arsenal"). |
| `str_twitter` | String | Address of the team's Twitter/X profile, usually without a scheme (e.g., "twitter.com/arsenal"). |
| `str_instagram` | String | Address of the team's Instagram profile, usually without a scheme (e.g., "instagram.com/arsenal"). |
| `str_description_en` | String | English-language text description and history of the team. |
| `str_description_de` | String | German-language text description of the team; null when no German text exists. |
| `str_description_fr` | String | French-language text description of the team; null when no French text exists. |
| `str_description_cn` | String | Chinese-language text description of the team; null when no Chinese text exists. |
| `str_description_it` | String | Italian-language text description of the team; null when no Italian text exists. |
| `str_description_jp` | String | Japanese-language text description of the team; null when no Japanese text exists. |
| `str_description_ru` | String | Russian-language text description of the team; null when no Russian text exists. |
| `str_description_es` | String | Spanish-language text description of the team; null when no Spanish text exists. |
| `str_description_pt` | String | Portuguese-language text description of the team; null when no Portuguese text exists. |
| `str_description_se` | String | Swedish-language text description of the team; null when no Swedish text exists. |
| `str_description_nl` | String | Dutch-language text description of the team; null when no Dutch text exists. |
| `str_description_hu` | String | Hungarian-language text description of the team; null when no Hungarian text exists. |
| `str_description_no` | String | Norwegian-language text description of the team; null when no Norwegian text exists. |
| `str_description_il` | String | Hebrew-language text description of the team; null when no Hebrew text exists. |
| `str_description_pl` | String | Polish-language text description of the team; null when no Polish text exists. |
| `str_colour1` | String | Primary team color as a hex RGB string with leading hash (e.g., "#EF0107"). |
| `str_colour2` | String | Secondary team color as a hex RGB string with leading hash (e.g., "#fbffff"). |
| `str_colour3` | String | Tertiary team color as a hex RGB string with leading hash (e.g., "#013373"). |
| `str_gender` | String | Gender category of the team (e.g., "Male"). |
| `str_country` | String | Country the team is based in (e.g., "England"). |
| `str_badge` | String | URL of the team's badge/crest image hosted by TheSportsDB. |
| `str_logo` | String | URL of the team's logo image hosted by TheSportsDB. |
| `str_fanart1` | String | URL of the first fan-art image for the team hosted by TheSportsDB. |
| `str_fanart2` | String | URL of the second fan-art image for the team hosted by TheSportsDB. |
| `str_fanart3` | String | URL of the third fan-art image for the team hosted by TheSportsDB. |
| `str_fanart4` | String | URL of the fourth fan-art image for the team hosted by TheSportsDB. |
| `str_banner` | String | URL of the team's banner image hosted by TheSportsDB. |
| `str_equipment` | String | URL of an image of the team's kit/equipment hosted by TheSportsDB. |
| `str_youtube` | String | Address of the team's YouTube channel, usually without a scheme (e.g., "www.youtube.com/user/ArsenalTour"). |
| `str_locked` | String | Edit-lock status of the team record on TheSportsDB (e.g., "unlocked"). |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#thesportsdb_team-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. TheSportsDB answered 404 (unknown id or route). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#thesportsdb_team-example}

```python
thesportsdb_team(id='133604')
```

## thesportsdb_team_players

Players of a team.

**Endpoint URL:** `GET https://www.thesportsdb.com/api/v1/json/123/lookup_all_players.php`

**Valid URL:** [https://www.thesportsdb.com/api/v1/json/123/lookup_all_players.php?id=133604](https://www.thesportsdb.com/api/v1/json/123/lookup_all_players.php?id=133604)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `id` | `id` |  | `Y` |  | Required. Team id (idTeam from /search_all_teams.php). |

### Returns {#thesportsdb_team_players-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `id_player` | String | Provider's unique player identifier, as a numeric string (e.g., "34433685"). |
| `id_team` | String | Provider's identifier of the player's primary team, as a numeric string (e.g., "133604"). |
| `id_team2` | String | Provider's identifier of a secondary team for the player; null when there is none. |
| `id_team_national` | String | Provider's identifier of the player's national team; null when not set. |
| `id_ap_ifootball` | String | Cross-reference id of the player in API-Football; null when not mapped. |
| `id_player_manager` | String | Cross-reference player-manager id the provider stores for the player; null when not set. |
| `id_wikidata` | String | Wikidata entity id of the player (e.g., "Q9144353"); null when not mapped. |
| `id_transfer_mkt` | String | Cross-reference id of the player on Transfermarkt; null when not mapped. |
| `id_espn` | String | Cross-reference id of the player on ESPN; null when not mapped. |
| `id_google` | String | Cross-reference Google knowledge-graph id of the player; null when not mapped. |
| `str_nationality` | String | Player's nationality as a country name (e.g., "The Netherlands"). |
| `str_player` | String | Full display name of the player. |
| `str_player_alternate` | String | Alternate spelling or name for the player; empty string when none. |
| `str_team` | String | Name of the player's primary team (e.g., "Arsenal"). |
| `str_team2` | String | Name of a secondary team for the player; empty string when none. |
| `str_sport` | String | Sport the player is associated with (e.g., "Soccer"). |
| `int_soccer_xml_team_id` | String | Soccer-XML feed team id cross-reference, stored as text; null when not mapped. |
| `date_born` | String | Player's date of birth as a YYYY-MM-DD string (e.g., "1970-08-05"). |
| `date_died` | String | Player's date of death as a YYYY-MM-DD string; null for living players. |
| `str_number` | String | Player's shirt or jersey number as text; empty string when not set. |
| `date_signed` | String | Date the player signed with the team; null when not recorded. |
| `str_signing` | String | Free-text signing or transfer details for the player; empty string when not set. |
| `str_wage` | String | Free-text wage information for the player; empty string when not set. |
| `str_outfitter` | String | Kit or apparel outfitter associated with the player; empty string when not set. |
| `str_kit` | String | Kit details for the player; empty string when not set. |
| `str_agent` | String | Name of the player's agent; empty string when not set. |
| `str_birth_location` | String | Place of birth as city and country text (e.g., "Rotterdam, Netherlands"). |
| `str_death_location` | String | Place of death as free text; null for living players. |
| `str_ethnicity` | String | Ethnicity label the provider records for the player (e.g., "White"). |
| `str_status` | String | Player's current status label (e.g., "Coaching"). |
| `str_description_en` | String | English-language biography text for the player. |
| `str_description_de` | String | German-language biography text for the player; null when not provided. |
| `str_description_fr` | String | French-language biography text for the player; null when not provided. |
| `str_description_cn` | String | Chinese-language biography text for the player; null when not provided. |
| `str_description_it` | String | Italian-language biography text for the player; null when not provided. |
| `str_description_jp` | String | Japanese-language biography text for the player; null when not provided. |
| `str_description_ru` | String | Russian-language biography text for the player; null when not provided. |
| `str_description_es` | String | Spanish-language biography text for the player; null when not provided. |
| `str_description_pt` | String | Portuguese-language biography text for the player; null when not provided. |
| `str_description_se` | String | Swedish-language biography text for the player; null when not provided. |
| `str_description_nl` | String | Dutch-language biography text for the player; null when not provided. |
| `str_description_hu` | String | Hungarian-language biography text for the player; null when not provided. |
| `str_description_no` | String | Norwegian-language biography text for the player; null when not provided. |
| `str_description_il` | String | Biography text for the player in the provider's "IL" language field; null when not provided. |
| `str_description_pl` | String | Polish-language biography text for the player; null when not provided. |
| `str_gender` | String | Player's gender label (e.g., "Male"). |
| `str_side` | String | Player's preferred side (e.g., "Right"). |
| `str_position` | String | Player's position or roster role (e.g., "Assistant Coach"). |
| `str_college` | String | College the player attended; null when not recorded. |
| `str_facebook` | String | Facebook page URL or handle for the player; empty string when not set. |
| `str_website` | String | Personal website URL for the player; empty string when not set. |
| `str_twitter` | String | Twitter/X profile URL or handle for the player; empty string when not set. |
| `str_instagram` | String | Instagram profile URL or handle for the player; empty string when not set. |
| `str_youtube` | String | YouTube channel URL for the player; empty string when not set. |
| `str_height` | String | Player height as free text, often metric with imperial in parentheses (e.g., "1.72 m (5 ft 8 in)"). |
| `str_weight` | String | Player weight as free text; empty string when not set. |
| `int_loved` | String | Number of user 'loves' the player has received on the provider site, stored as text (e.g., "0"). |
| `str_thumb` | String | URL of the player's thumbnail image. |
| `str_poster` | String | URL of the player's poster image; null when none. |
| `str_cutout` | String | URL of the player's cutout image (transparent-background PNG). |
| `str_cartoon` | String | URL of a cartoon-style image of the player; null when none. |
| `str_render` | String | URL of a render image of the player; null when none. |
| `str_banner` | String | URL of the player's banner image; null when none. |
| `str_fanart1` | String | URL of the first fan-art image for the player; null when none. |
| `str_fanart2` | String | URL of the second fan-art image for the player; null when none. |
| `str_fanart3` | String | URL of the third fan-art image for the player; null when none. |
| `str_fanart4` | String | URL of the fourth fan-art image for the player; null when none. |
| `str_creative_commons` | String | Whether the player's images are Creative Commons licensed, as "Yes" or "No". |
| `str_creative_commons_attribution` | String | Attribution text required for Creative Commons images; null when not applicable. |
| `str_locked` | String | Edit-lock state of the player record on the provider site (e.g., "unlocked"). |
| `str_last_name` | String | Player's family name (e.g., "Stuivenberg"). |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#thesportsdb_team_players-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. TheSportsDB answered 404 (unknown id or route). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#thesportsdb_team_players-example}

```python
thesportsdb_team_players(id='133604')
```
