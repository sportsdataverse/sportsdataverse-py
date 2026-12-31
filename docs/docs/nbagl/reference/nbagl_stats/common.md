---
title: "NBA G League — G League Stats API (stats.nba.com, LeagueID=20) — Common"
sidebar_label: "Common"
sidebar_position: 3
description: "NBA G League — G League Stats API (stats.nba.com, LeagueID=20) — Common — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# NBA G League — G League Stats API (stats.nba.com, LeagueID=20) — Common

## nbagl_stats_commonallplayers

Common all players.

**Endpoint URL:** `GET https://stats.nba.com/stats/commonallplayers`

**Valid URL:** [https://stats.nba.com/stats/commonallplayers?IsOnlyCurrentSeason=0&LeagueID=20&Season=2024-25](https://stats.nba.com/stats/commonallplayers?IsOnlyCurrentSeason=0&LeagueID=20&Season=2024-25)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `IsOnlyCurrentSeason` | `is_only_current_season` |  |  | `Y` |  |
| `LeagueID` | `league_id` |  |  | `Y` |  |
| `Season` | `season` |  |  | `Y` | Season label, e.g. ``2024-25``. Defaults at call time by a calendar cutoff, the month after a season's first games, so it can lag the newest rows by a few weeks. A G League regular season starts in late December and becomes the default in January (``2025-26`` from January 2026); a draft combine (May) in June. With season type ``Playoffs`` (or ``commonplayoffseries``) it rolls over in May, after the late-March playoffs start; the G League has no All-Star rows. A month table cannot follow a lockout or pandemic calendar: pass a season then. Without one stats.nba.com answers an empty HTTP 500 or every season summed. |

### Returns {#nbagl_stats_commonallplayers-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `person_id` | Int64 | NBA Stats id of the player. |
| `display_last_comma_first` | String | Player name formatted as "Last, First". |
| `display_first_last` | String | Player name formatted as "First Last". |
| `rosterstatus` | Int64 | Roster status flag (1 = currently on a roster, 0 = not). |
| `from_year` | String | First year of the player's span in the league, as a four-digit year such as 2017. |
| `to_year` | String | Last year of the player's span in the league, as a four-digit year such as 2025. |
| `playercode` | String | URL-style player code slug used by the league's legacy stats pages. |
| `player_slug` | String | Lowercase slug of the player's name, with first and last name joined by an underscore, such as tyshawn_abbott. |
| `team_id` | Int64 | NBA Stats id of the team. |
| `team_city` | String | City or region in the team's name, such as College Park. |
| `team_name` | String | Team's name without the city, such as Skyhawks. |
| `team_abbreviation` | String | Team's three-letter abbreviation, such as OSC. |
| `team_code` | String | Lowercase slug of the player's team used in stats.nba.com URLs (e.g. 'lakers'). |
| `team_slug` | String | Lowercase slug of the team's name, such as ignite. |
| `is_nba_assigned` | Int64 | Flag indicating whether the player is currently on an NBA roster assignment (two-way and G League assignment tracking). |
| `nba_assigned_team_id` | Int64 | Team identifier of the NBA team the player is assigned to, when on assignment. |
| `games_played_flag` | String | Y/N flag for whether the player has appeared in a league game. |
| `otherleague_experience_ch` | String | Code for the player's experience in another league (e.g. G League), as reported by the stats API. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nbagl_stats_commonallplayers-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |
| `ImportError` | `curl_cffi` is not installed -- stats.nba.com / stats.wnba.com block plain `requests`, so the transport needs it (`pip install curl_cffi` or `sportsdataverse[all]`). |

### Example {#nbagl_stats_commonallplayers-example}

```python
nbagl_stats_commonallplayers(league_id='20', season='2024-25')
```

## nbagl_stats_commonplayerinfo

Common player info.

**Endpoint URL:** `GET https://stats.nba.com/stats/commonplayerinfo`

**Valid URL:** [https://stats.nba.com/stats/commonplayerinfo?LeagueID=20&PlayerID=1642443](https://stats.nba.com/stats/commonplayerinfo?LeagueID=20&PlayerID=1642443)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `LeagueID` | `league_id` |  |  | `Y` |  |
| `PlayerID` | `player_id` |  |  | `Y` |  |

### Returns {#nbagl_stats_commonplayerinfo-returns}

**`return_parsed=True`** (default) — A dict of DataFrames keyed by result-set name (`CommonPlayerInfo`, `PlayerHeadlineStats`, `AvailableSeasons`) (one table per documented key below); pass `return_as_pandas=True` for a dict of `pandas.DataFrame`s (same keys).

**CommonPlayerInfo**

| col_name | type | description |
|---|---|---|
| `person_id` | Int64 | NBA Stats id of the player. |
| `first_name` | String | Player's first name. |
| `last_name` | String | Player's last name. |
| `display_first_last` | String | NBA or WNBA Stats value for display first last in the commonplayerinfo result set. |
| `display_last_comma_first` | String | NBA or WNBA Stats value for display last comma first in the commonplayerinfo result set. |
| `display_fi_last` | String | NBA or WNBA Stats value for display fi last in the commonplayerinfo result set. |
| `player_slug` | String | Player's name as a lowercase, hyphenated slug, such as jahmir-young. |
| `birthdate` | String | Player's date of birth as an ISO timestamp string (e.g. '1984-12-30T00:00:00'). |
| `school` | String | School the player attended, such as Maryland. |
| `country` | String | Country the player is from, as listed (e.g., "USA"). |
| `last_affiliation` | String | NBA or WNBA Stats value for last affiliation in the commonplayerinfo result set. |
| `height` | String | Player's height as a feet-inches string, such as 6-0. |
| `weight` | String | Player's weight in pounds, stored as a string. |
| `season_exp` | Int64 | NBA or WNBA Stats value for season exp in the commonplayerinfo result set. |
| `jersey` | String | Player's jersey number, stored as a string. |
| `position` | String | Player's listed playing position, spelled out as a word such as Guard. |
| `rosterstatus` | String | NBA or WNBA Stats value for rosterstatus in the commonplayerinfo result set. |
| `games_played_current_season_flag` | String | Flag indicating games played current season flag for the requested NBA or WNBA Stats context. |
| `team_id` | Int64 | NBA Stats id of the team. |
| `team_name` | String | Team's name without the city, such as Skyhawks. |
| `team_abbreviation` | String | Team's three-letter abbreviation, such as OSC. |
| `team_code` | String | Lowercase slug of the player's current team used in stats.nba.com URLs (e.g. 'lakers'). |
| `team_city` | String | City or region in the team's name, such as College Park. |
| `playercode` | String | NBA or WNBA Stats value for playercode in the commonplayerinfo result set. |
| `from_year` | Int64 | Player's first season in the source's listing, by its starting year. |
| `to_year` | Int64 | Player's latest season in the source's listing, by its starting year. |
| `dleague_flag` | String | Flag indicating dleague flag for the requested NBA or WNBA Stats context. |
| `nba_flag` | String | Flag indicating NBA flag for the requested NBA or WNBA Stats context. |
| `games_played_flag` | String | Flag indicating games played flag for the requested NBA or WNBA Stats context. |
| `draft_year` | String | Year the player was drafted, as a string; 'Undrafted' when never drafted. |
| `draft_round` | String | Draft round in which the player was selected, as a string; 'Undrafted' when never drafted. |
| `draft_number` | String | Overall pick the player was selected with, as a string; 'Undrafted' when never drafted. |
| `greatest_75_flag` | String | Flag indicating greatest 75 flag for the requested NBA or WNBA Stats context. |

**PlayerHeadlineStats**

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | NBA Stats id of the player. |
| `player_name` | String | Player's full name. |
| `time_frame` | String | Season label the headline averages cover: YYYY-YY for the NBA and G League (e.g., "2025-26"), a single year for the WNBA (e.g., "2026"). |
| `pts` | Float64 | Points scored per game. |
| `ast` | Float64 | Assists per game. |
| `reb` | Float64 | Total rebounds per game. |
| `pie` | Int64 | Player Impact Estimate (PIE), the NBA Stats measure of a player's overall statistical contribution, for the season in `time_frame`. |

**AvailableSeasons**

| col_name | type | description |
|---|---|---|
| `season_id` | String | Season id: one digit for the season type, then the start year; 22024 is the 2024-25 regular season. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nbagl_stats_commonplayerinfo-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |
| `ImportError` | `curl_cffi` is not installed -- stats.nba.com / stats.wnba.com block plain `requests`, so the transport needs it (`pip install curl_cffi` or `sportsdataverse[all]`). |

### Example {#nbagl_stats_commonplayerinfo-example}

```python
nbagl_stats_commonplayerinfo(league_id='20')
```

## nbagl_stats_commonplayoffseries

Common playoff series.

**Endpoint URL:** `GET https://stats.nba.com/stats/commonplayoffseries`

**Valid URL:** [https://stats.nba.com/stats/commonplayoffseries?LeagueID=20&Season=2024-25&SeriesID=](https://stats.nba.com/stats/commonplayoffseries?LeagueID=20&Season=2024-25&SeriesID=)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `LeagueID` | `league_id` |  |  | `Y` |  |
| `Season` | `season` |  |  | `Y` | Season label, e.g. ``2024-25``. Defaults at call time by a calendar cutoff, the month after a season's first games, so it can lag the newest rows by a few weeks. A G League regular season starts in late December and becomes the default in January (``2025-26`` from January 2026); a draft combine (May) in June. With season type ``Playoffs`` (or ``commonplayoffseries``) it rolls over in May, after the late-March playoffs start; the G League has no All-Star rows. A month table cannot follow a lockout or pandemic calendar: pass a season then. Without one stats.nba.com answers an empty HTTP 500 or every season summed. |
| `SeriesID` | `series_id_nullable` |  |  | `Y` |  |

### Returns {#nbagl_stats_commonplayoffseries-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `game_id` | String | NBA Stats game id: ten digits as text, leading zeros kept; G League ids start with 20. |
| `home_team_id` | Int64 | NBA Stats id of the home team. |
| `visitor_team_id` | Int64 | NBA Stats id of the visiting team. |
| `series_id` | String | Playoff series id, the game id stem without the game sequence digit (e.g. '004230010' for the 2023-24 playoffs' first series). |
| `game_num` | Int64 | NBA or WNBA Stats value for game number in the commonplayoffseries result set. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nbagl_stats_commonplayoffseries-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |
| `ImportError` | `curl_cffi` is not installed -- stats.nba.com / stats.wnba.com block plain `requests`, so the transport needs it (`pip install curl_cffi` or `sportsdataverse[all]`). |

### Example {#nbagl_stats_commonplayoffseries-example}

```python
nbagl_stats_commonplayoffseries(league_id='20', season='2024-25')
```

## nbagl_stats_commonteamroster

Common team roster.

**Endpoint URL:** `GET https://stats.nba.com/stats/commonteamroster`

**Valid URL:** [https://stats.nba.com/stats/commonteamroster?LeagueID=20&Season=2024-25&TeamID=1612709914](https://stats.nba.com/stats/commonteamroster?LeagueID=20&Season=2024-25&TeamID=1612709914)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `LeagueID` | `league_id` |  |  | `Y` |  |
| `Season` | `season` |  |  | `Y` | Season label, e.g. ``2024-25``. Defaults at call time by a calendar cutoff, the month after a season's first games, so it can lag the newest rows by a few weeks. A G League regular season starts in late December and becomes the default in January (``2025-26`` from January 2026); a draft combine (May) in June. With season type ``Playoffs`` (or ``commonplayoffseries``) it rolls over in May, after the late-March playoffs start; the G League has no All-Star rows. A month table cannot follow a lockout or pandemic calendar: pass a season then. Without one stats.nba.com answers an empty HTTP 500 or every season summed. |
| `TeamID` | `team_id` |  |  | `Y` |  |

### Returns {#nbagl_stats_commonteamroster-returns}

**`return_parsed=True`** (default) — A dict of DataFrames keyed by result-set name (`CommonTeamRoster`, `Coaches`) (one table per documented key below); pass `return_as_pandas=True` for a dict of `pandas.DataFrame`s (same keys).

**CommonTeamRoster**

| col_name | type | description |
|---|---|---|
| `team_id` | Int64 | NBA Stats id of the team. |
| `season` | String | Season the roster belongs to, given as a four-digit year such as 2023. |
| `league_id` | String | League identifier from the stats API ("00" = NBA, "10" = WNBA, "20" = G League). |
| `player` | String | Player's full name. |
| `nickname` | String | First name the player goes by, such as AJ. |
| `player_slug` | String | Player's name in lowercase, hyphenated form, such as gabe-levin. |
| `num` | String | Jersey number as printed on the roster (string; may be blank or carry a suffix). |
| `position` | String | Player's listed position as a letter code, such as G for guard or F for forward. |
| `height` | String | Player's listed height in feet and inches, written as feet-inches, such as 6-8. |
| `weight` | String | Player's listed weight in pounds, stored as text. |
| `birth_date` | String | Player's date of birth as text with an uppercase month abbreviation, such as AUG 02, 1994. |
| `age` | Float64 | Player's age in whole years. |
| `exp` | String | Player's years of experience as listed on the roster, stored as text. |
| `school` | String | School or college listed for the player, such as Long Beach State. |
| `player_id` | Int64 | NBA Stats id of the player. |
| `how_acquired` | String | How the team acquired the player (e.g. draft, trade, free agency). |

**Coaches**

| col_name | type | description |
|---|---|---|
| `coach_id` | Int64 | NBA Stats id of the coach or staff member. |
| `team_id` | Int64 | NBA Stats id of the team. |
| `season` | String | Season the coaching staff listing is for, as a four-digit year such as 2023. |
| `first_name` | String | Coach's first name. |
| `last_name` | String | Coach's last name. |
| `coach_name` | String | Full name of a coach or staff member listed for the team, for example a head coach, assistant coach, or trainer. |
| `is_assistant` | Int64 | Integer staff-role code that accompanies coach_type. It is not a simple yes/no flag; for example, 3 appears alongside a "Trainer" entry. |
| `coach_type` | String | Text label for the staff member's role on the team's staff (e.g., "Head Coach" or "Trainer"). |
| `sort_sequence` | Int64 |  |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nbagl_stats_commonteamroster-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |
| `ImportError` | `curl_cffi` is not installed -- stats.nba.com / stats.wnba.com block plain `requests`, so the transport needs it (`pip install curl_cffi` or `sportsdataverse[all]`). |

### Example {#nbagl_stats_commonteamroster-example}

```python
nbagl_stats_commonteamroster(league_id='20', season='2024-25')
```

## nbagl_stats_commonteamyears

Common team years.

**Endpoint URL:** `GET https://stats.nba.com/stats/commonteamyears`

**Valid URL:** [https://stats.nba.com/stats/commonteamyears?LeagueID=20](https://stats.nba.com/stats/commonteamyears?LeagueID=20)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `LeagueID` | `league_id` |  |  | `Y` |  |

### Returns {#nbagl_stats_commonteamyears-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `league_id` | String | League id; 20 is the G League. |
| `team_id` | Int64 | NBA Stats id of the team. |
| `min_year` | String | First year the team is on record in the league, as a four-digit year such as 2001. |
| `max_year` | String | Most recent year the team is on record in the league, as a four-digit year such as 2026. |
| `abbreviation` | String | Three-letter abbreviation of the team, such as OKL. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nbagl_stats_commonteamyears-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |
| `ImportError` | `curl_cffi` is not installed -- stats.nba.com / stats.wnba.com block plain `requests`, so the transport needs it (`pip install curl_cffi` or `sportsdataverse[all]`). |

### Example {#nbagl_stats_commonteamyears-example}

```python
nbagl_stats_commonteamyears(league_id='20')
```
