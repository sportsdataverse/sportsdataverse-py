---
title: "NBA — NBA Stats API (stats.nba.com) — Other: alltimeleadersgrids–hustlestatsboxscore"
sidebar_label: "Other: alltimeleadersgrids–hustlestatsboxscore"
sidebar_position: 30
description: "NBA — NBA Stats API (stats.nba.com) — Other: alltimeleadersgrids–hustlestatsboxscore — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# NBA — NBA Stats API (stats.nba.com) — Other: alltimeleadersgrids–hustlestatsboxscore

## nba_stats_alltimeleadersgrids

All time leaders grids.

**Endpoint URL:** `GET https://stats.nba.com/stats/alltimeleadersgrids`

**Valid URL:** [https://stats.nba.com/stats/alltimeleadersgrids?LeagueID=00&PerMode=PerGame&SeasonType=Regular+Season&TopX=10](https://stats.nba.com/stats/alltimeleadersgrids?LeagueID=00&PerMode=PerGame&SeasonType=Regular+Season&TopX=10)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `LeagueID` | `league_id` |  |  | `Y` |  |
| `PerMode` | `per_mode_simple` |  |  | `Y` |  |
| `SeasonType` | `season_type` |  |  | `Y` | Season type, a label: ``Regular Season``, ``Pre Season``, ``Playoffs``, ``PlayIn`` or ``All Star`` (each endpoint takes a subset). Not ESPN's numeric code: ``3`` is HTTP 400. A default season follows it: ``Playoffs`` / ``PlayIn`` roll over in May (NBA, G League), ``All Star`` in March (NBA). |
| `TopX` | `topx` |  |  | `Y` |  |

### Returns {#nba_stats_alltimeleadersgrids-returns}

**`return_parsed=True`** (default) — A dict of DataFrames keyed by result-set name (`GPLeaders`, `PTSLeaders`, `ASTLeaders`, `STLLeaders`, `OREBLeaders`, `DREBLeaders`, `REBLeaders`, `BLKLeaders`, `FGMLeaders`, `FGALeaders`, `FG_PCTLeaders`, `TOVLeaders`, `FG3MLeaders`, `FG3ALeaders`, `FG3_PCTLeaders`, `PFLeaders`, `FTMLeaders`, `FTALeaders`, `FT_PCTLeaders`) (one table per documented key below); pass `return_as_pandas=True` for a dict of `pandas.DataFrame`s (same keys).

**GPLeaders**

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | Unique player identifier. |
| `player_name` | String | Player name. |
| `gp` | Int64 | Games played. |
| `gp_rank` | Int64 |  |
| `is_active_flag` | String | Flag indicating whether the player is currently active in the league. |

**PTSLeaders**

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | Unique player identifier. |
| `player_name` | String | Player name. |
| `pts` | Float64 | Points scored. |
| `pts_rank` | Int64 |  |
| `is_active_flag` | String | Flag indicating whether the player is currently active in the league. |

**ASTLeaders**

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | Unique player identifier. |
| `player_name` | String | Player name. |
| `ast` | Float64 | Assists. |
| `ast_rank` | Int64 |  |
| `is_active_flag` | String | Flag indicating whether the player is currently active in the league. |

**STLLeaders**

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | Unique player identifier. |
| `player_name` | String | Player name. |
| `stl` | Float64 | Steals. |
| `stl_rank` | Int64 |  |
| `is_active_flag` | String | Flag indicating whether the player is currently active in the league. |

**OREBLeaders**

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | Unique player identifier. |
| `player_name` | String | Player name. |
| `oreb` | Float64 | Offensive rebounds. |
| `oreb_rank` | Int64 |  |
| `is_active_flag` | String | Flag indicating whether the player is currently active in the league. |

**DREBLeaders**

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | Unique player identifier. |
| `player_name` | String | Player name. |
| `dreb` | Float64 | Defensive rebounds. |
| `dreb_rank` | Int64 |  |
| `is_active_flag` | String | Flag indicating whether the player is currently active in the league. |

**REBLeaders**

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | Unique player identifier. |
| `player_name` | String | Player name. |
| `reb` | Float64 | Rebounds per game. |
| `reb_rank` | Int64 |  |
| `is_active_flag` | String | Flag indicating whether the player is currently active in the league. |

**BLKLeaders**

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | Unique player identifier. |
| `player_name` | String | Player name. |
| `blk` | Float64 | Blocks. |
| `blk_rank` | Int64 |  |
| `is_active_flag` | String | Flag indicating whether the player is currently active in the league. |

**FGMLeaders**

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | Unique player identifier. |
| `player_name` | String | Player name. |
| `fgm` | Float64 | Field goals made. |
| `fgm_rank` | Int64 |  |
| `is_active_flag` | String | Flag indicating whether the player is currently active in the league. |

**FGALeaders**

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | Unique player identifier. |
| `player_name` | String | Player name. |
| `fga` | Float64 | Field goal attempts. |
| `fga_rank` | Int64 |  |
| `is_active_flag` | String | Flag indicating whether the player is currently active in the league. |

**FG_PCTLeaders**

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | Unique player identifier. |
| `player_name` | String | Player name. |
| `fg_pct` | Float64 | Field goal percentage (0-1). |
| `fg_pct_rank` | Int64 |  |
| `is_active_flag` | String | Flag indicating whether the player is currently active in the league. |

**TOVLeaders**

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | Unique player identifier. |
| `player_name` | String | Player name. |
| `tov` | Float64 | Turnovers. |
| `tov_rank` | Int64 | All-time league rank of the player's career turnover total on the leaders grid. |
| `is_active_flag` | String | Flag indicating whether the player is currently active in the league. |

**FG3MLeaders**

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | Unique player identifier. |
| `player_name` | String | Player name. |
| `fg3_m` | Float64 | Three-point field goals made. |
| `fg3_m_rank` | Int64 |  |
| `is_active_flag` | String | Flag indicating whether the player is currently active in the league. |

**FG3ALeaders**

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | Unique player identifier. |
| `player_name` | String | Player name. |
| `fg3_a` | Float64 | Three-point field goal attempts. |
| `fg3_a_rank` | Int64 |  |
| `is_active_flag` | String | Flag indicating whether the player is currently active in the league. |

**FG3_PCTLeaders**

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | Unique player identifier. |
| `player_name` | String | Player name. |
| `fg3_pct` | Float64 | Three-point field goal percentage (0-1). |
| `fg3_pct_rank` | Int64 |  |
| `is_active_flag` | String | Flag indicating whether the player is currently active in the league. |

**PFLeaders**

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | Unique player identifier. |
| `player_name` | String | Player name. |
| `pf` | Float64 | Personal fouls. |
| `pf_rank` | Int64 |  |
| `is_active_flag` | String | Flag indicating whether the player is currently active in the league. |

**FTMLeaders**

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | Unique player identifier. |
| `player_name` | String | Player name. |
| `ftm` | Float64 | Free throws made. |
| `ftm_rank` | Int64 |  |
| `is_active_flag` | String | Flag indicating whether the player is currently active in the league. |

**FTALeaders**

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | Unique player identifier. |
| `player_name` | String | Player name. |
| `fta` | Float64 | Free throw attempts. |
| `fta_rank` | Int64 |  |
| `is_active_flag` | String | Flag indicating whether the player is currently active in the league. |

**FT_PCTLeaders**

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | Unique player identifier. |
| `player_name` | String | Player name. |
| `ft_pct` | Float64 | Free throw percentage (0-1). |
| `ft_pct_rank` | Int64 |  |
| `is_active_flag` | String | Flag indicating whether the player is currently active in the league. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nba_stats_alltimeleadersgrids-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |
| `ImportError` | `curl_cffi` is not installed -- stats.nba.com / stats.wnba.com block plain `requests`, so the transport needs it (`pip install curl_cffi` or `sportsdataverse[all]`). |

### Example {#nba_stats_alltimeleadersgrids-example}

```python
nba_stats_alltimeleadersgrids(league_id='00')
```

## nba_stats_assistleaders

Assist leaders.

**Endpoint URL:** `GET https://stats.nba.com/stats/assistleaders`

**Valid URL:** [https://stats.nba.com/stats/assistleaders?LeagueID=00&PerMode=PerGame&PlayerOrTeam=Team&Season=2024-25&SeasonType=Regular+Season](https://stats.nba.com/stats/assistleaders?LeagueID=00&PerMode=PerGame&PlayerOrTeam=Team&Season=2024-25&SeasonType=Regular+Season)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `LeagueID` | `league_id` |  |  | `Y` |  |
| `PerMode` | `per_mode_simple` |  |  | `Y` |  |
| `PlayerOrTeam` | `player_or_team` |  |  | `Y` |  |
| `Season` | `season` |  |  | `Y` | Season label, e.g. ``2024-25``. Defaults at call time by a calendar cutoff, the month after a season's first games, so it can lag the newest rows by a few weeks. An NBA season tips off in late October and becomes the default in November (``2025-26`` through October 2026, ``2026-27`` from November 2026); a G League season (regular season from late December) in January; a Summer League (played in July, which stats.nba.com labels ``2026-27`` in 2026) in August; a draft combine (May) in June; a draft (``drafthistory``, a year; late June) in July. With season type ``Playoffs`` / ``PlayIn`` (or ``commonplayoffseries``) the NBA and the G League roll over in May, after their playoffs start; with ``All Star`` the NBA rolls over in March, after the February game (the G League has no All-Star rows and keeps its own rule). A month table cannot follow a lockout or pandemic calendar (1998-99, 2011-12, 2020-21): pass a season then. Without one stats.nba.com answers an empty HTTP 500 or every season summed. |
| `SeasonType` | `season_type_playoffs` |  |  | `Y` | Season type, a label: ``Regular Season``, ``Pre Season``, ``Playoffs``, ``PlayIn`` or ``All Star`` (each endpoint takes a subset). Not ESPN's numeric code: ``3`` is HTTP 400. A default season follows it: ``Playoffs`` / ``PlayIn`` roll over in May (NBA, G League), ``All Star`` in March (NBA). |

### Returns {#nba_stats_assistleaders-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `rank` | Int64 | Rank of the row within the returned leaderboard (1 = best) for the stat the endpoint sorts by. |
| `player_id` | Int64 | Unique player identifier. |
| `player` | String | Player name. |
| `team_id` | Int64 | Unique team identifier. |
| `team_abbreviation` | String | Short team abbreviation (e.g. 'LAS'). |
| `team_name` | String | Full team display name (e.g. 'Las Vegas Aces'). |
| `jersey_num` | String | Jersey number worn by the player. |
| `player_position` | String | Player's position abbreviation as stats.nba.com lists it (e.g. 'G', 'F-G', 'C'). |
| `ast` | Float64 | Assists. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nba_stats_assistleaders-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |
| `ImportError` | `curl_cffi` is not installed -- stats.nba.com / stats.wnba.com block plain `requests`, so the transport needs it (`pip install curl_cffi` or `sportsdataverse[all]`). |

### Example {#nba_stats_assistleaders-example}

```python
nba_stats_assistleaders(league_id='00', season='2024-25')
```

## nba_stats_assisttracker

Assist tracker.

**Endpoint URL:** `GET https://stats.nba.com/stats/assisttracker`

**Valid URL:** [https://stats.nba.com/stats/assisttracker?LeagueID=00&OpponentTeamID=0&PerMode=PerGame&Season=2024-25&SeasonType=Regular+Season&TeamID=0](https://stats.nba.com/stats/assisttracker?LeagueID=00&OpponentTeamID=0&PerMode=PerGame&Season=2024-25&SeasonType=Regular+Season&TeamID=0)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `College` | `college_nullable` |  |  | `Y` |  |
| `Conference` | `conference_nullable` |  |  | `Y` |  |
| `Country` | `country_nullable` |  |  | `Y` |  |
| `DateFrom` | `date_from_nullable` |  |  | `Y` |  |
| `DateTo` | `date_to_nullable` |  |  | `Y` |  |
| `Division` | `division_simple_nullable` |  |  | `Y` |  |
| `DraftPick` | `draft_pick_nullable` |  |  | `Y` |  |
| `DraftYear` | `draft_year_nullable` |  |  | `Y` |  |
| `GameScope` | `game_scope_simple_nullable` |  |  | `Y` |  |
| `Height` | `height_nullable` |  |  | `Y` |  |
| `LastNGames` | `last_n_games_nullable` |  |  | `Y` |  |
| `LeagueID` | `league_id` |  |  | `Y` |  |
| `Location` | `location_nullable` |  |  | `Y` |  |
| `Month` | `month_nullable` |  |  | `Y` |  |
| `OpponentTeamID` | `opponent_team_id_nullable` |  |  | `Y` |  |
| `Outcome` | `outcome_nullable` |  |  | `Y` |  |
| `PORound` | `po_round_nullable` |  |  | `Y` |  |
| `PerMode` | `per_mode_simple_nullable` |  |  | `Y` |  |
| `PlayerExperience` | `player_experience_nullable` |  |  | `Y` |  |
| `PlayerPosition` | `player_position_abbreviation_nullable` |  |  | `Y` |  |
| `Season` | `season_nullable` |  |  | `Y` | Season label, e.g. ``2024-25``. Defaults at call time by a calendar cutoff, the month after a season's first games, so it can lag the newest rows by a few weeks. An NBA season tips off in late October and becomes the default in November (``2025-26`` through October 2026, ``2026-27`` from November 2026); a G League season (regular season from late December) in January; a Summer League (played in July, which stats.nba.com labels ``2026-27`` in 2026) in August; a draft combine (May) in June; a draft (``drafthistory``, a year; late June) in July. With season type ``Playoffs`` / ``PlayIn`` (or ``commonplayoffseries``) the NBA and the G League roll over in May, after their playoffs start; with ``All Star`` the NBA rolls over in March, after the February game (the G League has no All-Star rows and keeps its own rule). A month table cannot follow a lockout or pandemic calendar (1998-99, 2011-12, 2020-21): pass a season then. Without one stats.nba.com answers an empty HTTP 500 or every season summed. |
| `SeasonSegment` | `season_segment_nullable` |  |  | `Y` |  |
| `SeasonType` | `season_type_all_star_nullable` |  |  | `Y` | Season type, a label: ``Regular Season``, ``Pre Season``, ``Playoffs``, ``PlayIn`` or ``All Star`` (each endpoint takes a subset). Not ESPN's numeric code: ``3`` is HTTP 400. A default season follows it: ``Playoffs`` / ``PlayIn`` roll over in May (NBA, G League), ``All Star`` in March (NBA). |
| `StarterBench` | `starter_bench_nullable` |  |  | `Y` |  |
| `TeamID` | `team_id_nullable` |  |  | `Y` |  |
| `VsConference` | `vs_conference_nullable` |  |  | `Y` |  |
| `VsDivision` | `vs_division_nullable` |  |  | `Y` |  |
| `Weight` | `weight_nullable` |  |  | `Y` |  |

### Returns {#nba_stats_assisttracker-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `assists` | Float64 | Total assists. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nba_stats_assisttracker-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |
| `ImportError` | `curl_cffi` is not installed -- stats.nba.com / stats.wnba.com block plain `requests`, so the transport needs it (`pip install curl_cffi` or `sportsdataverse[all]`). |

### Example {#nba_stats_assisttracker-example}

```python
nba_stats_assisttracker(league_id='00', season_nullable='2024-25')
```

## nba_stats_drafthistory

Draft history.

**Endpoint URL:** `GET https://stats.nba.com/stats/drafthistory`

**Valid URL:** [https://stats.nba.com/stats/drafthistory?College=&LeagueID=00&OverallPick=&RoundNum=&RoundPick=&Season=2024&TeamID=0&TopX=](https://stats.nba.com/stats/drafthistory?College=&LeagueID=00&OverallPick=&RoundNum=&RoundPick=&Season=2024&TeamID=0&TopX=)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `College` | `college_nullable` |  |  | `Y` |  |
| `LeagueID` | `league_id` |  |  | `Y` |  |
| `OverallPick` | `overall_pick_nullable` |  |  | `Y` |  |
| `RoundNum` | `round_num_nullable` |  |  | `Y` |  |
| `RoundPick` | `round_pick_nullable` |  |  | `Y` |  |
| `Season` | `season_year_nullable` |  |  | `Y` | Season label, e.g. ``2024-25``. Defaults at call time by a calendar cutoff, the month after a season's first games, so it can lag the newest rows by a few weeks. An NBA season tips off in late October and becomes the default in November (``2025-26`` through October 2026, ``2026-27`` from November 2026); a G League season (regular season from late December) in January; a Summer League (played in July, which stats.nba.com labels ``2026-27`` in 2026) in August; a draft combine (May) in June; a draft (``drafthistory``, a year; late June) in July. With season type ``Playoffs`` / ``PlayIn`` (or ``commonplayoffseries``) the NBA and the G League roll over in May, after their playoffs start; with ``All Star`` the NBA rolls over in March, after the February game (the G League has no All-Star rows and keeps its own rule). A month table cannot follow a lockout or pandemic calendar (1998-99, 2011-12, 2020-21): pass a season then. Without one stats.nba.com answers an empty HTTP 500 or every season summed. |
| `TeamID` | `team_id_nullable` |  |  | `Y` |  |
| `TopX` | `topx_nullable` |  |  | `Y` |  |

### Returns {#nba_stats_drafthistory-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `person_id` | Int64 | Unique player identifier (V3 endpoints). |
| `player_name` | String | Player name. |
| `season` | String | Season year. |
| `round_number` | Int64 | Numeric round. |
| `round_pick` | Int64 | Round pick. |
| `overall_pick` | Int64 | Overall pick. |
| `draft_type` | String | NBA or WNBA Stats value for draft type in the drafthistory result set. |
| `team_id` | Int64 | Unique team identifier. |
| `team_city` | String | Team city or region (e.g. 'Las Vegas'). |
| `team_name` | String | Full team display name (e.g. 'Las Vegas Aces'). |
| `team_abbreviation` | String | Short team abbreviation (e.g. 'LAS'). |
| `organization` | String | Organization. |
| `organization_type` | String | Organization type. |
| `player_profile_flag` | Int64 | Player profile flag. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nba_stats_drafthistory-raises}

| Exception | Description |
|---|---|
| `ImportError` | `curl_cffi` is not installed -- stats.nba.com / stats.wnba.com block plain `requests`, so the transport needs it (`pip install curl_cffi` or `sportsdataverse[all]`). `curl_cffi` is not installed. stats.nba.com/stats.wnba.com TLS-fingerprint-block plain `requests`, so the live transport requires it (`pip install curl_cffi`, or `pip install sportsdataverse[all]`). |
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The host answered HTTP 404. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. The host answered HTTP 400 / 422 (it rejected a parameter value). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other non-2xx (401 / 403 / 429 / 5xx; a missing required `Season` draws an empty HTTP 500), a blank or non-JSON 2xx body, or a connection failure (timeout, reset), once `SDV_PY_NBA_STATS_RETRIES` retries are exhausted. |

### Example {#nba_stats_drafthistory-example}

```python
nba_stats_drafthistory(league_id='00', season_year_nullable='2024')
```

### See Also {#nba_stats_drafthistory-see-also}

- [wnba_stats_drafthistory](https://py.sportsdataverse.org/docs/wnba/reference/wnba_stats#wnba_stats_drafthistory) — the WNBA sibling wrapper (same resultSets envelope, LeagueID=10)
- [hoopR](https://hoopR.sportsdataverse.org) — R sister package for the NBA stats API
- [nba_api](https://github.com/swar/nba_api) — Python alternative client

## nba_stats_dunkscoreleaders

Dunk scores, one row per dunk; 2024-25 onward.

**Endpoint URL:** `GET https://stats.nba.com/stats/dunkscoreleaders`

**Valid URL:** [https://stats.nba.com/stats/dunkscoreleaders?LeagueID=00&Season=2025-26&SeasonType=Regular+Season&TeamID=0](https://stats.nba.com/stats/dunkscoreleaders?LeagueID=00&Season=2025-26&SeasonType=Regular+Season&TeamID=0)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `LeagueID` | `league_id` |  |  | `Y` |  |
| `Season` | `season` |  |  | `Y` | Season label, e.g. ``2025-26``. Defaults by a calendar cutoff, not by rows: the new season from November (through late October the previous one); with ``Playoffs`` or ``PlayIn``, from May of the season's second year. Seasons before the first one in the summary answer HTTP 500. |
| `SeasonType` | `season_type` |  |  | `Y` | Season type label: ``Regular Season`` (the default), ``Playoffs``, ``PlayIn`` or ``IST`` (the NBA Cup). |
| `TeamID` | `team_id_nullable` |  |  | `Y` | Team filter; ``0`` (the default) for every team. |
| `PlayerID` | `player_id_nullable` |  |  | `Y` | Player filter; leave it ``None`` for every player (an empty string is HTTP 400). |
| `GameID` | `game_id_nullable` |  |  | `Y` | Game filter, a 10-digit game id; leave it ``None`` for every game. |

### Returns {#nba_stats_dunkscoreleaders-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `game_id` | String | Unique game identifier. |
| `game_date` | String | Game date as nba.com sends it, `M/D/YYYY 12:00:00 AM` (a string; the time is always midnight). |
| `matchup` | String | Away team @ home team (e.g. `TOR @ BOS`). |
| `period` | Int64 | Period of the game (1-4 quarters; 5+ for OT). |
| `game_clock_time` | String | Game clock (M:SS) at the dunk. |
| `event_num` | Int64 | Play-by-play event number of the dunk within the game. |
| `player_id` | Int64 | Unique player identifier. |
| `player_name` | String | Dunker's full name. |
| `first_name` | String | Player's first name. |
| `last_name` | String | Player's last name. |
| `team_id` | Int64 | Unique team identifier. |
| `team_name` | String | Dunker's team nickname (e.g. `Raptors`). |
| `team_city` | String | Dunker's team city or region (e.g. `Toronto`). |
| `team_abbreviation` | String | Dunker's team abbreviation (e.g. `TOR`). |
| `dunk_score` | Float64 | nba.com's dunk score (unpublished formula); 2025-26 regular-season dunks run about 12 to 128. |
| `jump_subscore` | Float64 | Jump part of the dunk score, 0-100. |
| `power_subscore` | Float64 | Power part of the dunk score, 0-100. |
| `style_subscore` | Float64 | Style part of the dunk score, 0-100. |
| `defensive_contest_subscore` | Float64 | Defensive-contest part of the dunk score, 0-100. |
| `max_ball_height` | Float64 | Highest point the ball reached on the dunk, in feet (about 10.3 to 12.0). |
| `ball_speed_through_rim` | Float64 | Speed of the ball through the rim (nba.com does not publish the unit). |
| `player_vertical` | Float64 | Dunker's vertical leap, in inches by the size (about 9.5 to 42). |
| `hang_time` | Float64 | Seconds the dunker was in the air (about 0.2 to 0.8). |
| `takeoff_distance` | Float64 | Dunker's distance from the basket at takeoff, in feet by the size (about 0.3 to 11). |
| `reverse_dunk` | Boolean | Whether the dunk was a reverse. |
| `dunk360` | Boolean | Whether the dunker spun 360 degrees. |
| `through_the_legs` | Boolean | Whether the ball went between the dunker's legs. |
| `alley_oop` | Boolean | Whether the dunk finished an alley-oop pass (`passer_id` is set exactly on these and self-oops). |
| `tip_in` | Boolean | Whether the dunk tipped in a missed shot (`shooter_id` is set exactly on these). |
| `self_oop` | Boolean | Whether the dunker threw the lob to himself or herself (`passer_id` is the dunker). |
| `player_rotation` | Float64 | Dunker's body rotation in the air, in degrees. |
| `player_lateral_speed` | Float64 | Dunker's sideways speed at takeoff (nba.com does not publish the unit). |
| `ball_distance_traveled` | Float64 | Distance the ball moved during the dunk motion (nba.com does not publish the unit). |
| `ball_reach_back` | Float64 | How far the dunker drew the ball back before the dunk (nba.com does not publish the unit); 0 for most dunks. |
| `total_ball_acceleration` | Float64 | Ball's acceleration through the dunk (nba.com does not publish the unit). |
| `dunking_hand` | String | Hand that dunked: `left`, `right` or `both`. |
| `jumping_foot` | String | Takeoff foot: `left`, `right` or `both`. |
| `pass_length` | Float64 | Length of the alley-oop pass, in feet by the size; 0 when `passer_id` is 0. |
| `catching_hand` | String | Hand that caught the ball (the pass, or the tip): `left`, `right` or `both`; empty unless `alley_oop`, `self_oop` or `tip_in`. |
| `catch_distance` | Float64 | Dunker's distance from the basket at the catch (pass or tip), in feet by the size; 0 unless `alley_oop`, `self_oop` or `tip_in`. |
| `lateral_catch_distance` | Float64 | Sideways part of `catch_distance`; 0 when it is. |
| `passer_id` | Int64 | Player id of the alley-oop passer; 0 when the dunk was not an alley-oop (82% of 2025-26 dunks). |
| `passer_name` | String | Alley-oop passer's full name; empty when `passer_id` is 0. |
| `passer_first_name` | String | Alley-oop passer's first name; empty when `passer_id` is 0. |
| `passer_last_name` | String | Alley-oop passer's last name; empty when `passer_id` is 0. |
| `pass_release_point` | String | Where the pass left the passer's hand, `x,y,z` as one string (nba.com does not publish the unit); empty when `passer_id` is 0. |
| `shooter_id` | Int64 | Player id of the player whose miss was tipped in; 0 unless `tip_in` (95% of 2025-26 dunks). |
| `shooter_name` | String | Tipped shot's shooter, full name; empty when `shooter_id` is 0. |
| `shooter_first_name` | String | Tipped shot's shooter, first name; empty when `shooter_id` is 0. |
| `shooter_last_name` | String | Tipped shot's shooter, last name; empty when `shooter_id` is 0. |
| `shot_release_point` | String | Where the tipped shot left the shooter's hand, `x,y,z` as one string (nba.com does not publish the unit); empty unless `tip_in`. |
| `shot_length` | Float64 | Distance of the tipped shot, in feet by the size; 0 unless `tip_in`. |
| `defensive_contest_level` | Float64 | How hard the dunk was contested, 0-100 as nba.com reports it. |
| `possible_attempted_charge` | Boolean | Whether a defender may have tried to draw a charge on the dunk. |
| `video_available` | Boolean | Whether nba.com has a video clip of the dunk. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nba_stats_dunkscoreleaders-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |
| `ImportError` | `curl_cffi` is not installed -- stats.nba.com / stats.wnba.com block plain `requests`, so the transport needs it (`pip install curl_cffi` or `sportsdataverse[all]`). |

### Example {#nba_stats_dunkscoreleaders-example}

```python
nba_stats_dunkscoreleaders(league_id='00', season='2025-26')
```

## nba_stats_fantasywidget

Fantasy widget.

**Endpoint URL:** `GET https://stats.nba.com/stats/fantasywidget`

**Valid URL:** [https://stats.nba.com/stats/fantasywidget?ActivePlayers=N&DateFrom=&DateTo=&LastNGames=0&LeagueID=00&Location=&Month=&OpponentTeamID=0&PORound=&PlayerID=&Position=&Season=2024-25&SeasonSegment=&SeasonType=Regular+Season&TeamID=0&TodaysOpponent=0&TodaysPlayers=N&VsConference=&VsDivision=](https://stats.nba.com/stats/fantasywidget?ActivePlayers=N&DateFrom=&DateTo=&LastNGames=0&LeagueID=00&Location=&Month=&OpponentTeamID=0&PORound=&PlayerID=&Position=&Season=2024-25&SeasonSegment=&SeasonType=Regular+Season&TeamID=0&TodaysOpponent=0&TodaysPlayers=N&VsConference=&VsDivision=)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `ActivePlayers` | `active_players` |  |  | `Y` |  |
| `DateFrom` | `date_from_nullable` |  |  | `Y` |  |
| `DateTo` | `date_to_nullable` |  |  | `Y` |  |
| `LastNGames` | `last_n_games` |  |  | `Y` |  |
| `LeagueID` | `league_id` |  |  | `Y` |  |
| `Location` | `location_nullable` |  |  | `Y` |  |
| `Month` | `month_nullable` |  |  | `Y` |  |
| `OpponentTeamID` | `opponent_team_id_nullable` |  |  | `Y` |  |
| `PORound` | `po_round_nullable` |  |  | `Y` |  |
| `PlayerID` | `player_id_nullable` |  |  | `Y` |  |
| `Position` | `position_nullable` |  |  | `Y` |  |
| `Season` | `season` |  |  | `Y` | Season label, e.g. ``2024-25``. Defaults at call time by a calendar cutoff, the month after a season's first games, so it can lag the newest rows by a few weeks. An NBA season tips off in late October and becomes the default in November (``2025-26`` through October 2026, ``2026-27`` from November 2026); a G League season (regular season from late December) in January; a Summer League (played in July, which stats.nba.com labels ``2026-27`` in 2026) in August; a draft combine (May) in June; a draft (``drafthistory``, a year; late June) in July. With season type ``Playoffs`` / ``PlayIn`` (or ``commonplayoffseries``) the NBA and the G League roll over in May, after their playoffs start; with ``All Star`` the NBA rolls over in March, after the February game (the G League has no All-Star rows and keeps its own rule). A month table cannot follow a lockout or pandemic calendar (1998-99, 2011-12, 2020-21): pass a season then. Without one stats.nba.com answers an empty HTTP 500 or every season summed. |
| `SeasonSegment` | `season_segment_nullable` |  |  | `Y` |  |
| `SeasonType` | `season_type_all_star` |  |  | `Y` | Season type, a label: ``Regular Season``, ``Pre Season``, ``Playoffs``, ``PlayIn`` or ``All Star`` (each endpoint takes a subset). Not ESPN's numeric code: ``3`` is HTTP 400. A default season follows it: ``Playoffs`` / ``PlayIn`` roll over in May (NBA, G League), ``All Star`` in March (NBA). |
| `TeamID` | `team_id_nullable` |  |  | `Y` |  |
| `TodaysOpponent` | `todays_opponent` |  |  | `Y` |  |
| `TodaysPlayers` | `todays_players` |  |  | `Y` |  |
| `VsConference` | `vs_conference_nullable` |  |  | `Y` |  |
| `VsDivision` | `vs_division_nullable` |  |  | `Y` |  |

### Returns {#nba_stats_fantasywidget-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | Unique player identifier. |
| `player_name` | String | Player name. |
| `player_position` | String | Player's position abbreviation as stats.nba.com lists it (e.g. 'G', 'F-G', 'C'). |
| `team_id` | Int64 | Unique team identifier. |
| `team_abbreviation` | String | Short team abbreviation (e.g. 'LAS'). |
| `gp` | Int64 | Games played. |
| `min` | Float64 | Minutes played. |
| `fan_duel_pts` | Float64 | Fantasy points under FanDuel's scoring formula. |
| `nba_fantasy_pts` | Float64 | Fantasy points under the NBA's fantasy scoring formula. |
| `pts` | Float64 | Points scored. |
| `reb` | Float64 | Rebounds per game. |
| `ast` | Float64 | Assists. |
| `blk` | Float64 | Blocks. |
| `stl` | Float64 | Steals. |
| `tov` | Float64 | Turnovers. |
| `fg3_m` | Float64 | Three-point field goals made. |
| `fga` | Float64 | Field goal attempts. |
| `fg_pct` | Float64 | Field goal percentage (0-1). |
| `fta` | Float64 | Free throw attempts. |
| `ft_pct` | Float64 | Free throw percentage (0-1). |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nba_stats_fantasywidget-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |
| `ImportError` | `curl_cffi` is not installed -- stats.nba.com / stats.wnba.com block plain `requests`, so the transport needs it (`pip install curl_cffi` or `sportsdataverse[all]`). |

### Example {#nba_stats_fantasywidget-example}

```python
nba_stats_fantasywidget(league_id='00', season='2024-25')
```

## nba_stats_gamerotation

Game rotation.

**Endpoint URL:** `GET https://stats.nba.com/stats/gamerotation`

**Valid URL:** [https://stats.nba.com/stats/gamerotation?GameID=0022200021&LeagueID=00](https://stats.nba.com/stats/gamerotation?GameID=0022200021&LeagueID=00)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `GameID` | `game_id` |  |  | `Y` |  |
| `LeagueID` | `league_id` |  |  | `Y` |  |

### Returns {#nba_stats_gamerotation-returns}

**`return_parsed=True`** (default) — A dict of DataFrames keyed by result-set name (`AwayTeam`, `HomeTeam`) (one table per documented key below); pass `return_as_pandas=True` for a dict of `pandas.DataFrame`s (same keys).

**AwayTeam**

| col_name | type | description |
|---|---|---|
| `game_id` | String | Unique game identifier. |
| `team_id` | Int64 | Unique team identifier. |
| `team_city` | String | Team city or region (e.g. 'Las Vegas'). |
| `team_name` | String | Full team display name (e.g. 'Las Vegas Aces'). |
| `person_id` | Int64 | Unique player identifier (V3 endpoints). |
| `player_first` | String | NBA or WNBA Stats value for player first in the gamerotation result set. |
| `player_last` | String | NBA or WNBA Stats value for player last in the gamerotation result set. |
| `in_time_real` | Float64 | Real-time clock value when the player entered the game rotation stint. |
| `out_time_real` | Float64 | Real-time clock value when the player exited the game rotation stint. |
| `player_pts` | Int64 | Scoring or score-margin metric for player points in the requested NBA or WNBA Stats split. |
| `pt_diff` | Float64 | NBA or WNBA Stats value for pt diff in the gamerotation result set. |
| `usg_pct` | Float64 | Percentage or rate for usage percentage in the requested NBA or WNBA Stats split. |

**HomeTeam**

| col_name | type | description |
|---|---|---|
| `game_id` | String | Unique game identifier. |
| `team_id` | Int64 | Unique team identifier. |
| `team_city` | String | Team city or region (e.g. 'Las Vegas'). |
| `team_name` | String | Full team display name (e.g. 'Las Vegas Aces'). |
| `person_id` | Int64 | Unique player identifier (V3 endpoints). |
| `player_first` | String | NBA or WNBA Stats value for player first in the gamerotation result set. |
| `player_last` | String | NBA or WNBA Stats value for player last in the gamerotation result set. |
| `in_time_real` | Float64 | Real-time clock value when the player entered the game rotation stint. |
| `out_time_real` | Float64 | Real-time clock value when the player exited the game rotation stint. |
| `player_pts` | Int64 | Scoring or score-margin metric for player points in the requested NBA or WNBA Stats split. |
| `pt_diff` | Float64 | NBA or WNBA Stats value for pt diff in the gamerotation result set. |
| `usg_pct` | Float64 | Percentage or rate for usage percentage in the requested NBA or WNBA Stats split. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nba_stats_gamerotation-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |
| `ImportError` | `curl_cffi` is not installed -- stats.nba.com / stats.wnba.com block plain `requests`, so the transport needs it (`pip install curl_cffi` or `sportsdataverse[all]`). |

### Example {#nba_stats_gamerotation-example}

```python
nba_stats_gamerotation(league_id='00')
```

## nba_stats_gravityleaders

Gravity leaders, one row per qualified player; 2025-26 onward.

**Endpoint URL:** `GET https://stats.nba.com/stats/gravityleaders`

**Valid URL:** [https://stats.nba.com/stats/gravityleaders?LeagueID=00&Season=2025-26&SeasonType=Regular+Season&TeamID=0](https://stats.nba.com/stats/gravityleaders?LeagueID=00&Season=2025-26&SeasonType=Regular+Season&TeamID=0)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `LeagueID` | `league_id` |  |  | `Y` |  |
| `Season` | `season` |  |  | `Y` | Season label, e.g. ``2025-26``. Defaults by a calendar cutoff, not by rows: the new season from November (through late October the previous one); with ``Playoffs`` or ``PlayIn``, from May of the season's second year. Seasons before the first one in the summary answer HTTP 500. |
| `SeasonType` | `season_type` |  |  | `Y` | Season type label: ``Regular Season`` (the default), ``Playoffs``, ``PlayIn`` or ``IST`` (the NBA Cup). |
| `TeamID` | `team_id_nullable` |  |  | `Y` | Team filter; ``0`` (the default) for every team. |

### Returns {#nba_stats_gravityleaders-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | Unique player identifier (nba.com / wnba.com `PERSON_ID`). |
| `first_name` | String | Player's first name. |
| `last_name` | String | Player's last name. |
| `jersey_num` | String | Player's jersey number. |
| `team_id` | Int64 | Unique team identifier of the player's team. |
| `team_abbreviation` | String | Short team abbreviation (e.g. `OKC`; `LVA` in the WNBA). |
| `team_name` | String | Team nickname (e.g. `Thunder`; `Aces` in the WNBA); the city is `team_city`. |
| `team_city` | String | Team city or region (e.g. `Oklahoma City`; `Las Vegas` in the WNBA). |
| `frames` | Int64 | Tracking frames counted for the player; the four `*frames` columns below sum to it. |
| `gravityscore` | Float64 | Gravity score: nba.com's model of how much defensive attention the player draws (higher = pulls defenders toward him or her; can be negative). Unpublished formula. |
| `avggravityscore` | Float64 | nba.com's averaged gravity score, a second aggregation of the same measure (its weighting is unpublished; in the NBA 2025-26 it differs from `gravityscore` by up to about 3). |
| `onballperimeterframes` | Int64 | Tracking frames with the player with the ball on the perimeter. |
| `onballperimetergravityscore` | Float64 | Gravity score on the frames with the player with the ball on the perimeter. |
| `avgonballperimetergravityscore` | Float64 | Averaged gravity score on the frames with the player with the ball on the perimeter (as `avggravityscore`). |
| `offballperimeterframes` | Int64 | Tracking frames with the player off the ball on the perimeter. |
| `offballperimetergravityscore` | Float64 | Gravity score on the frames with the player off the ball on the perimeter. |
| `avgoffballperimetergravityscore` | Float64 | Averaged gravity score on the frames with the player off the ball on the perimeter (as `avggravityscore`). |
| `onballinteriorframes` | Int64 | Tracking frames with the player with the ball in the interior. |
| `onballinteriorgravityscore` | Float64 | Gravity score on the frames with the player with the ball in the interior. |
| `avgonballinteriorgravityscore` | Float64 | Averaged gravity score on the frames with the player with the ball in the interior (as `avggravityscore`). |
| `offballinteriorframes` | Int64 | Tracking frames with the player off the ball in the interior. |
| `offballinteriorgravityscore` | Float64 | Gravity score on the frames with the player off the ball in the interior. |
| `avgoffballinteriorgravityscore` | Float64 | Averaged gravity score on the frames with the player off the ball in the interior (as `avggravityscore`). |
| `gamesplayed` | Int64 | Games played in the season and season type asked for. |
| `minutes` | Float64 | Minutes per game, as decimal minutes (e.g. `33.3`), not MM:SS. |
| `pts` | Float64 | Points per game. |
| `reb` | Float64 | Rebounds per game. |
| `ast` | Float64 | Assists per game. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nba_stats_gravityleaders-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |
| `ImportError` | `curl_cffi` is not installed -- stats.nba.com / stats.wnba.com block plain `requests`, so the transport needs it (`pip install curl_cffi` or `sportsdataverse[all]`). |

### Example {#nba_stats_gravityleaders-example}

```python
nba_stats_gravityleaders(league_id='00', season='2025-26')
```

## nba_stats_handlescore

Handle scores, one row per handle (a ball-handling possession segment) scoring 60 or more; 2025-26 onward.

**Endpoint URL:** `GET https://stats.nba.com/stats/handlescore`

**Valid URL:** [https://stats.nba.com/stats/handlescore?LeagueID=00&Season=2025-26&SeasonType=Regular+Season](https://stats.nba.com/stats/handlescore?LeagueID=00&Season=2025-26&SeasonType=Regular+Season)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `LeagueID` | `league_id` |  |  | `Y` |  |
| `Season` | `season` |  |  | `Y` | Season label, e.g. ``2025-26``. Defaults by a calendar cutoff, not by rows: the new season from November (through late October the previous one); with ``Playoffs`` or ``PlayIn``, from May of the season's second year. Seasons before the first one in the summary answer HTTP 500. |
| `SeasonType` | `season_type` |  |  | `Y` | Season type label: ``Regular Season`` (the default) or ``Playoffs``; ``PlayIn`` and ``IST`` answer HTTP 500. |

### Returns {#nba_stats_handlescore-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `game_id` | String | Unique game identifier. |
| `game_date` | String | Game date as nba.com sends it, `M/D/YYYY` (a string, e.g. `10/21/2025`). |
| `home_team_id` | Int64 | Unique identifier for the home team. |
| `home_team_city` | String | Home team's city or region. |
| `home_team_name` | String | Home team's nickname (e.g. `Thunder`). |
| `home_team_abbreviation` | String | Home team's abbreviation. |
| `away_team_id` | Int64 | Unique identifier for the away team. |
| `away_team_city` | String | Away team's city or region. |
| `away_team_name` | String | Away team's nickname (e.g. `Rockets`). |
| `away_team_abbreviation` | String | Away team's abbreviation. |
| `period` | Int64 | Period of the game (1-4 quarters; 5+ for OT). |
| `possession` | Int64 | nba.com's possession identifier within the game (an id, not a count: it runs into the hundreds and past 1,000). |
| `start_game_clock` | String | Game clock (M:SS) when the handle began. |
| `end_game_clock` | String | Game clock (M:SS) when the handle ended. |
| `player_id` | Int64 | Unique player identifier. |
| `player_name` | String | Ball handler's name. |
| `team_id` | Int64 | Unique team identifier. |
| `team_city` | String | Ball handler's team city or region (e.g. `Oklahoma City`). |
| `team_name` | String | Ball handler's team nickname (e.g. `Thunder`). |
| `team_abbreviation` | String | Ball handler's team abbreviation (e.g. `OKC`). |
| `handle_score` | Float64 | nba.com's handle score for the handle, its rating of the ball handling (unpublished formula); only handles scoring 60 or more are returned. |
| `dribbles` | Int64 | Dribbles in the handle. |
| `through_legs_count` | Int64 | Between-the-legs dribbles in the handle. |
| `behind_back_count` | Int64 | Behind-the-back dribbles in the handle. |
| `hand_switch_count` | Int64 | Times the ball switched hands. |
| `total_maneuvers` | Int64 | Dribble moves nba.com counts as maneuvers in the handle (its own count; not always the sum of the through-the-legs, behind-the-back and spin counts). |
| `spin_count` | Int64 | Spin moves in the handle. |
| `total_distance` | Float64 | Distance the ball handler travelled during the handle, in feet. |
| `max_speed` | Float64 | Ball handler's top speed during the handle (nba.com does not publish the unit; 2025-26 rows run about 8 to 25). |
| `start_distance_to_basket` | Float64 | Ball handler's distance from the basket when the handle began, in feet. |
| `end_distance_to_basket` | Float64 | Ball handler's distance from the basket when the handle ended, in feet. |
| `net_distance_change` | Float64 | End minus start distance to the basket, in feet (negative = moved toward the basket). |
| `avg_primary_defender_distance` | Float64 | Average distance to the primary defender during the handle, in feet. |
| `defender_on_ground` | Boolean | Whether a defender ended up on the floor during the handle (61 of 2,456 in the 2025-26 regular season). |
| `video_data` | String | Clip metadata for the handle (GUID, video URLs, duration, thumbnails, captions) as a JSON string. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nba_stats_handlescore-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |
| `ImportError` | `curl_cffi` is not installed -- stats.nba.com / stats.wnba.com block plain `requests`, so the transport needs it (`pip install curl_cffi` or `sportsdataverse[all]`). |

### Example {#nba_stats_handlescore-example}

```python
nba_stats_handlescore(league_id='00', season='2025-26')
```

## nba_stats_homepageleaders

Homepage leaders.

**Endpoint URL:** `GET https://stats.nba.com/stats/homepageleaders`

**Valid URL:** [https://stats.nba.com/stats/homepageleaders?GameScope=Season&LeagueID=00&PlayerOrTeam=Team&PlayerScope=All+Players&Season=2024-25&SeasonType=Regular+Season&StatCategory=Points](https://stats.nba.com/stats/homepageleaders?GameScope=Season&LeagueID=00&PlayerOrTeam=Team&PlayerScope=All+Players&Season=2024-25&SeasonType=Regular+Season&StatCategory=Points)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `GameScope` | `game_scope_detailed` |  |  | `Y` |  |
| `LeagueID` | `league_id` |  |  | `Y` |  |
| `PlayerOrTeam` | `player_or_team` |  |  | `Y` |  |
| `PlayerScope` | `player_scope` |  |  | `Y` |  |
| `Season` | `season` |  |  | `Y` | Season label, e.g. ``2024-25``. Defaults at call time by a calendar cutoff, the month after a season's first games, so it can lag the newest rows by a few weeks. An NBA season tips off in late October and becomes the default in November (``2025-26`` through October 2026, ``2026-27`` from November 2026); a G League season (regular season from late December) in January; a Summer League (played in July, which stats.nba.com labels ``2026-27`` in 2026) in August; a draft combine (May) in June; a draft (``drafthistory``, a year; late June) in July. With season type ``Playoffs`` / ``PlayIn`` (or ``commonplayoffseries``) the NBA and the G League roll over in May, after their playoffs start; with ``All Star`` the NBA rolls over in March, after the February game (the G League has no All-Star rows and keeps its own rule). A month table cannot follow a lockout or pandemic calendar (1998-99, 2011-12, 2020-21): pass a season then. Without one stats.nba.com answers an empty HTTP 500 or every season summed. |
| `SeasonType` | `season_type_playoffs` |  |  | `Y` | Season type, a label: ``Regular Season``, ``Pre Season``, ``Playoffs``, ``PlayIn`` or ``All Star`` (each endpoint takes a subset). Not ESPN's numeric code: ``3`` is HTTP 400. A default season follows it: ``Playoffs`` / ``PlayIn`` roll over in May (NBA, G League), ``All Star`` in March (NBA). |
| `StatCategory` | `stat_category` |  |  | `Y` |  |

### Returns {#nba_stats_homepageleaders-returns}

**`return_parsed=True`** (default) — A dict of DataFrames keyed by result-set name (`HomePageLeaders`, `LeagueAverage`, `LeagueMax`) (one table per documented key below); pass `return_as_pandas=True` for a dict of `pandas.DataFrame`s (same keys).

**HomePageLeaders**

| col_name | type | description |
|---|---|---|
| `rank` | Int64 | Rank of the row within the returned leaderboard (1 = best) for the stat the endpoint sorts by. |
| `team_id` | Int64 | Unique team identifier. |
| `team_name` | String | Full team display name (e.g. 'Las Vegas Aces'). |
| `team_abbreviation` | String | Short team abbreviation (e.g. 'LAS'). |
| `pts` | Float64 | Points scored. |
| `fg_pct` | Float64 | Field goal percentage (0-1). |
| `fg3_pct` | Float64 | Three-point field goal percentage (0-1). |
| `ft_pct` | Float64 | Free throw percentage (0-1). |
| `efg_pct` | Float64 | Effective field goal percentage, as a decimal. |
| `ts_pct` | Float64 | True shooting percentage (0-1). |
| `pts_per48` | Float64 | Points scored per 48 minutes played. |

**LeagueAverage**

| col_name | type | description |
|---|---|---|
| `pts` | Float64 | Points scored. |
| `fg_pct` | Float64 | Field goal percentage (0-1). |
| `fg3_pct` | Float64 | Three-point field goal percentage (0-1). |
| `ft_pct` | Float64 | Free throw percentage (0-1). |
| `efg_pct` | Float64 | Effective field goal percentage, as a decimal. |
| `ts_pct` | Float64 | True shooting percentage (0-1). |
| `pts_per48` | Float64 | Points scored per 48 minutes played. |

**LeagueMax**

| col_name | type | description |
|---|---|---|
| `pts` | Float64 | Points scored. |
| `fg_pct` | Float64 | Field goal percentage (0-1). |
| `fg3_pct` | Float64 | Three-point field goal percentage (0-1). |
| `ft_pct` | Float64 | Free throw percentage (0-1). |
| `efg_pct` | Float64 | Effective field goal percentage, as a decimal. |
| `ts_pct` | Float64 | True shooting percentage (0-1). |
| `pts_per48` | Float64 | Points scored per 48 minutes played. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nba_stats_homepageleaders-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |
| `ImportError` | `curl_cffi` is not installed -- stats.nba.com / stats.wnba.com block plain `requests`, so the transport needs it (`pip install curl_cffi` or `sportsdataverse[all]`). |

### Example {#nba_stats_homepageleaders-example}

```python
nba_stats_homepageleaders(league_id='00', season='2024-25')
```

## nba_stats_homepagev2

Homepage v2.

**Endpoint URL:** `GET https://stats.nba.com/stats/homepagev2`

**Valid URL:** [https://stats.nba.com/stats/homepagev2?GameScope=Season&LeagueID=00&PlayerOrTeam=Team&PlayerScope=All+Players&Season=2024-25&SeasonType=Regular+Season&StatType=Traditional](https://stats.nba.com/stats/homepagev2?GameScope=Season&LeagueID=00&PlayerOrTeam=Team&PlayerScope=All+Players&Season=2024-25&SeasonType=Regular+Season&StatType=Traditional)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `GameScope` | `game_scope_detailed` |  |  | `Y` |  |
| `LeagueID` | `league_id` |  |  | `Y` |  |
| `PlayerOrTeam` | `player_or_team` |  |  | `Y` |  |
| `PlayerScope` | `player_scope` |  |  | `Y` |  |
| `Season` | `season` |  |  | `Y` | Season label, e.g. ``2024-25``. Defaults at call time by a calendar cutoff, the month after a season's first games, so it can lag the newest rows by a few weeks. An NBA season tips off in late October and becomes the default in November (``2025-26`` through October 2026, ``2026-27`` from November 2026); a G League season (regular season from late December) in January; a Summer League (played in July, which stats.nba.com labels ``2026-27`` in 2026) in August; a draft combine (May) in June; a draft (``drafthistory``, a year; late June) in July. With season type ``Playoffs`` / ``PlayIn`` (or ``commonplayoffseries``) the NBA and the G League roll over in May, after their playoffs start; with ``All Star`` the NBA rolls over in March, after the February game (the G League has no All-Star rows and keeps its own rule). A month table cannot follow a lockout or pandemic calendar (1998-99, 2011-12, 2020-21): pass a season then. Without one stats.nba.com answers an empty HTTP 500 or every season summed. |
| `SeasonType` | `season_type_playoffs` |  |  | `Y` | Season type, a label: ``Regular Season``, ``Pre Season``, ``Playoffs``, ``PlayIn`` or ``All Star`` (each endpoint takes a subset). Not ESPN's numeric code: ``3`` is HTTP 400. A default season follows it: ``Playoffs`` / ``PlayIn`` roll over in May (NBA, G League), ``All Star`` in March (NBA). |
| `StatType` | `stat_type` |  |  | `Y` |  |

### Returns {#nba_stats_homepagev2-returns}

**`return_parsed=True`** (default) — A dict of DataFrames keyed by result-set name (`HomePageStat1`, `HomePageStat2`, `HomePageStat3`, `HomePageStat4`, `HomePageStat5`, `HomePageStat6`, `HomePageStat7`, `HomePageStat8`) (one table per documented key below); pass `return_as_pandas=True` for a dict of `pandas.DataFrame`s (same keys).

**HomePageStat1**

| col_name | type | description |
|---|---|---|
| `rank` | Int64 | Rank of the row within the returned leaderboard (1 = best) for the stat the endpoint sorts by. |
| `player_id` | Int64 | Unique player identifier. |
| `player` | String | Player name. |
| `team_id` | Int64 | Unique team identifier. |
| `team_abbreviation` | String | Short team abbreviation (e.g. 'LAS'). |
| `team_name` | String | Full team display name (e.g. 'Las Vegas Aces'). |
| `jersey_num` | String | Jersey number worn by the player. |
| `player_position` | String | Player's position abbreviation as stats.nba.com lists it (e.g. 'G', 'F-G', 'C'). |
| `pts` | Float64 | Points scored. |

**HomePageStat2**

| col_name | type | description |
|---|---|---|
| `rank` | Int64 | Rank of the row within the returned leaderboard (1 = best) for the stat the endpoint sorts by. |
| `player_id` | Int64 | Unique player identifier. |
| `player` | String | Player name. |
| `team_id` | Int64 | Unique team identifier. |
| `team_abbreviation` | String | Short team abbreviation (e.g. 'LAS'). |
| `team_name` | String | Full team display name (e.g. 'Las Vegas Aces'). |
| `jersey_num` | String | Jersey number worn by the player. |
| `player_position` | String | Player's position abbreviation as stats.nba.com lists it (e.g. 'G', 'F-G', 'C'). |
| `reb` | Float64 | Rebounds per game. |

**HomePageStat3**

| col_name | type | description |
|---|---|---|
| `rank` | Int64 | Rank of the row within the returned leaderboard (1 = best) for the stat the endpoint sorts by. |
| `player_id` | Int64 | Unique player identifier. |
| `player` | String | Player name. |
| `team_id` | Int64 | Unique team identifier. |
| `team_abbreviation` | String | Short team abbreviation (e.g. 'LAS'). |
| `team_name` | String | Full team display name (e.g. 'Las Vegas Aces'). |
| `jersey_num` | String | Jersey number worn by the player. |
| `player_position` | String | Player's position abbreviation as stats.nba.com lists it (e.g. 'G', 'F-G', 'C'). |
| `ast` | Float64 | Assists. |

**HomePageStat4**

| col_name | type | description |
|---|---|---|
| `rank` | Int64 | Rank of the row within the returned leaderboard (1 = best) for the stat the endpoint sorts by. |
| `player_id` | Int64 | Unique player identifier. |
| `player` | String | Player name. |
| `team_id` | Int64 | Unique team identifier. |
| `team_abbreviation` | String | Short team abbreviation (e.g. 'LAS'). |
| `team_name` | String | Full team display name (e.g. 'Las Vegas Aces'). |
| `jersey_num` | String | Jersey number worn by the player. |
| `player_position` | String | Player's position abbreviation as stats.nba.com lists it (e.g. 'G', 'F-G', 'C'). |
| `stl` | Float64 | Steals. |

**HomePageStat5**

| col_name | type | description |
|---|---|---|
| `rank` | Int64 | Rank of the row within the returned leaderboard (1 = best) for the stat the endpoint sorts by. |
| `player_id` | Int64 | Unique player identifier. |
| `player` | String | Player name. |
| `team_id` | Int64 | Unique team identifier. |
| `team_abbreviation` | String | Short team abbreviation (e.g. 'LAS'). |
| `team_name` | String | Full team display name (e.g. 'Las Vegas Aces'). |
| `jersey_num` | String | Jersey number worn by the player. |
| `player_position` | String | Player's position abbreviation as stats.nba.com lists it (e.g. 'G', 'F-G', 'C'). |
| `fg_pct` | Float64 | Field goal percentage (0-1). |

**HomePageStat6**

| col_name | type | description |
|---|---|---|
| `rank` | Int64 | Rank of the row within the returned leaderboard (1 = best) for the stat the endpoint sorts by. |
| `player_id` | Int64 | Unique player identifier. |
| `player` | String | Player name. |
| `team_id` | Int64 | Unique team identifier. |
| `team_abbreviation` | String | Short team abbreviation (e.g. 'LAS'). |
| `team_name` | String | Full team display name (e.g. 'Las Vegas Aces'). |
| `jersey_num` | String | Jersey number worn by the player. |
| `player_position` | String | Player's position abbreviation as stats.nba.com lists it (e.g. 'G', 'F-G', 'C'). |
| `ft_pct` | Float64 | Free throw percentage (0-1). |

**HomePageStat7**

| col_name | type | description |
|---|---|---|
| `rank` | Int64 | Rank of the row within the returned leaderboard (1 = best) for the stat the endpoint sorts by. |
| `player_id` | Int64 | Unique player identifier. |
| `player` | String | Player name. |
| `team_id` | Int64 | Unique team identifier. |
| `team_abbreviation` | String | Short team abbreviation (e.g. 'LAS'). |
| `team_name` | String | Full team display name (e.g. 'Las Vegas Aces'). |
| `jersey_num` | String | Jersey number worn by the player. |
| `player_position` | String | Player's position abbreviation as stats.nba.com lists it (e.g. 'G', 'F-G', 'C'). |
| `fg3_pct` | Float64 | Three-point field goal percentage (0-1). |

**HomePageStat8**

| col_name | type | description |
|---|---|---|
| `rank` | Int64 | Rank of the row within the returned leaderboard (1 = best) for the stat the endpoint sorts by. |
| `player_id` | Int64 | Unique player identifier. |
| `player` | String | Player name. |
| `team_id` | Int64 | Unique team identifier. |
| `team_abbreviation` | String | Short team abbreviation (e.g. 'LAS'). |
| `team_name` | String | Full team display name (e.g. 'Las Vegas Aces'). |
| `jersey_num` | String | Jersey number worn by the player. |
| `player_position` | String | Player's position abbreviation as stats.nba.com lists it (e.g. 'G', 'F-G', 'C'). |
| `blk` | Float64 | Blocks. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nba_stats_homepagev2-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |
| `ImportError` | `curl_cffi` is not installed -- stats.nba.com / stats.wnba.com block plain `requests`, so the transport needs it (`pip install curl_cffi` or `sportsdataverse[all]`). |

### Example {#nba_stats_homepagev2-example}

```python
nba_stats_homepagev2(league_id='00', season='2024-25')
```

## nba_stats_hustlestatsboxscore

Hustle stats box score.

**Endpoint URL:** `GET https://stats.nba.com/stats/hustlestatsboxscore`

**Valid URL:** [https://stats.nba.com/stats/hustlestatsboxscore?GameID=0022200021](https://stats.nba.com/stats/hustlestatsboxscore?GameID=0022200021)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `GameID` | `game_id` |  |  | `Y` |  |

### Returns {#nba_stats_hustlestatsboxscore-returns}

**`return_parsed=True`** (default) — A dict of DataFrames keyed by result-set name (`HustleStatsAvailable`, `PlayerStats`, `TeamStats`) (one table per documented key below); pass `return_as_pandas=True` for a dict of `pandas.DataFrame`s (same keys).

**HustleStatsAvailable**

| col_name | type | description |
|---|---|---|
| `game_id` | String | Unique game identifier. |
| `hustle_status` | Int64 | Hustle status. |

**PlayerStats**

| col_name | type | description |
|---|---|---|
| `game_id` | String | Unique game identifier. |
| `team_id` | Int64 | Unique team identifier. |
| `team_abbreviation` | String | Short team abbreviation (e.g. 'LAS'). |
| `team_city` | String | Team city or region (e.g. 'Las Vegas'). |
| `player_id` | Int64 | Unique player identifier. |
| `player_name` | String | Player name. |
| `start_position` | String | Position the player started the game at (F, C, or G); empty for reserves. |
| `comment` | String | Player status / inactive reason (e.g. 'DNP - Coach's Decision', 'Inactive'). |
| `minutes` | String | Minutes played, formatted MM:SS (V3 PT-duration parsed) or decimal minutes (V2). |
| `pts` | Int64 | Points scored. |
| `contested_shots` | Float64 | Defensively contested shots. |
| `contested_shots_2_pt` | Float64 | Opponent two-point attempts contested. |
| `contested_shots_3_pt` | Float64 | Opponent three-point attempts contested. |
| `deflections` | Float64 | Defensive deflections. |
| `charges_drawn` | Float64 | Charges drawn. |
| `screen_assists` | Float64 | Screen assists (resulting in a basket). |
| `screen_ast_pts` | Float64 | Points teammates scored directly off the row's screen assists. |
| `off_loose_balls_recovered` | Float64 | Loose balls recovered while on offense. |
| `def_loose_balls_recovered` | Float64 | Loose balls recovered while on defense. |
| `loose_balls_recovered` | Float64 | Total loose balls recovered. |
| `off_boxouts` | Float64 | Box-outs recorded on the offensive glass. |
| `def_boxouts` | Float64 | Box-outs recorded on the defensive glass. |
| `box_out_player_team_rebs` | Float64 | Team rebounds secured following the row's box-outs. |
| `box_out_player_rebs` | Float64 | Rebounds the player secured directly off their own box-outs. |
| `box_outs` | Float64 | Box-outs executed. |

**TeamStats**

| col_name | type | description |
|---|---|---|
| `game_id` | String | Unique game identifier. |
| `team_id` | Int64 | Unique team identifier. |
| `team_name` | String | Full team display name (e.g. 'Las Vegas Aces'). |
| `team_abbreviation` | String | Short team abbreviation (e.g. 'LAS'). |
| `team_city` | String | Team city or region (e.g. 'Las Vegas'). |
| `minutes` | String | Minutes played, formatted MM:SS (V3 PT-duration parsed) or decimal minutes (V2). |
| `pts` | Int64 | Points scored. |
| `contested_shots` | Float64 | Defensively contested shots. |
| `contested_shots_2_pt` | Float64 | Opponent two-point attempts contested. |
| `contested_shots_3_pt` | Float64 | Opponent three-point attempts contested. |
| `deflections` | Float64 | Defensive deflections. |
| `charges_drawn` | Float64 | Charges drawn. |
| `screen_assists` | Float64 | Screen assists (resulting in a basket). |
| `screen_ast_pts` | Float64 | Points teammates scored directly off the row's screen assists. |
| `off_loose_balls_recovered` | Float64 | Loose balls recovered while on offense. |
| `def_loose_balls_recovered` | Float64 | Loose balls recovered while on defense. |
| `loose_balls_recovered` | Float64 | Total loose balls recovered. |
| `off_boxouts` | Float64 | Box-outs recorded on the offensive glass. |
| `def_boxouts` | Float64 | Box-outs recorded on the defensive glass. |
| `box_out_player_team_rebs` | Float64 | Team rebounds secured following the row's box-outs. |
| `box_out_player_rebs` | Float64 | Rebounds the player secured directly off their own box-outs. |
| `box_outs` | Float64 | Box-outs executed. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nba_stats_hustlestatsboxscore-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |
| `ImportError` | `curl_cffi` is not installed -- stats.nba.com / stats.wnba.com block plain `requests`, so the transport needs it (`pip install curl_cffi` or `sportsdataverse[all]`). |

### Example {#nba_stats_hustlestatsboxscore-example}

```python
nba_stats_hustlestatsboxscore()
```
