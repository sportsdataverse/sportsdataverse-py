---
title: "NBA — NBA Stats API (stats.nba.com) — Other: hustlestatsboxscore–zonedefenseteamleaders"
sidebar_label: "Other: hustlestatsboxscore–zonedefenseteamleaders"
sidebar_position: 31
description: "NBA — NBA Stats API (stats.nba.com) — Other: hustlestatsboxscore–zonedefenseteamleaders — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# NBA — NBA Stats API (stats.nba.com) — Other: hustlestatsboxscore–zonedefenseteamleaders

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

## nba_stats_infographicfanduelplayer

Infographic fanduel player.

**Endpoint URL:** `GET https://stats.nba.com/stats/infographicfanduelplayer`

**Valid URL:** [https://stats.nba.com/stats/infographicfanduelplayer?GameID=0022201086](https://stats.nba.com/stats/infographicfanduelplayer?GameID=0022201086)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `GameID` | `game_id` |  |  | `Y` |  |

### Returns {#nba_stats_infographicfanduelplayer-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | Unique player identifier. |
| `player_name` | String | Player name. |
| `team_id` | Int64 | Unique team identifier. |
| `team_name` | String | Full team display name (e.g. 'Las Vegas Aces'). |
| `team_abbreviation` | String | Short team abbreviation (e.g. 'LAS'). |
| `jersey_num` | String | Jersey number worn by the player. |
| `player_position` | String | Player's position abbreviation as stats.nba.com lists it (e.g. 'G', 'F-G', 'C'). |
| `location` | String | Location. |
| `fan_duel_pts` | Float64 | Scoring or score-margin metric for fan duel points in the requested NBA or WNBA Stats split. |
| `nba_fantasy_pts` | Float64 | Nba fantasy points for the requested NBA or WNBA Stats split. |
| `usg_pct` | Float64 | Percentage or rate for usage percentage in the requested NBA or WNBA Stats split. |
| `min` | Float64 | Minutes played. |
| `fgm` | Int64 | Field goals made. |
| `fga` | Int64 | Field goal attempts. |
| `fg_pct` | Float64 | Field goal percentage (0-1). |
| `fg3_m` | Int64 | Three-point field goals made. |
| `fg3_a` | Int64 | Three-point field goal attempts. |
| `fg3_pct` | Float64 | Three-point field goal percentage (0-1). |
| `ftm` | Int64 | Free throws made. |
| `fta` | Int64 | Free throw attempts. |
| `ft_pct` | Float64 | Free throw percentage (0-1). |
| `oreb` | Int64 | Offensive rebounds. |
| `dreb` | Int64 | Defensive rebounds. |
| `reb` | Int64 | Rebounds per game. |
| `ast` | Int64 | Assists. |
| `tov` | Int64 | Turnovers. |
| `stl` | Int64 | Steals. |
| `blk` | Int64 | Blocks. |
| `blka` | Int64 | Blocked field-goal attempts against for the requested NBA or WNBA Stats split. |
| `pf` | Int64 | Personal fouls. |
| `pfd` | Int64 | Personal fouls drawn for the requested NBA or WNBA Stats split. |
| `pts` | Int64 | Points scored. |
| `plus_minus` | Int64 | Plus/minus point differential while on court. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nba_stats_infographicfanduelplayer-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |
| `ImportError` | `curl_cffi` is not installed -- stats.nba.com / stats.wnba.com block plain `requests`, so the transport needs it (`pip install curl_cffi` or `sportsdataverse[all]`). |

### Example {#nba_stats_infographicfanduelplayer-example}

```python
nba_stats_infographicfanduelplayer()
```

## nba_stats_iststandings

NBA Cup group standings, one row per team with its group games side by side; 2023-24 onward.

**Endpoint URL:** `GET https://stats.nba.com/stats/iststandings`

**Valid URL:** [https://stats.nba.com/stats/iststandings?LeagueID=00&Season=2025-26&Section=group](https://stats.nba.com/stats/iststandings?LeagueID=00&Season=2025-26&Section=group)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `LeagueID` | `league_id` |  |  | `Y` |  |
| `Season` | `season` |  |  | `Y` | Season label, e.g. ``2024-25``. Defaults at call time by a calendar cutoff, the month after a season's first games, so it can lag the newest rows by a few weeks. An NBA season tips off in late October and becomes the default in November (``2025-26`` through October 2026, ``2026-27`` from November 2026); a G League season (regular season from late December) in January; a Summer League (played in July, which stats.nba.com labels ``2026-27`` in 2026) in August; a draft combine (May) in June; a draft (``drafthistory``, a year; late June) in July. With season type ``Playoffs`` / ``PlayIn`` (or ``commonplayoffseries``) the NBA and the G League roll over in May, after their playoffs start; with ``All Star`` the NBA rolls over in March, after the February game (the G League has no All-Star rows and keeps its own rule). A month table cannot follow a lockout or pandemic calendar (1998-99, 2011-12, 2020-21): pass a season then. Without one stats.nba.com answers an empty HTTP 500 or every season summed. |
| `Section` | `section` |  |  | `Y` | ``group`` (the default) for the group tables or ``wildcard`` for the wild-card race. |

### Returns {#nba_stats_iststandings-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `league_id` | String | League the standings belong to; `00` is the NBA. |
| `season_year` | String | Season label, e.g. `2023-24`. |
| `team_id` | Int64 | Unique team identifier (nba.com `TEAM_ID`). |
| `team_city` | String | Team city or region (e.g. `Boston`). |
| `team_name` | String | Team nickname (e.g. `Celtics`). |
| `team_abbreviation` | String | Three-letter team abbreviation (e.g. `BOS`). |
| `team_slug` | String | Team nickname as nba.com spells it in a URL (e.g. `celtics`). |
| `conference` | String | Conference, `East` or `West`. |
| `ist_group` | String | NBA Cup group, e.g. `East Group A`. |
| `clinch_indicator` | String | Clinch code as nba.com prints it, with its leading space: ` -x` won the group, ` -wc` took the wild card, ` -o` out. |
| `clinched_ist_knockout` | Int64 | 1 when the team reached the knockout round, else 0. |
| `clinched_ist_group` | Int64 | 1 when the team won its group, else 0. |
| `clinched_ist_wildcard` | Int64 | 1 when the team took its conference's wild card, else 0. |
| `ist_wildcard_rank` | Int64 | Rank across the team's whole conference, 1 to 15; group winners are ranked too. |
| `ist_group_rank` | Int64 | Rank within the group, 1 to 5. |
| `ist_knockout_rank` | Int64 | Knockout seed within the conference, 1 to 4 (4 is the wild card); null for a team that did not advance. |
| `wins` | Int64 | Group-play wins. |
| `losses` | Int64 | Group-play losses. |
| `pct` | Float64 | Group-play winning percentage, 0 to 1. |
| `ist_group_gb` | Float64 | Games behind the group leader. |
| `ist_wildcard_gb` | Float64 | Games behind the conference's wild card; null for a group winner. |
| `diff` | Int64 | Point differential over the group games, `pts` minus `opp_pts`. |
| `pts` | Int64 | Total points scored in the group games. |
| `opp_pts` | Int64 | Total points allowed in the group games. |
| `game_id1` | String | NBA game id of the team's first group game. |
| `opponent_team_abbreviation1` | String | Opponent's abbreviation in the first group game. |
| `location1` | String | `H` for home or `A` for away in the first group game. |
| `game_status1` | Int64 | Status code of the first group game; 3 is final. |
| `game_status_text1` | String | Status of the first group game as printed, e.g. `Final`. |
| `outcome1` | String | `W` or `L` in the first group game. |
| `game_id2` | String | NBA game id of the team's second group game. |
| `opponent_team_abbreviation2` | String | Opponent's abbreviation in the second group game. |
| `location2` | String | `H` for home or `A` for away in the second group game. |
| `game_status2` | Int64 | Status code of the second group game; 3 is final. |
| `game_status_text2` | String | Status of the second group game as printed, e.g. `Final`. |
| `outcome2` | String | `W` or `L` in the second group game. |
| `game_id3` | String | NBA game id of the team's third group game. |
| `opponent_team_abbreviation3` | String | Opponent's abbreviation in the third group game. |
| `location3` | String | `H` for home or `A` for away in the third group game. |
| `game_status3` | Int64 | Status code of the third group game; 3 is final. |
| `game_status_text3` | String | Status of the third group game as printed, e.g. `Final`. |
| `outcome3` | String | `W` or `L` in the third group game. |
| `game_id4` | String | NBA game id of the team's fourth group game. |
| `opponent_team_abbreviation4` | String | Opponent's abbreviation in the fourth group game. |
| `location4` | String | `H` for home or `A` for away in the fourth group game. |
| `game_status4` | Int64 | Status code of the fourth group game; 3 is final. |
| `game_status_text4` | String | Status of the fourth group game as printed, e.g. `Final`. |
| `outcome4` | String | `W` or `L` in the fourth group game. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nba_stats_iststandings-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |
| `ImportError` | `curl_cffi` is not installed -- stats.nba.com / stats.wnba.com block plain `requests`, so the transport needs it (`pip install curl_cffi` or `sportsdataverse[all]`). |

### Example {#nba_stats_iststandings-example}

```python
nba_stats_iststandings(league_id='00', season='2025-26')
```

## nba_stats_leaderstiles

Leaders tiles.

**Endpoint URL:** `GET https://stats.nba.com/stats/leaderstiles`

**Valid URL:** [https://stats.nba.com/stats/leaderstiles?GameScope=Season&LeagueID=00&PlayerOrTeam=Team&PlayerScope=All+Players&Season=2024-25&SeasonType=Regular+Season&Stat=PTS](https://stats.nba.com/stats/leaderstiles?GameScope=Season&LeagueID=00&PlayerOrTeam=Team&PlayerScope=All+Players&Season=2024-25&SeasonType=Regular+Season&Stat=PTS)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `GameScope` | `game_scope_detailed` |  |  | `Y` |  |
| `LeagueID` | `league_id` |  |  | `Y` |  |
| `PlayerOrTeam` | `player_or_team` |  |  | `Y` |  |
| `PlayerScope` | `player_scope` |  |  | `Y` |  |
| `Season` | `season` |  |  | `Y` | Season label, e.g. ``2024-25``. Defaults at call time by a calendar cutoff, the month after a season's first games, so it can lag the newest rows by a few weeks. An NBA season tips off in late October and becomes the default in November (``2025-26`` through October 2026, ``2026-27`` from November 2026); a G League season (regular season from late December) in January; a Summer League (played in July, which stats.nba.com labels ``2026-27`` in 2026) in August; a draft combine (May) in June; a draft (``drafthistory``, a year; late June) in July. With season type ``Playoffs`` / ``PlayIn`` (or ``commonplayoffseries``) the NBA and the G League roll over in May, after their playoffs start; with ``All Star`` the NBA rolls over in March, after the February game (the G League has no All-Star rows and keeps its own rule). A month table cannot follow a lockout or pandemic calendar (1998-99, 2011-12, 2020-21): pass a season then. Without one stats.nba.com answers an empty HTTP 500 or every season summed. |
| `SeasonType` | `season_type_playoffs` |  |  | `Y` | Season type, a label: ``Regular Season``, ``Pre Season``, ``Playoffs``, ``PlayIn`` or ``All Star`` (each endpoint takes a subset). Not ESPN's numeric code: ``3`` is HTTP 400. A default season follows it: ``Playoffs`` / ``PlayIn`` roll over in May (NBA, G League), ``All Star`` in March (NBA). |
| `Stat` | `stat` |  |  | `Y` |  |

### Returns {#nba_stats_leaderstiles-returns}

**`return_parsed=True`** (default) — A dict of DataFrames keyed by result-set name (`LeadersTiles`, `AllTimeSeasonHigh`, `LastSeasonHigh`, `LowSeasonHigh`) (one table per documented key below); pass `return_as_pandas=True` for a dict of `pandas.DataFrame`s (same keys).

**LeadersTiles**

| col_name | type | description |
|---|---|---|
| `rank` | Int64 | Rank of the row within the returned leaderboard (1 = best) for the stat the endpoint sorts by. |
| `player_id` | Int64 | Unique player identifier. |
| `player` | String | Player name. |
| `team_id` | Int64 | Unique team identifier. |
| `team_abbreviation` | String | Short team abbreviation (e.g. 'LAS'). |
| `team_name` | String | Full team display name (e.g. 'Las Vegas Aces'). |
| `pts` | Float64 | Points scored. |

**AllTimeSeasonHigh**

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | Unique player identifier. |
| `player_name` | String | Player name. |
| `pts` | Float64 | Points scored. |
| `season_year` | String | Season year string ('YYYY-YY' format). |
| `team_id` | Int64 | Unique team identifier. |
| `team_abbreviation` | String | Short team abbreviation (e.g. 'LAS'). |
| `team_name` | String | Full team display name (e.g. 'Las Vegas Aces'). |

**LastSeasonHigh**

| col_name | type | description |
|---|---|---|
| `rank` | Int64 | Rank of the row within the returned leaderboard (1 = best) for the stat the endpoint sorts by. |
| `player_id` | Int64 | Unique player identifier. |
| `player` | String | Player name. |
| `team_id` | Int64 | Unique team identifier. |
| `team_abbreviation` | String | Short team abbreviation (e.g. 'LAS'). |
| `team_name` | String | Full team display name (e.g. 'Las Vegas Aces'). |
| `pts` | Float64 | Points scored. |

**LowSeasonHigh**

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | Unique player identifier. |
| `player_name` | String | Player name. |
| `pts` | Float64 | Points scored. |
| `season_year` | String | Season year string ('YYYY-YY' format). |
| `team_id` | Int64 | Unique team identifier. |
| `team_abbreviation` | String | Short team abbreviation (e.g. 'LAS'). |
| `team_name` | String | Full team display name (e.g. 'Las Vegas Aces'). |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nba_stats_leaderstiles-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |
| `ImportError` | `curl_cffi` is not installed -- stats.nba.com / stats.wnba.com block plain `requests`, so the transport needs it (`pip install curl_cffi` or `sportsdataverse[all]`). |

### Example {#nba_stats_leaderstiles-example}

```python
nba_stats_leaderstiles(league_id='00', season='2024-25')
```

## nba_stats_leverageleaders

Leverage leaders, one row per qualified player; 2025-26 onward.

**Endpoint URL:** `GET https://stats.nba.com/stats/leverageleaders`

**Valid URL:** [https://stats.nba.com/stats/leverageleaders?LeagueID=00&Season=2025-26&SeasonType=Regular+Season&TeamID=0](https://stats.nba.com/stats/leverageleaders?LeagueID=00&Season=2025-26&SeasonType=Regular+Season&TeamID=0)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `LeagueID` | `league_id` |  |  | `Y` |  |
| `Season` | `season` |  |  | `Y` | Season label, e.g. ``2025-26``. Defaults by a calendar cutoff, not by rows: the new season from November (through late October the previous one); with ``Playoffs`` or ``PlayIn``, from May of the season's second year. Seasons before the first one in the summary answer HTTP 500. |
| `SeasonType` | `season_type` |  |  | `Y` | Season type label: ``Regular Season`` (the default), ``Playoffs``, ``PlayIn`` or ``IST`` (the NBA Cup). |
| `TeamID` | `team_id_nullable` |  |  | `Y` | Team filter; ``0`` (the default) for every team. |

### Returns {#nba_stats_leverageleaders-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | Unique player identifier (nba.com / wnba.com `PERSON_ID`). |
| `first_name` | String | Player's first name. |
| `last_name` | String | Player's last name. |
| `team_id` | Int64 | Unique team identifier of the player's team. |
| `team_abbreviation` | String | Short team abbreviation (e.g. `OKC`; `LVA` in the WNBA). |
| `team_name` | String | Team nickname (e.g. `Thunder`; `Aces` in the WNBA); the city is `team_city`. |
| `team_city` | String | Team city or region (e.g. `Oklahoma City`; `Las Vegas` in the WNBA). |
| `offense` | Float64 | Offensive leverage: nba.com's modeled offensive impact (unpublished formula). Not the sum of the four offensive components. |
| `defense` | Float64 | Defensive leverage: nba.com's modeled defensive impact (unpublished formula). |
| `full` | Float64 | Full leverage: `offense` + `defense` (to rounding, within 0.0001). |
| `shooting` | Float64 | Shooting component of offensive leverage. |
| `turnovers` | Float64 | Turnover component of offensive leverage; negative (turnovers cost value), about -0.21 to -0.01 in 2025-26. |
| `rebounds` | Float64 | Rebounding component of leverage; positive. |
| `creation` | Float64 | Shot-creation component of offensive leverage. |
| `onballdef` | Float64 | On-ball defense component of defensive leverage. |
| `gamesplayed` | Int64 | Games played in the season and season type asked for. |
| `minutes` | Float64 | Minutes per game, as decimal minutes (e.g. `33.3`), not MM:SS. |
| `pts` | Float64 | Points per game. |
| `reb` | Float64 | Rebounds per game. |
| `ast` | Float64 | Assists per game. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nba_stats_leverageleaders-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |
| `ImportError` | `curl_cffi` is not installed -- stats.nba.com / stats.wnba.com block plain `requests`, so the transport needs it (`pip install curl_cffi` or `sportsdataverse[all]`). |

### Example {#nba_stats_leverageleaders-example}

```python
nba_stats_leverageleaders(league_id='00', season='2025-26')
```

## nba_stats_matchupsrollup

Matchups rollup.

**Endpoint URL:** `GET https://stats.nba.com/stats/matchupsrollup`

**Valid URL:** [https://stats.nba.com/stats/matchupsrollup?DefPlayerID=&DefTeamID=0&LeagueID=00&OffPlayerID=&OffTeamID=0&PerMode=Totals&Season=2024-25&SeasonType=Regular+Season](https://stats.nba.com/stats/matchupsrollup?DefPlayerID=&DefTeamID=0&LeagueID=00&OffPlayerID=&OffTeamID=0&PerMode=Totals&Season=2024-25&SeasonType=Regular+Season)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `DefPlayerID` | `def_player_id_nullable` |  |  | `Y` |  |
| `DefTeamID` | `def_team_id_nullable` |  |  | `Y` |  |
| `LeagueID` | `league_id` |  |  | `Y` |  |
| `OffPlayerID` | `off_player_id_nullable` |  |  | `Y` |  |
| `OffTeamID` | `off_team_id_nullable` |  |  | `Y` |  |
| `PerMode` | `per_mode_simple` |  |  | `Y` |  |
| `Season` | `season` |  |  | `Y` | Season label, e.g. ``2024-25``. Defaults at call time by a calendar cutoff, the month after a season's first games, so it can lag the newest rows by a few weeks. An NBA season tips off in late October and becomes the default in November (``2025-26`` through October 2026, ``2026-27`` from November 2026); a G League season (regular season from late December) in January; a Summer League (played in July, which stats.nba.com labels ``2026-27`` in 2026) in August; a draft combine (May) in June; a draft (``drafthistory``, a year; late June) in July. With season type ``Playoffs`` / ``PlayIn`` (or ``commonplayoffseries``) the NBA and the G League roll over in May, after their playoffs start; with ``All Star`` the NBA rolls over in March, after the February game (the G League has no All-Star rows and keeps its own rule). A month table cannot follow a lockout or pandemic calendar (1998-99, 2011-12, 2020-21): pass a season then. Without one stats.nba.com answers an empty HTTP 500 or every season summed. |
| `SeasonType` | `season_type_playoffs` |  |  | `Y` | Season type, a label: ``Regular Season``, ``Pre Season``, ``Playoffs``, ``PlayIn`` or ``All Star`` (each endpoint takes a subset). Not ESPN's numeric code: ``3`` is HTTP 400. A default season follows it: ``Playoffs`` / ``PlayIn`` roll over in May (NBA, G League), ``All Star`` in March (NBA). |

### Returns {#nba_stats_matchupsrollup-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season_id` | String | Unique season identifier. |
| `position` | String | Listed roster position (G, F, C, etc.). |
| `percent_of_time` | Float64 | Time value for percent of time in the NBA or WNBA Stats result set. |
| `def_player_id` | Int64 | Stats API identifier for defensive player identifier associated with this NBA or WNBA Stats row. |
| `def_player_name` | String | Display name for defensive player name associated with this NBA or WNBA Stats row. |
| `gp` | Int64 | Games played. |
| `matchup_min` | Float64 | NBA or WNBA Stats value for matchup minutes in the matchupsrollup result set. |
| `partial_poss` | Float64 | Estimated partial possessions credited to the stint or rotation interval. |
| `player_pts` | Float64 | Scoring or score-margin metric for player points in the requested NBA or WNBA Stats split. |
| `team_pts` | Float64 | Scoring or score-margin metric for team points in the requested NBA or WNBA Stats split. |
| `matchup_ast` | Float64 | NBA or WNBA Stats value for matchup assists in the matchupsrollup result set. |
| `matchup_tov` | Float64 | Turnover or loose-ball metric for matchup turnovers in the requested NBA or WNBA Stats split. |
| `matchup_blk` | Float64 | NBA or WNBA Stats value for matchup blocks in the matchupsrollup result set. |
| `matchup_fgm` | Float64 | Shooting metric for matchup fgm in the requested NBA or WNBA Stats split. |
| `matchup_fga` | Float64 | Shooting metric for matchup fga in the requested NBA or WNBA Stats split. |
| `matchup_fg_pct` | Float64 | Percentage or rate for matchup field goals percentage in the requested NBA or WNBA Stats split. |
| `matchup_fg3_m` | Float64 | Shooting metric for matchup fg3m in the requested NBA or WNBA Stats split. |
| `matchup_fg3_a` | Float64 | Shooting metric for matchup fg3a in the requested NBA or WNBA Stats split. |
| `matchup_fg3_pct` | Float64 | Percentage or rate for matchup three-point field goals percentage in the requested NBA or WNBA Stats split. |
| `matchup_ftm` | Float64 | NBA or WNBA Stats value for matchup ftm in the matchupsrollup result set. |
| `matchup_fta` | Float64 | NBA or WNBA Stats value for matchup fta in the matchupsrollup result set. |
| `sfl` | Float64 | NBA or WNBA Stats value for sfl in the matchupsrollup result set. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nba_stats_matchupsrollup-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |
| `ImportError` | `curl_cffi` is not installed -- stats.nba.com / stats.wnba.com block plain `requests`, so the transport needs it (`pip install curl_cffi` or `sportsdataverse[all]`). |

### Example {#nba_stats_matchupsrollup-example}

```python
nba_stats_matchupsrollup(league_id='00', season='2024-25')
```

## nba_stats_playbyplayv3

Play by play v3.

**Endpoint URL:** `GET https://stats.nba.com/stats/playbyplayv3`

**Valid URL:** [https://stats.nba.com/stats/playbyplayv3?EndPeriod=0&GameID=0022201086&StartPeriod=0](https://stats.nba.com/stats/playbyplayv3?EndPeriod=0&GameID=0022201086&StartPeriod=0)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `EndPeriod` | `end_period` |  |  | `Y` |  |
| `GameID` | `game_id` |  |  | `Y` |  |
| `StartPeriod` | `start_period` |  |  | `Y` |  |

### Returns {#nba_stats_playbyplayv3-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `game_id` | String | Ten-character stats API game id (e.g. "0022500100"), shared by every action in the game. |
| `video_available` | Int64 | 1 when the stats site has video of the action, else 0. |
| `action_number` | Int64 | Stats API action number of the event within the game; gaps mark actions the feed removed. |
| `clock` | String | Game clock remaining in the period as an ISO-8601 duration (e.g. PT11M42.00S). |
| `period` | Int64 | Period of the action (1-4 regulation, 5+ overtime). |
| `team_id` | Int64 | Stats API team id of the action's team; 0 for neutral actions. |
| `team_tricode` | String | Three-letter code of the action's team (e.g. GSW); empty for neutral actions. |
| `person_id` | Int64 | Stats API person id of the action's primary player; 0 for team and neutral actions. |
| `player_name` | String | Last name of the action's primary player; empty for team and neutral actions. |
| `player_name_i` | String | Initial-and-last-name form of the primary player (e.g. "S. Curry"). |
| `x_legacy` | Int64 | Shot x coordinate on the legacy stats court grid (tenths of a foot from the basket); 0 off shots. |
| `y_legacy` | Int64 | Shot y coordinate on the legacy stats court grid (tenths of a foot from the basket); 0 off shots. |
| `shot_distance` | Int64 | Shot distance in feet; 0 on non-shot actions. |
| `shot_result` | String | Made or Missed on a shot; empty otherwise. |
| `is_field_goal` | Int64 | 1 when the action is a field-goal attempt, else 0. |
| `score_home` | String | Home score after the action, as text; empty on non-scoring actions. |
| `score_away` | String | Visitor score after the action, as text; empty on non-scoring actions. |
| `points_total` | Int64 | Combined home + visitor score after the action (running game total). |
| `location` | String | Side of the action, h (home) or v (visitor); empty for neutral actions. |
| `description` | String | Text description of the action (e.g. "Curry 26' 3PT Jump Shot (3 PTS)"). |
| `action_type` | String | Action family (e.g. Made Shot, Missed Shot, Free Throw, Rebound, Turnover, Foul, Substitution, period). |
| `sub_type` | String | Action subtype (e.g. Jump Shot, Driving Layup, Personal, Bad Pass, start, end). |
| `shot_value` | Int64 | Points a field-goal attempt was worth (2 or 3); 0 on free throws and non-shot actions. |
| `action_id` | Int64 | Sequential id of the action in the feed's order (1-based); unlike action_number it has no gaps. |
| `assist_person_id` | Int64 | Stats API person id of the player who assisted a made shot; null on an unassisted shot, on other actions and where two teammates share the name the description gives. |
| `assist_player_name` | String | Name of the player who assisted a made shot, as the description writes it (e.g. "Collins" in "(Collins 1 AST)"); null when there is none. |
| `block_person_id` | Int64 | Stats API person id of the player who blocked a missed shot, from the block's own action. A block on a team heave names no player there, so its id comes from the name in the description. Null when there is no block and where that name fits no one player of the game. |
| `block_player_name` | String | Name of the player who blocked a missed shot; null when there is none. |
| `steal_person_id` | Int64 | Stats API person id of the player whose steal made a turnover, from the steal's own action; null when there is none. |
| `steal_player_name` | String | Name of the player whose steal made a turnover; null when there is none. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nba_stats_playbyplayv3-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |
| `ImportError` | `curl_cffi` is not installed -- stats.nba.com / stats.wnba.com block plain `requests`, so the transport needs it (`pip install curl_cffi` or `sportsdataverse[all]`). |

### Example {#nba_stats_playbyplayv3-example}

```python
nba_stats_playbyplayv3()
```

## nba_stats_playoffpicture

Playoff picture.

**Endpoint URL:** `GET https://stats.nba.com/stats/playoffpicture`

**Valid URL:** [https://stats.nba.com/stats/playoffpicture?LeagueID=00&SeasonID=22022](https://stats.nba.com/stats/playoffpicture?LeagueID=00&SeasonID=22022)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `LeagueID` | `league_id` |  |  | `Y` |  |
| `SeasonID` | `season_id` |  |  | `Y` |  |

### Returns {#nba_stats_playoffpicture-returns}

**`return_parsed=True`** (default) — A dict of DataFrames keyed by result-set name (`EastConfPlayoffPicture`, `WestConfPlayoffPicture`, `EastConfStandings`, `WestConfStandings`, `EastConfRemainingGames`, `WestConfRemainingGames`) (one table per documented key below); pass `return_as_pandas=True` for a dict of `pandas.DataFrame`s (same keys).

**EastConfPlayoffPicture**

| col_name | type | description |
|---|---|---|
| `conference` | String | Conference name. |
| `high_seed_rank` | Int64 | Conference seed of the higher-seeded team in the playoff matchup (e.g., 1). |
| `high_seed_team` | String | City or location name of the higher-seeded team in the matchup (e.g., "Boston"). |
| `high_seed_team_id` | Int64 | NBA Stats team id of the higher-seeded team in the matchup (e.g., 1610612738). |
| `low_seed_rank` | Int64 | Conference seed of the lower-seeded team in the playoff matchup (e.g., 8). |
| `low_seed_team` | String | City or location name of the lower-seeded team in the matchup (e.g., "Miami"). |
| `low_seed_team_id` | Int64 | NBA Stats team id of the lower-seeded team in the matchup (e.g., 1610612748). |
| `high_seed_series_w` | Int64 | Games the higher-seeded team has won in the series against the lower seed. |
| `high_seed_series_l` | Int64 | Games the higher-seeded team has lost in the series against the lower seed. |
| `high_seed_series_remaining_g` | Int64 | Number of games still to be played between the two teams in the matchup. |
| `high_seed_series_remaining_home_g` | Int64 | Remaining games in the matchup that the higher-seeded team plays at home. |
| `high_seed_series_remaining_away_g` | Int64 | Remaining games in the matchup that the higher-seeded team plays on the road. |

**WestConfPlayoffPicture**

| col_name | type | description |
|---|---|---|
| `conference` | String | Conference name. |
| `high_seed_rank` | Int64 | Conference seed of the higher-seeded team in the playoff matchup (e.g., 1). |
| `high_seed_team` | String | City or location name of the higher-seeded team in the matchup (e.g., "Boston"). |
| `high_seed_team_id` | Int64 | NBA Stats team id of the higher-seeded team in the matchup (e.g., 1610612738). |
| `low_seed_rank` | Int64 | Conference seed of the lower-seeded team in the playoff matchup (e.g., 8). |
| `low_seed_team` | String | City or location name of the lower-seeded team in the matchup (e.g., "Miami"). |
| `low_seed_team_id` | Int64 | NBA Stats team id of the lower-seeded team in the matchup (e.g., 1610612748). |
| `high_seed_series_w` | Int64 | Games the higher-seeded team has won in the series against the lower seed. |
| `high_seed_series_l` | Int64 | Games the higher-seeded team has lost in the series against the lower seed. |
| `high_seed_series_remaining_g` | Int64 | Number of games still to be played between the two teams in the matchup. |
| `high_seed_series_remaining_home_g` | Int64 | Remaining games in the matchup that the higher-seeded team plays at home. |
| `high_seed_series_remaining_away_g` | Int64 | Remaining games in the matchup that the higher-seeded team plays on the road. |

**EastConfStandings**

| col_name | type | description |
|---|---|---|
| `conference` | String | Conference name. |
| `rank` | Int64 | Conference standing position of the team (1 = top seed) in the playoff picture. |
| `team` | String | Team-side label or team identifier. |
| `team_slug` | String | URL-safe team identifier (e.g. 'lasvegas-aces' / 'aces'). |
| `team_id` | Int64 | Unique team identifier. |
| `wins` | Int64 | Total wins. |
| `losses` | Int64 | Total losses. |
| `pct` | Float64 | Win percentage. |
| `div` | String | Abbreviation of the team's division. |
| `conf` | String | character. |
| `home` | String | Home. |
| `away` | String | Away record. |
| `gb` | Float64 | Games behind the conference leader. |
| `gr_over_500` | Int64 | Remaining games against teams with winning (over .500) records. |
| `gr_over_500_home` | Int64 | Remaining home games against teams with winning records. |
| `gr_over_500_away` | Int64 | Remaining road games against teams with winning records. |
| `gr_under_500` | Int64 | Remaining games against teams with losing (under .500) records. |
| `gr_under_500_home` | Int64 | Remaining home games against teams with losing records. |
| `gr_under_500_away` | Int64 | Remaining road games against teams with losing records. |
| `ranking_criteria` | Int64 | Code for the ranking or tiebreak criteria applied to the team in the playoff picture. |
| `clinched_playoffs` | Int64 | Flag (1/0) for whether the team has clinched a playoff berth. |
| `clinched_conference` | Int64 | Flag (1/0) for whether the team has clinched the conference title. |
| `clinched_division` | Int64 | Flag (1/0) for whether the team has clinched its division. |
| `eliminated_playoffs` | Int64 | Flag (1/0) for whether the team has been eliminated from playoff contention. |
| `sosa_remaining` | String | Strength of schedule of the team's remaining opponents (combined opponent winning percentage). |

**WestConfStandings**

| col_name | type | description |
|---|---|---|
| `conference` | String | Conference name. |
| `rank` | Int64 | Conference standing position of the team (1 = top seed) in the playoff picture. |
| `team` | String | Team-side label or team identifier. |
| `team_slug` | String | URL-safe team identifier (e.g. 'lasvegas-aces' / 'aces'). |
| `team_id` | Int64 | Unique team identifier. |
| `wins` | Int64 | Total wins. |
| `losses` | Int64 | Total losses. |
| `pct` | Float64 | Win percentage. |
| `div` | String | Abbreviation of the team's division. |
| `conf` | String | character. |
| `home` | String | Home. |
| `away` | String | Away record. |
| `gb` | Float64 | Games behind the conference leader. |
| `gr_over_500` | Int64 | Remaining games against teams with winning (over .500) records. |
| `gr_over_500_home` | Int64 | Remaining home games against teams with winning records. |
| `gr_over_500_away` | Int64 | Remaining road games against teams with winning records. |
| `gr_under_500` | Int64 | Remaining games against teams with losing (under .500) records. |
| `gr_under_500_home` | Int64 | Remaining home games against teams with losing records. |
| `gr_under_500_away` | Int64 | Remaining road games against teams with losing records. |
| `ranking_criteria` | Int64 | Code for the ranking or tiebreak criteria applied to the team in the playoff picture. |
| `clinched_playoffs` | Int64 | Flag (1/0) for whether the team has clinched a playoff berth. |
| `clinched_conference` | Int64 | Flag (1/0) for whether the team has clinched the conference title. |
| `clinched_division` | Int64 | Flag (1/0) for whether the team has clinched its division. |
| `eliminated_playoffs` | Int64 | Flag (1/0) for whether the team has been eliminated from playoff contention. |
| `sosa_remaining` | String | Strength of schedule of the team's remaining opponents (combined opponent winning percentage). |

**EastConfRemainingGames**

| col_name | type | description |
|---|---|---|
| `team` | String | Team-side label or team identifier. |
| `team_id` | Int64 | Unique team identifier. |
| `remaining_g` | Int64 | Games the team has left to play, with 0 when none remain. |
| `remaining_home_g` | Int64 | Home games the team has left to play, with 0 when none remain. |
| `remaining_away_g` | Int64 | Away games the team has left to play, with 0 when none remain. |

**WestConfRemainingGames**

| col_name | type | description |
|---|---|---|
| `team` | String | Team-side label or team identifier. |
| `team_id` | Int64 | Unique team identifier. |
| `remaining_g` | Int64 | Games the team has left to play. |
| `remaining_home_g` | Int64 | Games the team has left to play at home. |
| `remaining_away_g` | Int64 | Games the team has left to play on the road. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nba_stats_playoffpicture-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |
| `ImportError` | `curl_cffi` is not installed -- stats.nba.com / stats.wnba.com block plain `requests`, so the transport needs it (`pip install curl_cffi` or `sportsdataverse[all]`). |

### Example {#nba_stats_playoffpicture-example}

```python
nba_stats_playoffpicture(league_id='00')
```

## nba_stats_shotqualityleaders

Shot quality (shot difficulty) leaders, one row per qualified shooter; 2025-26 onward.

**Endpoint URL:** `GET https://stats.nba.com/stats/shotqualityleaders`

**Valid URL:** [https://stats.nba.com/stats/shotqualityleaders?LeagueID=00&Season=2025-26&SeasonType=Regular+Season&TeamID=0](https://stats.nba.com/stats/shotqualityleaders?LeagueID=00&Season=2025-26&SeasonType=Regular+Season&TeamID=0)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `LeagueID` | `league_id` |  |  | `Y` |  |
| `Season` | `season` |  |  | `Y` | Season label, e.g. ``2025-26``. Defaults by a calendar cutoff, not by rows: the new season from November (through late October the previous one); with ``Playoffs`` or ``PlayIn``, from May of the season's second year. Seasons before the first one in the summary answer HTTP 500. |
| `SeasonType` | `season_type` |  |  | `Y` | Season type label: ``Regular Season`` (the default), ``Playoffs``, ``PlayIn`` or ``IST`` (the NBA Cup). |
| `TeamID` | `team_id_nullable` |  |  | `Y` | Team filter; ``0`` (the default) for every team. |

### Returns {#nba_stats_shotqualityleaders-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | Unique player identifier (nba.com / wnba.com `PERSON_ID`). |
| `first_name` | String | Player's first name. |
| `last_name` | String | Player's last name. |
| `player_name` | String | Player's full name. |
| `jersey_num` | String | Player's jersey number. |
| `position` | String | Listed position (e.g. `G-F`). |
| `team_id` | Int64 | Unique team identifier of the player's team. |
| `team_city` | String | Team city or region (e.g. `Oklahoma City`; `Las Vegas` in the WNBA). |
| `team_name` | String | Team nickname (e.g. `Thunder`; `Aces` in the WNBA); the city is `team_city`. |
| `team_abbreviation` | String | Short team abbreviation (e.g. `OKC`; `LVA` in the WNBA). |
| `avgshotquality` | Float64 | Average shot quality of the player's field-goal attempts: nba.com's modeled make probability of each shot, 0-1. |
| `avgmadeshotquality` | Float64 | Average shot quality (modeled make probability, 0-1) of the player's made field goals. |
| `avgmissedshotquality` | Float64 | Average shot quality (modeled make probability, 0-1) of the player's missed field goals. |
| `minshotqualityonmake` | Float64 | Lowest shot quality (modeled make probability, 0-1) of any field goal the player made: their hardest make. |
| `avgshotquality2_pt` | Float64 | Average shot quality (modeled make probability, 0-1) of the player's two-point attempts. |
| `avgmadeshotquality2_pt` | Float64 | Average shot quality (modeled make probability, 0-1) of the player's made two-pointers. |
| `avgmissedshotquality2_pt` | Float64 | Average shot quality (modeled make probability, 0-1) of the player's missed two-pointers. |
| `avgshotquality3_pt` | Float64 | Average shot quality (modeled make probability, 0-1) of the player's three-point attempts. |
| `avgmadeshotquality3_pt` | Float64 | Average shot quality (modeled make probability, 0-1) of the player's made three-pointers. |
| `avgmissedshotquality3_pt` | Float64 | Average shot quality (modeled make probability, 0-1) of the player's missed three-pointers. |
| `fg2_m` | Int64 | Two-point field goals made. |
| `fg2_m_rank` | Int64 | Player's rank among the returned players on `fg2_m` (1 = the highest value), as nba.com ranks it. |
| `fg2_a` | Int64 | Two-point field goals attempted. |
| `fg2_a_rank` | Int64 | Player's rank among the returned players on `fg2_a` (1 = the highest value), as nba.com ranks it. |
| `fg3_m` | Int64 | Three-point field goals made. |
| `fg3_m_rank` | Int64 | Player's rank among the returned players on `fg3_m` (1 = the highest value), as nba.com ranks it. |
| `fg3_a` | Int64 | Three-point field goals attempted. |
| `fg3_a_rank` | Int64 | Player's rank among the returned players on `fg3_a` (1 = the highest value), as nba.com ranks it. |
| `fgm` | Int64 | Field goals made. |
| `fgm_rank` | Int64 | Player's rank among the returned players on `fgm` (1 = the highest value), as nba.com ranks it. |
| `fga` | Int64 | Field goals attempted. |
| `fga_rank` | Int64 | Player's rank among the returned players on `fga` (1 = the highest value), as nba.com ranks it. |
| `fgpct` | Float64 | Field-goal percentage (FGM / FGA), as a decimal. |
| `fgpctaboveexpected` | Float64 | Field-goal percentage minus the percentage the player's shot quality predicts, as a decimal (positive = made more than expected). |
| `fg3_pct` | Float64 | Three-point percentage (FG3M / FG3A), as a decimal. |
| `fg3_pctaboveexpected` | Float64 | Three-point percentage minus the percentage the shot quality of those threes predicts, as a decimal. |
| `avgdefensivehandheight` | Float64 | Average height of the closest defender's hand at the shot; nba.com does not publish the unit and it differs by league: NBA rows run about 75 to 95 (inches, by the size), WNBA rows about 6.5 (feet). |
| `avgdefenderballdistance` | Float64 | Average distance from the closest defender to the ball at the shot; nba.com does not publish the unit and it differs by league: NBA rows run about 27 to 50, WNBA rows about 3. |
| `avgshooterspeed` | Float64 | Average speed of the shooter at the shot (nba.com does not publish the unit); 2025-26 NBA rows run about 3 to 9. |
| `avgrotationdegrees` | Float64 | Average body rotation of the shooter at the shot, in degrees. Every 2025-26 NBA row reads 0.0; WNBA rows carry values. |
| `avgdefenderpressurescore` | Float64 | Average defender pressure score on the player's shots, nba.com's own composite (unpublished formula); 2025-26 NBA rows run about 0.77 to 0.88. |
| `avgshotquality_rank` | Int64 | Player's rank among the returned players on `avgshotquality` (1 = the highest value), as nba.com ranks it. |
| `avgmadeshotquality_rank` | Int64 | Player's rank among the returned players on `avgmadeshotquality` (1 = the highest value), as nba.com ranks it. |
| `avgmissedshotquality_rank` | Int64 | Player's rank among the returned players on `avgmissedshotquality` (1 = the highest value), as nba.com ranks it. |
| `minshotqualityonmake_rank` | Int64 | Player's rank among the returned players on `minshotqualityonmake` (1 = the lowest value), as nba.com ranks it. |
| `avgshotquality2_pt_rank` | Int64 | Player's rank among the returned players on `avgshotquality2_pt` (1 = the highest value), as nba.com ranks it. |
| `avgmadeshotquality2_pt_rank` | Int64 | Player's rank among the returned players on `avgmadeshotquality2_pt` (1 = the highest value), as nba.com ranks it. |
| `avgmissedshotquality2_pt_rank` | Int64 | Player's rank among the returned players on `avgmissedshotquality2_pt` (1 = the highest value), as nba.com ranks it. |
| `avgshotquality3_pt_rank` | Int64 | Player's rank among the returned players on `avgshotquality3_pt` (1 = the highest value), as nba.com ranks it. |
| `avgmadeshotquality3_pt_rank` | Int64 | Player's rank among the returned players on `avgmadeshotquality3_pt` (1 = the highest value), as nba.com ranks it. |
| `avgmissedshotquality3_pt_rank` | Int64 | Player's rank among the returned players on `avgmissedshotquality3_pt` (1 = the highest value), as nba.com ranks it. |
| `fgpct_rank` | Int64 | Player's rank among the returned players on `fgpct` (1 = the highest value), as nba.com ranks it. |
| `fgpctaboveexpected_rank` | Int64 | Player's rank among the returned players on `fgpctaboveexpected` (1 = the highest value), as nba.com ranks it. |
| `fg3_pct_rank` | Int64 | Player's rank among the returned players on `fg3_pct` (1 = the highest value), as nba.com ranks it. |
| `fg3_pctaboveexpected_rank` | Int64 | Player's rank among the returned players on `fg3_pctaboveexpected` (1 = the highest value), as nba.com ranks it. |
| `avgdefensivehandheight_rank` | Int64 | Player's rank among the returned players on `avgdefensivehandheight` (1 = the highest value), as nba.com ranks it. |
| `avgdefenderballdistance_rank` | Int64 | Player's rank among the returned players on `avgdefenderballdistance` (1 = the highest value), as nba.com ranks it. |
| `avgshooterspeed_rank` | Int64 | Player's rank among the returned players on `avgshooterspeed` (1 = the highest value), as nba.com ranks it. |
| `avgrotationdegrees_rank` | Int64 | Player's rank among the returned players on `avgrotationdegrees` (1 = the highest value), as nba.com ranks it. |
| `avgdefenderpressurescore_rank` | Int64 | Player's rank among the returned players on `avgdefenderpressurescore` (1 = the highest value), as nba.com ranks it. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nba_stats_shotqualityleaders-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |
| `ImportError` | `curl_cffi` is not installed -- stats.nba.com / stats.wnba.com block plain `requests`, so the transport needs it (`pip install curl_cffi` or `sportsdataverse[all]`). |

### Example {#nba_stats_shotqualityleaders-example}

```python
nba_stats_shotqualityleaders(league_id='00', season='2025-26')
```

## nba_stats_synergyplaytypes

Synergy play types.

**Endpoint URL:** `GET https://stats.nba.com/stats/synergyplaytypes`

**Valid URL:** [https://stats.nba.com/stats/synergyplaytypes?LeagueID=00&PerMode=PerGame&PlayType=Isolation&PlayerOrTeam=P&SeasonType=Regular+Season&SeasonYear=2024-25&TypeGrouping=Offensive](https://stats.nba.com/stats/synergyplaytypes?LeagueID=00&PerMode=PerGame&PlayType=Isolation&PlayerOrTeam=P&SeasonType=Regular+Season&SeasonYear=2024-25&TypeGrouping=Offensive)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `LeagueID` | `league_id` |  |  | `Y` |  |
| `PerMode` | `per_mode_simple` |  |  | `Y` |  |
| `PlayType` | `play_type_nullable` |  |  | `Y` |  |
| `PlayerOrTeam` | `player_or_team_abbreviation` |  |  | `Y` |  |
| `SeasonType` | `season_type_all_star` |  |  | `Y` | Season type, a label: ``Regular Season``, ``Pre Season``, ``Playoffs``, ``PlayIn`` or ``All Star`` (each endpoint takes a subset). Not ESPN's numeric code: ``3`` is HTTP 400. A default season follows it: ``Playoffs`` / ``PlayIn`` roll over in May (NBA, G League), ``All Star`` in March (NBA). |
| `SeasonYear` | `season` |  |  | `Y` | Season label, e.g. ``2024-25``. Defaults at call time by a calendar cutoff, the month after a season's first games, so it can lag the newest rows by a few weeks. An NBA season tips off in late October and becomes the default in November (``2025-26`` through October 2026, ``2026-27`` from November 2026); a G League season (regular season from late December) in January; a Summer League (played in July, which stats.nba.com labels ``2026-27`` in 2026) in August; a draft combine (May) in June; a draft (``drafthistory``, a year; late June) in July. With season type ``Playoffs`` / ``PlayIn`` (or ``commonplayoffseries``) the NBA and the G League roll over in May, after their playoffs start; with ``All Star`` the NBA rolls over in March, after the February game (the G League has no All-Star rows and keeps its own rule). A month table cannot follow a lockout or pandemic calendar (1998-99, 2011-12, 2020-21): pass a season then. Without one stats.nba.com answers an empty HTTP 500 or every season summed. |
| `TypeGrouping` | `type_grouping_nullable` |  |  | `Y` |  |

### Returns {#nba_stats_synergyplaytypes-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season_id` | String | Unique season identifier. |
| `player_id` | Int64 | Unique player identifier. |
| `player_name` | String | Player name. |
| `team_id` | Int64 | Unique team identifier. |
| `team_abbreviation` | String | Short team abbreviation (e.g. 'LAS'). |
| `team_name` | String | Full team display name (e.g. 'Las Vegas Aces'). |
| `play_type` | String | Play type description. |
| `type_grouping` | String | Whether the play-type row measures the offensive or defensive side. |
| `percentile` | Float64 | League percentile of the row's points per possession for the play type, as a decimal. |
| `gp` | Int64 | Games played. |
| `poss_pct` | Float64 | Poss percentage (0-1 decimal). |
| `ppp` | Float64 | Points scored per possession on the play type (Synergy play-type tracking). |
| `fg_pct` | Float64 | Field goal percentage (0-1). |
| `ft_poss_pct` | Float64 | Share of play-type possessions ending in free throws, as a decimal. |
| `tov_poss_pct` | Float64 | Share of play-type possessions ending in a turnover, as a decimal. |
| `sf_poss_pct` | Float64 | Share of play-type possessions on which a shooting foul was drawn, as a decimal. |
| `plusone_poss_pct` | Float64 | Share of play-type possessions producing an and-one, as a decimal. |
| `score_poss_pct` | Float64 | Share of play-type possessions on which points were scored, as a decimal. |
| `efg_pct` | Float64 | Effective field goal percentage on the play type, as a decimal. |
| `poss` | Float64 | Poss. |
| `pts` | Float64 | Points scored. |
| `fgm` | Float64 | Field goals made. |
| `fga` | Float64 | Field goal attempts. |
| `fgmx` | Float64 | Field goals missed on the play type. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nba_stats_synergyplaytypes-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |
| `ImportError` | `curl_cffi` is not installed -- stats.nba.com / stats.wnba.com block plain `requests`, so the transport needs it (`pip install curl_cffi` or `sportsdataverse[all]`). |

### Example {#nba_stats_synergyplaytypes-example}

```python
nba_stats_synergyplaytypes(league_id='00', season='2024-25')
```

## nba_stats_zonedefenseteamleaders

Team zone defense, one row per team; 2025-26 onward.

**Endpoint URL:** `GET https://stats.nba.com/stats/zonedefenseteamleaders`

**Valid URL:** [https://stats.nba.com/stats/zonedefenseteamleaders?LeagueID=00&Season=2025-26&SeasonType=Regular+Season&type=defense](https://stats.nba.com/stats/zonedefenseteamleaders?LeagueID=00&Season=2025-26&SeasonType=Regular+Season&type=defense)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `LeagueID` | `league_id` |  |  | `Y` |  |
| `Season` | `season` |  |  | `Y` | Season label, e.g. ``2025-26``. Defaults by a calendar cutoff, not by rows: the new season from November (through late October the previous one); with ``Playoffs`` or ``PlayIn``, from May of the season's second year. Seasons before the first one in the summary answer HTTP 500. |
| `SeasonType` | `season_type` |  |  | `Y` | Season type label: ``Regular Season`` (the default), ``Playoffs`` or ``PlayIn``; ``IST`` answers HTTP 500. |
| `type` | `type_grouping` |  |  | `Y` | ``defense`` (the default) or ``offense``: the team's zone possessions on defense or on offense. The API's ``type`` parameter, echoed back as ``typeGrouping`` and kept as the ``type_grouping`` column. |

### Returns {#nba_stats_zonedefenseteamleaders-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `team_id` | Int64 | Unique team identifier. |
| `team_city` | String | Team city or region (e.g. `Atlanta`). |
| `team_name` | String | Team nickname (e.g. `Hawks`); the city is `team_city`. |
| `team_abbreviation` | String | Short team abbreviation (e.g. `ATL`). |
| `gp` | Int64 | Games played. |
| `poss` | Int64 | Total possessions in the sample (the team's on defense with `type_grouping='defense'`, on offense with `'offense'`). |
| `poss_zone` | Int64 | Possessions with a zone defense on the floor (the team's own defense with `type_grouping='defense'`, its opponents' with `'offense'`). |
| `pct_poss_zone` | Float64 | Share of the team's possessions against or in a zone, as a decimal. |
| `poss_zone_pts` | Int64 | Points scored on the zone possessions. |
| `pts_per_poss_zone` | Float64 | Points per zone possession. |
| `pct_fga_2_pt_zone` | Float64 | Two-point field-goal attempts as a share of zone possessions, as a decimal (with the three-point share it sums to less than 1: possessions without a field-goal attempt). |
| `pct_fga_3_pt_zone` | Float64 | Three-point field-goal attempts as a share of zone possessions, as a decimal. |
| `pct_tov_zone` | Float64 | Turnovers per zone possession, as a decimal. |
| `dreb_pct_zone` | Float64 | Defensive rebound percentage on zone possessions, as a decimal (`1 - oreb_pct_zone`, to rounding). |
| `oreb_pct_zone` | Float64 | Offensive rebound percentage on zone possessions, as a decimal. |
| `fg_pct_zone` | Float64 | Field-goal percentage on zone possessions, as a decimal. |
| `fg3_pct_zone` | Float64 | Three-point percentage on zone possessions, as a decimal. |
| `pct_poss_no_zone` | Float64 | Share of the team's possessions with no zone (man-to-man or other), as a decimal. |
| `pts_per_poss_no_zone` | Float64 | Points per no-zone possession. |
| `pct_fga_2_pt_no_zone` | Float64 | Two-point field-goal attempts as a share of no-zone possessions, as a decimal. |
| `pct_fga_3_pt_no_zone` | Float64 | Three-point field-goal attempts as a share of no-zone possessions, as a decimal. |
| `pct_tov_no_zone` | Float64 | Turnovers per no-zone possession, as a decimal. |
| `dreb_pct_no_zone` | Float64 | Defensive rebound percentage on no-zone possessions, as a decimal. |
| `oreb_pct_no_zone` | Float64 | Offensive rebound percentage on no-zone possessions, as a decimal. |
| `fg_pct_no_zone` | Float64 | Field-goal percentage on no-zone possessions, as a decimal. |
| `fg3_pct_no_zone` | Float64 | Three-point percentage on no-zone possessions, as a decimal. |
| `gp_rank` | Int64 | Team's rank among the returned teams on `gp` (1 = the highest value), as nba.com ranks it. |
| `pct_poss_zone_rank` | Int64 | Team's rank among the returned teams on `pct_poss_zone` (1 = the highest value), as nba.com ranks it. |
| `pts_per_poss_zone_rank` | Int64 | Team's rank among the returned teams on `pts_per_poss_zone` (1 = the highest value), as nba.com ranks it. |
| `pct_fga_2_pt_zone_rank` | Int64 | Team's rank among the returned teams on `pct_fga_2_pt_zone` (1 = the highest value), as nba.com ranks it. |
| `pct_fga_3_pt_zone_rank` | Int64 | Team's rank among the returned teams on `pct_fga_3_pt_zone` (1 = the highest value), as nba.com ranks it. |
| `pct_tov_zone_rank` | Int64 | Team's rank among the returned teams on `pct_tov_zone` (1 = the highest value), as nba.com ranks it. |
| `dreb_pct_zone_rank` | Int64 | Team's rank among the returned teams on `dreb_pct_zone` (1 = the highest value), as nba.com ranks it. |
| `oreb_pct_zone_rank` | Int64 | Team's rank among the returned teams on `oreb_pct_zone` (1 = the highest value), as nba.com ranks it. |
| `fg_pct_zone_rank` | Int64 | Team's rank among the returned teams on `fg_pct_zone` (1 = the highest value), as nba.com ranks it. |
| `fg3_pct_zone_rank` | Int64 | Team's rank among the returned teams on `fg3_pct_zone` (1 = the highest value), as nba.com ranks it. |
| `pct_poss_no_zone_rank` | Int64 | Team's rank among the returned teams on `pct_poss_no_zone` (1 = the highest value), as nba.com ranks it. |
| `pts_per_poss_no_zone_rank` | Int64 | Team's rank among the returned teams on `pts_per_poss_no_zone` (1 = the highest value), as nba.com ranks it. |
| `pct_fga_2_pt_no_zone_rank` | Int64 | Team's rank among the returned teams on `pct_fga_2_pt_no_zone` (1 = the highest value), as nba.com ranks it. |
| `pct_fga_3_pt_no_zone_rank` | Int64 | Team's rank among the returned teams on `pct_fga_3_pt_no_zone` (1 = the highest value), as nba.com ranks it. |
| `pct_tov_no_zone_rank` | Int64 | Team's rank among the returned teams on `pct_tov_no_zone` (1 = the highest value), as nba.com ranks it. |
| `dreb_pct_no_zone_rank` | Int64 | Team's rank among the returned teams on `dreb_pct_no_zone` (1 = the highest value), as nba.com ranks it. |
| `oreb_pct_no_zone_rank` | Int64 | Team's rank among the returned teams on `oreb_pct_no_zone` (1 = the highest value), as nba.com ranks it. |
| `fg_pct_no_zone_rank` | Int64 | Team's rank among the returned teams on `fg_pct_no_zone` (1 = the highest value), as nba.com ranks it. |
| `fg3_pct_no_zone_rank` | Int64 | Team's rank among the returned teams on `fg3_pct_no_zone` (1 = the highest value), as nba.com ranks it. |
| `type_grouping` | String | Which side of the ball the row describes, `defense` or `offense`, the payload's `typeGrouping` echo of the `type_grouping` argument. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nba_stats_zonedefenseteamleaders-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |
| `ImportError` | `curl_cffi` is not installed -- stats.nba.com / stats.wnba.com block plain `requests`, so the transport needs it (`pip install curl_cffi` or `sportsdataverse[all]`). |

### Example {#nba_stats_zonedefenseteamleaders-example}

```python
nba_stats_zonedefenseteamleaders(league_id='00', season='2025-26')
```
