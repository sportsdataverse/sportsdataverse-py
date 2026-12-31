---
title: "College football — additional Python functions — Yahoo Sports Shangrila"
sidebar_label: "Yahoo Sports Shangrila"
sidebar_position: 6
description: "College football — additional Python functions — Yahoo Sports Shangrila — function reference in sdv-py, the SportsDataverse Python package."
---
# College football — additional Python functions — Yahoo Sports Shangrila

### yahoo_cfb_boxscore {#yahoo_cfb_boxscore}

`yahoo_cfb_boxscore(game_id: 'int | str', *, return_parsed: 'bool' = True, return_as_pandas: 'bool' = False, **kwargs: 'Any') -> 'pl.DataFrame | pd.DataFrame | dict[str, Any]'`

Yahoo CFB box score: player stats from the game lineups, one row per player stat.

Wraps the shangrila `playbookBoxscore` query. Each side's lineup lists
the players Yahoo features, each with up to 12 headline stats (passing,
rushing and receiving yards and touchdowns, receptions, tackles, sacks,
field goals and extra points made); names come from the payload's
`footballStatTypes`. Pivot on `stat_type_id` for a wide box.

Yahoo retired the editorial `boxscore` this used to wrap on 2026-11-20.
Shangrila has no full box score: there are no team-stat rows, a lineup
covers about a dozen players per side, and stat ids are shangrila names
(`PASSING_YARDS`) rather than `ncaaf.stat_type.<n>`. Pass
`return_parsed=False` for the raw payload, which also carries drives,
play-by-play and the win-probability timeline.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `game_id` | `int \| str` |  | Dotted Yahoo game id (e.g. `"ncaaf.g.202509200023"`). |
| `return_parsed` | `bool` | `True` | If `True` (default) decode the box score into a DataFrame; if `False` return the raw JSON `dict`. |
| `return_as_pandas` | `bool` | `False` | If `True` return a pandas DataFrame; otherwise polars. Ignored when `return_parsed=False`. |

**Returns**

A polars DataFrame by default (pandas when `return_as_pandas=True`) with one row per player stat, every column `Utf8`, and zero rows (same columns) for an empty payload; the raw `playbookBoxscore` JSON `dict` when `return_parsed=False`.

| col_name | type | description |
|---|---|---|
| `game_id` | String | Dotted Yahoo game id ("ncaaf.g.<date><n>"). |
| `team_id` | String | Dotted Yahoo team id ("ncaaf.t.<n>"). |
| `home_away` | String | "home" or "away". |
| `player_id` | String | Dotted Yahoo player id ("ncaaf.p.<n>"). |
| `stat_category` | String | "Passing", "Rushing", "Receiving", "Defense" or "Kicking". |
| `stat_type_id` | String | Shangrila stat id ("PASSING_YARDS"). |
| `stat_name` | String | Stat name ("Passing Yards"). |
| `stat_abbreviation` | String | Short stat label. |
| `stat_variation` | String | Stat scope of the row; always "Game" because the shangrila lineup carries single-game stats only. |
| `value` | String | Stat value as Yahoo sends it ("188"). |

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | Yahoo answered 404. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, or an empty or unreadable 200 body). |

**Example**

```python
from sportsdataverse.cfb import yahoo_cfb_boxscore
box = yahoo_cfb_boxscore("ncaaf.g.202509200023")

# Raw JSON (includes drives and play-by-play)

raw = yahoo_cfb_boxscore("ncaaf.g.202509200023", return_parsed=False)

# Wide player box (one line)

box.pivot("stat_type_id", index="player_id", values="value")
```

### yahoo_cfb_player_season_stats {#yahoo_cfb_player_season_stats}

`yahoo_cfb_player_season_stats(season: 'int' = 2024, *, league_structure: 'str' = 'ncaaf.struct.div.1', count: 'int' = 200, qualified: 'bool' = False, return_parsed: 'bool' = True, return_as_pandas: 'bool' = False, **kwargs: 'Any') -> 'pl.DataFrame | pd.DataFrame | dict[str, Any]'`

Yahoo CFB player season stats (modern; one wide row per player).

Wraps the shangrila `leagueStatsIndividual` query, which returns every
stat group (passing/rushing/receiving/...) in one call, pivoted wide with
one column per `statId`. NCAAF data is available 2013-present.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `season` | `int` | `2024` | Season year (2013-present). Defaults to `2024`. |
| `league_structure` | `str` | `'ncaaf.struct.div.1'` | Yahoo league-structure id (division filter). Defaults to `"ncaaf.struct.div.1"` (FBS). |
| `count` | `int` | `200` | Maximum number of players to request. Defaults to `200`. |
| `qualified` | `bool` | `False` | Must be exactly `False`. Yahoo answers `qualified=true` with HTTP 400 ("'qualified' argument requires 'sortStat'") and accepts neither `sortStat` nor `sortStatId` to satisfy it, so any other value raises before any request. Kept so existing `qualified=False` calls still work. |
| `return_parsed` | `bool` | `True` | If `True` (default) flatten to a DataFrame; if `False` return the raw JSON `dict`. |
| `return_as_pandas` | `bool` | `False` | If `True` return a pandas DataFrame; otherwise polars. Ignored when `return_parsed=False`. |

**Returns**

A wide polars DataFrame (default), a pandas DataFrame when `return_as_pandas=True`, or the raw JSON `dict` when `return_parsed=False`. Includes a self-describing `season` column.

| col_name | type | description |
|---|---|---|
| `player_id` | String | ESPN player id from the roster entry. |
| `display_name` | String | Human-readable metric name. |
| `team` | String | Team name. |
| `team_abbreviation` | String | Team abbreviation. |
| `passing_completions` | String | Pass completions (split from CFBD's `C/ATT` field). |
| `rushing_attempts_per_game` | String |  |
| `sacks_yards_lost` | String | Yards lost on sacks, as negative text (e.g., "-135"). |
| `solo_tackles` | String |  |
| `kickoff_return_touchdowns` | String |  |
| `field_goals_30_to_39` | String |  |
| `longest_punt` | String |  |
| `passing_touchdowns` | String | Touchdown passes thrown, as text. |
| `field_goals_20_to_29` | String |  |
| `kickoff_returns` | String |  |
| `field_goals_made_20_29` | String |  |
| `games_rushing` | String |  |
| `games_defense` | String |  |
| `forced_fumbles` | String | Fumbles the player forced during the season. |
| `interception_return_yards` | String |  |
| `punt_return_touchdowns` | String |  |
| `longest_field_goal` | String |  |
| `sacks_taken` | String | Times the player was sacked as a passer during the season. |
| `receiving_yards_per_reception` | String |  |
| `receiving_yards` | String | Receiving yards the player gained during the season. |
| `field_goals_made_30_39` | String |  |
| `field_goals_made_50_plus` | String |  |
| `games_offense` | String |  |
| `punts` | String | Number of punts the player kicked during the season. |
| `field_goals_made` | String |  |
| `field_goals_50_plus` | String |  |
| `all_purpose_yards` | String |  |
| `interception_return_touchdowns` | String |  |
| `field_goal_percentage` | String |  |
| `field_goals_made_0_19` | String |  |
| `rushing_touchdowns` | String |  |
| `punt_yards_per_punt` | String |  |
| `field_goal_attempts_40_49` | String |  |
| `sacks` | String | Team sacks. |
| `field_goals_made_40_49` | String |  |
| `longest_rush` | String |  |
| `games_returns` | String |  |
| `return_yards_per_kickoff` | String |  |
| `rushing_yards_per_game` | String |  |
| `longest_reception` | String |  |
| `rushing_yards` | String | Team rushing yards. |
| `games_kicking` | String |  |
| `passing_yards_per_attempt` | String | Passing yards per attempt, as text. |
| `rushing_yards_per_attempt` | String |  |
| `completion_percentage` | String | Percentage of passes completed, on a 0 to 100 scale, as text. |
| `total_tackles` | String |  |
| `games_punting` | String |  |
| `passing_yards_per_game` | String | Passing yards per game, as text. |
| `passes_defended` | String |  |
| `longest_pass` | String |  |
| `points_scored_kicking` | String |  |
| `passing_yards` | String | Passing yards the player threw for during the season. |
| `receiving_yards_per_game` | String |  |
| `rushing_attempts` | String | Team rushing attempts. |
| `games_passing` | String | Games counted in the player's passing line, as text. |
| `field_goal_attempts_50_plus` | String |  |
| `targets` | String | Passes thrown to the player as the intended receiver during the season. |
| `qb_rating` | String | Passer rating for the season, as text (e.g., "168.7"). |
| `games_receiving` | String |  |
| `longest_kickoff_return` | String |  |
| `safeties` | String |  |
| `tackle_assists` | String |  |
| `passing_attempts` | String | Pass attempts (split from CFBD's `C/ATT` field). |
| `extra_point_attempts` | String |  |
| `interceptions_forced` | String |  |
| `extra_points_made` | String |  |
| `punt_yards` | String | Total yards on the player's punts during the season. |
| `receptions` | String | Passes the player caught during the season. |
| `field_goal_attempts_30_39` | String |  |
| `field_goals_40_to_49` | String |  |
| `punt_return_yards` | String | Team punt return yards. |
| `field_goal_attempts` | String |  |
| `longest_punt_return` | String |  |
| `field_goal_attempts_20_29` | String |  |
| `field_goal_attempts_0_19` | String |  |
| `kickoff_return_yards` | String |  |
| `punt_returns` | String | Number of punt returns. |
| `sacks_yards` | String |  |
| `field_goals_0_to_19` | String |  |
| `receiving_touchdowns` | String |  |
| `extra_point_percentage` | String |  |
| `tackles_for_loss` | String | Team tackles for a loss. |
| `passing_interceptions` | String | Interceptions thrown, as text. |
| `return_yards_per_punt` | String |  |
| `season` | Int64 | Season (4-digit year). |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | `qualified` is not exactly `False`; Yahoo rejects `True` (see `qualified`). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, or an empty or unreadable 200 body). |

**Example**

```python
from sportsdataverse.cfb import yahoo_cfb_player_season_stats
df = yahoo_cfb_player_season_stats(season=2024)
```

### yahoo_cfb_player_season_stats_legacy {#yahoo_cfb_player_season_stats_legacy}

`yahoo_cfb_player_season_stats_legacy(season: 'int' = 2024, category: 'str' = 'Passing', sort_stat: 'str' = 'PASSING_YARDS', *, league_structure: 'str' = 'ncaaf.struct.div.1', count: 'int' = 200, return_parsed: 'bool' = True, return_as_pandas: 'bool' = False, **kwargs: 'Any') -> 'pl.DataFrame | pd.DataFrame | dict[str, Any]'`

Yahoo CFB legacy per-category player leaders (one wide row per player).

Wraps the legacy `seasonStatsFootball{Category}Ncaaf` query (one stat
category per call), pivoted wide with one column per `statId`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `season` | `int` | `2024` | Season year (2013-present). Defaults to `2024`. |
| `category` | `str` | `'Passing'` | Stat category, one of `{"Passing", "Rushing", "Receiving", "Defense", "Kicking", "Punting", "Returns"}`. Defaults to `"Passing"`. |
| `sort_stat` | `str` | `'PASSING_YARDS'` | Required `FootballStatId` to sort by (see the catalog vocab). Defaults to `"PASSING_YARDS"`. |
| `league_structure` | `str` | `'ncaaf.struct.div.1'` | Yahoo league-structure id (division filter). Defaults to `"ncaaf.struct.div.1"` (FBS). |
| `count` | `int` | `200` | Maximum number of players to request. Defaults to `200`. |
| `return_parsed` | `bool` | `True` | If `True` (default) flatten to a DataFrame; if `False` return the raw JSON `dict`. |
| `return_as_pandas` | `bool` | `False` | If `True` return a pandas DataFrame; otherwise polars. Ignored when `return_parsed=False`. |

**Returns**

A wide polars DataFrame (default), a pandas DataFrame when `return_as_pandas=True`, or the raw JSON `dict` when `return_parsed=False`. Includes self-describing `season` and `category` columns.

| col_name | type | description |
|---|---|---|
| `player_id` | String | ESPN player id from the roster entry. |
| `display_name` | String | Human-readable metric name. |
| `team` | String | Team name. |
| `team_abbreviation` | String | Team abbreviation. |
| `games_rushing` | String |  |
| `rushing_attempts` | String | Team rushing attempts. |
| `rushing_yards` | String | Team rushing yards. |
| `rushing_yards_per_game` | String |  |
| `rushing_yards_per_attempt` | String |  |
| `rushing_touchdowns` | String |  |
| `longest_rush` | String |  |
| `season` | Int64 | Season (4-digit year). |
| `category` | String | CFBD stats category name (e.g. passing, rushing, defensive). |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | `category` is not one of `LEGACY_PLAYER_CATEGORIES`. |

**Example**

```python
from sportsdataverse.cfb import yahoo_cfb_player_season_stats_legacy
df = yahoo_cfb_player_season_stats_legacy(
    season=2024, category="Rushing", sort_stat="RUSHING_YARDS"
)
```

### yahoo_cfb_scoreboard {#yahoo_cfb_scoreboard}

`yahoo_cfb_scoreboard(season: 'int', week: 'int' = 1, *, count: 'int' = 500, return_parsed: 'bool' = True, return_as_pandas: 'bool' = False, **kwargs: 'Any') -> 'pl.DataFrame | pd.DataFrame | dict[str, Any]'`

Yahoo CFB scoreboard (one row per game).

Two shangrila calls: `leagueGameIdsByDate` lists the week's game ids
(every division Yahoo carries, FBS through NAIA), then `scoreboardGame`
fetches those games in chunks of 150. `season` is required --
there is no meaningful default for a weekly scoreboard. Postseason games
carry on the week count (bowls and the CFP run to about week 21); a week
with no games returns zero rows. Unscheduled postseason slots are listed
too, as `TBD @ TBD` games whose team ids are both `ncaaf.t.0`.

Yahoo retired the editorial `scoreboard` this used to wrap on
2026-11-20. Shangrila has no counterpart for its `global_gameid`, and
the columns are new: they are listed below.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `season` | `int` |  | Season year (required). |
| `week` | `int` | `1` | Schedule week number. Defaults to `1`. |
| `count` | `int` | `500` | Ignored. Kept so existing calls still work; `leagueGameIdsByDate` returns the whole week. |
| `return_parsed` | `bool` | `True` | If `True` (default) flatten the games to a DataFrame; if `False` return `{"data": {"games": [...]}}`, the merged raw `scoreboardGame` entries (odds, records and venue included). |
| `return_as_pandas` | `bool` | `False` | If `True` return a pandas DataFrame; otherwise polars. Ignored when `return_parsed=False`. |

**Returns**

A polars DataFrame (default; pandas when `return_as_pandas=True`) with one row per game, and zero rows with the same columns for an empty week. When `scoreboardGame` returns only some of the listed games, the rest are missing from the frame and a `UserWarning` names them. The counts are per chunk of 150 ids, so a week of more than 150 games can warn twice.

| col_name | type | description |
|---|---|---|
| `game_id` | String | Dotted Yahoo game id ("ncaaf.g.202508230021"). |
| `display_name` | String | "Away @ Home" label. |
| `start_time` | String | Kickoff, ISO-8601 with the US Central offset; null while the time is TBA. |
| `start_date` | String | Kickoff date with offset ("2025-08-23-05:00"). |
| `status` | String | "PREGAME", "FINAL", or an in-game status while live. |
| `status_display_name` | String | Display status ("Final"). |
| `season` | Int64 | Season year the game belongs to (the fall year, so a January bowl is the prior season). |
| `season_phase` | String | "REGULAR_SEASON" or "POSTSEASON". |
| `week` | Int64 | Yahoo week number. |
| `home_team_id` | String | Dotted home team id ("ncaaf.t.<n>"). |
| `home_team` | String | Home team full name ("Kansas State Wildcats"). |
| `home_abbreviation` | String | Home team abbreviation. |
| `home_score` | Int64 | Home points; null before kickoff. |
| `away_team_id` | String | Dotted away team id. |
| `away_team` | String | Away team full name. |
| `away_abbreviation` | String | Away team abbreviation. |
| `away_score` | Int64 | Away points; null before kickoff. |
| `winning_team_id` | String | Dotted id of the winner; null until final. |
| `display_result` | String | Score line ("24-21"). |
| `venue` | String | Name of the stadium the game is played in, as Yahoo lists it. |

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | Yahoo answered 404 for the week's game-id listing. |
| `ValueError` | Yahoo answered 400 / 422 (a bad request, e.g. a bad week). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, or an empty or unreadable 200 body); the game-id listing came back without `data.leagues` (a 204, a null `data`, no `leagues`); or `scoreboardGame` returned none of the listed games (a 404, a 204, an empty body, or only null or unrequested ids) for a chunk of ids the listing named. |

**Example**

```python
from sportsdataverse.cfb import yahoo_cfb_scoreboard
df = yahoo_cfb_scoreboard(season=2024, week=1)
```

### yahoo_cfb_team_season_stats {#yahoo_cfb_team_season_stats}

`yahoo_cfb_team_season_stats(season: 'int' = 2024, *, league_structure: 'str' = 'ncaaf.struct.div.1', count: 'int' = 200, return_parsed: 'bool' = True, return_as_pandas: 'bool' = False, **kwargs: 'Any') -> 'pl.DataFrame | pd.DataFrame | dict[str, Any]'`

Yahoo CFB team season stats (modern; one wide row per team).

Wraps the shangrila `leagueStatsByTeam` query (all stat groups in one
call, pivoted wide with one column per `statId`).

Yahoo has no team stats before 2013: an earlier season gives a zero-row frame. Its sack and interception
totals are 0 for every team in 2013-2016 and too high for some teams in 2018-2021 (some passing touchdown
totals too), so those seasons warn.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `season` | `int` | `2024` | Season year (2013-present). Defaults to `2024`. |
| `league_structure` | `str` | `'ncaaf.struct.div.1'` | Yahoo league-structure id (division filter). Defaults to `"ncaaf.struct.div.1"` (FBS). |
| `count` | `int` | `200` | Maximum number of teams to request. Defaults to `200`. |
| `return_parsed` | `bool` | `True` | If `True` (default) flatten to a DataFrame; if `False` return the raw JSON `dict`. |
| `return_as_pandas` | `bool` | `False` | If `True` return a pandas DataFrame; otherwise polars. Ignored when `return_parsed=False`. |

**Returns**

A wide polars DataFrame (default), a pandas DataFrame when `return_as_pandas=True`, or the raw JSON `dict` when `return_parsed=False`. Includes a self-describing `season` column.

| col_name | type | description |
|---|---|---|
| `team` | String | Team name. |
| `team_abbreviation` | String | Team abbreviation. |
| `receiving_yards_rank` | String | Yahoo's rank of the team among teams in total receiving yards, stored as a numeric string; lower is better. |
| `passing_touchdowns` | String | Touchdown passes thrown by the team over the season, stored as a numeric string. |
| `rushing_attempts` | String | Team rushing attempts. |
| `rushing_yards_allowed_per_attempt` | String | Rushing yards the defense allowed per opponent rushing attempt, stored as a decimal string (e.g., "4.7"). |
| `points_per_game` | String | Average points the team scored per game, stored as a decimal string (e.g., "34.7"). |
| `receiving_first_downs_allowed` | String | First downs the defense allowed on opponent receptions over the season, stored as a numeric string. |
| `receiving_yards_allowed_per_game` | String | Average receiving yards the defense allowed per game, stored as a decimal string (e.g., "213.5"). |
| `passing_yards_per_game` | String | Average passing yards the team gained per game, stored as a decimal string (e.g., "278.5"). |
| `total_offensive_yards_per_game` | String | Average total offensive yards (passing plus rushing) the team gained per game, stored as a decimal string. |
| `interceptions_forced_rank` | String | Yahoo's rank of the team's defense among teams in interceptions forced, stored as a numeric string. |
| `rushing_yards_allowed_per_game` | String | Average rushing yards the defense allowed per game, stored as a decimal string (e.g., "160.6"). |
| `total_offensive_yards_per_game_rank` | String | Yahoo's rank of the team among teams in total offensive yards per game, stored as a numeric string; lower is better. |
| `receiving_yards` | String | Total receiving yards gained by the team's pass catchers over the season, stored as a numeric string. |
| `points_per_game_rank` | String | Yahoo's rank of the team among teams in points scored per game, stored as a numeric string; lower is better. |
| `rushing_yards_rank` | String | Yahoo's rank of the team among teams in total rushing yards, stored as a numeric string; lower is better. |
| `receiving_yards_allowed` | String | Total receiving yards the defense allowed over the season, stored as a numeric string. |
| `rushing_touchdowns` | String | Rushing touchdowns scored by the team over the season, stored as a numeric string. |
| `points_allowed_per_game_rank` | String | Yahoo's rank of the team's defense among teams in points allowed per game, stored as a numeric string; lower is better. |
| `third_down_attempts` | String | Third-down plays the offense ran over the season, stored as a numeric string. |
| `sacks_taken` | String | Number of times the team's quarterbacks were sacked over the season, stored as a numeric string. |
| `total_yards_allowed_per_game_rank` | String | Yahoo's rank of the team's defense among teams in total yards allowed per game, stored as a numeric string; lower is better. |
| `rushing_yards_per_attempt` | String | Average rushing yards the team gained per rushing attempt, stored as a decimal string (e.g., "5.1"). |
| `rushing_touchdowns_allowed_per_game` | String | Average rushing touchdowns the defense allowed per game, stored as a decimal string. |
| `longest_pass` | String | Yards on the team's longest completed pass of the season, stored as a numeric string. |
| `completion_percentage` | String | Percentage of the team's pass attempts that were completed, stored as a decimal string on a 0-100 scale (e.g., "62.1"). |
| `receptions` | String | Total passes caught by the team's receivers over the season, stored as a numeric string. |
| `receiving_yards_per_reception` | String | Average receiving yards per catch for the team, stored as a decimal string (e.g., "11.8"). |
| `interceptions_forced` | String | Interceptions made by the team's defense over the season, stored as a numeric string. |
| `passing_completions_per_game` | String | Average pass completions by the team per game, stored as a decimal string (e.g., "23.6"). |
| `team_penalties` | String | Total penalties called against the team over the season, stored as a numeric string. |
| `rushing_first_downs_allowed` | String | First downs the defense allowed on opponent rushing plays over the season, stored as a numeric string. |
| `receiving_yards_per_game` | String | Average receiving yards the team gained per game, stored as a decimal string. |
| `points_allowed` | String | Points for the opponent. |
| `points_allowed_rank` | String | Yahoo's rank of the team's defense among teams in total points allowed, stored as a numeric string; lower is better. |
| `total_yards_allowed_per_game` | String | Average total yards the defense allowed per game, stored as a decimal string (e.g., "374.1"). |
| `rushing_attempts_allowed` | String | Opponent rushing attempts. |
| `games_kicking` | String | Games counted for the team's kicking stat group, stored as a numeric string. |
| `completion_percentage_allowed` | String | Percentage of opponent pass attempts completed against the defense, stored as a decimal string on a 0-100 scale (e.g., "56.3"). |
| `rushing_yards_allowed_per_game_rank` | String | Yahoo's rank of the team's defense among teams in rushing yards allowed per game, stored as a numeric string; lower is better. |
| `receiving_touchdowns` | String | Touchdown receptions by the team over the season, stored as a numeric string. |
| `games_punting` | String | Games counted for the team's punting stat group, stored as a numeric string. |
| `total_offensive_yards` | String | Total offensive yards (passing plus rushing) the team gained over the season, stored as a numeric string (e.g., "6326"). |
| `points` | String | Total points the team scored over the season, stored as a numeric string. |
| `rushing_yards_per_game_rank` | String | Yahoo's rank of the team among teams in rushing yards per game, stored as a numeric string; lower is better. |
| `passing_yards_per_attempt` | String | Average passing yards the team gained per pass attempt, stored as a decimal string (e.g., "7.3"). |
| `receptions_per_game` | String | Average passes caught by the team per game, stored as a decimal string. |
| `rushing_first_downs` | String | First downs the team gained by rushing over the season, stored as a numeric string. |
| `receiving_first_downs` | String | First downs the team gained on receptions over the season, stored as a numeric string. |
| `passing_first_downs` | String | First downs the team gained by passing over the season, stored as a numeric string. |
| `points_rank` | String | Yahoo's rank of the team among teams in total points scored, stored as a numeric string; lower is better. |
| `passing_yards_allowed_per_game` | String | Average passing yards the defense allowed per game, stored as a decimal string. |
| `fourth_down_conversions` | String | Fourth-down attempts the offense converted over the season, stored as a numeric string. |
| `receptions_allowed` | String | Opponent receptions the defense allowed over the season, stored as a numeric string. |
| `passing_attempts_per_game` | String | Average pass attempts by the team per game, stored as a decimal string. |
| `passing_yards` | String | Total passing yards the team gained over the season, stored as a numeric string (e.g., "3899"). |
| `rushing_touchdowns_allowed` | String | Rushing touchdowns the defense allowed over the season, stored as a numeric string. |
| `receiving_touchdowns_allowed` | String | Receiving touchdowns the defense allowed over the season, stored as a numeric string. |
| `receptions_allowed_per_game` | String | Average opponent receptions the defense allowed per game, stored as a decimal string. |
| `rushing_yards_allowed` | String | Opponent rushing yards. |
| `games_receiving` | String | Games counted for the team's receiving stat group, stored as a numeric string. |
| `sacks_rank` | String | Yahoo's rank of the team's defense among teams in sacks, stored as a numeric string. |
| `points_allowed_per_game` | String | Average points the defense allowed per game, stored as a decimal string (e.g., "23.4"). |
| `rushing_yards` | String | Team rushing yards. |
| `games_rushing` | String | Games counted for the team's rushing stat group, stored as a numeric string. |
| `longest_rush` | String | Yards on the team's longest rushing play of the season, stored as a numeric string. |
| `games_offense` | String | Games counted for the team's offense stat group, stored as a numeric string. |
| `fourth_down_conversion_percentage` | String | Percentage of fourth-down attempts the offense converted, stored as a decimal string on a 0-100 scale (e.g., "57.1"). |
| `receiving_touchdowns_allowed_per_game` | String | Average receiving touchdowns the defense allowed per game, stored as a decimal string. |
| `passing_attempts_allowed_per_game` | String | Average opponent pass attempts against the defense per game, stored as a decimal string. |
| `passing_first_downs_allowed` | String | First downs the defense allowed on opponent passing plays over the season, stored as a numeric string. |
| `passing_completions` | String | Pass completions (split from CFBD's `C/ATT` field). |
| `total_offensive_yards_rank` | String | Yahoo's rank of the team among teams in total offensive yards, stored as a numeric string; lower is better. |
| `time_of_possession_per_game_rank` | String | Yahoo's rank of the team among teams in average time of possession per game, stored as a numeric string. |
| `offensive_penalty_yards_lost` | String | Yards the team lost to penalties over the season, stored as a numeric string (e.g., "667"). Despite the name it is not an offense-only total: it carries the same value as team_penalty_yards_lost. |
| `team_penalty_yards_lost` | String | Total yards the team lost to penalties over the season, stored as a numeric string. |
| `passing_yards_per_game_rank` | String | Yahoo's rank of the team among teams in passing yards per game, stored as a numeric string; lower is better. |
| `interception_return_touchdowns` | String | Touchdowns the defense scored on interception returns over the season, stored as a numeric string. |
| `passing_yards_allowed_per_game_rank` | String | Yahoo's rank of the team's defense among teams in passing yards allowed per game, stored as a numeric string; lower is better. |
| `sacks_yards_lost` | String | Yards lost on sacks over the season, stored as a negative numeric string (e.g., "-170"). |
| `games_defense` | String | Games counted for the team's defense stat group, stored as a numeric string. |
| `passing_yards_allowed` | String | Total passing yards the defense allowed over the season, stored as a numeric string. |
| `passing_touchdowns_allowed` | String | Passing touchdowns the defense allowed over the season, stored as a numeric string. |
| `games_passing` | String | Games counted for the team's passing stat group, stored as a numeric string. |
| `passing_completions_allowed_per_game` | String | Average opponent completions the defense allowed per game, stored as a decimal string (e.g., "18.8"). |
| `passing_touchdowns_allowed_per_game` | String | Average passing touchdowns the defense allowed per game, stored as a decimal string. |
| `rushing_yards_per_game` | String | Average rushing yards the team gained per game, stored as a decimal string. |
| `fourth_down_attempts` | String | Fourth-down plays the offense ran over the season, stored as a numeric string. |
| `passing_yards_rank` | String | Yahoo's rank of the team among teams in total passing yards, stored as a numeric string; lower is better. |
| `rushing_attempts_per_game` | String | Average rushing attempts by the team per game, stored as a decimal string (e.g., "33.8"). |
| `third_down_conversion_percentage` | String | Percentage of third-down attempts the offense converted, stored as a decimal string on a 0-100 scale. |
| `passing_attempts` | String | Pass attempts (split from CFBD's `C/ATT` field). |
| `passing_interceptions` | String | Interceptions thrown by the team's passers over the season, stored as a numeric string. |
| `first_downs` | String | First downs earned by the team. |
| `first_downs_per_game` | String | Average first downs the team gained per game, stored as a decimal string (e.g., "24.1"). |
| `rushing_attempts_allowed_per_game` | String | Average opponent rushing attempts against the defense per game, stored as a decimal string (e.g., "34.1"). |
| `third_down_conversions` | String | Third-down attempts the offense converted over the season, stored as a numeric string. |
| `time_of_possession_per_game` | String | Average time of possession per game for the team, as a minutes:seconds string (e.g., "30:31"). |
| `offensive_penalties` | String | Penalties called against the team over the season, stored as a numeric string (e.g., "69"). Despite the name it is not an offense-only count: it carries the same value as team_penalties. |
| `season` | Int64 | Season (4-digit year). |

**Raises**

| Exception | Description |
|---|---|
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, or an empty or unreadable 200 body). |

**Example**

```python
from sportsdataverse.cfb import yahoo_cfb_team_season_stats
df = yahoo_cfb_team_season_stats(season=2024)
```

### yahoo_cfb_team_season_stats_legacy {#yahoo_cfb_team_season_stats_legacy}

`yahoo_cfb_team_season_stats_legacy(season: 'int' = 2024, category: 'str' = 'Passing', sort_stat: 'str' = 'PASSING_YARDS', *, league_structure: 'str' = 'ncaaf.struct.div.1', count: 'int' = 200, return_parsed: 'bool' = True, return_as_pandas: 'bool' = False, **kwargs: 'Any') -> 'pl.DataFrame | pd.DataFrame | dict[str, Any]'`

Yahoo CFB legacy per-category team stats (one wide row per team).

Wraps the legacy `seasonTeamStatsFootball{Category}` query (one stat
category per call), pivoted wide with one column per `statId`.

The totals are the modern query's: a season before 2013 gives a zero-row frame, and the `Passing` and
`Defense` categories warn for 2013-2016 and 2018-2021 (see `yahoo_cfb_team_season_stats`).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `season` | `int` | `2024` | Season year (2013-present). Defaults to `2024`. |
| `category` | `str` | `'Passing'` | Stat category, one of `{"Passing", "Rushing", "Receiving", "Defense", "Kicking", "Punting", "Returns", "Kickoffs", "Offense"}`. Defaults to `"Passing"`. |
| `sort_stat` | `str` | `'PASSING_YARDS'` | Required `FootballStatId` to sort by. Defaults to `"PASSING_YARDS"`. |
| `league_structure` | `str` | `'ncaaf.struct.div.1'` | Yahoo league-structure id (division filter). Defaults to `"ncaaf.struct.div.1"` (FBS). |
| `count` | `int` | `200` | Maximum number of teams to request. Defaults to `200`. |
| `return_parsed` | `bool` | `True` | If `True` (default) flatten to a DataFrame; if `False` return the raw JSON `dict`. |
| `return_as_pandas` | `bool` | `False` | If `True` return a pandas DataFrame; otherwise polars. Ignored when `return_parsed=False`. |

**Returns**

A wide polars DataFrame (default), a pandas DataFrame when `return_as_pandas=True`, or the raw JSON `dict` when `return_parsed=False`. Includes self-describing `season` and `category` columns.

| col_name | type | description |
|---|---|---|
| `team` | String | Team name. |
| `team_abbreviation` | String | Team abbreviation. |
| `games_rushing` | String | Games played counted toward the team's rushing totals for the season, stored as a text number (e.g., "14"). |
| `rushing_attempts` | String | Team rushing attempts. |
| `rushing_yards` | String | Team rushing yards. |
| `rushing_yards_per_attempt` | String | Team rushing yards divided by rushing attempts for the season, stored as a text decimal (e.g., "5.1"). |
| `rushing_attempts_per_game` | String | Average rushing attempts per game for the team over the season, stored as a text decimal (e.g., "33.8"). |
| `rushing_yards_per_game` | String |  |
| `rushing_touchdowns` | String |  |
| `rushing_first_downs` | String | First downs the team gained on rushing plays over the season, stored as a text number (e.g., "139"). |
| `longest_rush` | String | Yardage of the team's longest single rushing play of the season, stored as a text number (e.g., "83"). |
| `rushing_fumbles` | String |  |
| `rushing_fumbles_lost` | String |  |
| `season` | Int64 | Season (4-digit year). |
| `category` | String | CFBD stats category name (e.g. passing, rushing, defensive). |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | `category` is not one of `LEGACY_TEAM_CATEGORIES`. |

**Example**

```python
from sportsdataverse.cfb import yahoo_cfb_team_season_stats_legacy
df = yahoo_cfb_team_season_stats_legacy(
    season=2024, category="Rushing", sort_stat="RUSHING_YARDS"
)
```

### yahoo_cfb_teams {#yahoo_cfb_teams}

`yahoo_cfb_teams(season: 'int', week: 'int' = 1, *, return_parsed: 'bool' = True, return_as_pandas: 'bool' = False, **kwargs: 'Any') -> 'pl.DataFrame | pd.DataFrame | dict[str, Any]'`

Yahoo CFB team directory (one row per team).

Wraps the shangrila `leagueTeams` query (`league=ncaaf`): every team
Yahoo carries, about 540 across FBS, FCS, D2, D3, NAIA and USCAA, keyed by
the dotted `ncaaf.t.<n>` id. It is the Yahoo side of
`sportsdataverse.cfb.cfb_teams_crosswalk`.

Until 2026-11-20 this read the team map embedded in the editorial
scoreboard (about 265 FBS + FCS teams). Yahoo retired that feed. Shangrila
has no conference abbreviation and no SeatGeek id, so
`conference_abbreviation` and `seatgeek_id` stay as all-null columns,
and `conference_id` / `division_id` are shangrila's own ids (ACC is
`"1"`), not the editorial ones.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `season` | `int` |  | Season year. Sent to Yahoo, but `leagueTeams` answers with the current directory for any season (2004 and 2025 return the same ids). |
| `week` | `int` | `1` | Ignored. Kept so existing calls still work. |
| `return_parsed` | `bool` | `True` | If `True` (default) project the teams to a DataFrame; if `False` return the raw `leagueTeams` JSON `dict`. |
| `return_as_pandas` | `bool` | `False` | If `True` return a pandas DataFrame; otherwise polars. Ignored when `return_parsed=False`. |

**Returns**

A polars DataFrame (default; pandas when `return_as_pandas=True`) with one row per team, every column `Utf8`.

| col_name | type | description |
|---|---|---|
| `team_id` | String | Dotted Yahoo team id ("ncaaf.t.1"). |
| `abbreviation` | String | Team abbreviation ("CLEM"). |
| `display_name` | String | Short name ("Clemson"). |
| `full_name` | String | School and nickname ("Clemson Tigers"). |
| `location` | String | School / place name. |
| `nickname` | String | Team nickname ("Tigers"). |
| `conference` | String | Conference name ("Atlantic Coast"). |
| `conference_abbreviation` | String | Always null: shangrila carries none. |
| `conference_id` | String | Yahoo shangrila conference id as a string ("1" is the ACC); not the old editorial numbering. |
| `division` | String | "FBS", "FCS", "D2", "D3", "NAIA" or "USCAA". |
| `division_id` | String | Shangrila division id ("1" is FBS). |
| `seatgeek_id` | String | Always null: shangrila carries none. |

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | Yahoo answered 404. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, or an empty or unreadable 200 body). |

**Example**

```python
from sportsdataverse.cfb import yahoo_cfb_teams
teams = yahoo_cfb_teams(season=2024)
abbr = dict(zip(teams["team_id"], teams["abbreviation"]))
```
