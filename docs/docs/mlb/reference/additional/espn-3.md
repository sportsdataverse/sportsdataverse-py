---
title: "MLB — additional Python functions — ESPN: mlb_team–mlb_wp"
sidebar_label: "ESPN: mlb_team–mlb_wp"
sidebar_position: 3
description: "MLB — additional Python functions — ESPN: mlb_team–mlb_wp — function reference in sdv-py, the SportsDataverse Python package."
---
# MLB — additional Python functions — ESPN: mlb_team–mlb_wp

### espn_mlb_team_record_detail {#espn_mlb_team_record_detail}

`espn_mlb_team_record_detail(team_id: 'int | str', season: 'int', record_id: 'int | str', season_type: 'int' = 2, return_as_pandas: 'bool' = False, **kwargs: 'Any') -> 'pl.DataFrame | pd.DataFrame'`

Pull every statistic of one MLB team's record for one season.

The baseballr table of the same name (`baseballr::espn_mlb_team_record_detail`), over ESPN's
Core v2 route.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `team_id` | `int \| str` |  | ESPN team id, from `espn_mlb_teams_site`. |
| `season` | `int` |  | Season year. |
| `record_id` | `int \| str` |  | ESPN record id; 0 is the overall record. |
| `season_type` | `int` | `2` | 2 for the regular season, 3 for the postseason. |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars (pyarrow-backed columns, so the nullable ids stay integers). |

**Returns**

One row per statistic (wins, losses, streak, runs for and against, games behind, ...), with the record's `record_summary` on each. Every id is `Int64`. Zero rows with the documented columns when ESPN answers with none.

| col_name | type | description |
|---|---|---|
| `league` | String | ESPN league slug of the request: mlb or college-baseball. |
| `team_id` | Int64 | ESPN team id of the team asked for. |
| `season` | Int64 | Season (four-digit year) asked for. |
| `season_type` | Int64 | ESPN season type: 2 for the regular season, 3 for the postseason. |
| `record_id` | Int64 | ESPN's id of the record; 0 is the overall record. |
| `record_name` | String | ESPN's name of the record, e.g. overall. |
| `record_abbrev` | String | Abbreviation of the record, e.g. Total. |
| `record_display` | String | Display name of the record, e.g. Overall. |
| `record_type` | String | Split the record covers, e.g. total. |
| `record_summary` | String | Win-loss record, e.g. 94-68. |
| `stat_name` | String | ESPN's key of the statistic, e.g. gamesBehind. |
| `stat_abbrev` | String | Abbreviation of the statistic, e.g. GB. |
| `stat_display` | String | Name of the statistic, e.g. Games Behind. |
| `value` | Float64 | Value of the statistic. |
| `stat_display_value` | String | Value of the statistic as ESPN prints it. |

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | ESPN answered 404, or 400 saying it is not supported. |
| `ValueError` | ESPN rejected the request (any other HTTP 400, or 422). |
| `AssetFetchError` | The request failed (any other non-2xx answer, or a connection failure after retries). |

**Example**

```python
from sportsdataverse.mlb import espn_mlb_team_record_detail
record = espn_mlb_team_record_detail(team_id=10, season=2025, record_id=0)
print(record.shape)

# Pipeline next step (one line)

record.select("stat_name", "stat_display_value")
```

### espn_mlb_team_season_profile {#espn_mlb_team_season_profile}

`espn_mlb_team_season_profile(team_id: 'int | str', season: 'int | None' = None, return_as_pandas: 'bool' = False, **kwargs: 'Any') -> 'pl.DataFrame | pd.DataFrame'`

Pull one MLB team as ESPN describes it for one season.

The baseballr table of the same name (`baseballr::espn_mlb_team_season_profile`), over ESPN's
Core v2 route.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `team_id` | `int \| str` |  | ESPN team id, from `espn_mlb_teams_site`. |
| `season` | `int \| None` | `None` | Season year, defaults to the most recent MLB season. |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars (pyarrow-backed columns, so the nullable ids stay integers). |

**Returns**

One row: names, colors, logos and one `*_ref` link per resource ESPN keeps for the team. Every id is `Int64`. Zero rows with the documented columns when ESPN answers with none.

| col_name | type | description |
|---|---|---|
| `id` | Int64 | ESPN team id of the team asked for. |
| `guid` | String | ESPN's global id of the team, a UUID. |
| `uid` | String | ESPN's universal id of the team, e.g. s:1~l:10~t:10. |
| `slug` | String | ESPN's URL slug of the team, e.g. new-york-yankees. |
| `location` | String | City, state or school of the team, e.g. New York. |
| `name` | String | Nickname of the team, e.g. Yankees. |
| `nickname` | String | ESPN's nickname field, which can hold the location or school rather than the club name, e.g. Tennessee. |
| `abbreviation` | String | Abbreviation of the team, e.g. NYY. |
| `display_name` | String | Full name of the team, e.g. New York Yankees. |
| `short_display_name` | String | Short name of the team, e.g. Yankees. |
| `color` | String | Main team color, a hex code without the #. |
| `alternate_color` | String | Second team color, a hex code without the #. |
| `is_active` | Boolean | True when ESPN marks the team active. |
| `is_all_star` | Boolean | True for an all-star team. |
| `season` | Int64 | Season (four-digit year) asked for. |
| `logo` | String | URL of the team's logo. |
| `logo_dark` | String | URL of the team's logo for dark backgrounds. |
| `record_ref` | String | ESPN API link to the team's records; null when ESPN has none. |
| `venue_ref` | String | ESPN API link to the team's home park; null when ESPN has none. |
| `groups_ref` | String | ESPN API link to the team's division or conference; null when ESPN has none. |
| `ranks_ref` | String | ESPN API link to the team's rankings; null when ESPN has none. |
| `statistics_ref` | String | ESPN API link to the team's season statistics; null when ESPN has none. |
| `leaders_ref` | String | ESPN API link to the team's statistical leaders; null when ESPN has none. |
| `injuries_ref` | String | ESPN API link to the team's injuries; null when ESPN has none. |
| `notes_ref` | String | ESPN API link to the team's notes; null when ESPN has none. |
| `against_the_spread_records_ref` | String | ESPN API link to the team's records against the run line; null when ESPN has none. |
| `awards_ref` | String | ESPN API link to the team's awards; null when ESPN has none. |
| `franchise_ref` | String | ESPN API link to the franchise; null when ESPN has none. |
| `depth_charts_ref` | String | ESPN API link to the team's depth charts; null when ESPN has none. |
| `events_ref` | String | ESPN API link to the team's games; null when ESPN has none. |
| `transactions_ref` | String | ESPN API link to the team's transactions; null when ESPN has none. |
| `coaches_ref` | String | ESPN API link to the team's coaches; null when ESPN has none. |
| `athletes_ref` | String | ESPN API link to the team's athletes; null when ESPN has none. |
| `odds_records_ref` | String | ESPN API link to the team's betting records; null when ESPN has none. |
| `college_ref` | String | ESPN API link to the college; null when ESPN has none. |

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | ESPN answered 404, or 400 saying it is not supported. |
| `ValueError` | ESPN rejected the request (any other HTTP 400, or 422). |
| `AssetFetchError` | The request failed (any other non-2xx answer, or a connection failure after retries). |

**Example**

```python
from sportsdataverse.mlb import espn_mlb_team_season_profile
profile = espn_mlb_team_season_profile(team_id=10, season=2025)
print(profile.shape)

# Pipeline next step (one line)

profile.select("display_name", "color", "logo")
```

### espn_mlb_team_season_roster {#espn_mlb_team_season_roster}

`espn_mlb_team_season_roster(team_id: 'int | str', season: 'int | None' = None, return_as_pandas: 'bool' = False, **kwargs: 'Any') -> 'pl.DataFrame | pd.DataFrame'`

List the athletes ESPN keeps for one MLB team in one season.

The baseballr table of the same name (`baseballr::espn_mlb_team_season_roster`), over ESPN's
Core v2 route.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `team_id` | `int \| str` |  | ESPN team id, from `espn_mlb_teams_site`. |
| `season` | `int \| None` | `None` | Season year, defaults to the most recent MLB season. |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars (pyarrow-backed columns, so the nullable ids stay integers). |

**Returns**

One row per athlete: `athlete_id` and link, every page of ESPN's list. ESPN gives no names here. Every id is `Int64`. Zero rows with the documented columns when ESPN answers with none.

| col_name | type | description |
|---|---|---|
| `league` | String | ESPN league slug of the request: mlb or college-baseball. |
| `team_id` | Int64 | ESPN team id of the team asked for. |
| `season` | Int64 | Season (four-digit year) asked for. |
| `athlete_id` | Int64 | ESPN athlete id of the player. |
| `ref` | String | ESPN API link to the player's season. |

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | ESPN answered 404, or 400 saying it is not supported. |
| `ValueError` | ESPN rejected the request (any other HTTP 400, or 422). |
| `AssetFetchError` | The request failed (any other non-2xx answer, or a connection failure after retries). |

**Example**

```python
from sportsdataverse.mlb import espn_mlb_team_season_roster
roster = espn_mlb_team_season_roster(team_id=10, season=2025)
print(roster.shape)

# Pipeline next step (one line)

roster["athlete_id"].to_list()
```

### espn_mlb_team_season_statistics {#espn_mlb_team_season_statistics}

`espn_mlb_team_season_statistics(team_id: 'int | str', season: 'int | None' = None, season_type: 'int' = 2, return_as_pandas: 'bool' = False, **kwargs: 'Any') -> 'pl.DataFrame | pd.DataFrame'`

Pull one MLB team's season statistics, one row per statistic.

The baseballr table of the same name (`baseballr::espn_mlb_team_season_statistics`), over
ESPN's Core v2 route.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `team_id` | `int \| str` |  | ESPN team id, from `espn_mlb_teams_site`. |
| `season` | `int \| None` | `None` | Season year, defaults to the most recent MLB season. |
| `season_type` | `int` | `2` | 2 for the regular season, 3 for the postseason. |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars (pyarrow-backed columns, so the nullable ids stay integers). |

**Returns**

One row per batting, pitching and fielding statistic, with the team's league `rank` where ESPN gives one. Every id is `Int64`. Zero rows with the documented columns when ESPN answers with none.

| col_name | type | description |
|---|---|---|
| `league` | String | ESPN league slug of the request: mlb or college-baseball. |
| `season` | Int64 | Season (four-digit year) asked for. |
| `season_type` | Int64 | ESPN season type: 2 for the regular season, 3 for the postseason. |
| `team_id` | Int64 | ESPN team id of the team asked for. |
| `category_name` | String | ESPN's key of the category: batting, pitching or fielding. |
| `category_display` | String | Name of the category: Batting, Pitching or Fielding. |
| `stat_name` | String | ESPN's key of the statistic, e.g. teamGamesPlayed. |
| `stat_abbrev` | String | Abbreviation of the statistic, e.g. G. |
| `stat_display` | String | Name of the statistic, e.g. Team Games Played. |
| `value` | Float64 | Value of the statistic. |
| `display_value` | String | Value of the statistic as ESPN prints it. |
| `rank` | Int64 | Rank of the team in the statistic; null where ESPN gives none. |
| `rank_display_value` | String | Rank of the team as ESPN prints it, e.g. Tied-1st. |

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | ESPN answered 404, or 400 saying it is not supported. |
| `ValueError` | ESPN rejected the request (any other HTTP 400, or 422). |
| `AssetFetchError` | The request failed (any other non-2xx answer, or a connection failure after retries). |

**Example**

```python
from sportsdataverse.mlb import espn_mlb_team_season_statistics
stats = espn_mlb_team_season_statistics(team_id=10, season=2025)
print(stats.shape)

# Pipeline next step (one line)

stats.select("category_name", "stat_name", "value", "rank")
```

### espn_mlb_team_stats {#espn_mlb_team_stats}

`espn_mlb_team_stats(team_id: 'int | str', year: 'int', season_type: 'str' = 'regular', total: 'bool' = False, return_as_pandas: 'bool' = False, **kwargs: 'Any') -> 'pl.DataFrame | pd.DataFrame'`

Pull one MLB team's season statistics as one wide row.

The baseballr table of the same name (`baseballr::espn_mlb_team_stats`), over ESPN's Core v2
route. Two requests: the statistics and the team.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `team_id` | `int \| str` |  | ESPN team id, from `espn_mlb_teams_site`. |
| `year` | `int` |  | Season year. |
| `season_type` | `str` | `'regular'` | `"regular"` or `"postseason"`. |
| `total` | `bool` | `False` | Ask ESPN for its `/statistics/0` totals route; the numbers are the same where both answer. |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars (pyarrow-backed columns, so the nullable ids stay integers). |

**Returns**

One row: the team, then one `<category>_<stat>` column (`Float64`) per statistic, such as `batting_home_runs` and `pitching_era`. The widths, heights and tags baseballr keeps of ESPN's third and later logos (`logos_*`) are left out. Every id is `Int64`. Zero rows with the documented columns when ESPN answers with none.

| col_name | type | description |
|---|---|---|
| `team_id` | Int64 | ESPN team id of the team asked for. |
| `team_guid` | String | ESPN's global id of the team, a UUID. |
| `team_uid` | String | ESPN's universal id of the team, e.g. s:1~l:10~t:10. |
| `team_sdr` | String | Another id ESPN keeps for the team (its sdr id), as text. |
| `team_slug` | String | ESPN's URL slug of the team, e.g. new-york-yankees. |
| `team_location` | String | City, state or school of the team, e.g. New York. |
| `team_name` | String | Nickname of the team, e.g. Yankees. |
| `team_abbreviation` | String | Abbreviation of the team, e.g. NYY. |
| `team_display_name` | String | Full name of the team, e.g. New York Yankees. |
| `team_short_display_name` | String | Short name of the team, e.g. Yankees. |
| `team_color` | String | Main team color, a hex code without the #. |
| `team_alternate_color` | String | Second team color, a hex code without the #. |
| `team_is_active` | Boolean | True when ESPN marks the team active. |
| `is_all_star` | Boolean | True for an all-star team. |
| `logo_href` | String | URL of the team's logo. |
| `logo_dark_href` | String | URL of the team's logo for dark backgrounds. |
| `batting_games_played` | Float64 | Batting: Games Played. |
| `batting_team_games_played` | Float64 | Batting: Team Games Played. ESPN: the number of games played by a team. |
| `batting_hit_by_pitch` | Float64 | Batting: Hit By Pitch. ESPN: the number of times a player has been hit by a pitch. |
| `batting_ground_balls` | Float64 | Batting: Ground Balls. ESPN: the number of ground outs made by a player or team. |
| `batting_strikeouts` | Float64 | Batting: Strikeouts. ESPN: the number of times a player strikes out. |
| `batting_rb_is` | Float64 | Batting: Runs Batted In. ESPN: the number of runs scored by a batter's play. |
| `batting_sac_hits` | Float64 | Batting: Sacrifice Hit. ESPN: the number of sacrifice bunts that allow baserunners to advance. |
| `batting_hits` | Float64 | Batting: Hits. ESPN: the number of hits. |
| `batting_stolen_bases` | Float64 | Batting: Stolen Bases. ESPN: the number of bases stolen. |
| `batting_walks` | Float64 | Batting: Walks. ESPN: the number of times a batter reaches base on four balls. |
| `batting_catcher_interference` | Float64 | Batting: Catcher Interference. |
| `batting_runs` | Float64 | Batting: Runs. ESPN: the number of runs scored. |
| `batting_gid_ps` | Float64 | Batting: Ground Into Double Play. ESPN: the number of times a batter grounds into a double play. |
| `batting_sac_flies` | Float64 | Batting: Sacrifice Flies. ESPN: the number of times a batter advances a runner with a fly out. |
| `batting_at_bats` | Float64 | Batting: At Bats. ESPN: the number of times a batter comes up to bat not counting walks and sacrifices. |
| `batting_home_runs` | Float64 | Batting: Home Runs. ESPN: the number of hits that allowed the batter to round the bases and score without the aid of an error of the defense. |
| `batting_grand_slam_home_runs` | Float64 | Batting: Grand Slam Home Runs. ESPN: the number of hits that allowed the batter and 3 of his teammates to round the bases and score without the aid of an error of the defense. |
| `batting_runners_left_on_base` | Float64 | Batting: Runners Left On Base. ESPN: the number of runners who remain on base after the batter makes an out at the plate. |
| `batting_triples` | Float64 | Batting: Triples. ESPN: the number of hits that result in the batter reaching 3rd base without the aid of an error. |
| `batting_game_winning_rb_is` | Float64 | Batting: Game Winning RBIs. ESPN: the number of times a batter has a RBI that results in the batter's team winning the game. |
| `batting_intentional_walks` | Float64 | Batting: Intentional Walks. ESPN: the number of times that a batter is walked by four intentionally thrown balls by the pitcher. |
| `batting_doubles` | Float64 | Batting: Doubles. ESPN: the number of times that a batter reaches second base as the result of a hit without an error being committed. |
| `batting_fly_balls` | Float64 | Batting: Fly Balls. ESPN: the number of times a batter flies out. |
| `batting_caught_stealing` | Float64 | Batting: Caught Stealing. ESPN: the number of times that a baserunner attempts to steal a base but is thrown out. |
| `batting_pitches` | Float64 | Batting: Pitches. ESPN: the number of pitches faced. |
| `batting_games_started` | Float64 | Batting: Games Started. ESPN: the number of games that a batter starts. |
| `batting_pinch_at_bats` | Float64 | Batting: Pinch At Bats. ESPN: the number of times a batter has come in off the bench to pinch hit for another batter. |
| `batting_pinch_hits` | Float64 | Batting: Pinch Hits. ESPN: the number of times a batter has come in off the bench to pinch hit for another batter and gotten a hit. |
| `batting_player_rating` | Float64 | Batting: Player Rating. |
| `batting_is_qualified` | Float64 | Batting: Is Qualified. ESPN: whether a batter is qualified in terms of at bats. |
| `batting_is_qualified_steals` | Float64 | Batting: Is Qualified In Steals. ESPN: whether a player is qualified in number of stolen base attempts. |
| `batting_total_bases` | Float64 | Batting: Total Bases. ESPN: the number of bases calculated as 1 for a 1B, 2 for a 2B, 3 for a 3B and 4 for a HR. |
| `batting_plate_appearances` | Float64 | Batting: Plate Appearances. ESPN: the number of times a batter comes up to bat. |
| `batting_projected_home_runs` | Float64 | Batting: Projected Home Runs. ESPN: the number of home runs the batter is expected to accumulate. |
| `batting_extra_base_hits` | Float64 | Batting: Extra Base Hits. ESPN: the number of hits that are greater than singles. |
| `batting_runs_created` | Float64 | Batting: Runs Created. ESPN: the estimate of how many runs a player has created. |
| `batting_avg` | Float64 | Batting: Batting Average. ESPN: the average number of times the batter reached successfully on base due to a hit: hits / atBats. |
| `batting_pinch_avg` | Float64 | Batting: Pinch Hit Average. ESPN: the batting when a batter pinch hits. |
| `batting_slug_avg` | Float64 | Batting: Slugging Percentage. ESPN: slugging percentage is a metric that is meant to measure how many bases the hitter safely advances to after making contact with the ball: (totalBases / atBats). |
| `batting_secondary_avg` | Float64 | Batting: Secondary Average. ESPN: the average of extra bases gained via hits, walks and stolen bases versus at bats. |
| `batting_on_base_pct` | Float64 | Batting: On Base Percentage. ESPN: the ratio of the number of times the batter reached base per plate appearance: ((hits + walks + hbp) / plateAppearances). |
| `batting_ops` | Float64 | Batting: OBP Pct + SLG Pct. ESPN: the average calculated by adding up on-base percentage and slugging percentage. |
| `batting_ground_to_fly_ratio` | Float64 | Batting: Ground To Fly Ball Ratio. ESPN: the ratio of ground outs to fly outs. |
| `batting_runs_created_per27outs` | Float64 | Batting: Runs Created Per 27 Outs. ESPN: the estimated number of runs created per 27 outs played. |
| `batting_batter_rating` | Float64 | Batting: Batter Rating. |
| `batting_at_bats_per_home_run` | Float64 | Batting: At Bats Per Home Run. ESPN: the ratio of at bats per home run hit. |
| `batting_stolen_base_pct` | Float64 | Batting: Stolen Base Percentage. ESPN: the percentage of stolen bases successfully stolen by a baserunner. |
| `batting_pitches_per_plate_appearance` | Float64 | Batting: Pitches Per Plate Appearance. ESPN: the average number of pitches a batter sees per plate appearance. |
| `batting_isolated_power` | Float64 | Batting: Isolated Power. ESPN: the measure of a batter's ability to hit for extra bases, calculated by subtracting batting average from slugging percentage. |
| `batting_walk_to_strikeout_ratio` | Float64 | Batting: Walk To Strikeout Ratio. ESPN: the number of walks to the number of strikeouts by a batter. |
| `batting_walks_per_plate_appearance` | Float64 | Batting: Walks Per Plate Appearance. ESPN: the ratio of walks to plate appearances for a batter. |
| `batting_secondary_avg_minus_ba` | Float64 | Batting: Secondary Average Minus Batting Average. ESPN: the metric calculated by subtracting batting average from secondary average. |
| `batting_runs_produced` | Float64 | Batting: Runs Produced. ESPN: the estimation of how many runs a batter has contributed. |
| `batting_runs_ratio` | Float64 | Batting: Runs Ratio. ESPN: the ratio of runs scored to plate appearances by a batter. |
| `batting_patience_ratio` | Float64 | Batting: Patience Ratio. ESPN: the metric that attempts to measure a batter's patience. |
| `batting_bipa` | Float64 | Batting: Balls In Play Average. ESPN: the average of a batter when the ball is put in play or batting average without factoring at bats that result in a home run or a strikeout. |
| `batting_mlb_rating` | Float64 | Batting: MLB Rating. ESPN: the MLB rating. |
| `batting_off_warbr` | Float64 | Batting: Offensive Wins Above Replacement. |
| `batting_warbr` | Float64 | Batting: Wins Above Replacement. |
| `pitching_games_played` | Float64 | Pitching: Games Played. |
| `pitching_team_games_played` | Float64 | Pitching: Team Games Played. ESPN: the number of games played by a team. |
| `pitching_saves` | Float64 | Pitching: Saves. ESPN: the number of times a pitcher enters and finishes the game without surrendering the lead in a save opportunity. |
| `pitching_ground_balls` | Float64 | Pitching: Ground Balls. ESPN: the number of ground balls hit against a pitcher. |
| `pitching_strikeouts` | Float64 | Pitching: Strikeouts. ESPN: the number of times the pitcher struck out a batter. |
| `pitching_sac_flies` | Float64 | Pitching: Sacrifice Flies. ESPN: the number of sacrifice flies surrendered. |
| `pitching_losses` | Float64 | Pitching: Losses. ESPN: the number of losses for a pitcher. |
| `pitching_hits` | Float64 | Pitching: Hits. ESPN: the number of hits surrendered by a pitcher. |
| `pitching_earned_runs` | Float64 | Pitching: Earned runs. ESPN: the number of earned runs surrendered by a pitcher. |
| `pitching_batters_hit` | Float64 | Pitching: Batters Hit. ESPN: the number of batters hit by a pitcher. |
| `pitching_walks` | Float64 | Pitching: Walks. ESPN: the number of times a pitcher surrenders a base on balls. |
| `pitching_runs` | Float64 | Pitching: Runs. ESPN: the number of runs allowed by a pitcher. |
| `pitching_stolen_bases` | Float64 | Pitching: Stolen Bases. ESPN: the number of times a pitcher allows a baserunner to steal a base. |
| `pitching_caught_stealing` | Float64 | Pitching: Caught Stealing. ESPN: the number of times a pitcher gets out a baserunner trying to steal a base. |
| `pitching_sac_bunts` | Float64 | Pitching: Sacrifice Bunts. ESPN: the number of times a sacrifice bunt is allowed by a pitcher. |
| `pitching_save_opportunities` | Float64 | Pitching: Save Opportunities. ESPN: the number of times a pitcher enters the game with a lead of fewer than 4 runs and pitches at least one inning; enters the game with the potential tying run on base, at bat, or on deck; or pitches three or more innings with a lead. |
| `pitching_home_runs` | Float64 | Pitching: Home Runs. ESPN: the number of times a pitcher has allowed a home run. |
| `pitching_triples` | Float64 | Pitching: Triples. ESPN: the number of triples surrendered by the pitcher. |
| `pitching_finishes` | Float64 | Pitching: Finishes. ESPN: the number of times that a pitcher finishes the game. |
| `pitching_balks` | Float64 | Pitching: Balks. ESPN: the number of times that a pitcher balks. |
| `pitching_intentional_walks` | Float64 | Pitching: Intentional Walks. ESPN: the number of times that a pitcher has intentionally walked a batter. |
| `pitching_fly_balls` | Float64 | Pitching: Fly Balls. ESPN: the number of fly balls a pitcher has produced. |
| `pitching_batters_faced` | Float64 | Pitching: Batters Faced. ESPN: the number of batters faced by a pitcher. |
| `pitching_holds` | Float64 | Pitching: Holds. ESPN: the number of times a pitcher enters the game with the lead, gets at least an out and leaves the game without having given up the lead. |
| `pitching_doubles` | Float64 | Pitching: Doubles. ESPN: the number of doubles allowed by a pitcher. |
| `pitching_wins` | Float64 | Pitching: Wins. ESPN: the number of times the pitcher was attributed with a win. |
| `pitching_complete_games` | Float64 | Pitching: Complete Games. ESPN: the number of times that a pitcher starts and finishes a game. |
| `pitching_perfect_games` | Float64 | Pitching: Perfect Games. ESPN: the number of times the pitcher pitches a complete game shutout victory that lasts a minimum of nine innings in which no opposing player reaches base for any reason. |
| `pitching_wild_pitches` | Float64 | Pitching: Wild Pitches. ESPN: the number of times that a pitcher pitches a wild pitch. |
| `pitching_rb_is` | Float64 | Pitching: Runs Batted In. ESPN: the number of runs scored due to the actions of the batter. |
| `pitching_third_innings` | Float64 | Pitching: Third Innings Pitched. ESPN: the number of third innings pitched. |
| `pitching_team_earned_runs` | Float64 | Pitching: Earned Runs. ESPN: the number of earned runs allowed. |
| `pitching_shutouts` | Float64 | Pitching: Shutouts. ESPN: the number of times that a pitcher allows zero runs. |
| `pitching_pickoff_attempts` | Float64 | Pitching: Pickoff Attempts. ESPN: the number of times that a pitcher throws over to try and pickoff a baserunner. |
| `pitching_pitches` | Float64 | Pitching: Pitches. ESPN: the number of pitches a pitcher throws. |
| `pitching_run_support` | Float64 | Pitching: Run Support. ESPN: the average number of runs scored while the pitcher is pitching. |
| `pitching_catcher_interference` | Float64 | Pitching: Catcher Interference. ESPN: the number of times there is catcher interference. |
| `pitching_pitches_as_starter` | Float64 | Pitching: Pitches As Starter. ESPN: the number of pitches thrown by a pitcher when they start a game. |
| `pitching_games_started` | Float64 | Pitching: Games Started. ESPN: the number of games started by a pitcher. |
| `pitching_avg_game_score` | Float64 | Pitching: Game Score. ESPN: the average game score for a pitcher. |
| `pitching_quality_starts` | Float64 | Pitching: Quality Starts. ESPN: the number of quality starts for a pitcher. |
| `pitching_inherited_runners` | Float64 | Pitching: Inherited Runners. ESPN: the number of baserunners when a relief pitcher enters the game. |
| `pitching_inherited_runners_scored` | Float64 | Pitching: Inherited Runners Scored. ESPN: the number of inherited runners who scored. |
| `pitching_player_rating` | Float64 | Pitching: Player Rating. ESPN: the rating of a pitcher. |
| `pitching_at_bats` | Float64 | Pitching: At Bats. ESPN: the number of at bats. |
| `pitching_opponent_total_bases` | Float64 | Pitching: Total Bases. ESPN: the number of bases allowed by the pitcher. |
| `pitching_is_qualified` | Float64 | Pitching: Is Qualified. ESPN: whether a player is qualified as a pitcher. |
| `pitching_is_qualified_saves` | Float64 | Pitching: Is Qualified. ESPN: whether a player is qualified for saves. |
| `pitching_full_innings` | Float64 | Pitching: Full Innings. ESPN: the number of full innings pitched by a pitcher. |
| `pitching_part_innings` | Float64 | Pitching: Partial Innings. ESPN: the number of times a pitcher pitches a part of an inning. |
| `pitching_blown_saves` | Float64 | Pitching: Blown Saves. ESPN: the number of times a pitcher has a save opportunity and surrenders the lead. |
| `pitching_innings` | Float64 | Pitching: Innings pitched. ESPN: the number of innings pitched. |
| `pitching_era` | Float64 | Pitching: Earned Run Average. ESPN: the average number of runs a pitcher yields per 9 innings thrown. |
| `pitching_whip` | Float64 | Pitching: Walks Plus Hits Per Inning Pitched. ESPN: the number representing walks plus hits divided by innings pitched. |
| `pitching_win_pct` | Float64 | Pitching: Win Percentage. ESPN: the percentage of wins for a pitcher. |
| `pitching_caught_stealing_pct` | Float64 | Pitching: Caught Stealing Percentage. ESPN: the percentage of baserunners caught stealing. |
| `pitching_ground_to_fly_ratio` | Float64 | Pitching: Ground To Fly Ball Ratio. ESPN: the number of ground balls to fly balls. |
| `pitching_pitches_per_start` | Float64 | Pitching: Pitches Per Start. ESPN: the average number of pitches per game started by a pitcher. |
| `pitching_pitches_per_inning` | Float64 | Pitching: Pitches Per Inning. ESPN: the average number of pitches per inning. |
| `pitching_pitches_per_plate_appearance` | Float64 | Pitching: Pitches Per Plate Appearance. ESPN: the average number of pitches per plate appearance for a pitcher. |
| `pitching_run_support_avg` | Float64 | Pitching: Run Support Average. ESPN: the average run support a pitcher receives per game. |
| `pitching_opponent_avg` | Float64 | Pitching: Opponent Batting Average. ESPN: the opponent's batting average for a pitcher. |
| `pitching_opponent_slug_avg` | Float64 | Pitching: Opponent's Slugging Percentage. ESPN: the opponent's slugging percentage for a pitcher. |
| `pitching_opponent_on_base_pct` | Float64 | Pitching: Opponent's On Base Percentage. ESPN: the opponent's on base percentage for a pitcher. |
| `pitching_opponent_ops` | Float64 | Pitching: Opponent's OBP Pct + SLG Pct. ESPN: the opponent's on base percentage plus slugging percentage for a pitcher. |
| `pitching_save_pct` | Float64 | Pitching: Save Percentage. ESPN: the percentage of save opportunities that are saved. |
| `pitching_strikeouts_per_nine_innings` | Float64 | Pitching: Strikeouts Per 9 Innings. ESPN: the average number of strikeouts for a pitcher per 9 innings. |
| `pitching_strikeout_to_walk_ratio` | Float64 | Pitching: Strikeout To Walk Ratio. ESPN: the ratio of strikeouts to walks by a pitcher. |
| `pitching_tough_losses` | Float64 | Pitching: Tough Losses. ESPN: the number of losses in games that are quality starts by the pitcher. |
| `pitching_cheap_wins` | Float64 | Pitching: Cheap Wins. ESPN: the number of wins that are not quality starts by the pitcher. |
| `pitching_save_opportunities_per_win` | Float64 | Pitching: Save Opportunities Per Win. ESPN: the number of save opportunities per win. |
| `pitching_bipa` | Float64 | Pitching: Balls In Play Average. ESPN: the batter's batting average when facing the pitcher without taking into account home runs or strikeouts. |
| `pitching_total_bases` | Float64 | Pitching: Total Bases. ESPN: the number of bases allowed by a pitcher. |
| `pitching_pitch_count` | Float64 | Pitching: Pitch Count. ESPN: the number of pitches thrown. |
| `pitching_strikes` | Float64 | Pitching: Strikes. ESPN: the number of strikes thrown. |
| `pitching_strike_pitch_ratio` | Float64 | Pitching: Strike To Pitch Ratio. ESPN: the ratio of strikes thrown to pitches thrown. |
| `pitching_warbr` | Float64 | Pitching: Wins Above Replacement. |
| `fielding_games_played` | Float64 | Fielding: Games Played. |
| `fielding_team_games_played` | Float64 | Fielding: Team Games Played. ESPN: the number of games played by a team. |
| `fielding_double_plays` | Float64 | Fielding: Double Plays. ESPN: the number of double plays a fielder has been a part of as either the assister or putouter. |
| `fielding_opportunities` | Float64 | Fielding: Opportunities. ESPN: the number of opportunities. |
| `fielding_errors` | Float64 | Fielding: Errors. ESPN: the number of times a fielder fails to make the play they are expected to make. |
| `fielding_passed_balls` | Float64 | Fielding: Passed Balls. ESPN: the number of times the ball is dropped or passes by the catcher. |
| `fielding_assists` | Float64 | Fielding: Assists. ESPN: the number of times a fielder is involved in an out when the fielder is not the putouter. |
| `fielding_outfield_assists` | Float64 | Fielding: Outfield Assists. ESPN: the number of times an outfielder is involved in an out when the fielder is not the putouter. |
| `fielding_pickoffs` | Float64 | Fielding: Pickoffs. ESPN: the number of times that a pitcher or catcher throws over and picks off a baserunner. |
| `fielding_putouts` | Float64 | Fielding: Putouts. ESPN: the number of times the fielder tags or forces the out of a baserunner. |
| `fielding_outs_on_field` | Float64 | Fielding: Outs On Field. ESPN: the number of outs on field. |
| `fielding_triple_plays` | Float64 | Fielding: Triple Plays. ESPN: the number of times that a fielder is involved in a triple play. |
| `fielding_balls_in_zone` | Float64 | Fielding: Balls In Zone. ESPN: the number of balls that were batted into a fielder's zone. |
| `fielding_extra_bases` | Float64 | Fielding: Extra Bases. ESPN: the number of extra base hits allowed. |
| `fielding_outs_made` | Float64 | Fielding: Outs Made. ESPN: the number of outs made by a fielder. |
| `fielding_hits` | Float64 | Fielding: Hits. ESPN: the number of hits surrendered. |
| `fielding_total_bases` | Float64 | Fielding: Total Bases. ESPN: the number of bases allowed. |
| `fielding_games_started` | Float64 | Fielding: Games Started. ESPN: the number of games started by a fielder. |
| `fielding_catcher_third_innings_played` | Float64 | Fielding: Third Innings Played. ESPN: the number of third innings played by a catcher. |
| `fielding_catcher_caught_stealing` | Float64 | Fielding: Caught Stealing. ESPN: the number of times a catcher throws out a baserunner trying to steal a base. |
| `fielding_catcher_stolen_bases_allowed` | Float64 | Fielding: Stolen Bases Allowed. ESPN: the number of stolen bases that a catcher allows. |
| `fielding_catcher_earned_runs` | Float64 | Fielding: Earned Runs. ESPN: the number of runs allowed by the catcher that aren't the result of an error or passed ball. |
| `fielding_is_qualified` | Float64 | Fielding: Qualified. ESPN: whether a player is qualified as a fielder. |
| `fielding_is_qualified_catcher` | Float64 | Fielding: Qualified Catcher. ESPN: whether a player qualifies as a catcher. |
| `fielding_is_qualified_pitcher` | Float64 | Fielding: Qualified Pitcher. ESPN: whether a player qualifies as a pitcher. |
| `fielding_successful_chances` | Float64 | Fielding: Successful Chances. ESPN: the number of outs involved in, calculated by assists plus putouts. |
| `fielding_total_chances` | Float64 | Fielding: Total Chances. ESPN: the number of chances a fielder has to make an out calculated by assists plus putouts plus errors. |
| `fielding_full_innings_played` | Float64 | Fielding: Full Innings. ESPN: the number of fully completed innings by a fielder. |
| `fielding_part_innings_played` | Float64 | Fielding: Part Innings Played. ESPN: the number of at least partial innings played by a fielder. |
| `fielding_fielding_pct` | Float64 | Fielding: Fielding Percentage. ESPN: the percentage of plays made by a fielder given the total number of chances. |
| `fielding_range_factor` | Float64 | Fielding: Range Factor. ESPN: the estimation of how much field a fielder can cover. |
| `fielding_zone_rating` | Float64 | Fielding: Zone Rating. ESPN: the metric used to estimate the ability of a fielder to defend a zone on the field. |
| `fielding_catcher_caught_stealing_pct` | Float64 | Fielding: Caught Stealing Percentage. ESPN: the percentage of baserunners caught by the catcher given the total number of steal attempts. |
| `fielding_catcher_era` | Float64 | Fielding: Earned Run Average. ESPN: the number of earned runs multiplied by 9 divided by the number of innings caught. |
| `fielding_def_warbr` | Float64 | Fielding: Defensive Wins Above Replacement. |

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | ESPN answered 404, or 400 saying it is not supported. |
| `ValueError` | `season_type` is not one of the two names, or ESPN rejected the request (any other HTTP 400, or 422). |
| `AssetFetchError` | The request failed (any other non-2xx answer, or a connection failure after retries). |

**Example**

```python
from sportsdataverse.mlb import espn_mlb_team_stats
stats = espn_mlb_team_stats(team_id=10, year=2025)
print(stats.shape)

# Pipeline next step (one line)

stats.select("team_display_name", "batting_home_runs", "pitching_era")
```

### espn_mlb_teams {#espn_mlb_teams}

`espn_mlb_teams(return_as_pandas: 'bool' = False, **kwargs: 'object') -> 'pl.DataFrame | pd.DataFrame'`

espn_mlb_teams - look up MLB teams from ESPN's Site v2 API.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `return_as_pandas` | `bool` | `False` | If True, returns a pandas dataframe. If False (default), returns a polars dataframe. |

**Returns**

pl.DataFrame | pd.DataFrame: One row per team for the MLB teams, with the columns in the returns table. A payload without teams returns a zero-row frame with those columns. The result is not cached: every call fetches (through the package's opt-in TTL response cache, `sportsdataverse.cache`, when it is on).

| col_name | type | description |
|---|---|---|
| `team_abbreviation` | String | Short team abbreviation (e.g. 'NYY'). |
| `team_alternate_color` | String | Team alternate color (hex). |
| `team_color` | String | Team primary color (hex, no leading '#'). |
| `team_display_name` | String | Full team display name (e.g. 'New York Yankees'). |
| `team_id` | Int64 | Unique ESPN team identifier. |
| `team_is_active` | Boolean | Team is active. |
| `team_is_all_star` | Boolean | Team is all star. |
| `team_location` | String | Team city / location. |
| `team_logos` | List | List of the team's logo images, each entry carrying the image URL (href), width and height in pixels, alt text, and rel tags such as "full". |
| `team_name` | String | Team name. |
| `team_nickname` | String | Team nickname as ESPN supplies it, which may be a location-style short label such as "Arizona" rather than the club name. |
| `team_short_display_name` | String | Short team display name. |
| `team_slug` | String | URL-safe team identifier. |
| `team_uid` | String | ESPN universal team identifier (UID). |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | ESPN rejected the request with HTTP 400 or 422. |
| `NoDataError` | ESPN answered 404 for the teams resource. |
| `AssetFetchError` | The fetch failed (403, 429, 5xx, a dropped connection); never returned as an empty frame. |

**Example**

```python
from sportsdataverse.mlb import espn_mlb_teams
teams = espn_mlb_teams()
print(teams.shape)
teams.select(["team_id", "team_abbreviation", "team_display_name"]).head()

# Find Los Angeles Dodgers (team_id 19)

import polars as pl
teams.filter(pl.col("team_id") == 19).to_dicts()

# Pandas round-trip

teams_pd = espn_mlb_teams(return_as_pandas=True)
teams_pd[["team_id", "team_abbreviation", "team_display_name"]].head()
```

### espn_mlb_week_ranking {#espn_mlb_week_ranking}

`espn_mlb_week_ranking(ranking_id: 'int | str', week: 'int', season: 'int | None' = None, season_type: 'int' = 2, return_as_pandas: 'bool' = False, **kwargs: 'Any') -> 'pl.DataFrame | pd.DataFrame'`

Pull one weekly edition of one MLB ranking: the teams in order.

The baseballr table of the same name (`baseballr::espn_mlb_week_ranking`), over ESPN's Core v2
route.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `ranking_id` | `int \| str` |  | ESPN ranking id, from `espn_mlb_season_rankings`. |
| `week` | `int` |  | Week of the season type, from `espn_mlb_season_ranking`. |
| `season` | `int \| None` | `None` | Season year, defaults to the most recent MLB season. |
| `season_type` | `int` | `2` | 2 for the regular season, 3 for the postseason. |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars (pyarrow-backed columns, so the nullable ids stay integers). |

**Returns**

One row per ranked team: `current` and `previous` rank, `points`, `first_place_votes`, `trend` and `record_summary`. Every id is `Int64`. Zero rows with the documented columns when ESPN answers with none.

| col_name | type | description |
|---|---|---|
| `league` | String | ESPN league slug of the request: mlb or college-baseball. |
| `season` | Int64 | Season (four-digit year) asked for. |
| `season_type` | Int64 | ESPN season type: 2 for the regular season, 3 for the postseason. |
| `week` | Int64 | Week of the season type asked for. |
| `ranking_id` | Int64 | ESPN's id of the ranking. |
| `name` | String | Name of the ranking, e.g. ESPN.com Power Rankings. |
| `short_name` | String | Short name of the ranking, e.g. Power Rankings. |
| `type` | String | ESPN's type of the ranking, e.g. power. |
| `headline` | String | Heading of the edition, e.g. 2013 ESPN.com Power Rankings: Week 5. |
| `date` | String | UTC date and time ESPN puts on the edition, ISO 8601 text. On an old edition it can be the day ESPN loaded it, not the week's. |
| `current` | Int64 | Rank of the team in this edition. |
| `previous` | Int64 | Rank of the team in the edition before. |
| `points` | Float64 | Points the voters gave the team; 0 in a ranking without votes. |
| `first_place_votes` | Int64 | First-place votes the team received; 0 in a ranking without votes. |
| `trend` | String | Places moved since the edition before, as ESPN's text, e.g. -1. |
| `record_summary` | String | Win-loss record of the team at the time, e.g. 15-9. |
| `team_id` | Int64 | ESPN team id of the ranked team. |
| `team_ref` | String | ESPN API link to the ranked team. |
| `last_updated` | String | UTC time ESPN last changed the edition, ISO 8601 text. |

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | ESPN answered 404, or 400 saying it is not supported. |
| `ValueError` | ESPN rejected the request (any other HTTP 400, or 422). |
| `AssetFetchError` | The request failed (any other non-2xx answer, or a connection failure after retries). |

**Example**

```python
from sportsdataverse.mlb import espn_mlb_week_ranking
poll = espn_mlb_week_ranking(ranking_id=1, week=5, season=2013)
print(poll.shape)

# Pipeline next step (one line)

poll.select("current", "team_id", "record_summary")
```

### espn_mlb_week_rankings {#espn_mlb_week_rankings}

`espn_mlb_week_rankings(week: 'int', season: 'int | None' = None, season_type: 'int' = 2, return_as_pandas: 'bool' = False, **kwargs: 'Any') -> 'pl.DataFrame | pd.DataFrame'`

List the MLB rankings ESPN keeps for one week.

The baseballr table of the same name (`baseballr::espn_mlb_week_rankings`), over ESPN's Core
v2 route.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `week` | `int` |  | Week of the season type, from `espn_mlb_season_ranking`. |
| `season` | `int \| None` | `None` | Season year, defaults to the most recent MLB season. |
| `season_type` | `int` | `2` | 2 for the regular season, 3 for the postseason. |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars (pyarrow-backed columns, so the nullable ids stay integers). |

**Returns**

One row per ranking: its `ranking_id` and link. Every id is `Int64`. Zero rows with the documented columns when ESPN answers with none.

| col_name | type | description |
|---|---|---|
| `league` | String | ESPN league slug of the request: mlb or college-baseball. |
| `season` | Int64 | Season (four-digit year) asked for. |
| `season_type` | Int64 | ESPN season type: 2 for the regular season, 3 for the postseason. |
| `week` | Int64 | Week of the season type asked for. |
| `ranking_id` | Int64 | ESPN's id of the ranking. |
| `ref` | String | ESPN API link to the week's edition of the ranking. |

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | ESPN answered 404, or 400 saying it is not supported. |
| `ValueError` | ESPN rejected the request (any other HTTP 400, or 422). |
| `AssetFetchError` | The request failed (any other non-2xx answer, or a connection failure after retries). |

**Example**

```python
from sportsdataverse.mlb import espn_mlb_week_rankings
rankings = espn_mlb_week_rankings(week=5, season=2013)
print(rankings.shape)

# Pipeline next step (one line)

rankings["ranking_id"].to_list()
```

### espn_mlb_wp {#espn_mlb_wp}

`espn_mlb_wp(game_id: 'int | str', return_as_pandas: 'bool' = False, **kwargs: 'Any') -> 'pl.DataFrame | pd.DataFrame'`

Pull ESPN's win probability for one MLB game, one row per plate-appearance result.

The baseballr table of the same name (`baseballr::espn_mlb_wp`): each entry of the `summary`
payload's `winprobability` with the play it follows joined on. ESPN scores the plate-appearance
results, so there are fewer rows than in `espn_mlb_pbp`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `game_id` | `int \| str` |  | ESPN game (event) id, from `espn_mlb_schedule` or `espn_mlb_scoreboard`. |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars (pyarrow-backed columns, so the nullable ids stay integers). |

**Returns**

One row per entry, in game order: `game_id`, `play_id`, the home, away and tie probabilities (0 to 1; away is one minus the other two), then the play's fields as `espn_mlb_pbp` names them. `participants` holds one JSON text per participant. Every id is `Int64`. A zero-row frame with the documented columns when ESPN has none for the game (2012, say).

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | ESPN game (event) id. |
| `play_id` | Int64 | ESPN play id of the play result the probabilities follow (the id column of espn_mlb_pbp). |
| `home_win_percentage` | Float64 | ESPN's probability that the home team wins, after the play, 0 to 1. |
| `away_win_percentage` | Float64 | ESPN's probability that the away team wins after the play: 1 less the home and tie shares. |
| `tie_percentage` | Float64 | ESPN's probability of a tie after the play, 0 to 1 (0 on every play of the captured games). |
| `sequence_number` | String | ESPN's sequence number of the play event in the game, as text. |
| `text` | String | ESPN's description of the play event, e.g. Strike 1 Looking or Goldschmidt singled to left. |
| `away_score` | Int32 | Away team's runs after the play event. |
| `home_score` | Int32 | Home team's runs after the play event. |
| `scoring_play` | Boolean | True when a run scored on the play event. |
| `score_value` | Int32 | Runs that scored on the play event. |
| `wallclock` | String | UTC time ESPN logged the play event, ISO 8601 text. |
| `at_bat_id` | Int64 | ESPN id of the plate appearance the play event belongs to; every pitch of one at-bat shares it. |
| `summary_type` | String | ESPN's one-letter play summary code: P a pitch, A the start of an at-bat, I the start of an inning, S / N / C a play result; null on the end-of-at-bat and end-of-inning markers. |
| `outs` | Int32 | ESPN's outs value on the play event, as sent. Not a reliable running count, as it can fall within a half-inning. |
| `participants` | List | The play's participants in ESPN's order, one JSON text each with the role (pitcher, batter, onFirst ...) and the athlete's ESPN id. |
| `bat_order` | Int32 | Batting-order spot of the batter at the plate, 1-9. |
| `at_bat_pitch_number` | Int32 | Pitch number within the at-bat. |
| `pitch_velocity` | Int32 | Pitch speed in miles per hour (MLB only). |
| `trajectory` | String | Batted-ball trajectory code on a ball in play (G ground ball, L line drive, F fly ball, P pop-up). |
| `alternative_play` | String | ESPN play id of the related play event ESPN pairs with this one (the play result behind a pitch, or the reverse). |
| `type_id` | Int64 | ESPN's id of the play-event type. |
| `type_text` | String | Play-event type as text, e.g. Strike Looking, Single, Start Inning. |
| `type_type` | String | Play-event type slug, e.g. strike-looking, single, start-inning, play-result. |
| `type_alternative_text` | String | ESPN's alternative text for the play-event type. |
| `type_abbreviation` | String | Play-event type abbreviation. |
| `period_type` | String | Half of the inning: Top or Bottom. |
| `period_number` | Int32 | The inning (10 and up in extra innings). |
| `period_display_value` | String | Inning as ESPN labels it on these rows, e.g. 1st Inning. |
| `team_id` | Int64 | ESPN team id of the team at bat. |
| `pitch_count_balls` | Int32 | Balls in the count when the pitch was thrown. |
| `pitch_count_strikes` | Int32 | Strikes in the count when the pitch was thrown. |
| `result_count_balls` | Int32 | Balls in the count after the pitch. |
| `result_count_strikes` | Int32 | Strikes in the count after the pitch. |
| `bats_type` | String | Side the batter hit from: LEFT or RIGHT. |
| `bats_abbreviation` | String | Abbreviation of the side the batter hit from: L or R. |
| `bats_display_value` | String | Side the batter hit from, as displayed: Left or Right. |
| `pitch_coordinate_x` | Int32 | Horizontal position of the pitch in ESPN's strike-zone grid. |
| `pitch_coordinate_y` | Int32 | Vertical position of the pitch in ESPN's strike-zone grid. |
| `pitch_type_id` | Int64 | ESPN's id of the pitch type (MLB only). |
| `pitch_type_text` | String | Pitch type, e.g. Four-seam FB, Slider (MLB only). |
| `pitch_type_abbreviation` | String | Pitch type abbreviation, e.g. FF, SL (MLB only). |
| `hit_coordinate_x` | Int32 | Horizontal position of the batted ball in ESPN's field grid. |
| `hit_coordinate_y` | Int32 | Vertical position of the batted ball in ESPN's field grid. |
| `alternative_type_id` | Int64 | ESPN's id of the event type of the alternative_play event. |
| `alternative_type_text` | String | Event type of the alternative_play event, as text. |
| `alternative_type_abbreviation` | String | Event-type abbreviation of the alternative_play event. |
| `alternative_type_alternative_text` | String | ESPN's alternative text for the alternative_play event's type. |
| `alternative_type_type` | String | Event-type slug of the alternative_play event, e.g. ball, strike-swinging. |
| `on_first_athlete_id` | Int64 | ESPN athlete id of the runner on first base. |
| `on_second_athlete_id` | Int64 | ESPN athlete id of the runner on second base. |
| `on_third_athlete_id` | Int64 | ESPN athlete id of the runner on third base. |

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | ESPN answered 404 for the game, or 400 saying it is not supported. |
| `ValueError` | ESPN rejected the request (any other HTTP 400, or 422). |
| `AssetFetchError` | The request failed (any other non-2xx answer, or a connection failure after retries). |

**Example**

```python
from sportsdataverse.mlb import espn_mlb_wp
wp = espn_mlb_wp(game_id=401701044)
print(wp.shape)

# Pipeline next step (one line)

wp.select("period_display_value", "text", "home_win_percentage").tail(5)
```
