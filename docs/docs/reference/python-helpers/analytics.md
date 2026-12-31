---
title: "Package — additional Python functions — Analytics: basketball_percentiles–rolling_windows"
sidebar_label: "Analytics: basketball_percentiles–rolling_windows"
sidebar_position: 15
description: "Package — additional Python functions — Analytics: basketball_percentiles–rolling_windows — function reference in sdv-py, the SportsDataverse Python package."
---
# Package — additional Python functions — Analytics: basketball_percentiles–rolling_windows

### basketball_percentiles {#basketball_percentiles}

`basketball_percentiles(games: 'pl.DataFrame') -> 'pl.DataFrame'`

The percentile ladder of a season's team-games, one season after another.

Every cell is the linear-interpolated quantile of its column over the season's team-games that
have a value; a metric that fewer than half of them have is null on every rung. The ladder always
climbs with the number itself: the 0.99 rung of `tov_pct` is a very turnover-prone night, not a
good one. There is no `def_rtg` column because both teams of each game are counted, so its
ladder is `off_rtg`'s; look a defense up there from the top down.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `games` | `DataFrame` |  | `basketball_team_games` rows of one league, any number of seasons. |

**Returns**

99 rows per season, `PERCENTILES_SCHEMA`: `pctile` (0.01-0.99), the `TEAM_GAME_METRICS`, `season` and `team_games` (the team-games ranked: ESPN's women's college box scores cover only part of the schedule before 2016-17).

| col_name | type | description |
|---|---|---|
| `pctile` | Float64 | Rung of the ladder, 0.01 to 0.99. |
| `pts` | Float64 | Value at this rung among the season's team-games of: points scored. Null when fewer than half the team-games have it. |
| `possessions` | Float64 | Value at this rung among the season's team-games of: possessions of the game, the mean of the two teams' estimates (FGA - OREB + TOV + a free-throw share of FTA). Null when fewer than half the team-games have it. |
| `pace` | Float64 | Value at this rung among the season's team-games of: possessions per regulation-length game (48 minutes in the NBA, 40 in the WNBA and college). Null when fewer than half the team-games have it. |
| `off_rtg` | Float64 | Value at this rung among the season's team-games of: points scored per 100 possessions. Null when fewer than half the team-games have it. |
| `net_rtg` | Float64 | Value at this rung among the season's team-games of: offensive rating minus the opponent's, per 100 possessions. Null when fewer than half the team-games have it. |
| `efg_pct` | Float64 | Value at this rung among the season's team-games of: effective field-goal percentage, (FGM + 0.5 * 3PM) / FGA (a 0-1 fraction). Null when fewer than half the team-games have it. |
| `ts_pct` | Float64 | Value at this rung among the season's team-games of: true shooting percentage, points over two times (FGA + a free-throw share of FTA) (a 0-1 fraction). Null when fewer than half the team-games have it. |
| `fg_pct` | Float64 | Value at this rung among the season's team-games of: field-goal percentage (a 0-1 fraction). Null when fewer than half the team-games have it. |
| `fg2_pct` | Float64 | Value at this rung among the season's team-games of: two-point percentage (a 0-1 fraction). Null when fewer than half the team-games have it. |
| `fg3_pct` | Float64 | Value at this rung among the season's team-games of: three-point percentage (a 0-1 fraction). Null when fewer than half the team-games have it. |
| `ft_pct` | Float64 | Value at this rung among the season's team-games of: free-throw percentage (a 0-1 fraction). Null when fewer than half the team-games have it. |
| `fg3a_rate` | Float64 | Value at this rung among the season's team-games of: three-point attempts per field-goal attempt. Null when fewer than half the team-games have it. |
| `ft_rate` | Float64 | Value at this rung among the season's team-games of: free-throw attempts per field-goal attempt. Null when fewer than half the team-games have it. |
| `tov_pct` | Float64 | Value at this rung among the season's team-games of: turnovers over FGA + a free-throw share of FTA + turnovers (a 0-1 fraction). Null when fewer than half the team-games have it. |
| `orb_pct` | Float64 | Value at this rung among the season's team-games of: offensive rebounds over own offensive plus opponent defensive rebounds (a 0-1 fraction). Null when fewer than half the team-games have it. |
| `drb_pct` | Float64 | Value at this rung among the season's team-games of: defensive rebounds over own defensive plus opponent offensive rebounds (a 0-1 fraction). Null when fewer than half the team-games have it. |
| `ast_pct` | Float64 | Value at this rung among the season's team-games of: assists per made field goal (a 0-1 fraction). Null when fewer than half the team-games have it. |
| `stl_pct` | Float64 | Value at this rung among the season's team-games of: steals per opponent possession (a 0-1 fraction). Null when fewer than half the team-games have it. |
| `blk_pct` | Float64 | Value at this rung among the season's team-games of: blocks per opponent two-point attempt (a 0-1 fraction). Null when fewer than half the team-games have it. |
| `reb` | Float64 | Value at this rung among the season's team-games of: total rebounds as the box reports them; some older seasons include team rebounds. Null when fewer than half the team-games have it. |
| `ast` | Float64 | Value at this rung among the season's team-games of: assists. Null when fewer than half the team-games have it. |
| `stl` | Float64 | Value at this rung among the season's team-games of: steals. Null when fewer than half the team-games have it. |
| `blk` | Float64 | Value at this rung among the season's team-games of: blocks. Null when fewer than half the team-games have it. |
| `tov` | Float64 | Value at this rung among the season's team-games of: turnovers, team turnovers included. Null when fewer than half the team-games have it. |
| `season` | Int64 | Season the ladder covers, as its END year (calendar year for the WNBA). |
| `team_games` | Int64 | Team-games ranked: two per counted game. |

**Example**

```python
from sportsdataverse.wnba import load_wnba_schedule, load_wnba_team_boxscore
from sportsdataverse.analytics.basketball_percentiles import basketball_percentiles, basketball_team_games

games = basketball_team_games(load_wnba_team_boxscore([2026]), load_wnba_schedule([2026]), "wnba")
ladder = basketball_percentiles(games)

# Pipeline next step (one line)

ladder.filter(ladder["pctile"].is_in([0.1, 0.5, 0.9])).select("pctile", "off_rtg", "tov_pct")
```

### basketball_team_games {#basketball_team_games}

`basketball_team_games(team_box: 'pl.DataFrame', schedule: 'pl.DataFrame', league: 'str') -> 'pl.DataFrame'`

One row per team and game with the rates a percentile ladder ranks.

Counted: completed regular-season and postseason games (ESPN season types 2 and 3) whose box has
one home and one away team with field-goal attempts on both sides. NBA and WNBA All-Star games
and in-season Cup finals are out, and so is the NBA play-in (season type 5). A college game
counts only when both teams are Division I
(`sportsdataverse.mbb.mbb_college_season.college_teams`), so blowouts of lower-division
guests do not stretch the ladder.

A rate a box score cannot support is null, by the rules in the module docstring.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `team_box` | `DataFrame` |  | `load_{nba,wnba,mbb,wbb}_team_boxscore` rows, any number of seasons. |
| `schedule` | `DataFrame` |  | `load_{nba,wnba,mbb,wbb}_schedule` rows for the same seasons. |
| `league` | `str` |  | `"nba"`, `"wnba"`, `"mbb"` or `"wbb"`. |

**Returns**

`TEAM_GAMES_SCHEMA`, sorted by season, game and team. Shares are 0-1 fractions; ratings are per 100 possessions; `pace` is possessions per regulation length. `ast_pct` is assists per made field goal, `stl_pct` steals per opponent possession and `blk_pct` blocks per opponent two-point attempt. `net_rtg` is `off_rtg` minus the opponent's.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season as its END year (calendar year for the WNBA). |
| `game_id` | Int64 | ESPN game id; two rows a game, one for each team. |
| `team_id` | Int64 | ESPN id of the team the row describes. |
| `opponent_team_id` | Int64 | ESPN id of the opponent. |
| `pts` | Float64 | Points scored; null when the box cannot support it. |
| `possessions` | Float64 | Possessions of the game, the mean of the two teams' estimates (FGA - OREB + TOV + a free-throw share of FTA); null when the box cannot support it. |
| `pace` | Float64 | Possessions per regulation-length game (48 minutes in the NBA, 40 in the WNBA and college); null when the box cannot support it. |
| `off_rtg` | Float64 | Points scored per 100 possessions; null when the box cannot support it. |
| `net_rtg` | Float64 | Offensive rating minus the opponent's, per 100 possessions; null when the box cannot support it. |
| `efg_pct` | Float64 | Effective field-goal percentage, (FGM + 0.5 * 3PM) / FGA (a 0-1 fraction); null when the box cannot support it. |
| `ts_pct` | Float64 | True shooting percentage, points over two times (FGA + a free-throw share of FTA) (a 0-1 fraction); null when the box cannot support it. |
| `fg_pct` | Float64 | Field-goal percentage (a 0-1 fraction); null when the box cannot support it. |
| `fg2_pct` | Float64 | Two-point percentage (a 0-1 fraction); null when the box cannot support it. |
| `fg3_pct` | Float64 | Three-point percentage (a 0-1 fraction); null when the box cannot support it. |
| `ft_pct` | Float64 | Free-throw percentage (a 0-1 fraction); null when the box cannot support it. |
| `fg3a_rate` | Float64 | Three-point attempts per field-goal attempt; null when the box cannot support it. |
| `ft_rate` | Float64 | Free-throw attempts per field-goal attempt; null when the box cannot support it. |
| `tov_pct` | Float64 | Turnovers over FGA + a free-throw share of FTA + turnovers (a 0-1 fraction); null when the box cannot support it. |
| `orb_pct` | Float64 | Offensive rebounds over own offensive plus opponent defensive rebounds (a 0-1 fraction); null when the box cannot support it. |
| `drb_pct` | Float64 | Defensive rebounds over own defensive plus opponent offensive rebounds (a 0-1 fraction); null when the box cannot support it. |
| `ast_pct` | Float64 | Assists per made field goal (a 0-1 fraction); null when the box cannot support it. |
| `stl_pct` | Float64 | Steals per opponent possession (a 0-1 fraction); null when the box cannot support it. |
| `blk_pct` | Float64 | Blocks per opponent two-point attempt (a 0-1 fraction); null when the box cannot support it. |
| `reb` | Float64 | Total rebounds as the box reports them; some older seasons include team rebounds; null when the box cannot support it. |
| `ast` | Float64 | Assists; null when the box cannot support it. |
| `stl` | Float64 | Steals; null when the box cannot support it. |
| `blk` | Float64 | Blocks; null when the box cannot support it. |
| `tov` | Float64 | Turnovers, team turnovers included; null when the box cannot support it. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | Unknown `league`. |

**Example**

```python
from sportsdataverse.wbb import load_wbb_schedule, load_wbb_team_boxscore
from sportsdataverse.analytics.basketball_percentiles import basketball_team_games

games = basketball_team_games(load_wbb_team_boxscore([2026]), load_wbb_schedule([2026]), "wbb")

# Pipeline next step (one line)

games.sort("off_rtg", descending=True).select("game_id", "team_id", "off_rtg", "pts").head()
```

### chain_adjusted_splits {#chain_adjusted_splits}

`chain_adjusted_splits(steps: 'pl.DataFrame', by: 'str', *, min_games: 'int' = 4) -> 'pl.DataFrame'`

What a drive is worth in each split, adjusted for the offense and the defense on the field.

Good teams lead more often, so "Leading by 9+" in `chain_starts` is partly a list of good offenses against
poor defenses. Here every offense and defense is rated in points a drive, by least squares with the split in the
model, from its games other than the one at hand. A split's adjusted value is the mean of points less both ratings,
shifted so that all drives keep their real mean. Leaving the game out matters: a team leads because of what it
already did that day, and a rating that includes that day takes too much off.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `steps` | `DataFrame` |  | one season of `football_chain_steps(..., teams=True)`. Ratings hold for the whole frame, so do not pool seasons. |
| `by` | `str` |  | a split column that stays the same through a drive: `"score_state"`, `"where_started"` or `"how_started"`. |
| `min_games` | `int` | `4` | teams with fewer games share one rating (lower-division visitors in college). At least 2. |

**Returns**

`split`, `split_value`, `units`, `games`, `points_per_unit` (as `chain_starts` gives it), `adjusted_points_per_unit` and `std_error` (of the adjusted value, drives of a game taken together; it leaves out the error of the ratings). Drives with no known opponent are left out.

| col_name | type | description |
|---|---|---|
| `split` | String | Name of the split. |
| `split_value` | String | Value of the split. |
| `units` | Int64 | Drives in the split with a known offense and defense. |
| `games` | Int64 | Games with at least one drive in the split. |
| `points_per_unit` | Float64 | Mean points per drive in the split, as played. |
| `adjusted_points_per_unit` | Float64 | Mean points per drive in the split less what the offense and defense do in their other games, on the scale of the mean of all drives. |
| `std_error` | Float64 | Standard error of the adjusted value, with the drives of a game taken together. It leaves out the error of the team ratings. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If a team column is missing, `by` changes inside a unit or is not a split, `min_games` is under 2, or no team has that many games. |

**Example**

```python
from sportsdataverse.analytics.chain_adjust import chain_adjusted_splits
from sportsdataverse.analytics.chain_maps import FOOTBALL_COLUMNS, football_chain_steps
from sportsdataverse.cfb import load_cfb_pbp
pbp = load_cfb_pbp([2025]).select(FOOTBALL_COLUMNS["cfb"])
steps = football_chain_steps(pbp, "cfb", teams=True)
chain_adjusted_splits(steps, "score_state")
```

### chain_game_check {#chain_game_check}

`chain_game_check(steps: 'pl.DataFrame', finals: 'pl.DataFrame') -> 'pl.DataFrame'`

Game by game: points on the chain, points known to be off it, and the final score.

Points that match do not prove the units are right: ESPN college basketball before 2013-14 rebuilds its scores with
about 16% too many possessions. Compare `units` with another source too.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `steps` | `DataFrame` |  | a steps frame whose points are points, runs or goals (not run values). |
| `finals` | `DataFrame` |  | `game_id` and `final_points` (both teams' final scores added together, less one for each NHL shootout). Take it from a box score or schedule, not from the play-by-play being checked. |

**Returns**

`game_id`, `units`, `on_chain`, `off_chain`, `final_points` and `gap` (final less both), one row per game in either frame.

| col_name | type | description |
|---|---|---|
| `game_id` | String | Id of the game checked, as text; a game in only one of the two frames keeps its row. |
| `units` | Int64 | Units on the chain in the game. |
| `on_chain` | Float64 | Points both teams score on the chain. |
| `off_chain` | Float64 | Points known to be off the chain, such as technical free throws by the team without the ball. |
| `final_points` | Float64 | Both teams' final scores added together, as passed in. |
| `gap` | Float64 | final_points less on_chain and off_chain; 0 when the game rebuilds. |

**Example**

```python
import polars as pl
from sportsdataverse.analytics.chain_maps import chain_game_check, mlb_inning_chain_steps
from sportsdataverse.mlb import load_mlb_pbp, load_mlb_schedule
games = load_mlb_schedule([2026]).filter(pl.col("game_type") == "R").unique("game_pk")
finals = games.select(
    pl.col("game_pk").cast(pl.String).alias("game_id"),
    final_points=pl.col("home_score") + pl.col("away_score"),
)
steps = mlb_inning_chain_steps(load_mlb_pbp([2026]).join(games, on="game_pk", how="semi"))
check = chain_game_check(steps, finals)
check.filter(pl.col("gap") != 0)  # points that do not match
check.filter(pl.col("gap").is_null())  # games in only one of the two frames: not checked
```

### chain_starts {#chain_starts}

`chain_starts(steps: 'pl.DataFrame', by: 'str | None' = None) -> 'pl.DataFrame'`

Where units start and what one is worth: the first draw of a simulator.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `steps` | `DataFrame` |  | a steps frame from one of this module's league functions. |
| `by` | `str \| None` | `None` | a split column of `steps`, or None for every unit together. |

**Returns**

`split`, `split_value`, `node`, `n`, `share` (of the split's units), `units`, `points_per_unit` and `against_per_unit`.

| col_name | type | description |
|---|---|---|
| `split` | String | Name of the split, or All. |
| `split_value` | String | Value of the split, or All. |
| `node` | String | State a unit starts in. |
| `n` | Int64 | Units that start here. |
| `share` | Float64 | Share of the split's units that start here. |
| `units` | Int64 | Units in the split. |
| `points_per_unit` | Float64 | Mean points per unit in the split. |
| `against_per_unit` | Float64 | Mean points per unit for the other team in the split. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If a unit does not end exactly once, or `by` is not a split of `steps`. |

**Example**

```python
from sportsdataverse.analytics.chain_maps import chain_starts, ncaa_basketball_chain_steps
from sportsdataverse.mbb import load_ncaa_mbb_pbp
steps = ncaa_basketball_chain_steps(load_ncaa_mbb_pbp([2026]), "mbb")
chain_starts(steps, by="how_started")
```

### chain_transitions {#chain_transitions}

`chain_transitions(steps: 'pl.DataFrame', *, league: 'str', season: 'str', provider: 'str', producer: 'str', by: 'str | None' = None) -> 'pl.DataFrame'`

From each node: what happens, where it goes, how often, and what it is worth.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `steps` | `DataFrame` |  | a steps frame from one of this module's league functions. |
| `league` | `str` |  | label for the table, such as `"NBA"`. |
| `season` | `str` |  | label for the season. One season per table: feeds and rules change. |
| `provider` | `str` |  | whose play-by-play it is, such as `"ESPN"`. |
| `producer` | `str` |  | the code or release that parsed it. |
| `by` | `str \| None` | `None` | a split column of `steps` (such as `"how_started"`), or None for every unit together. |

**Returns**

`TRANSITION_SCHEMA`, one row per split value, node, edge and next node. `share` sums to 1 over a node. `value_chain` is null for a split that changes inside a unit, which has no closed chain.

| col_name | type | description |
|---|---|---|
| `league` | String | The league label passed in. |
| `season` | String | The season label passed in. |
| `provider` | String | The provider label passed in: whose play-by-play it is. |
| `producer` | String | The producer label passed in: the code or release that parsed it. |
| `split` | String | Name of the split, or All. |
| `split_value` | String | Value of the split, or All. |
| `node` | String | State before the step. |
| `edge` | String | What happens on the step. |
| `next_node` | String | State after the step, or END: and the ending. |
| `n` | Int64 | Times this step was taken. |
| `share` | Float64 | Share of the node's exits that take this step; sums to 1 over a node. |
| `points_on_edge` | Float64 | Mean points the acting team scores on the step. |
| `points_against_on_edge` | Float64 | Mean points the other team scores on the step. |
| `node_visits` | Int64 | Times the node was visited. |
| `value_from_node` | Float64 | Observed mean points from a visit to the node to the end of the unit. |
| `against_from_node` | Float64 | Observed mean points for the other team from the node to the end of the unit. |
| `value_chain` | Float64 | Expected points from the node when each step forgets the ones before it. Null for a split that changes inside a unit. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If a unit does not end exactly once, or `by` is not a split of `steps`. |

**Example**

```python
from sportsdataverse.analytics.chain_maps import chain_transitions, ncaa_basketball_chain_steps
from sportsdataverse.mbb import load_ncaa_mbb_pbp
steps = ncaa_basketball_chain_steps(load_ncaa_mbb_pbp([2026]), "mbb")
labels = {"league": "MBB", "season": "2025-26", "provider": "NCAA", "producer": "sdv-py"}
chain_transitions(steps, by="how_started", **labels)
```

### college_shot_attempts {#college_shot_attempts}

`college_shot_attempts(shots: 'pl.DataFrame', league: 'str') -> 'pl.DataFrame'`

`fg_pct_by_shot_distance` attempts from released `ncaa_{mbb,wbb}_shots`.

The source is the stats.ncaa.org shot chart (2019 on), whose `dist_ft` is never null. ESPN's
college play-by-play is not used: it has almost no shot coordinates before 2025-26.

Only shots by Division I teams count (rows with an `espn_team_id`; the others are the
lower-division side of a non-conference game). The NCAA files one id per player per SEASON, so a
`player` curve belongs to one season: join seasons on the name, not on the id.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `shots` | `DataFrame` |  | `load_ncaa_{mbb,wbb}_shots` rows, any number of seasons (project to `COLLEGE_SHOT_ATTEMPT_COLUMNS`). |
| `league` | `str` |  | `"mbb"` or `"wbb"`. |

**Returns**

one row per shot, `ATTEMPT_SCHEMA`: `season` is the END year, `player_id` the stats.ncaa.org player id (null where the chart names no shooter; the shot still counts for the team and league), `team_id` the ESPN team id, `team_name` the NCAA team name and `id_source` `ncaa`. No EPA.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season as its END year (2026 = 2025-26). |
| `metric` | String | Always "fg_pct_by_shot_distance". |
| `player_id` | String | stats.ncaa.org player id of the shooter as text. The NCAA files a new id every season; null where the chart names no shooter. |
| `player_name` | String | Shooter's name as the shot chart carries it; null when it names nobody. |
| `team_id` | String | ESPN team id of the shooting team, as text. |
| `team_name` | String | NCAA name of the shooting team. |
| `down` | Int64 | Not used for shots; always null. |
| `x` | Float64 | Shot distance in feet, from the shot chart. |
| `success` | Boolean | Whether the shot was made. |
| `epa` | Float64 | Not used for shots; always null. |
| `id_source` | String | Always "ncaa": the source of player_id. team_id is ESPN's. |

**Raises**

| Exception | Description |
|---|---|
| `TypeError` | An id column is float. |
| `ValueError` | `league` is not `"mbb"` or `"wbb"`. |

**Example**

```python
import polars as pl
from sportsdataverse.wbb import load_ncaa_wbb_shots
from sportsdataverse.analytics.metric_curves import college_shot_attempts, metric_curves

curves = metric_curves(college_shot_attempts(load_ncaa_wbb_shots([2026]), "wbb"), "wbb")

# Pipeline next step (one line)

curves.filter(pl.col("entity_type") == "league").select("x_lo", "attempts", "rate")
```

### college_shot_events {#college_shot_events}

`college_shot_events(shots: 'pl.DataFrame', schedule: 'pl.DataFrame') -> 'pl.DataFrame'`

Field-goal-attempt events from released ESPN men's / women's college shots.

The college twin of `shot_events`: every attempt is an `fga` event (metric `fg_pct`) and a
three-point attempt is also an `fg3a` event (metric `fg3_pct`); `value` is 1.0 for a make, 0.0
for a miss. ESPN is the source because its athlete ids follow a player across seasons and schools;
the stats.ncaa.org ids change every season.

Counted: regular-season and postseason games (ESPN season types 2 and 3), shooters with an id who
play for a Division I team that season
(`sportsdataverse.mbb.mbb_college_season.college_teams`). A three is a play worth 3 points or typed
as one, since ESPN left the value 0 on misses before 2014. Games ESPN logged twice, mostly in 2014-15, are
counted once. `seq` is the release's row order, which is the play order.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `shots` | `DataFrame` |  | `load_{mbb,wbb}_shots` rows, any number of seasons (project to `COLLEGE_SHOT_COLUMNS`). |
| `schedule` | `DataFrame` |  | `load_{mbb,wbb}_schedule` rows covering every game in `shots`. |

**Returns**

one row per attempt x unit, `EVENT_SCHEMA`. `season` is the END year, `entity_id` the ESPN athlete id and `entity_name` ESPN's name, which it leaves null on about a quarter of women's shots from 2004 to 2013.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season as its END year (2026 = 2025-26). |
| `entity_type` | String | Always "player". |
| `entity_id` | String | ESPN athlete id of the shooter as text; it follows the player across seasons and schools. |
| `entity_name` | String | Shooter's name; ESPN leaves it null on about a quarter of women's shots from 2004 to 2013. |
| `team_id` | String | ESPN team id of the shooter's team for this attempt, as text. |
| `window_unit` | String | Event unit: "fga" for every field-goal attempt, "fg3a" for a three-point attempt, which appears under both. |
| `metric` | String | Rate the event feeds: "fg_pct" for "fga" rows, "fg3_pct" for "fg3a" rows. |
| `game_id` | String | ESPN game id as text; regular-season and postseason games only. |
| `event_date` | Date | Date of the game, from the schedule. |
| `seq` | Int64 | Zero-based order of the shot within its game, in the release's row order (the play order). |
| `value` | Float64 | 1.0 for a make, 0.0 for a miss. |

**Raises**

| Exception | Description |
|---|---|
| `TypeError` | `athlete_id_1` or `team_id` is float. |
| `ValueError` | A shot's game is not in `schedule`, or `schedule` repeats a `game_id`. |

**Example**

```python
from sportsdataverse.mbb import load_mbb_schedule, load_mbb_shots
from sportsdataverse.analytics.rolling_windows import college_shot_events, rolling_windows

ev = college_shot_events(load_mbb_shots([2025, 2026]), load_mbb_schedule([2025, 2026]))
rw = rolling_windows(ev, 2026)

# Pipeline next step (one line)

rw.filter((pl.col("window_unit") == "fg3a") & pl.col("qualified")).sort("delta_prev_rank")
```

### defense_vs_position {#defense_vs_position}

`defense_vs_position(pbp: 'pl.DataFrame', rosters: 'pl.DataFrame', league: 'str') -> 'pl.DataFrame'`

EPA/play, success and explosive rate each defense allowed to QBs, RBs, WRs and TEs.

Population: plays from scrimmage on a numbered down (1-4) with an EPA, in the
regular season or postseason -- CFB `EPA_scrimmage` not null and `seasonType`
2/3 (the `sportsdataverse.analytics.rolling_windows` population), NFL `play_type`
pass/run and `season_type` REG/POST. Filter season types first to narrow it.

A dropback (`pass`: attempts and sacks, plus NFL scrambles) is the QB's; a
carry (`rush`) goes to the rusher's roster group and a target to the
receiver's, so one completion counts for QB and for its receiver's group. The
roster is matched on `(season, player id)`: CFB `athlete_id` with
`position_abbreviation` (or `position` when that is the abbreviation, the
older shape), NFL `gsis_id` with `position`. A carrier or receiver with no
roster row, an `other` position or two different groups that season counts
in no group, and so does a target with no receiver id. CFB roster positions
are usable from 2014; the 2004-2013 releases list nearly every player as
unknown (`-`), so those seasons get QB dropbacks and little else.

Rates: `success` is EPA > 0; `explosive` is a dropback with EPA >= 2.4 or
a carry with EPA >= 1.8 (cfb_pbp's `EPA_explosive`). `sack_rate_allowed`
is sacks per dropback, `rush_yards_per_carry_allowed` the carries' rushing
yards (CFB `yds_rushed`, `statYardage` where it is null), `yards_per_target_allowed` receiving yards per target (0 on an
incompletion or interception). Extras are null on groups whose plays do not
make them real. `games` counts the games with at least one of the cell's
plays, and `qualified` is `games >= MIN_GAMES`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `pl.DataFrame` |  | released plays, any number of seasons -- CFB `load_cfb_pbp` or NFL `load_nfl_model_pbp` (project to `PBP_COLUMNS[league]`). |
| `rosters` | `pl.DataFrame` |  | the same seasons' rosters -- CFB `load_cfb_rosters` (`season`, `athlete_id`, `position_abbreviation` / `position`), NFL `load_nfl_rosters` (`season`, `gsis_id`, `position`). |
| `league` | `str` |  | `"cfb"` or `"nfl"`. |

**Returns**

one row per `(season, team_id, position_group)` the defense faced, `OUTPUT_SCHEMA`, sorted by those keys. `team_id` is the defense's ESPN team id as text (CFB `def_pos_team_id`) or its nflverse abbreviation (NFL `defteam`). Empty pbp gives an empty frame with the schema.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season of the plays, keyed as the source pbp keys it (CFB and NFL starting year). |
| `team_id` | String | The DEFENSE, as text: its ESPN team id (CFB def_pos_team_id) or its nflverse abbreviation (NFL defteam). |
| `position_group` | String | Group of the offensive player the plays went to: QB (every dropback, plus carries and targets of roster QBs), RB (roster RB or FB), WR or TE, from the season roster position. |
| `plays` | Int64 | Plays in the cell, each counted once per group; a completion counts for QB and for its receiver's group. |
| `games` | Int64 | Games with at least one of the cell's plays; the qualified floor counts these. |
| `epa_per_play_allowed` | Float64 | Mean offensive EPA of the cell's plays (higher is worse for the defense). |
| `success_rate_allowed` | Float64 | Share of the cell's plays with EPA > 0. |
| `explosive_rate_allowed` | Float64 | Share of the cell's plays that were explosive (a dropback with EPA >= 2.4 or a carry with EPA >= 1.8, as cfb_pbp's EPA_explosive). |
| `dropbacks` | Int64 | QB rows only, null for other groups; dropbacks faced (pass attempts and sacks, plus NFL scrambles). |
| `sack_rate_allowed` | Float64 | QB rows only, null for other groups; sacks per dropback. |
| `carries` | Int64 | RB rows only, null for other groups; carries by roster RBs and FBs. |
| `rush_yards_per_carry_allowed` | Float64 | RB rows only, null for other groups; rushing yards per carry (CFB yds_rushed, statYardage where ESPN left it null). |
| `targets` | Int64 | WR and TE rows only, null for other groups; targets to the group's players that name a receiver. |
| `yards_per_target_allowed` | Float64 | WR and TE rows only, null for other groups; receiving yards per target, 0 on an incompletion or interception. ESPN CFB names no receiver on most incompletions and every interception, so CFB targets are mostly completions and run high. |
| `qualified` | Boolean | True when games >= 3 (MIN_GAMES), the floor below which the producer gives no percentile. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | `league` is not `"cfb"` or `"nfl"`, or a non-empty `pbp` has no `seasonType` (CFB) / `season_type` (NFL) column. |
| `TypeError` | A team, game or player id column (pbp or roster) is float. |

**Example**

```python
import polars as pl
from sportsdataverse.cfb import load_cfb_pbp, load_cfb_rosters
from sportsdataverse.analytics.defense_vs_position import PBP_COLUMNS, defense_vs_position

pbp = load_cfb_pbp(2024).select(PBP_COLUMNS["cfb"])
dvp = defense_vs_position(pbp, load_cfb_rosters(2024), "cfb")

# The NFL twin (gsis ids, nflverse team abbreviations)

from sportsdataverse.nfl import load_nfl_model_pbp, load_nfl_rosters

pbp = load_nfl_model_pbp([2024]).select(PBP_COLUMNS["nfl"])
dvp_nfl = defense_vs_position(pbp, load_nfl_rosters([2024]), "nfl")

# Pipeline next step (one line)

dvp.filter((pl.col("position_group") == "TE") & (pl.col("qualified") == True)).sort("epa_per_play_allowed")
```

### espn_fantasy_season {#espn_fantasy_season}

`espn_fantasy_season(game: 'str', season: 'int', league_id: 'int', **kwargs: 'Any') -> 'FantasySeason'`

Fetch a public ESPN fantasy league's regular season (one request).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `game` | `str` |  | `ffl` (football), `fba` (men's basketball), `flb` (baseball), `fhl` (hockey) or `wfba` (women's basketball). |
| `season` | `int` |  | ESPN's season id: the start year for `ffl` (2026 = the fall 2026 season), the end year for `fba` and `fhl` (2026-27 = 2027). |
| `league_id` | `int` |  | Public league id, the `leagueId` in the league page's URL. |

**Returns**

The league's regular season.

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | The league does not play head-to-head for points, or `game` is unknown. |
| `NoDataError` | No such league, or it has no schedule yet. |
| `AssetFetchError` | The fetch failed, or the league is private (HTTP 401). |

**Example**

```python
from sportsdataverse.analytics.fantasy_luck import espn_fantasy_season, fantasy_luck

league = espn_fantasy_season("ffl", 2026, 557722070)
fantasy_luck(league)
```

### fantasy_luck {#fantasy_luck}

`fantasy_luck(league: 'FantasySeason', *, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Expected wins and luck for every team in a head-to-head points league.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `league` | `FantasySeason` |  | A league from `espn_fantasy_season` or `sleeper_fantasy_season`. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per team, luckiest first.

| col_name | type | description |
|---|---|---|
| `team_id` | Int64 | The team's id within this league. |
| `team_name` | String | The team's name in the league. |
| `games` | Int64 | Finished regular-season matchups. |
| `wins` | Int64 | Head-to-head wins. |
| `losses` | Int64 | Head-to-head losses. |
| `ties` | Int64 | Head-to-head ties. |
| `median_wins` | Int64 | Weeks above the league's median score; null unless the league plays the median. |
| `median_losses` | Int64 | Weeks below the league's median score; null unless the league plays the median. |
| `median_ties` | Int64 | Weeks level with the league's median score; null unless the league plays the median. |
| `points_for` | Float64 | Points scored in finished weeks. |
| `points_against` | Float64 | Points opponents scored in finished weeks. |
| `expected_wins` | Float64 | Sum over weeks of the share of other teams outscored. |
| `luck` | Float64 | Head-to-head wins, a tie as half, minus expected wins. |

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | No regular-season week is final yet. |

**Example**

```python
from sportsdataverse.analytics.fantasy_luck import espn_fantasy_season, fantasy_luck

luck = fantasy_luck(espn_fantasy_season("ffl", 2026, 557722070))
luck.select("team_name", "wins", "expected_wins", "luck")
```

### fantasy_playoff_odds {#fantasy_playoff_odds}

`fantasy_playoff_odds(league: 'FantasySeason', *, n_sims: 'int' = 10000, seed: 'int | None' = None, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Playoff odds for every team, by playing out the rest of the regular season `n_sims` times.

See the module notes for the scoring model. After the last regular-season week the odds are 0 or 1.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `league` | `FantasySeason` |  | A league from `espn_fantasy_season` or `sleeper_fantasy_season`. |
| `n_sims` | `int` | `10000` | Seasons to simulate. At 10,000 an odds figure is good to about one percentage point. |
| `seed` | `int \| None` | `None` | Random seed; the same seed gives the same table. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per team, best odds first.

| col_name | type | description |
|---|---|---|
| `team_id` | Int64 | The team's id within this league. |
| `team_name` | String | The team's name in the league. |
| `wins` | Float64 | Wins so far, a tie as half, median games included where the league plays them. |
| `games_left` | Int64 | Regular-season matchups still to finish. |
| `projected_points` | Float64 | Points the model expects in one week. |
| `projected_wins` | Float64 | Average wins at the end of the regular season. |
| `playoff_odds` | Float64 | Share of simulated seasons in the playoffs. |
| `top_seed_odds` | Float64 | Share of simulated seasons finishing first. |
| `average_seed` | Float64 | Average finishing place in the regular season. |

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | No regular-season week is final yet. |
| `ValueError` | `n_sims` is below 1, a team has fewer than two finished weeks, the league has no playoffs set, it has divisions (their winners jump the order), or it breaks ties by a rule other than head-to-head record or total points. |

**Example**

```python
from sportsdataverse.analytics.fantasy_luck import espn_fantasy_season, fantasy_playoff_odds

league = espn_fantasy_season("fba", 2027, 1535462463)
fantasy_playoff_odds(league, seed=1).select("team_name", "playoff_odds", "average_seed")
```

### football_attempts {#football_attempts}

`football_attempts(pbp: 'pl.DataFrame') -> 'pl.DataFrame'`

Field-goal, air-yards, fourth-down and down-x-distance attempts from released `espn_{cfb,nfl}_pbp`.

Populations (regular season + postseason):

* `fg_pct_by_distance`: `fg_attempt` with a `yds_fg`; success = `fg_made`;
  player = the kicker.
* `cmp_pct_by_air_yards` / `epa_by_air_yards`: `pass_attempt` with
  `air_yards`; success = `completion` / `EPA_success`; player = the passer.
  CFB carries air yards from 2025 only (41% of attempts), so earlier seasons
  yield no rows.
* `fourth_conv_by_ytg`: fourth-down rushes and passes that stood (no nullifying
  penalty); success = a first down or the offense's own touchdown -- the
  `usage_box._standing_scrimmage` semantics. No player rows.
* `success_by_down_distance`: every standing scrimmage play on downs 1-4 with
  a distance; success = `EPA_success`; `down` is the second axis. No player
  rows. Distance follows `_standing_scrimmage` (clipped to 1-25, so ESPN's rare
  `distance == 0` lands in the 1-yard bucket).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | released pbp plays, any number of seasons (project to `FOOTBALL_ATTEMPT_COLUMNS`). |

**Returns**

one row per attempt x metric, `ATTEMPT_SCHEMA`; ids are text.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season of the play or shot, keyed as the source asset keys it. |
| `metric` | String | Curve the attempt feeds (a key of metric_curves.BUCKET_EDGES). |
| `player_id` | String | ESPN athlete id (text) of the kicker or passer credited with the attempt; null for fourth-down and down x distance plays. |
| `player_name` | String | Name of the credited player as the source carries it; null when no player is credited. |
| `team_id` | String | ESPN id (text) of the team on offense, from pos_team_id. |
| `team_name` | String | Offense's team label from the released pbp (pos_team). |
| `down` | Int64 | Down of the play (1-4) for success_by_down_distance; null for every other metric. |
| `x` | Float64 | Position on the metric's axis in yards: yds_fg, air_yards or the standing-scrimmage distance to go. |
| `success` | Boolean | Whether the attempt succeeded: a make, a completion, an EPA success, a fourth-down conversion or a made shot. |
| `epa` | Float64 | EPA of the play from the released pbp. |
| `id_source` | String | Always "espn": the ids are ESPN athlete and team ids. |

**Raises**

| Exception | Description |
|---|---|
| `TypeError` | An id column is float (it would stringify as `"123.0"`). |

**Example**

```python
import polars as pl
from sportsdataverse.cfb import load_cfb_pbp
from sportsdataverse.analytics.metric_curves import FOOTBALL_ATTEMPT_COLUMNS, football_attempts

pbp = load_cfb_pbp(2024).select(FOOTBALL_ATTEMPT_COLUMNS)
att = football_attempts(pbp)
att.filter(pl.col("metric") == "fg_pct_by_distance").head()

# Pipeline next step (one line)

att.group_by("metric").agg(pl.len(), pl.col("success").mean())
```

### football_chain_steps {#football_chain_steps}

`football_chain_steps(pbp: 'pl.DataFrame', league: 'str', nodes: 'str' = 'zone', *, teams: 'bool' = False) -> 'pl.DataFrame'`

Drive steps for the NFL or college football from the ESPN releases.

Kickoffs, snaps with no down, distance or spot and (in college) overtime drives are not on the chain; their points
come back as rows with a null `unit`. A play logged out of order goes back to its own
drive, before the play that ended it; penalties and repeats logged after the end are left out.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | rows of the `espn_nfl_pbp` or `espn_cfb_pbp` release with `FOOTBALL_COLUMNS[league]`. `load_cfb_pbp` reads the college one. `load_nfl_pbp` does not read the NFL one: its rows are nflverse's. Early college files have no `two_point_conv_result`; leave it out for those. |
| `league` | `str` |  | `"nfl"` or `"cfb"`. |
| `nodes` | `str` | `'zone'` | what a state knows. `"zone"` is down and field zone (red zone, midfield, own end); `"distance"` is down and distance (short 1-3, medium 4-7, long 8+), too coarse to simulate from; `"distance_zone"` is down, distance and zone. `"yards_to_endzone"` is down and ten-yard band to the end zone (42 states); `"distance_yards_to_endzone"` adds distance (about 115 states). |
| `teams` | `bool` | `False` | add `offense` and `defense` (ESPN team ids), which `chain_adjusted_splits` needs. `defense` is the game's other offense, and null in a game without exactly two. |

**Returns**

`STEP_SCHEMA` plus `how_started`, `where_started`, `score_state` and `distance_at_snap` (which changes from step to step), then the two teams if asked for.

| col_name | type | description |
|---|---|---|
| `game_id` | String | Game the row belongs to, as text. |
| `unit` | Int64 | Number of the drive, counted from 0 over the whole frame. Null on a row that holds points scored off the chain. |
| `step` | Int64 | Place of the step in the drive, counted from 0. |
| `node` | String | State of the drive before the step. |
| `edge` | String | What happens on the step; on a row off the chain, why the points are there. |
| `next_node` | String | State after the step, or END: and the ending. |
| `points` | Float64 | Points the offense gains on the step. |
| `points_against` | Float64 | Points the other team scores on the step. |
| `how_started` | String | What gave the offense the ball: a kickoff, a punt, a takeaway or other. |
| `where_started` | String | Field position at the first snap: Own 1 to 20, Own 21 to 40 or Past the own 40. |
| `score_state` | String | Score at the first snap, for the offense: Trailing by 9+, One-score game or Leading by 9+. |
| `distance_at_snap` | String | Yards to go at this snap: 1 to 3, 4 to 7, or 8 or more. It changes from step to step. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `league` or `nodes` is not one of those listed. |

**Example**

```python
import polars as pl
from sportsdataverse.analytics.chain_maps import FOOTBALL_COLUMNS, football_chain_steps
url = (
    "https://github.com/sportsdataverse/sportsdataverse-data/releases/download/"
    "espn_nfl_pbp/play_by_play_2025.parquet"
)
pbp = pl.read_parquet(url, columns=list(FOOTBALL_COLUMNS["nfl"]), use_pyarrow=True)
steps = football_chain_steps(pbp, "nfl")
```

### football_events {#football_events}

`football_events(pbp: 'pl.DataFrame', game_dates: 'pl.DataFrame') -> 'pl.DataFrame'`

Dropback / target / carry / team-play events from released `espn_{cfb,nfl}_pbp` plays.

Population: plays from scrimmage on a numbered down (`EPA_scrimmage` not null,
`down` 1-4) in the regular season or postseason -- the population sdv-db's
player routes aggregate. `pass` includes sacks (a sack is a dropback); CFB has no
scramble flag, so a scramble is a carry.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | released pbp plays, any number of seasons (project to `FOOTBALL_PBP_COLUMNS`). |
| `game_dates` | `DataFrame` |  | `game_id` (int) and `game_date` (date) for every game in `pbp`. |

**Returns**

one row per event x metric (`epa`, `success_rate`), `EVENT_SCHEMA`.

No returns table is published for this function: no capture: its game_dates input needs game_id with game_date, and no package function returns that pair (load_cfb_schedule carries start_date).

**Raises**

| Exception | Description |
|---|---|
| `TypeError` | An id column is float. |
| `ValueError` | A play's game has no `game_date`, or `game_dates` has a duplicate `game_id`. |

**Example**

```python
import polars as pl
from sportsdataverse.cfb import load_cfb_pbp, load_cfb_schedule
from sportsdataverse.analytics.rolling_windows import FOOTBALL_PBP_COLUMNS, football_events

pbp = load_cfb_pbp(2024).select(FOOTBALL_PBP_COLUMNS)
sched = load_cfb_schedule(2024)
game_dates = sched.select(
    pl.col("game_id").cast(pl.Int64),
    game_date=pl.col("start_date")
    .str.to_datetime(time_zone="UTC")
    .dt.convert_time_zone("America/New_York")
    .dt.date(),
)
ev = football_events(pbp, game_dates)
ev.filter(pl.col("window_unit") == "dropback").head()

# Pipeline next step (one line)

ev.group_by("entity_id", "season").agg(pl.col("value").mean())
```

### metric_curves {#metric_curves}

`metric_curves(attempts: 'pl.DataFrame', league: 'str') -> 'pl.DataFrame'`

League, team and player rate curves from an `ATTEMPT_SCHEMA` frame.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `attempts` | `DataFrame` |  | one row per attempt x metric (from an adapter), any number of seasons. |
| `league` | `str` |  | `"cfb"`, `"nfl"`, `"nba"`, `"wnba"`, `"mbb"` or `"wbb"`. The curves are league-agnostic; `league` only supplies the default `id_source` (`ID_SOURCE`) when the attempts frame carries no `id_source` column. An adapter's column wins, so the ESPN adapter on NFL pbp keeps `espn` whatever `league` says. |

**Returns**

one row per (season, entity, metric, down, bucket), `OUTPUT_SCHEMA`: * `entity_type` `league` (`entity_id` null), `team` and `player` (only attempts credited to a player; `team_id` is the team of most of them). * `x_lo` / `x_hi`: the attempt's bucket, inclusive / exclusive. * `attempts`, `successes`, `rate = successes / attempts` (exact), `epa_per_att` (mean EPA of the attempts that have one, else null). * `down`: only set for `success_by_down_distance`. A bucket with no attempt has no row.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season the curve covers, keyed as the source asset keys it (CFB/NFL starting year, nba_stats ENDING year, WNBA calendar year). |
| `entity_type` | String | Aggregation level of the row: "league" (every attempt), "team" or "player". |
| `entity_id` | String | Text id of the entity the row describes, per entity_type: team rows carry the source's team id (ESPN pos_team_id, nflfastR posteam, stats.nba team_id) and player rows the source's player id (ESPN athlete id, nflfastR gsis id until the NFL producer re-keys it to ESPN, stats.nba person_id); null on league rows. |
| `entity_name` | String | Display name of the player or team as the source pbp/shots carry it; null on league rows. |
| `team_id` | String | On player rows, the team of most of the player's attempts that season (text id); null on league and team rows. |
| `id_source` | String | Id system of the row's ids, stamped by the adapter that built the attempts (espn, gsis, nba_stats or wnba_stats); the league argument only supplies the default when the attempts frame carries no id_source column. |
| `metric` | String | Curve name: fg_pct_by_distance, cmp_pct_by_air_yards, epa_by_air_yards, fourth_conv_by_ytg, success_by_down_distance or fg_pct_by_shot_distance. |
| `down` | Int64 | Down (1-4), the second axis of success_by_down_distance; null for every other metric. |
| `x_lo` | Float64 | Inclusive lower edge of the bucket on the metric's axis, in yards (kick distance, air yards, yards to go) or feet (shot distance); the edges are fixed per metric in metric_curves.BUCKET_EDGES. |
| `x_hi` | Float64 | Exclusive upper edge of the bucket on the same axis as x_lo; an attempt at exactly x_hi belongs to the next bucket up. |
| `attempts` | Int64 | Attempts in the bucket (field goals, pass attempts, fourth-down plays, scrimmage plays or shots); always positive, since an empty bucket has no row. |
| `successes` | Int64 | Successful attempts in the bucket: makes, completions, EPA successes (EPA > 0), fourth-down conversions or made shots. |
| `rate` | Float64 | successes divided by attempts, computed exactly (no smoothing). |
| `epa_per_att` | Float64 | Mean EPA of the bucket's attempts that carry an EPA; null for shots and for kicks without EPA. |

**Raises**

| Exception | Description |
|---|---|
| `TypeError` | `player_id` / `team_id` is float. |
| `ValueError` | Unknown `league`, a `metric` with no bucket edges, or an attempts frame that mixes id namespaces (more than one `id_source`). |

**Example**

```python
import polars as pl
from sportsdataverse.cfb import load_cfb_pbp
from sportsdataverse.analytics.metric_curves import FOOTBALL_ATTEMPT_COLUMNS, football_attempts, metric_curves

pbp = load_cfb_pbp(2024).select(FOOTBALL_ATTEMPT_COLUMNS)
curves = metric_curves(football_attempts(pbp), "cfb")
curves.filter((pl.col("metric") == "fg_pct_by_distance") & (pl.col("entity_type") == "league"))

# Pipeline next step (one line)

curves.filter((pl.col("entity_type") == "player") & (pl.col("attempts") >= 10)).sort("rate", descending=True)
```

### mlb_count_chain_steps {#mlb_count_chain_steps}

`mlb_count_chain_steps(pbp: 'pl.DataFrame', pitches: 'pl.DataFrame') -> 'pl.DataFrame'`

Plate-appearance steps for MLB: the count, pitch by pitch, then the ball in play.

Points are run values: the runs that score plus the change in run expectancy, with run expectancy taken from the
half-innings in `pbp` itself. Pass at least a season, or those expectancies are noise. A plate appearance with no
pitches, or whose pitches do not reach the logged result, is left out, and so is one whose pitches
`is_placeholder` marks: some 1988-1999 games have pitches that look made up in MLB's own feed. The run
expectancies still use every plate appearance.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | `load_mlb_pbp` rows. Keep regular-season games (`game_type == "R"`). |
| `pitches` | `DataFrame` |  | the same games' `load_mlb_pitches` rows. `is_placeholder` is read when the frame has it. |

**Returns**

`STEP_SCHEMA` plus `outs` and `runners`.

| col_name | type | description |
|---|---|---|
| `game_id` | String | Game the row belongs to, as text. |
| `unit` | Int64 | Number of the plate appearance, counted from 0 over the whole frame. |
| `step` | Int64 | Place of the step in the plate appearance, counted from 0. |
| `node` | String | State of the plate appearance before the step. |
| `edge` | String | What happens on the step. |
| `next_node` | String | State after the step, or END: and the ending. |
| `points` | Float64 | Run value the batting team gains on the step. |
| `points_against` | Float64 | Runs the other team scores on the step; always 0 here. |
| `outs` | String | Outs when the plate appearance starts. |
| `runners` | String | Runners when the plate appearance starts: Bases empty, Runner on 1st only or Runner in scoring position. |

**Example**

```python
import polars as pl
from sportsdataverse.analytics.chain_maps import mlb_count_chain_steps
from sportsdataverse.mlb import load_mlb_pbp, load_mlb_pitches
pbp = load_mlb_pbp([2026]).filter(pl.col("game_type") == "R")
steps = mlb_count_chain_steps(pbp, load_mlb_pitches([2026]))
```

### mlb_inning_chain_steps {#mlb_inning_chain_steps}

`mlb_inning_chain_steps(pbp: 'pl.DataFrame') -> 'pl.DataFrame'`

Half-inning steps for MLB: 24 base-out states, one step per plate appearance, points are runs.

The bottom of the 9th and later, and halves that never reach three outs, are not on the chain (they can end
early); their runs come back as rows with a null `unit`. `value_chain` on the result is the same run
expectancy as `sportsdataverse.mlb.mlb_markov_run_expectancy`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | `load_mlb_pbp` rows. Keep regular-season games (`game_type == "R"`). |

**Returns**

`STEP_SCHEMA` plus `innings`.

| col_name | type | description |
|---|---|---|
| `game_id` | String | Game the row belongs to, as text. |
| `unit` | Int64 | Number of the half-inning, counted from 0 over the whole frame. Null on a row that holds points scored off the chain. |
| `step` | Int64 | Place of the step in the half-inning, counted from 0. |
| `node` | String | State of the half-inning before the step. |
| `edge` | String | What happens on the step; on a row off the chain, why the points are there. |
| `next_node` | String | State after the step, or END: and the ending. |
| `points` | Float64 | Runs the batting team gains on the step. |
| `points_against` | Float64 | Runs the other team scores on the step; always 0 here. |
| `innings` | String | Innings 1 to 3, Innings 4 to 6 or Inning 7 on. |

**Example**

```python
import polars as pl
from sportsdataverse.analytics.chain_maps import mlb_inning_chain_steps
from sportsdataverse.mlb import load_mlb_pbp
steps = mlb_inning_chain_steps(load_mlb_pbp([2026]).filter(pl.col("game_type") == "R"))
```

### nba_chain_steps {#nba_chain_steps}

`nba_chain_steps(pbp: 'pl.DataFrame', possessions: 'pl.DataFrame') -> 'pl.DataFrame'`

Possession steps for the NBA or WNBA from the stats.nba.com / stats.wnba.com releases.

Possessions are the ones `nba_possessions` counts (`count_as_possession`). Technical free throws shot by the
team without the ball come back as rows with a null `unit`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | `load_nba_stats_pbp` or `load_wnba_stats_pbp` rows. Keep one season type: playoff and preseason possessions are different games. |
| `possessions` | `DataFrame` |  | the same games' `load_nba_stats_possessions` or `load_wnba_stats_possessions` rows. |

**Returns**

`STEP_SCHEMA` plus `how_started`, `score_state` and `late_and_close`.

| col_name | type | description |
|---|---|---|
| `game_id` | String | Game the row belongs to, as text. |
| `unit` | Int64 | Number of the possession, counted from 0 over the whole frame. Null on a row that holds points scored off the chain. |
| `step` | Int64 | Place of the step in the possession, counted from 0. |
| `node` | String | State of the possession before the step. |
| `edge` | String | What happens on the step; on a row off the chain, why the points are there. |
| `next_node` | String | State after the step, or END: and the ending. |
| `points` | Float64 | Points the offense gains on the step. |
| `points_against` | Float64 | Points the other team scores on the step; always 0 here. |
| `how_started` | String | How the possession before it ended: after a make, a defensive rebound, a live turnover or a dead ball. |
| `score_state` | String | Score when the possession starts, for the offense: Trailing by 10+, Within 9 or Leading by 10+. |
| `late_and_close` | String | Whether it starts in the last 5 minutes of the final period or later, within 5 points. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If the two frames share no `game_id`. |

**Example**

```python
import polars as pl
from sportsdataverse.analytics.chain_maps import nba_chain_steps
from sportsdataverse.nba import load_nba_stats_pbp, load_nba_stats_possessions
regular = pl.col("game_id").str.starts_with("002")
pbp, poss = load_nba_stats_pbp([2026]), load_nba_stats_possessions([2026])
steps = nba_chain_steps(pbp.filter(regular), poss.filter(regular))
```

### ncaa_basketball_chain_steps {#ncaa_basketball_chain_steps}

`ncaa_basketball_chain_steps(pbp: 'pl.DataFrame', league: 'str') -> 'pl.DataFrame'`

Possession steps for men's or women's college basketball from the stats.ncaa.org releases.

The feed does not mark technical free throws, so those shot by the team with the ball look like ordinary trips.
Most seasons before 2019-20 do not number free throws, so shots by one team at one clock reading are counted as one
trip. The 2009-10 file has no usable event types.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | `load_ncaa_mbb_pbp` or `load_ncaa_wbb_pbp` rows, in file order. |
| `league` | `str` |  | `"mbb"` or `"wbb"`. Women shot one-and-ones only while they played halves, through 2014-15. |

**Returns**

`STEP_SCHEMA` plus `how_started`, `score_state` and `late_and_close`.

| col_name | type | description |
|---|---|---|
| `game_id` | String | Game the row belongs to, as text. |
| `unit` | Int64 | Number of the possession, counted from 0 over the whole frame. Null on a row that holds points scored off the chain. |
| `step` | Int64 | Place of the step in the possession, counted from 0. |
| `node` | String | State of the possession before the step. |
| `edge` | String | What happens on the step; on a row off the chain, why the points are there. |
| `next_node` | String | State after the step, or END: and the ending. |
| `points` | Float64 | Points the offense gains on the step. |
| `points_against` | Float64 | Points the other team scores on the step; always 0 here. |
| `how_started` | String | How the possession before it ended: after a make, a defensive rebound, a live turnover or a dead ball. |
| `score_state` | String | Score when the possession starts, for the offense: Trailing by 10+, Within 9 or Leading by 10+. |
| `late_and_close` | String | Whether it starts in the last 5 minutes of the final period or later, within 5 points. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `league` is not one of the two. |

**Example**

```python
from sportsdataverse.analytics.chain_maps import ncaa_basketball_chain_steps
from sportsdataverse.mbb import load_ncaa_mbb_pbp
steps = ncaa_basketball_chain_steps(load_ncaa_mbb_pbp([2026]), "mbb")
```

### nflfastr_attempts {#nflfastr_attempts}

`nflfastr_attempts(pbp: 'pl.DataFrame') -> 'pl.DataFrame'`

The same attempts from `nfl_model_pbp` (the nflfastR shape), which carries air yards.

Populations (`REG` + `POST`):

* `fg_pct_by_distance`: `field_goal_attempt` with a `kick_distance`; success =
  `field_goal_result == "made"`; player = the kicker.
* `cmp_pct_by_air_yards` / `epa_by_air_yards`: `pass_attempt == 1 & sack == 0`
  with `air_yards`; success = `complete_pass` / `epa > 0` (nflfastR's success);
  player = the passer.
* `fourth_conv_by_ytg`: fourth-down `play_type` `pass` / `run` (a nullified
  play is `no_play`); success = a rushing or passing first down or the
  offense's own touchdown. No player rows.
* `success_by_down_distance`: every `pass` / `run` play on downs 1-4 with a
  `ydstogo`; success = `epa > 0`. No player rows.

Player ids are nflfastR gsis ids; the producer re-keys them to ESPN through the
players master and keeps `gsis_id` beside `entity_id`. Teams are nflfastR
abbreviations.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | `load_nfl_model_pbp` plays, any number of seasons (project to `NFLFASTR_ATTEMPT_COLUMNS`). |

**Returns**

one row per attempt x metric, `ATTEMPT_SCHEMA`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season of the play or shot, keyed as the source asset keys it. |
| `metric` | String | Curve the attempt feeds (a key of metric_curves.BUCKET_EDGES). |
| `player_id` | String | nflfastR gsis id (text) of the kicker or passer credited with the attempt; null for fourth-down and down x distance plays. |
| `player_name` | String | Name of the credited player as the source carries it; null when no player is credited. |
| `team_id` | String | nflfastR abbreviation of the team on offense (posteam). |
| `team_name` | String | nflfastR abbreviation of the team on offense (posteam), repeated as the label. |
| `down` | Int64 | Down of the play (1-4) for success_by_down_distance; null for every other metric. |
| `x` | Float64 | Position on the metric's axis in yards: kick_distance, air_yards or ydstogo. |
| `success` | Boolean | Whether the attempt succeeded: a make, a completion, an EPA success, a fourth-down conversion or a made shot. |
| `epa` | Float64 | EPA of the play from nfl_model_pbp. |
| `id_source` | String | Always "gsis": player ids are nflfastR gsis ids and teams are nflfastR abbreviations. |

**Raises**

| Exception | Description |
|---|---|
| `TypeError` | An id column is float. |

**Example**

```python
import polars as pl
from sportsdataverse.nfl import load_nfl_model_pbp
from sportsdataverse.analytics.metric_curves import NFLFASTR_ATTEMPT_COLUMNS, metric_curves, nflfastr_attempts

pbp = load_nfl_model_pbp([2024]).select(NFLFASTR_ATTEMPT_COLUMNS)
curves = metric_curves(nflfastr_attempts(pbp), "nfl")
curves.filter((pl.col("metric") == "cmp_pct_by_air_yards") & (pl.col("entity_type") == "league"))
```

### nhl_chain_steps {#nhl_chain_steps}

`nhl_chain_steps(pbp: 'pl.DataFrame', *, teammate_blocks: "Literal['legacy', 'shooter']" = 'shooter') -> 'pl.DataFrame'`

Steps between whistles for the NHL, seen from the team that won the faceoff.

Not a true possession: the feed has shots, hits, giveaways, takeaways and faceoffs, but no passes or zone entries.
A giveaway or takeaway counts as the other team winning the puck; a hit means the team taking it had the puck.
Shootouts are left out (a shootout win adds one goal to a final score and none here).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | `load_nhl_pbp_full` rows, in file order. Keep one season type and one attribution convention. |
| `teammate_blocks` | `Literal['legacy', 'shooter']` | `'shooter'` | `"shooter"` (the default) reads files that credit a teammate block to the shooter's team, as the NHL and the release files published from 2026-12-24 on do. Pass `"legacy"` for an older copy, which credits it to the opposing team. Both use `reason="teammate-blocked"`, so the reason alone cannot identify the convention. |

**Returns**

`STEP_SCHEMA` plus `skaters` and `score_state` at the draw. `points` are goals.

| col_name | type | description |
|---|---|---|
| `game_id` | String | Game the row belongs to, as text. |
| `unit` | Int64 | Number of the stretch between whistles, counted from 0 over the whole frame. Null on a row that holds points scored off the chain. |
| `step` | Int64 | Place of the step in the stretch between whistles, counted from 0. |
| `node` | String | State of the stretch between whistles before the step. |
| `edge` | String | What happens on the step; on a row off the chain, why the points are there. |
| `next_node` | String | State after the step, or END: and the ending. |
| `points` | Float64 | Goals the team that won the faceoff gains on the step. |
| `points_against` | Float64 | Goals the other team scores on the step. |
| `skaters` | String | Skaters at the faceoff, for the team that won it: 5 on 5, a power play for either side, or anything else. |
| `score_state` | String | Score at the faceoff, for the team that won it: Trailing, Tied or Leading. |

**Example**

```python
import polars as pl
from sportsdataverse.analytics.chain_maps import nhl_chain_steps
from sportsdataverse.nhl import load_nhl_pbp_full
pbp = load_nhl_pbp_full([2026])
steps = nhl_chain_steps(pbp.filter(pl.col("season_type") == "R"))
```

### rolling_windows {#rolling_windows}

`rolling_windows(events: 'pl.DataFrame', season: 'int', windows: 'dict[str, tuple[int, ...]] | None' = None) -> 'pl.DataFrame'`

Rolling-window form for every entity with an event in `season`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `events` | `DataFrame` |  | an `EVENT_SCHEMA` frame covering every season up to `season` (the career history the baselines read). |
| `season` | `int` |  | the season the rows describe; later seasons in `events` are ignored. |
| `windows` | `dict[str, tuple[int, ...]] \| None` | `None` | `{window_unit: (sizes...)}`; defaults to `WINDOWS`. |

**Returns**

one row per (entity, unit, metric, window size), `OUTPUT_SCHEMA`. Null / NaN event values are dropped before any window is computed. Columns: * `cur`: the mean of the entity's last `window_n` events through `season`. * `prev`: the mean of the `window_n` events immediately before `cur`'s window; null unless a full window of earlier history exists. * `season_start`: the mean of the `window_n` events immediately before season `season` started -- i.e. the entity's form entering the season, not counting any event actually played in `season`. * `career_baseline`: the mean of every event before `cur`'s window, including earlier events within `season` itself; null unless at least one full window of history precedes it. * `qualified`: `True` iff `n == window_n` -- the window is fully populated (not padded by a short career). Consumers building a "hottest" list should filter on this first. * `team_id` / `entity_name`: taken from the entity's single latest event through `season`, so a player who changed teams mid-season is labeled with their current team. * `delta_prev_rank`: 1 = biggest riser, ties share the lowest rank; null unless `qualified` and `prev` exists.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season the rolling-window rows describe; events from later seasons are ignored, while earlier seasons supply the history the baselines read. |
| `entity_type` | String | Kind of entity the alias record points at (e.g., "team", "player", "league"). |
| `entity_id` | String | Composite Yahoo id this editorial row was keyed under, surfaced from the collection map key (e.g., "ncaaf.g.202509200023" for a game, "ncaaf.t.29" for a team); always carried as Utf8. |
| `entity_name` | String | Display name of the entity, taken from its single latest event through the season. |
| `team_id` | String | Team id as text, taken from the entity's single latest event through the season. A player who changed teams mid-season carries their current team; in the football adapter this is the possessing team. |
| `metric` | String | Per-event measure being averaged (e.g., "epa" or "success_rate"). |
| `window_unit` | String | Kind of event the window counts (e.g., "dropback", "target", "carry"). Window sizes are measured in events of this unit. |
| `window_n` | Int64 | Window size: the number of the entity's events of this unit that each mean is meant to cover. |
| `cur` | Float64 | Mean metric value over the entity's last window_n events through the season. It covers fewer events when the entity's history is shorter; see n. |
| `prev` | Float64 | Mean metric value over the window_n events immediately before cur's window. Null unless a full window of earlier history exists. |
| `season_start` | Float64 | Mean metric value over the window_n events immediately before the season began, i.e. the entity's form entering the season. Null unless a full window of pre-season history exists. |
| `career_baseline` | Float64 | Mean metric value over every event before cur's window, including earlier events within the season itself. Null unless at least window_n such events exist. |
| `delta_prev` | Float64 | Change from the previous window: cur minus prev, rounded to 12 decimal places; null when prev is null. |
| `delta_season` | Float64 | Change from the entering-season form: cur minus season_start, rounded to 12 decimal places; null when season_start is null. |
| `delta_career` | Float64 | Change from the career baseline: cur minus career_baseline, rounded to 12 decimal places; null when career_baseline is null. |
| `delta_prev_rank` | Int64 | Rank of delta_prev in descending order within the row's ranking group (1 = biggest riser); ties share the lowest rank. Null unless the window is fully populated and prev exists. |
| `n` | Int64 | Number of events actually in cur's window; it is at most window_n. |
| `qualified` | Boolean | True when n equals window_n, meaning the current window is fully populated rather than shortened by a short history. |
| `last_event_date` | Date | Date of the entity's latest event of this unit through the season, taken from the entity's single latest event. |
| `as_of_date` | Date | Latest event date across all entities in the season, i.e. the date the whole table is current through. |

**Example**

```python
import polars as pl
from sportsdataverse.cfb import load_cfb_pbp, load_cfb_schedule
from sportsdataverse.analytics.rolling_windows import FOOTBALL_PBP_COLUMNS, football_events, rolling_windows

pbp = load_cfb_pbp(2024).select(FOOTBALL_PBP_COLUMNS)
sched = load_cfb_schedule(2024)
game_dates = sched.select(
    pl.col("game_id").cast(pl.Int64),
    game_date=pl.col("start_date")
    .str.to_datetime(time_zone="UTC")
    .dt.convert_time_zone("America/New_York")
    .dt.date(),
)
ev = football_events(pbp, game_dates)
rw = rolling_windows(ev, 2024)
rw.filter(pl.col("window_unit") == "dropback").head()

# Pipeline next step (one line)

rw.filter(pl.col("qualified") & (pl.col("delta_prev_rank") == 1)).select(
    "entity_name", "window_unit", "window_n"
)
```
