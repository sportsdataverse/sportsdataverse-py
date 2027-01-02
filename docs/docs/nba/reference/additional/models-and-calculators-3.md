---
title: "NBA — additional Python functions — Models and calculators: get_shrinkage–nba_draft"
sidebar_label: "Models and calculators: get_shrinkage–nba_draft"
sidebar_position: 17
description: "NBA — additional Python functions — Models and calculators: get_shrinkage–nba_draft — function reference in sdv-py, the SportsDataverse Python package."
---
# NBA — additional Python functions — Models and calculators: get_shrinkage–nba_draft

### get_shrinkage_k {#get_shrinkage_k}

`get_shrinkage_k(league_id: 'str') -> 'float'`

Shooter-talent shrinkage `k` for a league.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `league_id` | `str` |  | `"00"` NBA, `"10"` WNBA, `"20"` G-League. |

**Returns**

The pseudo-attempt shrinkage constant. `"00"` / `"20"` are fitted split-half (`tools/fit_nba_shot_shrinkage_k.py`); `"10"` is a seeded placeholder, not a fit.

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | Unknown `league_id`. |

**Example**

```python
from sportsdataverse.nba.nba_shot_value_constants import get_shrinkage_k
get_shrinkage_k("00")
```

### goaltending_rates {#goaltending_rates}

`goaltending_rates(plays: 'pl.DataFrame', games: 'pl.DataFrame') -> 'pl.DataFrame'`

Defensive and offensive goaltending calls on each player, per 100 possessions on that end.

A goaltended shot counts as made, so a shot blocker who reaches too late gives back part of what his blocks save.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `plays` | `DataFrame` |  | A season's play-by-play rows with `game_id`, `person_id` and `sub_type`. |
| `games` | `DataFrame` |  | `~sportsdataverse.nba.nba_stat_memory.player_stat_games` of the season; `pts_n` is read as the possessions on either end. |

**Returns**

`player_id` and `GOALTENDING_FEATURES`, each padded with the league's rate and centered on it.

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | NBA stats person id. |
| `def_goaltends` | Float64 | Defensive goaltending calls per 100 possessions above the league's rate, padded toward it. |
| `off_goaltends` | Float64 | Offensive goaltending calls per 100 possessions above the league's rate, padded toward it. |

**Example**

```python
features = features.join(goaltending_rates(plays, games), on="player_id", how="left")
```

### home_prior {#home_prior}

`home_prior(home_team_spread: 'float | None', game_spread_available: 'bool | None', *, league_id: 'str | None' = None, league: 'str | None' = None, neutral_site: 'bool | None' = False, rated_home_prob: 'float | None' = None) -> 'tuple[float, str]'`

Pregame home win probability for the in-game model, and where it came from.

`home_team_spread` is the signed expected home margin the basketball pbp frames carry
(positive when the home side is favored). With no line, every basketball pickcenter helper leaves
it `None` (older releases carry an invented `+2.5`), so the value is only trusted when
`game_spread_available` is true. A line
already prices the venue. Without one the prior is `rated_home_prob` when given (the NBA / WNBA
as-of team-ratings prior, `~sportsdataverse.nba.nba_rated_prior.nba_rated_priors`, which prices
the venue itself), else home-court advantage alone, and at a neutral site (common in college
tournaments) there is none: the prior is 0.5. NBA and WNBA use
`~sportsdataverse.nba.nba_game_predict.win_prob_from_margin` and their fitted `hfa`;
MBB and WBB use `~sportsdataverse.mbb.mbb_game_predict.win_prob_from_margin` with
`league="mens"` / `"womens"`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `home_team_spread` | `float \| None` |  | Signed expected home margin, or `None`. |
| `game_spread_available` | `bool \| None` |  | Whether a real line backed that spread. |
| `league_id` | `str \| None` | `None` | Legacy alias: `"00"` NBA / `"10"` WNBA. |
| `league` | `str \| None` | `None` | `"nba"`, `"wnba"`, `"mbb"` or `"wbb"` (default NBA). |
| `neutral_site` | `bool \| None` | `False` | ESPN `neutralSite` / the schedule's `neutral_site`; `None`, NaN or `pd.NA` counts as false. |
| `rated_home_prob` | `float \| None` | `None` | The game's rated pregame home win probability, used when there is no line; `None`, NaN or a value outside [0, 1] falls through to home-court advantage. |

**Returns**

`(probability, source)` with `source` `"spread"`, `"rated"`, `"neutral"` or `"hfa"`.

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If the league is unknown or `league` contradicts `league_id`. |

**Example**

```python
from sportsdataverse.nba.nba_game_page import home_prior
home_prior(3.0, True)      # (0.58, 'spread')
home_prior(2.5, False)     # (0.56, 'hfa')  the default line is ignored
home_prior(None, False, rated_home_prob=0.71)  # (0.71, 'rated')

# A lineless college tournament game

home_prior(None, None, league="mbb", neutral_site=True)  # (0.5, 'neutral')
```

### impact_wins {#impact_wins}

`impact_wins(ratings: 'pl.DataFrame', *, rating: 'str' = 'joint_impact', replacement_level: 'float' = -1.98, pts_per_win: 'float' = 31.56) -> 'pl.DataFrame'`

Wins above a replacement player that a rating is worth over the possessions played.

The level and the points of a win are those of `~sportsdataverse.nba.nba_player_war.nba_player_war`. Unlike
it, this does not move ratings so that teammates add up to their team's margin.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `ratings` | `DataFrame` |  | Rows with `off_poss`, `def_poss` and `rating`, in points per 100 possessions. |
| `rating` | `str` | `'joint_impact'` | The column to turn into wins, `"joint_impact"` or `"estimated_impact"`. |
| `replacement_level` | `float` | `-1.98` | Rating of a replacement player. |
| `pts_per_win` | `float` | `31.56` | Points of margin in one win. |

**Returns**

`ratings` with `<rating>_wins` and, when `<rating>_sd` is there, `<rating>_wins_sd`, which leaves out how sure the replacement level is.

| col_name | type | description |
|---|---|---|
| `joint_impact_wins` | Float64 | Wins above a replacement player over the possessions played; the column is named for the rating asked for. |
| `joint_impact_wins_sd` | Float64 | Standard deviation of those wins from how unsure the rating is, when its own is there. |

**Example**

```python
rows = impact_wins(impact_wins(estimated_impact(ratings, box_prior)), rating="estimated_impact")
```

### in_game_features {#in_game_features}

`in_game_features(pbp: 'pl.DataFrame', pregame_home_prob: 'float') -> 'pl.DataFrame'`

Per-play in-game win-probability features from a `load_nba_pbp` frame.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | Play-by-play frame with `start_game_seconds_remaining`, `home_score`, `away_score`, `team_id` (event team) and `home_team_id` (the `load_nba_pbp` schema). |
| `pregame_home_prob` | `float` |  | The pregame home win probability (e.g. from `win_prob_from_margin`), encoded as a constant logit column. Clipped to `[1e-6, 1 - 1e-6]` so a saturated CDF (exact 0/1) cannot crash the logit. |

**Returns**

One row per input play: `score_diff` (home - away), `sec_left` (clipped at 0 -- overtime plays count as 0 seconds left), `sqrt_sec_left`, `pregame_logit`, `home_has_ball` (`Int8`; dead-ball / unknown-team plays are 0), `margin_per_sqrt_sec` (`score_diff / sqrt(sec_left + 1)`: the lead measured against the time left, so a fixed lead grows as the clock runs down) and `sqrt_sec_left_60` (`sqrt(max(sec_left, 60))`: the clock with the final minute folded into `margin_per_sqrt_sec`).

| col_name | type | description |
|---|---|---|
| `score_diff` | Float64 | Home score minus away score at the play. On shootout plays (e.g., NHL) it is forced to 0 so every shootout row reads as tied. |
| `sec_left` | Float64 | Seconds left in the game at the start of the play, floored at 0, so overtime plays count as 0 seconds left. |
| `sqrt_sec_left` | Float64 | Square root of `sec_left`, the seconds left in the game at the start of the play, with overtime plays at 0. |
| `pregame_logit` | Float64 | Log-odds, log(p / (1 - p)), of the pregame home win probability supplied to the feature builder. It is the same constant on every play as a pregame anchor feature. |
| `home_has_ball` | Int64 | 1 when the team credited with the play's event is the home team, 0 otherwise, including dead-ball plays and plays with no known team. |
| `margin_per_sqrt_sec` | Float64 | Score margin over the time left, score_diff / sqrt(sec_left + 1): a fixed lead grows as the clock runs down. The basketball in-game boosters read the final minute only through this column. |
| `sqrt_sec_left_60` | Float64 | Square root of the seconds left, floored at one minute (sqrt(max(sec_left, 60))): the clock the basketball in-game boosters read outside the final minute. |

**Example**

```python
from sportsdataverse.nba.nba_game_predict import in_game_features
from sportsdataverse.nba.nba_loaders import load_nba_pbp
pbp = load_nba_pbp([2024]).filter(pl.col("game_id") == 401585828)
feats = in_game_features(pbp, 0.62)
```

### joint_impact_forecast {#joint_impact_forecast}

`joint_impact_forecast(ratings: 'pl.DataFrame', state: 'pl.DataFrame', ages: 'pl.DataFrame', player_ids: 'Iterable[int]', *, params: 'JointImpactParams | None' = None, players: 'pl.DataFrame | None' = None) -> 'pl.DataFrame'`

Next season's rating of anyone who may play in it, also of players who missed this one and of newcomers.

`projected_rating` covers only who played this season. A player who sat it out keeps the rating he had, aged by
the seasons since. A newcomer gets what earlier newcomers were rated in their first season, by draft slot, age and
height: a ridge line over every first season in `ratings`, each counting by its possessions. The belief a
newcomer starts the filter with (`entry_level` and the rest) is not that number: it is set for reading his box
score next, and is about three points too low by itself.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `ratings` | `DataFrame` |  | The ratings of every season so far, from `nba_joint_impact` or `joint_impact_season`. |
| `state` | `DataFrame` |  | The belief after the last of them. |
| `ages` | `DataFrame` |  | `player_id`, `season`, `age`, with the newcomers' own if their age should count. |
| `player_ids` | `Iterable[int]` |  | Who to forecast. |
| `params` | `JointImpactParams \| None` | `None` | The settings the ratings were made with. Default the league's `JOINT_IMPACT_PARAMS`. |
| `players` | `DataFrame \| None` | `None` | `player_id`, `draft_pick` and `height_in`. Without it every newcomer gets the same rating. |

**Returns**

One row per player asked for: `player_id`, `season` (the coming one), `forecast` in points per 100 possessions on the scale of `projected_rating`, and `source`: `"rated"`, `"returning"` or `"new"`. `forecast` is null for newcomers when `ratings` holds a single season.

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | NBA stats person id. |
| `season` | Int64 | Ending year of the coming season. |
| `forecast` | Float64 | The coming season's rating, points per 100 possessions on the scale of projected_rating. |
| `source` | String | Where it comes from: rated (played this season), returning (missed it) or new. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If the last season of `ratings` is not the season of `state`. |

**Example**

```python
rated, state = [], None
for season in (2025, 2026):
    ratings, state = joint_impact_season(possessions[season], box_prior, ages, season, state=state)
    rated.append(ratings)
forecast = joint_impact_forecast(pl.concat(rated), state, ages, rosters["player_id"], players=bio)
```

### joint_impact_season {#joint_impact_season}

`joint_impact_season(possessions: 'pl.DataFrame', box_prior: 'pl.DataFrame', ages: 'pl.DataFrame', season: 'int', *, state: 'pl.DataFrame | None' = None, league_id: 'str | None' = None, params: 'JointImpactParams | None' = None, players: 'pl.DataFrame | None' = None) -> 'tuple[pl.DataFrame, pl.DataFrame]'`

One season's ratings, and the belief to start the next season from.

Pass the returned belief back as `state` for the next season. Rating a season again (a season under way, every
night) starts from the belief after the season before, never from its own.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `possessions` | `DataFrame` |  | The season's possession rows: `points`, `off_player_1..5`, `def_player_1..5`, and `game_id` to tell the league. Regular season only, as the settings were fitted, but for rows marked `playoffs` or `preseason`, which count as much as `playoff_share` and `preseason_share` say. Rows with an empty lineup slot are dropped. |
| `box_prior` | `DataFrame` |  | `player_id`, `season`, `o_box_prior`, `d_box_prior`, the columns of `~sportsdataverse.nba.nba_loaders.load_nba_player_impact`'s regular-season rows. From `~sportsdataverse.nba.nba_box_prior.apply_box_prior`, rename `o_prior` and `d_prior` and add the season. Other seasons' rows are ignored. A player without a row is rated on the past and the lineups. |
| `ages` | `DataFrame` |  | `player_id`, `season`, `age`. Only a player's first season is looked up: the listed age nearest to it, which then counts on by one a year. A player without any is given no growth or decline. |
| `season` | `int` |  | The season's ending year. |
| `state` | `DataFrame \| None` | `None` | The belief after an earlier season (`JOINT_IMPACT_STATE_SCHEMA`), or None to start here. Skipped seasons only age the players. |
| `league_id` | `str \| None` | `None` | `"00"`, `"10"` or `"20"`; read from `game_id` when None, so give it for a season without rows. The G League ("20") has no fitted settings and needs `params`. |
| `params` | `JointImpactParams \| None` | `None` | Settings to use instead of the league's `JOINT_IMPACT_PARAMS`. Settings other than 0 from `luck_share` on read more columns, named in `JointImpactParams`. |
| `players` | `DataFrame \| None` | `None` | Read for the `entry_`, `move_speed` and `coach_speed` settings only: `player_id`, `draft_pick` (overall, null when undrafted) and `height_in`, one row per player, for `move_speed` also `moved_seasons`, a list of the seasons he began with another team than he ended the one before with, and for `coach_speed` `coached_seasons`, those he began under another coach of the same team. |

**Returns**

`(ratings, state)`. **ratings** has one row per player of the season (`JOINT_IMPACT_SCHEMA`), in points per 100 possessions, best first. Both sides are centered, so the average over possessions is 0 and a positive defense is good. `projected_rating` is a year of aging later, centered on the same players. Next season's newcomers are usually below average, so those who stay end up about 0.2 above it. The standard deviations are the filter's own, given its settings, and leave out how sure the average itself is (less than 2% either way in the seasons 1997 to 2004). **state** holds everyone seen so far. Both are empty for a season without usable possessions, except that `state` then comes back aged to `season`.

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `state` is from `season` or later or from another league, `box_prior` lists a player twice, or the possessions name another league than `league_id`. |

**Example**

```python
import polars as pl
from sportsdataverse.nba import (
    joint_impact_season, load_nba_player_impact, load_nba_stats_possessions, nba_player_ages
)
belief = None
for season in (2025, 2026):
    possessions = load_nba_stats_possessions([season - 1])  # this loader takes the starting year
    possessions = possessions.filter(pl.col("game_id").str.starts_with("002"))
    box_prior = load_nba_player_impact([season]).filter(pl.col("season_type") == "Regular Season")
    ages = nba_player_ages(f"{season - 1}-{season % 100}").with_columns(season=pl.lit(season))
    ratings, belief = joint_impact_season(possessions, box_prior, ages, season, state=belief)
print(ratings.head())
```

### league_on_day {#league_on_day}

`league_on_day(games: 'pl.DataFrame', *, days: 'int' = 30, pad_days: 'int' = 10) -> 'pl.DataFrame'`

The games table with every total measured against the league of the last weeks.

The totals of the table are less the league's rate over the season so far. Within a season that rate drifts: in some,
fewer fouls are called late. What the league was above it over the last `days` days is taken out too. Only games up
to a row's own day are read, so later games never change it.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `games` | `DataFrame` |  | `~sportsdataverse.nba.nba_stat_memory.player_stat_games` output, adjusted for schedule or not. |
| `days` | `int` | `30` | Length of the window, the day itself included. |
| `pad_days` | `int` | `10` | Average days, at the rate of the season so far, mixed into the window. |

**Returns**

`games` with new `{stat}_x`.

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | NBA stats person id. |
| `game_id` | String | NBA stats game id (10 characters, leading zeros kept). |
| `game_date` | Date | Date of the game. |
| `season` | Int64 | Season (end year) of the game. |
| `team_id` | Int64 | NBA stats id of the team the player played for in the game. |
| `pts_x` | Float64 | Points in the game minus the league rate times the player's offensive on-court possessions, and minus what the league of the last weeks was above its season's rate. |
| `fga_x` | Float64 | Field goal attempts in the game minus the league rate times the player's offensive on-court possessions, and minus what the league of the last weeks was above its season's rate. |
| `fg3a_x` | Float64 | Three-point attempts in the game minus the league rate times the player's offensive on-court possessions, and minus what the league of the last weeks was above its season's rate. |
| `fta_x` | Float64 | Free throw attempts in the game minus the league rate times the player's offensive on-court possessions, and minus what the league of the last weeks was above its season's rate. |
| `ast_x` | Float64 | Assists in the game minus the league rate times the player's offensive on-court possessions, and minus what the league of the last weeks was above its season's rate. |
| `oreb_x` | Float64 | Offensive rebounds in the game minus the league rate times the player's offensive on-court possessions, and minus what the league of the last weeks was above its season's rate. |
| `tov_x` | Float64 | Turnovers in the game minus the league rate times the player's offensive on-court possessions, and minus what the league of the last weeks was above its season's rate. |
| `dreb_x` | Float64 | Defensive rebounds in the game minus the league rate times the player's defensive on-court possessions, and minus what the league of the last weeks was above its season's rate. |
| `stl_x` | Float64 | Steals in the game minus the league rate times the player's defensive on-court possessions, and minus what the league of the last weeks was above its season's rate. |
| `blk_x` | Float64 | Blocks in the game minus the league rate times the player's defensive on-court possessions, and minus what the league of the last weeks was above its season's rate. |
| `pf_x` | Float64 | Personal fouls in the game minus the league rate times the player's defensive on-court possessions, and minus what the league of the last weeks was above its season's rate. |
| `fg3_pct_x` | Float64 | Three-pointers made minus the league three-point percentage times the player's attempts in the game, and minus what the league of the last weeks was above its season's rate. |
| `mpg_x` | Float64 | Minutes in the game minus the league's minutes per player-game, and minus what the league of the last weeks was above its season's rate. |
| `pts_n` | Float64 | Offensive on-court possessions of the player in the game. |
| `fga_n` | Float64 | Offensive on-court possessions of the player in the game. |
| `fg3a_n` | Float64 | Offensive on-court possessions of the player in the game. |
| `fta_n` | Float64 | Offensive on-court possessions of the player in the game. |
| `ast_n` | Float64 | Offensive on-court possessions of the player in the game. |
| `oreb_n` | Float64 | Offensive on-court possessions of the player in the game. |
| `tov_n` | Float64 | Offensive on-court possessions of the player in the game. |
| `dreb_n` | Float64 | Defensive on-court possessions of the player in the game. |
| `stl_n` | Float64 | Defensive on-court possessions of the player in the game. |
| `blk_n` | Float64 | Defensive on-court possessions of the player in the game. |
| `pf_n` | Float64 | Defensive on-court possessions of the player in the game. |
| `fg3_pct_n` | Float64 | Three-point attempts in the game. |
| `mpg_n` | Float64 | 1 for every row: one game. |
| `pts_lg` | Float64 | League points per on-court possession in the season's games through that day. |
| `fga_lg` | Float64 | League field goal attempts per on-court possession in the season's games through that day. |
| `fg3a_lg` | Float64 | League three-point attempts per on-court possession in the season's games through that day. |
| `fta_lg` | Float64 | League free throw attempts per on-court possession in the season's games through that day. |
| `ast_lg` | Float64 | League assists per on-court possession in the season's games through that day. |
| `oreb_lg` | Float64 | League offensive rebounds per on-court possession in the season's games through that day. |
| `tov_lg` | Float64 | League turnovers per on-court possession in the season's games through that day. |
| `dreb_lg` | Float64 | League defensive rebounds per on-court possession in the season's games through that day. |
| `stl_lg` | Float64 | League steals per on-court possession in the season's games through that day. |
| `blk_lg` | Float64 | League blocks per on-court possession in the season's games through that day. |
| `pf_lg` | Float64 | League personal fouls per on-court possession in the season's games through that day. |
| `fg3_pct_lg` | Float64 | League three-point percentage (0 to 1) of the season's games through that day. |
| `mpg_lg` | Float64 | League minutes per player-game of the season's games through that day. |

**Example**

```python
inputs = PaceInputs(league_on_day(games), bio, mix, coaches, season=2026)
```

### league_pbp_functions {#league_pbp_functions}

`league_pbp_functions(league: 'str') -> 'tuple[Callable[..., dict], Callable[[Any, dict], dict]]'`

The ESPN fetch and parse pair for one league: `(espn_<league>_pbp, helper_<league>_pbp)`.

A live processor fetches once (`fetch(game_id, raw=True)`, the summary with its keys
defaulted and nothing parsed), checks the payload has plays, then parses (`parse(game_id,
summary)`) and hands the result to `game_page_frames`. Splitting the two keeps an
upstream failure (fetch) apart from a parsing bug (parse).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `league` | `str` |  | `"nba"`, `"wnba"`, `"mbb"` or `"wbb"`. |

**Returns**

`(fetch, parse)`.

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `league` is not one of the four. |

**Example**

```python
from sportsdataverse.nba.nba_game_page import game_page_frames, league_pbp_functions
fetch, parse = league_pbp_functions("wnba")
summary = fetch(401726992, raw=True)
frames = game_page_frames(parse(401726992, summary), league="wnba")
```

### lineup_context {#lineup_context}

`lineup_context(possessions: 'pl.DataFrame', logs: 'pl.DataFrame', *, as_of: 'dt.date | None' = None, half_life: 'float' = 365.0, penalty: 'float' = 2682.6957952797247, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

What home court and the score explain of each possession, how recent it is, and whether it is a playoff one.

A team scores more at home and less when it leads. Both effects are fitted on the season's possessions beside the
ten players on the floor, so a good team's leads aren't taken for an effect of leading. What they explain is given
per possession, centered, and the rating takes out as much of it as `context_share` says.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `possessions` | `DataFrame` |  | A season's possession rows with `game_id`, `period`, `possession_number`, `points`, `offense_team_id` and both lineups. |
| `logs` | `DataFrame` |  | Player or team game logs of the same games: `game_id`, `team_id`, `matchup` and `game_date`. |
| `as_of` | `date \| None` | `None` | The date `recency` counts back from. Default the last game in `possessions`. |
| `half_life` | `float` | `365.0` | Days after which a possession counts half in `recency`. |
| `penalty` | `float` | `2682.6957952797247` | Ridge penalty of the ten players in that fit. |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of a polars one. |

**Returns**

`possessions` in its own order with three more columns: |col_name |types |description | |:---|:---|:---| |`context_points` |`float` |Points that home court and the score explain, 0 on average. | |`recency` |`float` |Half for each `half_life` days before `as_of`, 1 on the day. | |`playoffs` |`bool` |Whether the game is a playoff game. |

| col_name | type | description |
|---|---|---|
| `context_points` | Float64 | Points of the possession that home court and the score explain, 0 on average. |
| `recency` | Float64 | How much the possession counts for how recent it is: half for every half life before as_of, 1 on the day. |
| `playoffs` | Boolean | Whether the game is a playoff game. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If a game of `possessions` has no date in `logs`. |

**Example**

```python
from dataclasses import replace
from sportsdataverse.nba.nba_joint_impact import JOINT_IMPACT_PARAMS, joint_impact_season
rows = lineup_context(possessions, logs)
p = replace(JOINT_IMPACT_PARAMS["00"], context_share=0.4, recency_share=0.4, playoff_share=0.5)
ratings, state = joint_impact_season(rows, box_prior, ages, 2026, params=p)
```

### luck_adjusted_response {#luck_adjusted_response}

`luck_adjusted_response(possessions: 'pl.DataFrame', shooting: 'pl.DataFrame', player_rates: 'dict[int, tuple[float, float]] | None' = None, *, fg3_k: 'float' = 100.0, ft_k: 'float' = 50.0) -> 'pl.DataFrame'`

Attach a per-possession `la_points` expected-points response.

**DECISION 2/4**: `la_points = 2*fg2m + 3*Σ_shooter fg3a·p̂3 + Σ_shooter fta·p̂ft`
(offense-only, "one_way"). 2-pt makes stay realized. `p̂` come from
`player_rates` when given, else `_shrunk_shooter_rates` on `shooting`.

**Defense-shooter exclusion (bugfix)**: `shooting`
(`~sportsdataverse.nba.nba_possessions.build_possession_shooting`)
deliberately retains defense-team shooters in a possession group — e.g. a
defensive technical free throw shooter — because it is a per-shooter
companion frame, not a team-attributed one (that's why it carries its own
`team_id` column). The expected-points sum is offense-only by
definition (**DECISION 2**), so *before* aggregating `exp_extra` this
function joins `possessions[["game_id", "possession_number",
"offense_team_id"]]` onto `shooting` and filters to
`team_id == offense_team_id`, dropping any defense-team shooter row.
Without this filter a defense tech-FT's `fta·p̂ft` term leaks into the
offense's `la_points`, inflating it (reproduced: 2.9 vs. the
offense-only-correct 2.0 for a single offense 2-pt make plus one defense
tech FT).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `possessions` | `DataFrame` |  | Possession+lineup frame carrying team-level `fg2m` and the join keys `game_id` + `possession_number` + `offense_team_id`. |
| `shooting` | `DataFrame` |  | Per-(possession, shooter) frame (`build_possession_shooting`), which may include defense-team shooter rows (e.g. technical FTs) — filtered out here before aggregation. |
| `player_rates` | `dict[int, tuple[float, float]] \| None` | `None` | Optional `{player_id: (p3, pft)}` override (e.g. planted truth in tests); `None` → shrink from `shooting`. |
| `fg3_k` | `float` | `100.0` | 3-point shrinkage pseudo-count, forwarded to `_shrunk_shooter_rates` when `player_rates` is `None`. |
| `ft_k` | `float` | `50.0` | Free-throw shrinkage pseudo-count, forwarded to `_shrunk_shooter_rates` when `player_rates` is `None`. |

**Returns**

`possessions` with an added `la_points: Float64` column (same rows, same order). Empty `possessions` → returned unchanged with an empty `la_points` column.

| col_name | type | description |
|---|---|---|
| `game_id` | String | Unique game identifier. |
| `period` | Int64 | Period of the game (1-4 quarters; 5+ for OT). |
| `possession_number` | Int64 | Possession number. |
| `offense_team_id` | Int64 | Unique identifier for offense team. |
| `defense_team_id` | Int64 | Unique identifier for the team on defense during the possession. |
| `start_order_index` | Int64 | `order_index` of the play-by-play action that starts the possession. |
| `end_order_index` | Int64 | `order_index` of the last play-by-play action the possession covers. |
| `start_seconds_remaining` | Float64 | Seconds left in the period at the possession's first play-by-play row, which can differ from the moment the ball changed hands. |
| `end_seconds_remaining` | Float64 | Seconds left in the period when the possession ended. |
| `points` | Int64 | Points scored. |
| `is_second_chance` | Boolean | True when an offensive rebound extended the possession, giving the offense a second chance. |
| `number_in_period` | Int64 | Sequence number of the possession within its period, starting at 1. |
| `possession_start_type` | String | How the possession started: `OffDeadball`, `OffTimeout`, `OffMadeShot`, `OffMissedShot` or `OffLiveBallTurnover`. |
| `count_as_possession` | Boolean | True when the possession is counted as a possession in totals and filters. |
| `fg2a` | Int64 | Two-point field goal attempts. |
| `fg2m` | Int64 | Two-point field goals the offense made during the possession. These count at their realized value (2 points each) in la_points. |
| `fg3a` | Int64 | Three-point field goal attempts. |
| `fg3m` | Int64 | Three-point field goals made. |
| `fta` | Int64 | Free throw attempts. |
| `ftm` | Int64 | Free throws made. |
| `oreb` | Int64 | Offensive rebounds. |
| `dreb` | Int64 | Defensive rebounds. |
| `tov` | Int64 | Turnovers. |
| `off_player_1` | Int64 | Unique identifier for the first of the five listed players on offense during the possession. |
| `off_player_2` | Int64 | Unique identifier for the second of the five listed players on offense during the possession. |
| `off_player_3` | Int64 | Unique identifier for the third of the five listed players on offense during the possession. |
| `off_player_4` | Int64 | Unique identifier for the fourth of the five listed players on offense during the possession. |
| `off_player_5` | Int64 | Unique identifier for the fifth of the five listed players on offense during the possession. |
| `def_player_1` | Int64 | Unique identifier for the first of the five listed players on defense during the possession. |
| `def_player_2` | Int64 | Unique identifier for the second of the five listed players on defense during the possession. |
| `def_player_3` | Int64 | Unique identifier for the third of the five listed players on defense during the possession. |
| `def_player_4` | Int64 | Unique identifier for the fourth of the five listed players on defense during the possession. |
| `def_player_5` | Int64 | Unique identifier for the fifth of the five listed players on defense during the possession. |
| `lineup_source` | String | Producer used to determine the on-court lineups for the possessions: `rotation`, `quarter_box` or `pbp`, constant across the returned frame. |
| `la_points` | Float64 | Luck-adjusted expected points for the offense on the possession: 2×fg2m, plus 3× the sum of each offensive shooter's 3-point attempts times their estimated 3P%, plus the sum of each offensive shooter's free-throw attempts times their estimated FT%. Shooting rates are shrunk toward the pooled mean unless supplied, and defense-team shooters such as technical free-throw shooters are excluded. |

**Example**

```python
from sportsdataverse.nba.nba_rapm_variants import luck_adjusted_response
out = luck_adjusted_response(possessions_df, shooting_df)
print(out["la_points"].mean())

# Planted-truth override for testing

out = luck_adjusted_response(possessions_df, shooting_df, {7: (0.4, 0.8)})
```

### moved_seasons {#moved_seasons}

`moved_seasons(games: 'pl.DataFrame') -> 'pl.DataFrame'`

The seasons each player began with another team than he ended the one before with.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `games` | `DataFrame` |  | One row per player-game: `player_id`, `team_id`, `season` and `game_date`. |

**Returns**

`player_id` and `moved_seasons`, a list of ending years, for every player of `games`. A player who missed a whole season is compared with the last one he played.

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | NBA stats person id. |
| `moved_seasons` | List | Ending years of the seasons the player began with another team than he ended his last one with. |

**Example**

```python
players = bio.join(moved_seasons(games), on="player_id", how="left")
```

### nba_adj_rapm {#nba_adj_rapm}

`nba_adj_rapm(possessions: 'pl.DataFrame', prior: 'dict[int, tuple[float, float]]', *, league_id: 'str | None' = None, alpha: 'float | None' = None, alphas: 'np.ndarray | None' = None, prior_scale: 'float | None' = None, n_samples: 'int' = 200, seed: 'int' = 0, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

One-shot prior-informed RAPM over a possession frame -> per-player ratings.

Builds the sparse design matrix via
`~sportsdataverse.nba.nba_rapm.build_rapm_design`, constructs the
per-possession `prior_mean` vector from `prior`, fits a residualized
ridge with an RTO posterior via `_fit_prior_ridge`, and returns the
per-player offensive, defensive, and combined adj-RAPM ratings alongside
possession counts.

Sign convention (matches `~sportsdataverse.nba.nba_rapm.nba_rapm`):
`d_adj_rapm` is positive for a good defender (lowers opponent points);
`adj_rapm = o_adj_rapm + d_adj_rapm` exactly.

Centering: the ridge fits an unpenalized intercept (the league's points per possession), as
`~sportsdataverse.nba.nba_rapm.nba_rapm` does, so `o_adj_rapm` and `d_adj_rapm` are
each relative to an average player: their possession-weighted means sit near 0 (2025-26 NBA
+0.32 / +0.06, 2025 WNBA +0.45 / +0.11, against o_rapm's +0.41 / +0.11). Fit without one,
as every release fit before #1137 was, the penalty split that level between every offensive and defensive
coefficient: o / d read about +12 / -11 (2025-26 NBA +12.03 / -10.84), a thinly-used
player kept less of the offset (-8.9 on offense under 200 possessions), and so `adj_rapm`
itself leaned toward heavy-minute players.

Penalty and prior scale: one per league, `ADJ_RAPM_PENALTY` and
`ADJ_RAPM_PRIOR_SCALE` (fitted by `tools/fit_adj_rapm_penalty.py`; the constants'
comment carries the evidence), as `~sportsdataverse.nba.nba_rapm.nba_rapm` takes
`~sportsdataverse.nba.nba_rapm.RAPM_PENALTY`. Before #1150 each fit took RidgeCV's
per-season pick at the unscaled prior, which collapsed the spread in seven published WNBA
seasons (2004: sd 0.64 against plain RAPM's 1.47) and held NBA 2025-26 at 0.77 of plain RAPM's.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `possessions` | `DataFrame` |  | A possession+lineup frame produced by the possession engine (`game_id`, `offense_team_id`, `points`, `off_player_1..5`, `def_player_1..5`). |
| `prior` | `dict[int, tuple[float, float]]` |  | Per-player `{player_id: (o_prior, d_prior)}` in per-100 units. Players absent from `prior` receive a `(0.0, 0.0)` default. |
| `league_id` | `str \| None` | `None` | `"00"`, `"10"` or `"20"`: the league whose penalty and prior scale are used. `None` reads it from the `game_id` prefix (NBA without one). |
| `alpha` | `float \| None` | `None` | A penalty instead of the league's (positive; `ValueError` otherwise). |
| `alphas` | `ndarray \| None` | `None` | Deprecated: pick the penalty per fit by RidgeCV over this grid (the old rule, whose scale is not comparable across seasons). |
| `prior_scale` | `float \| None` | `None` | A multiplier on `prior` instead of the league's. |
| `n_samples` | `int` | `200` | Number of RTO posterior samples (default 200). |
| `seed` | `int` | `0` | RNG seed for the RTO sampler (default 0). |
| `return_as_pandas` | `bool` | `False` | Return a `pandas.DataFrame` instead of polars. |

**Returns**

Frame with columns `player_id` (Int64), `o_adj_rapm` (Float64), `d_adj_rapm` (Float64), `adj_rapm` (Float64), `off_poss` (Int64), `def_poss` (Int64).

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | Unique player identifier. |
| `o_adj_rapm` | Float64 | Prior-informed offensive RAPM, in points per 100 possessions relative to an average player, from a ridge fit shrunk toward the player's offensive prior; positive values mean the player raises his team's scoring. |
| `d_adj_rapm` | Float64 | Prior-informed defensive RAPM, in points per 100 possessions relative to an average player, from a ridge fit shrunk toward the player's defensive prior; positive values mean a good defender who lowers opponent scoring. |
| `adj_rapm` | Float64 | Combined prior-informed RAPM in points per 100 possessions, exactly o_adj_rapm plus d_adj_rapm. |
| `off_poss` | Int64 | Number of possessions in the input frame on which the player was among the five players on offense. |
| `def_poss` | Int64 | Number of possessions in the input frame on which the player was among the five players on defense. |

**Example**

```python
from sportsdataverse.nba import nba_adj_rapm
ratings = nba_adj_rapm(possessions, spm_prior_dict)
print(ratings.sort("adj_rapm", descending=True).head())
```

### nba_aging_curve {#nba_aging_curve}

`nba_aging_curve(*, league: 'str' = 'nba', return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Load the bundled per-age value-multiplier curve.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `league` | `str` | `'nba'` | `"nba"`, `"wnba"`, or `"gleague"`. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

Frame `age:Int64, rel_value:Float64, peak_age:Float64` (`peak_age` repeated on every row for convenient filtering/joining).

| col_name | type | description |
|---|---|---|
| `age` | Int64 | Player age (in years). |
| `rel_value` | Float64 | Value multiplier for this age relative to the peak age: a delta-method curve chaining minutes-weighted within-player consecutive-age changes in per-100-possession box-score value, quadratic-smoothed and min-max scaled to [0.4, 1.0], so the peak age is exactly 1.0 and the lowest-valued age 0.4. |
| `peak_age` | Float64 | Age at which rel_value reaches its maximum of 1.0, repeated on every row for filtering and joining (29.0 in the bundled curve). |

**Example**

```python
from sportsdataverse.nba import nba_aging_curve
curve = nba_aging_curve()
print(curve.sort("rel_value", descending=True).head(1))

# Pipeline next step (one line)

curve.filter(pl.col("age").is_between(24, 30))
```

### nba_bpm {#nba_bpm}

`nba_bpm(player_logs: 'pl.DataFrame', team_logs: 'pl.DataFrame', positions: 'pl.DataFrame', *, team_adjust: 'bool' = True, granularity: 'str' = 'season', league_ortg: 'float | None' = None, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | _pd.DataFrame'`

Faithful BPM 2.0 per player, at season or single-game granularity.

Team adjustment (BPM 2.0): a
team's %Min-weighted ratings (five slots) sum to its rating, so its minute-weighted mean
`bpm` is its net rating per 100 / 5, and its minute-weighted `obpm` is (its offensive
rating - the league's) / 5, a separate constant. `dbpm = bpm - obpm` then averages (the
league's offensive rating - the team's defensive rating) / 5, positive for a good defense, so
league minute-weighted obpm and dbpm each sit near 0 (2025-26
NBA -0.001 / -0.006, 2025 WNBA +0.005 / +0.013). Team ratings are raw per-100 box margins, not
the schedule-adjusted ones Basketball-Reference uses. A traded player's minutes count with
the first team he appears for in the logs. Before #1148 every player took `net - team mean`
on both bpm and obpm: a team-mean target of the full net rating, five times BPM 2.0's, and
all of the adjustment on offense, so dbpm stayed raw (2025-26 regular season, minute-weighted:
league obpm -2.94 / dbpm +2.90, 97% of players with dbpm > 0; Michael Porter
Jr. -8.97 / +2.26, now +2.22 / -0.95). On 2024-25 the fix lifts agreement with
Basketball-Reference's BPM from corr 0.708 / MAE 3.83 to 0.945 / 0.65 (500+ minutes).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `player_logs` | `DataFrame` |  | per-player-per-game box lines (`nba_box_logs`'s `player`); must carry `game_id` when `granularity="game"`. |
| `team_logs` | `DataFrame` |  | per-team-per-game lines incl. `plus_minus` (`nba_box_logs`'s `team`); must carry `game_id` when `granularity="game"`. |
| `positions` | `DataFrame` |  | listed positions (`nba_player_positions`): player_id, position_num. |
| `team_adjust` | `bool` | `True` | apply the team adjustment (True) or return raw box-BPM (False). |
| `granularity` | `str` | `'season'` | `"season"` (default) aggregates every row in `player_logs`/ `team_logs` into one row per player. `"game"` runs the exact same pipeline independently per `game_id` (position/role are estimated game-native, mirroring `NbaBpmModel`'s existing fold-native design) and returns one row per (game_id, player_id) with a leading `game_id` column; `gp` is always 1 in this mode. |
| `league_ortg` | `float \| None` | `None` | The league offensive rating (points per 100) the OBPM adjustment is relative to. `None` (default) takes it from `team_logs`: per `season_id` when that column is there (stats.nba.com's season_id also encodes the season type, so regular season and playoffs stay apart), else over all of `team_logs`, which must then be one season and season type. Pass it when `team_logs` is not a whole league, for example one game scored on its own. |
| `return_as_pandas` | `bool` | `False` | return pandas instead of polars. |

**Returns**

`"season"`: frame with `player_id`, `obpm`, `dbpm`, `bpm`, `min`, `gp` (Int64 player_id/gp, Float64 obpm/dbpm/bpm/min). `"game"`: the same columns prefixed with `game_id` (Utf8), one row per (game_id, player_id). Empty (that schema) input -> zero-row frame with the same schema; never raises on empty.

No returns table is published for this function: no capture: its positions input is nba_player_positions output, which reads stats.nba.com (HTTP 403 to the datacenter IP the docs are built on).

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `granularity` is not `"season"`/`"game"`, or if `granularity="game"` is requested but `player_logs` has no `game_id` column. |

**Example**

```python
from sportsdataverse.nba import nba_bpm, nba_box_logs, nba_player_positions
logs = nba_box_logs("2023-24"); pos = nba_player_positions("2023-24")
bpm = nba_bpm(logs["player"], logs["team"], pos)
print(bpm.sort("bpm", descending=True).head())

# Per-game BPM

bpm_game = nba_bpm(logs["player"], logs["team"], pos, granularity="game")
print(bpm_game.filter(pl.col("game_id") == "0022300001").sort("bpm", descending=True))

# Raw (no team adjustment)

bpm_raw = nba_bpm(logs["player"], logs["team"], pos, team_adjust=False)

# Pandas output

bpm_pd = nba_bpm(logs["player"], logs["team"], pos, return_as_pandas=True)
```

### nba_career_trajectory {#nba_career_trajectory}

`nba_career_trajectory(player_values: 'pl.DataFrame', *, league: 'str' = 'nba', return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Age-adjust player-season values with the bundled aging curve.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `player_values` | `DataFrame` |  | Frame `player_id, age:Int64, value:Float64`. |
| `league` | `str` | `'nba'` | `"nba"`, `"wnba"`, or `"gleague"`. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

`player_values` plus `age_adjusted_value` (`value / rel_value(age)`, peak-centered) and `proj_next_value` (`value * rel_value(age+1) / rel_value(age)`). Ages outside the bundled curve's range fall back to `rel_value = 1.0` (no adjustment). Empty input returns the zero-row schema.

No returns table is published for this function: no capture: its input is a user-built player-age panel (player_id, age, value) that no package function produces.

**Example**

```python
import polars as pl
from sportsdataverse.nba import nba_career_trajectory
player_values = pl.DataFrame({"player_id": ["1"], "age": [24], "value": [10.0]})
nba_career_trajectory(player_values)
```

### nba_current_impact {#nba_current_impact}

`nba_current_impact(possessions: 'pl.DataFrame', priors: 'pl.DataFrame', as_of: 'dt.date | str | Sequence[dt.date | str]', *, params: 'CurrentImpactParams | None' = None, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Current impact: each player's expected offense / defense impact per 100 as of a date.

The box prior in force on the date plus the Kalman-filtered deviation from it (see the module
docstring), from games dated strictly before the date only: possessions dated on or after the latest
`as_of` are dropped before the filter runs, and so are priors dated after it (a prior dated on a date
is built from games before it and is in force on it).

Measured by `tools/fit_current_impact.py` on NBA regular seasons 2014-2026 (the SDs fitted on
2007-2013), weekly dates, each scored on the possessions of the next 28 days: it beats the season-to-date
rating (`~sportsdataverse.nba.nba_reml_rapm.nba_reml_rapm`, fixed penalty, on the season's games
before the date at the BB-D38 in-season box prior) by 5.53 bp of MSE (season-cluster bootstrap SE 0.35),
in all 13 seasons: 13.2 bp in a season's first four weeks, 3.3 bp from its thirteenth. Against the
strongest season-to-date variant (the window prior, penalty tuned on 2007-2013) it is still 1.91 bp better
(SE 0.20, 13 of 13), so the carried deviation adds beyond the prior. The window prior alone is 5.10 bp
worse than the filter. The fitted team-change SD and drift barely move the ratings
(without either the gate error changes by under 0.03 bp; without drift it is 0.03 bp lower).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `possessions` | `DataFrame` |  | Possession+lineup rows with `game_id`, `game_date`, `season`, `points`, `offense_team_id`, `defense_team_id`, `off_player_1..5`, `def_player_1..5`, from the first season the filter should learn from (regular season: the fit used `002` games). |
| `priors` | `DataFrame` |  | `CURRENT_IMPACT_PRIOR_SCHEMA` rows, e.g. one `current_impact_prior` per week; a game uses the latest `prior_date` on or before its date. |
| `as_of` | `date \| str \| Sequence[date \| str]` |  | One date or several (one pass of the filter serves all of them). |
| `params` | `CurrentImpactParams \| None` | `None` | The shock and decay SDs (default the NBA's fitted constants; WNBA possessions need params passed, or `~sportsdataverse.wnba.wnba_current_impact.wnba_current_impact`). |
| `return_as_pandas` | `bool` | `False` | Return a `pandas.DataFrame` instead of polars. |

**Returns**

`CURRENT_IMPACT_SCHEMA`, one row per date and player seen before it: `o_current_impact` / `d_current_impact` / `current_impact` (per 100, `d` positive = good defense, `current_impact = o + d`), the prior in force (`o_prior` / `d_prior`), the season-to-date possessions (`off_poss` / `def_poss`, 0 for a player who has not played this season) and the player's last game date, and the prior weights `o_prior_weight` / `d_prior_weight` / `prior_weight` (0-1: posterior over no-update variance, the module docstring's prior weight), and the posterior SDs `o_current_impact_sd` / `d_current_impact_sd` / `current_impact_sd` (per 100; the model's own, a floor on the error). `season` is that of the last game before the date. Zero is not the league average until `center_current_impact` has run on the result.

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | NBA stats person id. |
| `as_of` | Date | The rating date: only games dated strictly before it are used. |
| `season` | Int64 | Season (end year) of the last game before as_of. |
| `o_current_impact` | Float64 | Expected offensive impact per 100 on as_of: o_prior plus the Kalman-filtered offensive deviation from it. |
| `d_current_impact` | Float64 | Expected defensive impact per 100 on as_of (positive = good defense): d_prior plus the filtered defensive deviation. |
| `current_impact` | Float64 | o_current_impact + d_current_impact. |
| `o_prior` | Float64 | The offensive box prior in force on as_of (the latest prior_date on or before it), per 100. |
| `d_prior` | Float64 | The defensive box prior in force on as_of, per 100 (positive = good defense). |
| `off_poss` | Int64 | Offensive possessions this season before as_of (0 for a player carried from an earlier season who has not played in this one). |
| `def_poss` | Int64 | Defensive possessions this season before as_of. |
| `last_game_date` | Date | Date of the player's last game before as_of in the input. |
| `o_prior_weight` | Float64 | Prior weight of o_current_impact (0-1): the offensive deviation's posterior variance over its variance with no game updates. Equals the box prior's weight in the estimate while the prior is fixed and no shock falls between their games, and sits above it with shocks. 1 before their first game; falls as their games (this season's and carried earlier ones) accumulate, and a season, team-change or drift shock raises it. |
| `d_prior_weight` | Float64 | Prior weight of d_current_impact (0-1): the same variance ratio for the defensive deviation. |
| `prior_weight` | Float64 | Prior weight of current_impact (0-1): the net (offense + defense) deviation's posterior variance over its no-update variance. |
| `o_current_impact_sd` | Float64 | Posterior SD of o_current_impact (per 100): the filter's own uncertainty, taking the box prior as known and the fitted shock SDs and points variance as true, so a floor on the error rather than a resampled interval. Falls as their games accumulate. |
| `d_current_impact_sd` | Float64 | Posterior SD of d_current_impact (per 100), as o_current_impact_sd. |
| `current_impact_sd` | Float64 | Posterior SD of current_impact (per 100): the net deviation's, with the offense-defense covariance. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `as_of` holds no date, or the possessions are not NBA games and `params` is not given (the NBA SDs would apply). |

**Example**

```python
from sportsdataverse.nba import nba_current_impact
cur = nba_current_impact(possessions, priors, ["2025-01-15", "2025-03-01"])
print(cur.filter(pl.col("as_of") == pl.date(2025, 3, 1)).sort("current_impact", descending=True).head())
```

### nba_current_impact_context {#nba_current_impact_context}

`nba_current_impact_context(current: 'pl.DataFrame', *, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Append `<m>_n`, `<m>_rank` and `<m>_pct` to a `current_impact` table, within each `as_of` date.

`nba_current_impact`'s three ratings (`CURRENT_IMPACT_RANKED`) are ranked among the
players of the date who have played this season: `<m>_n` (the season-to-date `off_poss`,
`def_poss` or both) at least 1. There is no larger sample gate, unlike `player_impact`'s:
a current rating is the box prior moved by the games, so a player with few possessions sits near
his prior, never at a raw on-court extreme, and the date's ranks exist from the season's first
week, where the season gates would leave it unranked. 1 is best; `d_current_impact` is positive for a good defense, so it ranks
descending too. A rank and percentile are null when the rating is null or non-finite, when
`as_of` is null, when fewer than
`~sportsdataverse._common.league_context.MIN_COHORT_PLAYERS` players have played (opening
night), or when every value is equal. Nothing is dropped, and running it on its own output gives
the same frame.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `current` | `DataFrame` |  | A `current_impact` table (`~sportsdataverse.nba.nba_current_impact.nba_current_impact`, or the `nba_current_impact` release): `as_of`, `off_poss`, `def_poss` and the three ratings. |
| `return_as_pandas` | `bool` | `False` | Return a `pandas.DataFrame` instead of polars. |

**Returns**

`current` with `<m>_n` (Int64), then `<m>_rank` and `<m>_pct` (Float64) appended for `o_current_impact`, `d_current_impact` and `current_impact`, in that order.

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | NBA stats person id. |
| `as_of` | Date | The rating date: only games dated strictly before it are used. |
| `season` | Int64 | Season (end year) of the last game before as_of. |
| `o_current_impact` | Float64 | Expected offensive impact per 100 on as_of: o_prior plus the Kalman-filtered offensive deviation from it. |
| `d_current_impact` | Float64 | Expected defensive impact per 100 on as_of (positive = good defense): d_prior plus the filtered defensive deviation. |
| `current_impact` | Float64 | o_current_impact + d_current_impact. |
| `o_prior` | Float64 | The offensive box prior in force on as_of (the latest prior_date on or before it), per 100. |
| `d_prior` | Float64 | The defensive box prior in force on as_of, per 100 (positive = good defense). |
| `off_poss` | Int64 | Offensive possessions this season before as_of (0 for a player carried from an earlier season who has not played in this one). |
| `def_poss` | Int64 | Defensive possessions this season before as_of. |
| `last_game_date` | Date | Date of the player's last game before as_of in the input. |
| `o_prior_weight` | Float64 | Prior weight of o_current_impact (0-1): the offensive deviation's posterior variance over its variance with no game updates. Equals the box prior's weight in the estimate while the prior is fixed and no shock falls between their games, and sits above it with shocks. 1 before their first game; falls as their games (this season's and carried earlier ones) accumulate, and a season, team-change or drift shock raises it. |
| `d_prior_weight` | Float64 | Prior weight of d_current_impact (0-1): the same variance ratio for the defensive deviation. |
| `prior_weight` | Float64 | Prior weight of current_impact (0-1): the net (offense + defense) deviation's posterior variance over its no-update variance. |
| `o_current_impact_sd` | Float64 | Posterior SD of o_current_impact (per 100): the filter's own uncertainty, taking the box prior as known and the fitted shock SDs and points variance as true, so a floor on the error rather than a resampled interval. Falls as their games accumulate. |
| `d_current_impact_sd` | Float64 | Posterior SD of d_current_impact (per 100), as o_current_impact_sd. |
| `current_impact_sd` | Float64 | Posterior SD of current_impact (per 100): the net deviation's, with the offense-defense covariance. |
| `o_current_impact_n` | Int64 | Possessions o_current_impact is ranked on: this season's off_poss before as_of. A rank needs at least 1 (they have played this season). |
| `d_current_impact_n` | Int64 | Possessions d_current_impact is ranked on: this season's def_poss before as_of. A rank needs at least 1 (they have played this season). |
| `current_impact_n` | Int64 | Possessions current_impact is ranked on: this season's off_poss + def_poss before as_of. A rank needs at least 1 (they have played this season). |
| `o_current_impact_rank` | Float64 | Rank of o_current_impact among the as_of date's players with o_current_impact_n >= 1 (1 = best, ties averaged); null on a date with fewer than 10 such players, or when the value is null. |
| `d_current_impact_rank` | Float64 | Rank of d_current_impact among the as_of date's players with d_current_impact_n >= 1 (1 = best, ties averaged); null on a date with fewer than 10 such players, or when the value is null. |
| `current_impact_rank` | Float64 | Rank of current_impact among the as_of date's players with current_impact_n >= 1 (1 = best, ties averaged); null on a date with fewer than 10 such players, or when the value is null. |
| `o_current_impact_pct` | Float64 | Percentile of o_current_impact in the same cohort: 100 * (n + 1 - rank) / (n + 1), n the ranked players of the date; null where the rank is. |
| `d_current_impact_pct` | Float64 | Percentile of d_current_impact in the same cohort: 100 * (n + 1 - rank) / (n + 1), n the ranked players of the date; null where the rank is. |
| `current_impact_pct` | Float64 | Percentile of current_impact in the same cohort: 100 * (n + 1 - rank) / (n + 1), n the ranked players of the date; null where the rank is. |

**Raises**

| Exception | Description |
|---|---|
| `KeyError` | If a rating, `as_of`, `off_poss` or `def_poss` is missing. |

**Example**

```python
from sportsdataverse.nba import nba_current_impact, nba_current_impact_context
cur = nba_current_impact_context(nba_current_impact(possessions, priors, ["2025-01-15", "2025-03-01"]))
cur.sort("as_of", "current_impact_rank").select("as_of", "player_id", "current_impact", "current_impact_rank")
```

### nba_darko {#nba_darko}

`nba_darko(panel: 'pl.DataFrame', ages: 'pl.DataFrame', *, aging_curve: 'AgingCurve | None' = None, process_var: 'float | None' = None, obs_base: 'float | None' = None, rating_penalty: 'float | None' = None, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Project each player's next-season rating via a per-player Kalman filter + aging curve.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `panel` | `DataFrame` |  | `player_id, season, rating` (+ optional `weight`) — a multi-season rating panel. |
| `ages` | `DataFrame` |  | `player_id, season, age` (from `nba_player_ages`). |
| `aging_curve` | `AgingCurve \| None` | `None` | an `AgingCurve`; fitted from `panel` if None. |
| `process_var` | `float \| None` | `None` | Kalman process variance `q`; MLE-fit from `panel` if None. |
| `obs_base` | `float \| None` | `None` | Kalman base observation variance; MLE-fit from `panel` if None. |
| `rating_penalty` | `float \| None` | `None` | ridge penalty the ratings were fitted at, in the units of `weight`; None (the default) reads a rating as skill plus noise of variance `obs_base / weight`. Ridge ratings such as plain RAPM need it: they are already shrunken by playing time, so without it a possession-weighted panel comes back almost unchanged, each player's last season repeated. `RAPM_PENALTY` is per possession on one end, so with `weight = off_poss + def_poss` pass `2 * RAPM_PENALTY[league_id]`. |
| `return_as_pandas` | `bool` | `False` | return pandas instead of polars. |

**Returns**

`player_id, last_season, forecast_season, filtered_skill, projected_rating, projected_sd`.

No returns table is published for this function: no capture: its input is a multi-season player rating panel with ages per season that no package function produces.

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `rating_penalty` is not a positive number, or is given for a panel with no `weight` column. |

**Example**

```python
from sportsdataverse.nba import nba_darko, nba_player_ages
proj = nba_darko(rating_panel, ages_panel)
print(proj.sort("projected_rating", descending=True).head())

# Plain RAPM weighted by possessions: say what penalty it was fitted at

from sportsdataverse.nba.nba_rapm import RAPM_PENALTY
proj = nba_darko(rapm_panel, ages_panel, rating_penalty=2 * RAPM_PENALTY["00"])
```

### nba_decay_rapm {#nba_decay_rapm}

`nba_decay_rapm(possessions: 'pl.DataFrame', *, asof: 'datetime.date | None' = None, half_life_days: 'float' = 180.0, alphas: 'np.ndarray | None' = None, league_id: 'str | None' = None, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Time-decay RAPM: ridge weighted by `0.5 ** (days_ago / half_life_days)`.

The fit uses plain `~sportsdataverse.nba.nba_rapm.nba_rapm`'s own penalty
(`~sportsdataverse.nba.nba_rapm.rapm_penalty`, the league's fixed value).
`asof=None` disables decay: every possession is weighted `1.0`, so the ratings
equal plain RAPM's. When `asof` is set, possessions dated after `asof` are
dropped and the rest are down-weighted exponentially by age.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `possessions` | `DataFrame` |  | Multi-season possession+lineup frame. Must carry a `game_date` (`pl.Date`) column when `asof` is not `None`. |
| `asof` | `date \| None` | `None` | Reference date; `None` -> unweighted, plain-RAPM-equivalent fit. |
| `half_life_days` | `float` | `180.0` | Weight half-life in days (default 180). |
| `alphas` | `ndarray \| None` | `None` | Optional RidgeCV alpha grid override. `None` (default) is the league's fixed penalty. A grid is cross-validated: 5 folds (`ORACLE_RAPM_CV`) when `asof` is set, sklearn's leave-one-out otherwise. |
| `league_id` | `str \| None` | `None` | `"00"` / `"10"` / `"20"`, the league whose penalty the fit uses; `None` reads it from the `game_id` prefix (`~sportsdataverse.nba.nba_rapm.rapm_penalty`). |
| `return_as_pandas` | `bool` | `False` | Return a `pandas.DataFrame` instead of polars. |

**Returns**

Frame with `DECAY_RAPM_SCHEMA`. Empty input, or an `asof` that drops every possession, -> zero-row frame.

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | Unique player identifier. |
| `o_decay_rapm` | Float64 | Offensive component of the player's time-decay RAPM, in points per 100 possessions (the ridge coefficient on points scored × 100). When an as-of date is given, later possessions are dropped and the rest are weighted by 0.5^(days_ago / half_life_days); with no as-of date every possession is weighted equally and the fit matches plain RAPM. |
| `d_decay_rapm` | Float64 | Defensive component of the player's time-decay RAPM, in points per 100 possessions, added to `o_decay_rapm` to give `decay_rapm`. |
| `decay_rapm` | Float64 | Total time-decay RAPM, computed as the sum of the offensive and defensive components (o_decay_rapm + d_decay_rapm). |
| `off_poss` | Int64 | Count of offensive possessions the player appeared in among the possessions used in the fit, after any as-of date cutoff. |
| `def_poss` | Int64 | Count of defensive possessions the player appeared in among the possessions used in the fit, after any as-of date cutoff. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | `asof` is not `None` but *possessions* lacks a `game_date` column; or, without `alphas`, the possessions span more than one league or belong to another league than `league_id`. |

**Example**

```python
import datetime
from sportsdataverse.nba.nba_rapm_variants import nba_decay_rapm

df = nba_decay_rapm(season_poss, asof=datetime.date(2024, 3, 1), half_life_days=120.0)
print(df.sort("decay_rapm", descending=True).head())

# Plain-RAPM-equivalent (no decay)

df = nba_decay_rapm(season_poss)  # asof=None
```

### nba_draft_model {#nba_draft_model}

`nba_draft_model(draft_year: 'int | list[int]', *, league: 'str' = 'nba', pre_draft_features: 'bool' = False, college_prior: 'pl.DataFrame | None' = None, gleague_bridge: 'bool' = False, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Project each draft pick's NBA career value from where he was picked.

Reads the class from the `nba_stats_draft` release (no stats.nba.com call) and applies the
bundled pick curve `proj_career_value = intercept + b1*log(pick) + b2*(pick/60)`, fit on
classes 2003-2015 against realized career box value (`tools/models/nba_draft/fit_pick_curve.py`).
It ranks a class exactly as the pick does, so it ties the pick baseline by construction (2016-2019
holdout, 240 picks: Spearman 0.571 for both) and only adds a value scale. No pre-draft measurement
(combine drills, college BPM / RAPM / seasons, EuroLeague production) beat the pick.

`proj_value_4y` is the same kind of curve on a fixed horizon (box value over the four seasons
after the draft) with an 80% interval `proj_value_4y_p10` / `_p90`. **Read values as ranks:**
in the pre-registered re-gate (`tools/models/nba_draft/REGATE_PREREGISTRATION.md`) it ran 28%
low on 2016-2019 (bias -0.284, outside the +/-15% gate) and 42% low on 2020-2022 (-0.424), likely
from era inflation of the value label. Coverage held (0.783) around that low center. The level
gate FAILED, and the column ships with that known bias.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `draft_year` | `int \| list[int]` |  | A draft year (e.g. `2019`) or a list of years. |
| `league` | `str` | `'nba'` | `"nba"` only. The WNBA has `sportsdataverse.wnba.wnba_draft_model.wnba_draft_model`; any other value raises `ValueError`. |
| `pre_draft_features` | `bool` | `False` | When `True`, attach the pre-draft college and EuroLeague columns (`college_espn_id` ... `euro_top`, see Returns) from the college player-value spine, the ESPN college bios, college RAPM and the EuroLeague API. Information only: the curve never reads them. Before the draft, see `sportsdataverse.mbb.mbb_draft_projection.mbb_draft_projection`. |
| `college_prior` | `DataFrame \| None` | `None` | Optional frame keyed on `player_id:Utf8`, left-joined as extra columns. It does not change `proj_career_value`. |
| `gleague_bridge` | `bool` | `False` | When `True`, left-join G-League (`league_id="20"`) `gleague_pts` / `gleague_gp` / `gleague_min` for the draft year's season (live stats.nba.com, best-effort, never raises). It does not change `proj_career_value`. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per pick (1-60) of each class. |col_name |type | |:-----------------|:-------| |player_id |String | |draft_year |Int64 | |overall_pick |Int64 | |player_name |String | |organization |String | |proj_career_value |Float64 | |proj_value_4y |Float64 | |proj_value_4y_p10 |Float64 | |proj_value_4y_p90 |Float64 | |projected_pick |Int64 | |pro_tier |String | With `pre_draft_features=True` it adds: `college_espn_id`, `college_match` (`"id"` / `"name"`), `col_bpm_last`, `col_obpm_last`, `col_dbpm_last`, `col_min_last`, `col_bpm_career`, `col_min_career`, `col_seasons`, `col_team_adj_em`, `col_rapm_last`, `euro_code`, `euro_min`, `euro_pir40`, `euro_pts40` and `euro_top`. Each is null where the pick has no link to that source. - `projected_pick` equals the pick order (the curve is monotone). - `proj_value_4y_p10 <= proj_value_4y <= proj_value_4y_p90`; the level runs low (see above). - `pro_tier` is `lottery` (1-14), `first_round` (15-30) or `second_round`. - A year with no published class, or an empty `draft_year` list, returns the zero-row schema.

| col_name | type | description |
|---|---|---|
| `player_id` | String | stats.nba.com person id of the pick (string). |
| `draft_year` | Int64 | Draft year (the June the class was picked; the 2019 draft is 2019). |
| `overall_pick` | Int64 | Overall pick number, 1-60. |
| `player_name` | String | Name of the pick as the draft history publishes it. |
| `organization` | String | College, club or school the pick was drafted from. |
| `proj_career_value` | Float64 | Projected career box value (summed post-draft season value above replacement) from the pick curve intercept + b1*log(pick) + b2*(pick/60), fit on draft classes 2003-2015. It ties the pick as a ranking. |
| `proj_value_4y` | Float64 | Projected box value over the four seasons after the draft, from a pick curve fit on classes 2003-2015. Read it as a rank: it ran 28% low on 2016-2019 (bias -0.284, failing the 15% level gate) and 42% low on 2020-2022 (-0.424), likely from era inflation of the value label. |
| `proj_value_4y_p10` | Float64 | Lower end of the 80% interval of proj_value_4y (curve + 10th percentile of the training residuals in the pick band). Coverage held on 2016-2019 (0.783) but around a center that runs low. |
| `proj_value_4y_p90` | Float64 | Upper end of the 80% interval of proj_value_4y (curve + 90th percentile of the training residuals in the pick band). Coverage held on 2016-2019 (0.783) but around a center that runs low. |
| `projected_pick` | Int64 | Rank of proj_career_value within the class; equal to the pick order because the curve is monotone. |
| `pro_tier` | String | Pick band: lottery (1-14), first_round (15-30) or second_round (31-60). |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | `league` is not `"nba"`. |
| `SeasonNotFoundError` | A draft year before 1996 (the draft release starts there). |

**Example**

```python
import polars as pl
from sportsdataverse.nba import nba_draft_model
board = nba_draft_model(2019)
print(board.select("overall_pick", "player_name", "proj_career_value").head())

# With the pre-draft college and EuroLeague columns

board = nba_draft_model(2019, pre_draft_features=True)

# Pipeline next step (one line)

board.filter(pl.col("pro_tier") == "lottery")
```
