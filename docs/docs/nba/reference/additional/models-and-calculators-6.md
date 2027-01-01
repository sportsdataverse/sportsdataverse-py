---
title: "NBA — additional Python functions — Models and calculators: shot_coordinates–wp_variants"
sidebar_label: "Models and calculators: shot_coordinates–wp_variants"
sidebar_position: 20
description: "NBA — additional Python functions — Models and calculators: shot_coordinates–wp_variants — function reference in sdv-py, the SportsDataverse Python package."
---
# NBA — additional Python functions — Models and calculators: shot_coordinates–wp_variants

### shot_coordinates {#shot_coordinates}

`shot_coordinates(pbp: 'pl.DataFrame') -> 'pl.DataFrame'`

Shot locations in the court frame the Game on Paper hex chart uses.

ESPN's play coordinates are feet across the court with the hoop at `(25, 0)` and `y`
growing toward half court (measured on 401766458: dunks at `y` about 2, a 22-foot corner
three at `(3, 0)`). The chart wants tenths of a foot with the hoop at the origin, so
`x_legacy = (x - 25) * 10` and `y_legacy = y * 10`. Free throws carry no real location
(the NBA frame pins them to `(25, 13.75)`, the college frames to the rim, `(25, 0)`;
`(?i)free ?throw` matches `Free Throw - 1 of 2` and college `MadeFreeThrow`) and ESPN's
missing-coordinate sentinel is a large negative number; both become `null`, as does every
non-shooting play.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | Plays in the `load_nba_pbp` schema (`shooting_play`, `type_text`, `coordinate_x_raw`, `coordinate_y_raw`). |

**Returns**

The input plus `x_legacy` and `y_legacy` (Float64).

| col_name | type | description |
|---|---|---|
| `x_legacy` | Float64 | Shot location in tenths of a foot with the hoop at the origin, x across the court; null for free throws, unlocated shots and non-shooting plays. |
| `y_legacy` | Float64 | Shot location in tenths of a foot with the hoop at the origin, y toward half court; null for free throws, unlocated shots and non-shooting plays. |

**Raises**

| Exception | Description |
|---|---|
| `polars.exceptions.ColumnNotFoundError` | If a required column is missing (`shooting_play`, `type_text`, `coordinate_x_raw`, `coordinate_y_raw`). |

**Example**

```python
import polars as pl
from sportsdataverse.nba.nba_game_page import shot_coordinates
from sportsdataverse.nba.nba_loaders import load_nba_pbp
pbp = load_nba_pbp([2025]).filter(pl.col("game_id") == 401766458)
shots = shot_coordinates(pbp).filter(pl.col("x_legacy").is_not_null())
shots.select("text", "x_legacy", "y_legacy").head()
```

### shot_mix_features {#shot_mix_features}

`shot_mix_features(games: 'pl.DataFrame', mix: 'pl.DataFrame', bio: 'pl.DataFrame', *, as_of: 'dt.date | None' = None, days: 'int' = 365) -> 'pl.DataFrame'`

Where each player's shots came from over a window, for the box prior.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `games` | `DataFrame` |  | `~sportsdataverse.nba.nba_stat_memory.player_stat_games` output. |
| `mix` | `DataFrame` |  | `shot_mix_games` of the same games. |
| `bio` | `DataFrame` |  | `player_id` and `position_num`, one row per player. |
| `as_of` | `date \| None` | `None` | Only games in the `days` before this date count. Default every game of `games`, so give one season. |
| `days` | `int` | `365` | Length of that window. |

**Returns**

`player_id` and `SHOT_MIX_FEATURES`, each padded with the listed position's share and centered on the league.

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | NBA stats person id. |
| `share_rim` | Float64 | Share of field goal tries from 4 feet or closer, padded toward his listed position and less the league's. |
| `share_short_mid` | Float64 | Share of field goal tries that are twos from beyond 4 feet to 14 feet, padded toward his listed position and less the league's. |
| `share_long_mid` | Float64 | Share of field goal tries that are twos from beyond 14 feet, padded toward his listed position and less the league's. |
| `share_putbacks` | Float64 | Share of field goal tries that are putbacks or tips, padded toward his listed position and less the league's. |
| `share_hooks` | Float64 | Share of field goal tries that are hook shots, padded toward his listed position and less the league's. |
| `share_corner_threes` | Float64 | Share of three-point tries from the corners, padded toward his listed position and less the league's. |
| `share_assisted_twos` | Float64 | Share of two-pointers made that were assisted, padded toward his listed position and less the league's. |
| `share_assisted_threes` | Float64 | Share of three-pointers made that were assisted, padded toward his listed position and less the league's. |
| `free_throw_rate` | Float64 | Free throw attempts per field goal attempt, padded toward his listed position and less the league's. |
| `pass_share` | Float64 | Assists out of assists and field goal attempts, padded toward his listed position and less the league's. |
| `offensive_rebound_share` | Float64 | Offensive rebounds out of all his rebounds, padded toward his listed position and less the league's. |
| `usage` | Float64 | Shots, trips to the line and turnovers per offensive possession, padded toward his listed position and less the league's. |

**Example**

```python
from sportsdataverse.nba.nba_box_prior import BOX_PRIOR_FEATURES, apply_box_prior, train_box_prior
by_season = [
    shot_mix_features(games.filter(pl.col("season") == y), mix, bio).with_columns(season=pl.lit(y, pl.Int64))
    for y in panel["season"].unique()
]
panel = panel.join(pl.concat(by_season), on=["player_id", "season"])
model = train_box_prior(panel, season=2026, features=[*BOX_PRIOR_FEATURES, *SHOT_MIX_FEATURES])
features = features.join(shot_mix_features(games, mix, bio, as_of=dt.date(2026, 1, 15)), on="player_id")
prior = apply_box_prior(features, model)
```

### shot_mix_games {#shot_mix_games}

`shot_mix_games(plays: 'pl.DataFrame', player_logs: 'pl.DataFrame', *, travel: 'pl.DataFrame | None' = None) -> 'pl.DataFrame'`

Home court, rest, travel, opponent and shot places of every player-game.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `plays` | `DataFrame` |  | Play-by-play rows with `game_id`, `person_id`, `is_field_goal`, `is_made_shot`, `shot_value`, `shot_distance`, `y_legacy`, `is_assisted`, `is_putback`, `is_tip` and `sub_type` (`~sportsdataverse.nba.nba_loaders_extra.load_nba_stats_pbp`). |
| `player_logs` | `DataFrame` |  | Player game logs of the same games: `game_id`, `game_date`, `matchup`, `player_id`, `team_id` and the box counts. Rest is read from the games given, so give whole seasons. |
| `travel` | `DataFrame \| None` | `None` | One row per team and game with `game_id`, `team_id` (NBA ids) and `travel_km`, the distance from the team's game before: `~sportsdataverse.nba.nba_rest_travel.team_game_rest_travel` from 2017-18 on. Without it, or for a game it lacks, travel is null. |

**Returns**

One row per row of `player_logs`: `player_id` (Int64), `game_id` (Utf8), `opponent_id` (Int64), `home`, `back_to_back`, `opponent_back_to_back`, `travel` and `opponent_travel` (thousands of km) and `SHOT_MIX_COUNTS` (Float64).

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | NBA stats person id. |
| `game_id` | String | NBA stats game id, ten characters. |
| `opponent_id` | Int64 | NBA stats id of the other team. |
| `home` | Float64 | 1 at home, 0 away. |
| `back_to_back` | Float64 | 1 when the player's team also played the day before. |
| `opponent_back_to_back` | Float64 | 1 when the other team also played the day before. |
| `travel` | Float64 | How far the player's team came from its game before, in thousands of km; null when not given. |
| `opponent_travel` | Float64 | How far the other team came from its game before, in thousands of km; null when not given. |
| `shots` | Float64 | Field goal tries. |
| `threes` | Float64 | Three-point tries. |
| `rim` | Float64 | Two-point tries from 4 feet or closer. |
| `short_mid` | Float64 | Two-point tries from beyond 4 feet to 14 feet. |
| `long_mid` | Float64 | Two-point tries from beyond 14 feet. |
| `putbacks` | Float64 | Putback and tip tries. |
| `hooks` | Float64 | Hook shots tried. |
| `corner_threes` | Float64 | Three-point tries from below the break, level with the corners. |
| `made_twos` | Float64 | Two-pointers made. |
| `assisted_twos` | Float64 | Two-pointers made off an assist. |
| `made_threes` | Float64 | Three-pointers made. |
| `assisted_threes` | Float64 | Three-pointers made off an assist. |
| `ftm` | Float64 | Free throws made. |
| `fta` | Float64 | Free throw attempts. |
| `fga` | Float64 | Field goal attempts in the box score. |
| `ast` | Float64 | Assists of the player in the game. |
| `oreb` | Float64 | Offensive rebounds. |
| `dreb` | Float64 | Defensive rebounds. |
| `tov` | Float64 | Turnovers of the player in the game. |
| `blk` | Float64 | Shots the player blocked in the game. |

**Example**

```python
mix = shot_mix_games(load_nba_stats_pbp([2025]), logs)
```

### stat_line {#stat_line}

`stat_line(games: 'pl.DataFrame', memories: 'Mapping[str, StatMemory]', as_of: 'dt.date', season: 'int', *, seq: 'GameSequence | None' = None, states: 'Mapping[str, tuple[np.ndarray, np.ndarray]] | None' = None, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Every player's filtered, league-relative box line as of a date.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `games` | `DataFrame` |  | `player_stat_games` output. |
| `memories` | `Mapping[str, StatMemory]` |  | One `StatMemory` per stat of `STAT_EXPOSURE`. |
| `as_of` | `date` |  | The date; only games before it count. |
| `season` | `int` |  | The season (end year) the date belongs to. |
| `seq` | `GameSequence \| None` | `None` | The games' `GameSequence`, to reuse across dates. |
| `states` | `Mapping[str, tuple[ndarray, ndarray]] \| None` | `None` | `{stat: stat_state(...)}`, to reuse across dates. |
| `return_as_pandas` | `bool` | `False` | Return a `pandas.DataFrame` instead of polars. |

**Returns**

`player_id` (Int64) and `STAT_LINE_COLUMNS` (Float64): rates per 100 possessions relative to the league, `fg3m_rel` from the filtered attempts and percentage, `mpg_rel` in minutes.

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | NBA stats person id. |
| `pts_rel` | Float64 | Points per 100 possessions above the league rate, as remembered on the date. |
| `fg3m_rel` | Float64 | Three-pointers made per 100 possessions above the league rate, from the remembered attempts and percentage. |
| `fga_rel` | Float64 | Field goal attempts per 100 possessions above the league rate, as remembered on the date. |
| `fta_rel` | Float64 | Free throw attempts per 100 possessions above the league rate, as remembered on the date. |
| `ast_rel` | Float64 | Assists per 100 possessions above the league rate, as remembered on the date. |
| `oreb_rel` | Float64 | Offensive rebounds per 100 possessions above the league rate, as remembered on the date. |
| `dreb_rel` | Float64 | Defensive rebounds per 100 possessions above the league rate, as remembered on the date. |
| `stl_rel` | Float64 | Steals per 100 possessions above the league rate, as remembered on the date. |
| `blk_rel` | Float64 | Blocks per 100 possessions above the league rate, as remembered on the date. |
| `tov_rel` | Float64 | Turnovers per 100 possessions above the league rate, as remembered on the date. |
| `pf_rel` | Float64 | Personal fouls per 100 possessions above the league rate, as remembered on the date. |
| `mpg_rel` | Float64 | Minutes per game above the league mean, as remembered on the date. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If a stat has no memory. |

**Example**

```python
from sportsdataverse.nba.nba_box_prior import box_prior_features
from sportsdataverse.nba.nba_stat_memory import NBA_STAT_MEMORY, stat_line
line = stat_line(games, NBA_STAT_MEMORY, dt.date(2013, 1, 15), 2013)
feats = box_prior_features(logs_p, logs_t, possessions, bio, line=line)
```

### team_game_rates {#team_game_rates}

`team_game_rates(team_box: 'pl.DataFrame', *, periods: 'int | None' = None, league_id: 'str | None' = None, league: 'str | None' = None, regulation_periods: 'int | None' = None) -> 'pl.DataFrame'`

Four factors, possessions, ratings and pace for both teams of one game.

Dean Oliver's estimates on the `load_nba_team_boxscore` columns: possessions =
FGA - ORB + TOV + w FTA, averaged over the two teams, with w = 0.44 for NBA and WNBA and 0.475
for MBB and WBB (`sportsdataverse._common.possessions.ft_possession_weight`); eFG% =
(FGM + 0.5 3PM) / FGA; TOV% = TOV / (FGA + w FTA + TOV); ORB% = ORB / (ORB + opponent DRB); FT rate = FTA / FGA;
ORtg / DRtg per 100 possessions; pace per regulation length (48 minutes NBA; 40 WNBA, MBB and WBB). `TOV` is the team's player plus team turnovers:
`total_turnovers`, except that when it is null it is `turnovers + team_turnovers`, and when ESPN
has doubled the count (every NBA box of 2002-2012: `total_turnovers == 2 * team_turnovers`, e.g.
17/17/34 or 15/16/32) it is `team_turnovers`. Without the
`turnovers` / `team_turnovers` columns it is `total_turnovers` as given. For MBB and WBB
`TOV` is `turnovers` (`team_turnovers` in WBB 2009-2012, where the other two are 0), and a 0
is a real 0, except where the WBB box recorded none: in WBB before 2009 (and for a WBB box with
no `season`) and in a WBB game of any season whose two teams together show fewer than 5,
TOV%, possessions, ratings and pace are null, never computed from unrecorded turnovers. A
team's 0 in a game whose total is 5 or more stays 0. A zero denominator gives `null`.
The 2007-08 NBA regular season, whose boxes file rebounds one column over, is put right first
(it needs `season` and `total_rebounds`). NBA totals before 2021 also count team rebounds, so
offensive plus defensive falls short of `total_rebounds` there; both columns still equal the
players' sums, and `orb_pct` uses only them.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `team_box` | `DataFrame` |  | Exactly two rows (one per team) of one game in the `load_nba_team_boxscore` schema. |
| `periods` | `int \| None` | `None` | Highest period played (default: the regulation periods), for the pace denominator. |
| `league_id` | `str \| None` | `None` | Legacy alias: `"00"` NBA (48-minute regulation) / `"10"` WNBA (40). |
| `league` | `str \| None` | `None` | `"nba"`, `"wnba"`, `"mbb"` or `"wbb"` (default NBA); overtime is 5 minutes in all four. |
| `regulation_periods` | `int \| None` | `None` | The game's regulation periods (2 or 4); default `game_regulation_periods` for the league and the box's `season`. |

**Returns**

One row per `(game_id, team_id)` with `efg_pct, tov_pct, orb_pct, ft_rate, possessions, off_rtg, def_rtg, pace, total_turnovers, game_minutes`.

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | ESPN game id, the join key to the play-by-play and box-score frames. |
| `team_id` | Int64 | ESPN team id, the join key to the team box score. |
| `efg_pct` | Float64 | Effective field-goal percentage, (FGM + 0.5 x 3PM) / FGA; null with no attempts. |
| `tov_pct` | Float64 | Turnover rate, total turnovers / (FGA + 0.44 x FTA + total turnovers); null when the denominator is not positive or the box records no turnovers (WBB before 2009, or a WBB game whose two teams together show fewer than 5 turnovers). |
| `orb_pct` | Float64 | Offensive rebound rate, own ORB / (own ORB + opponent DRB); null when the denominator is not positive. |
| `ft_rate` | Float64 | Free-throw rate, FTA / FGA; null with no attempts. |
| `possessions` | Float64 | Oliver's possession estimate (FGA - ORB + total turnovers + 0.44 x FTA) averaged over the two teams; null when the box records no turnovers (WBB before 2009, or a WBB game whose two teams together show fewer than 5 turnovers). |
| `off_rtg` | Float64 | Points scored per 100 possessions; null when possessions are not positive. |
| `def_rtg` | Float64 | Points allowed per 100 possessions; null when possessions are not positive. |
| `pace` | Float64 | Possessions per regulation length (48 minutes NBA; 40 WNBA, MBB and WBB), overtime minutes included in the denominator; null when the box records no turnovers. |
| `total_turnovers` | Int64 | The team turnover count every rate above uses, player plus team turnovers; ESPN's doubled pre-2013 NBA total is repaired to the player count; college: the box turnovers (team_turnovers in WBB 2009-2012), null when not recorded (WBB before 2009, or a WBB game whose two teams together show fewer than 5 turnovers). |
| `game_minutes` | Int64 | Minutes played in the game: regulation (48 NBA, 40 WNBA and college) plus five per overtime. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `team_box` does not hold exactly two rows, or the rows are not two different `team_id` values of one `game_id`, or the league is unknown, or `league` contradicts `league_id`. |
| `polars.exceptions.ColumnNotFoundError` | If a required box-score column is missing. |

**Example**

```python
import polars as pl
from sportsdataverse.nba.nba_game_page import team_game_rates
from sportsdataverse.nba.nba_loaders import load_nba_team_boxscore
box = load_nba_team_boxscore([2025]).filter(pl.col("game_id") == 401766458)
team_game_rates(box).select("team_id", "efg_pct", "off_rtg", "pace")

# WNBA box (40-minute regulation)

team_game_rates(box, league_id="10")

# A women's college game from the halves era

from sportsdataverse.wbb.wbb_loaders import load_wbb_team_boxscore
box = load_wbb_team_boxscore([2010]).filter(pl.col("game_id") == 293170052)
team_game_rates(box, league="wbb", regulation_periods=2)
```

### team_second_chance_box {#team_second_chance_box}

`team_second_chance_box(pbp: 'pl.DataFrame', *, league: 'str | None' = None) -> 'pl.DataFrame'`

Second-chance possessions, field goals, free throws, points and assists per team and game (works mid-game).

As the module docstring defines them; `sc_pts` is the basketball game story's `second_chance_points`.
Join it to the team box on `game_id` and `team_id` (both Int32, as the releases carry them). Rows without
a `game_id` are dropped with a UserWarning.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | Plays in the hoopR / wehoop pbp schema, one or many games; see `second_chance_plays` (plus `athlete_id_2` for `sc_ast`'s passer test, read when present). |
| `league` | `str \| None` | `None` | `"nba"`, `"wnba"`, `"mbb"` or `"wbb"` (default NBA). |

**Returns**

Two rows per game with a play that names an offense (an empty frame with these columns otherwise):

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | ESPN game id, the join key to the play-by-play and box-score frames (Int32, as the releases carry it). |
| `team_id` | Int64 | ESPN team id, the join key to the team box score (Int32). |
| `opp_team_id` | Int64 | The opponent's team_id. |
| `sc_poss` | Int64 | Possessions with an offensive rebound (equals team_game_splits' second_chance_poss). |
| `sc_fga` | Int64 | Second-chance field-goal attempts: the offense's attempts after its first offensive rebound of the possession (a missed end-of-period heave left out, as the box leaves it out). |
| `sc_fgm` | Int64 | Second-chance field goals made. |
| `sc_fg3a` | Int64 | Second-chance three-point attempts. |
| `sc_fg3m` | Int64 | Second-chance threes made. |
| `sc_fta` | Int64 | Second-chance free-throw attempts (the offense's technical free throws in the window included). |
| `sc_ftm` | Int64 | Second-chance free throws made. |
| `sc_fg_pts` | Int64 | Second-chance field-goal points: 2 * sc_fgm + sc_fg3m. |
| `sc_ft_pts` | Int64 | Second-chance free-throw points: sc_ftm. |
| `sc_pts` | Int64 | Second-chance points from the running score: the rise of the offense's highest score so far on each play after its first offensive rebound, to the end of the possession. The basketball game story's second_chance_points. |
| `sc_ast` | Int64 | Assisted second-chance field goals (the make's text credits an assist and names the passer, athlete_id_2); a player's are the passes the player made. |
| `sc_pts_unattributed` | Int64 | sc_pts - sc_fg_pts - sc_ft_pts: 0 unless the feed's running score and its plays disagree (a stale or corrected score row). |
| `sc_fg_pct` | Float64 | sc_fgm / sc_fga; null without an attempt. |
| `sc_fg3_pct` | Float64 | sc_fg3m / sc_fg3a; null without an attempt. |
| `sc_ft_pct` | Float64 | sc_ftm / sc_fta; null without an attempt. |
| `sc_ppp` | Float64 | Second-chance points per second-chance possession, sc_pts / sc_poss; null without one. |
| `opp_sc_poss` | Int64 | The opponent's sc_poss. |
| `opp_sc_fga` | Int64 | The opponent's sc_fga. |
| `opp_sc_fgm` | Int64 | The opponent's sc_fgm. |
| `opp_sc_fg3a` | Int64 | The opponent's sc_fg3a. |
| `opp_sc_fg3m` | Int64 | The opponent's sc_fg3m. |
| `opp_sc_fta` | Int64 | The opponent's sc_fta. |
| `opp_sc_ftm` | Int64 | The opponent's sc_ftm. |
| `opp_sc_fg_pts` | Int64 | The opponent's sc_fg_pts. |
| `opp_sc_ft_pts` | Int64 | The opponent's sc_ft_pts. |
| `opp_sc_pts` | Int64 | The opponent's sc_pts. |
| `opp_sc_ast` | Int64 | The opponent's sc_ast. |
| `opp_sc_fg_pct` | Float64 | The opponent's sc_fg_pct. |
| `opp_sc_ppp` | Float64 | The opponent's sc_ppp. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If the league is unknown. |
| `polars.exceptions.ColumnNotFoundError` | If a column the count reads is missing. |

**Example**

```python
from sportsdataverse.nba.nba_loaders import load_nba_pbp, load_nba_team_boxscore
from sportsdataverse.nba.nba_second_chance import team_second_chance_box
sc = team_second_chance_box(load_nba_pbp([2025]))
load_nba_team_boxscore([2025]).join(sc, on=["game_id", "team_id"], how="left")

# Women's college, second-chance points allowed

from sportsdataverse.wbb.wbb_loaders import load_wbb_pbp
team_second_chance_box(load_wbb_pbp([2025]), league="wbb").select("team_id", "opp_sc_pts")
```

### team_second_chance_season {#team_second_chance_season}

`team_second_chance_season(team_box: 'pl.DataFrame') -> 'pl.DataFrame'`

Second-chance totals per team, season and season type, summed from `team_second_chance_box`.

The rates are recomputed from the sums, never averaged. Rows without a `game_id` are dropped with a
UserWarning.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `team_box` | `DataFrame` |  | `team_second_chance_box`'s rows with `season` and `season_type` (ESPN's: 2 regular, 3 post; any other kept as its own rows) joined on, and `points` (the team's points) when `sc_pts_share` is wanted. |

**Returns**

One row per `(season, season_type, team_id)` (an empty frame with these columns when there is none):

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, named by the year it ends (2025 is 2024-25; the WNBA season is its calendar year). |
| `season_type` | Int64 | ESPN season type: 2 regular season, 3 postseason (any other kept as its own rows). |
| `team_id` | Int64 | ESPN team id, the join key to the team box score (Int32). |
| `games` | Int64 | Games counted (team: game rows; player: games with a box row). |
| `sc_poss` | Int64 | Possessions with an offensive rebound (equals team_game_splits' second_chance_poss), summed over the season. |
| `sc_fga` | Int64 | Second-chance field-goal attempts: the offense's attempts after its first offensive rebound of the possession (a missed end-of-period heave left out, as the box leaves it out), summed over the season. |
| `sc_fgm` | Int64 | Second-chance field goals made, summed over the season. |
| `sc_fg3a` | Int64 | Second-chance three-point attempts, summed over the season. |
| `sc_fg3m` | Int64 | Second-chance threes made, summed over the season. |
| `sc_fta` | Int64 | Second-chance free-throw attempts (the offense's technical free throws in the window included), summed over the season. |
| `sc_ftm` | Int64 | Second-chance free throws made, summed over the season. |
| `sc_fg_pts` | Int64 | Second-chance field-goal points: 2 * sc_fgm + sc_fg3m, summed over the season. |
| `sc_ft_pts` | Int64 | Second-chance free-throw points: sc_ftm, summed over the season. |
| `sc_pts` | Int64 | Second-chance points from the running score: the rise of the offense's highest score so far on each play after its first offensive rebound, to the end of the possession. The basketball game story's second_chance_points. |
| `sc_ast` | Int64 | Assisted second-chance field goals (the make's text credits an assist and names the passer, athlete_id_2); a player's are the passes the player made, summed over the season. |
| `sc_pts_unattributed` | Int64 | sc_pts - sc_fg_pts - sc_ft_pts: 0 unless the feed's running score and its plays disagree (a stale or corrected score row), summed over the season. |
| `sc_fg_pct` | Float64 | sc_fgm / sc_fga; null without an attempt, from the season's sums. |
| `sc_fg3_pct` | Float64 | sc_fg3m / sc_fg3a; null without an attempt, from the season's sums. |
| `sc_ft_pct` | Float64 | sc_ftm / sc_fta; null without an attempt, from the season's sums. |
| `sc_ppp` | Float64 | Second-chance points per second-chance possession, sc_pts / sc_poss; null without one, from the season's sums. |
| `opp_sc_poss` | Int64 | The opponents' sc_poss over the season. |
| `opp_sc_fga` | Int64 | The opponents' sc_fga over the season. |
| `opp_sc_fgm` | Int64 | The opponents' sc_fgm over the season. |
| `opp_sc_fg3a` | Int64 | The opponents' sc_fg3a over the season. |
| `opp_sc_fg3m` | Int64 | The opponents' sc_fg3m over the season. |
| `opp_sc_fta` | Int64 | The opponents' sc_fta over the season. |
| `opp_sc_ftm` | Int64 | The opponents' sc_ftm over the season. |
| `opp_sc_fg_pts` | Int64 | The opponents' sc_fg_pts over the season. |
| `opp_sc_ft_pts` | Int64 | The opponents' sc_ft_pts over the season. |
| `opp_sc_pts` | Int64 | The opponents' sc_pts over the season. |
| `opp_sc_ast` | Int64 | The opponents' sc_ast over the season. |
| `opp_sc_fg_pct` | Float64 | The opponents' sc_fg_pct over the season. |
| `opp_sc_ppp` | Float64 | The opponents' sc_ppp over the season. |
| `sc_pts_per_game` | Float64 | sc_pts / games. |
| `sc_pts_share` | Float64 | sc_pts / points, the share of the team's points that were second-chance (null when the input carries no points column). |

**Raises**

| Exception | Description |
|---|---|
| `polars.exceptions.ColumnNotFoundError` | If `game_id`, `team_id`, `season`, `season_type` or a count is missing. |
| `ValueError` | If `season` or `season_type` is not a whole number (2.5 or "2.5", NaN, infinity or a string that is no number). |

**Example**

```python
import polars as pl
from sportsdataverse.nba.nba_loaders import load_nba_pbp, load_nba_team_boxscore
from sportsdataverse.nba.nba_second_chance import team_second_chance_box, team_second_chance_season
box = load_nba_team_boxscore([2025]).select("game_id", "team_id", "season", "season_type", pl.col("team_score").alias("points"))
games = team_second_chance_box(load_nba_pbp([2025])).join(box, on=["game_id", "team_id"])
team_second_chance_season(games).sort("sc_pts", descending=True)
```

### three_point_luck {#three_point_luck}

`three_point_luck(possessions: 'pl.DataFrame', plays: 'Mapping[int, pl.DataFrame]', season: 'int', *, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Points of each possession that came from threes going in more or less often than usual.

A shooter's usual rate is his makes over his attempts in this season and the three before, a season older counting
0.6 times as much, after adding 250 threes at the season's league rate. A possession's luck is three points times
makes less expected makes, over the threes taken in it; 0 without a three.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `possessions` | `DataFrame` |  | The season's possession rows with `game_id`, `period` and `possession_number`. |
| `plays` | `Mapping[int, DataFrame]` |  | Play-by-play rows by ending year with those three columns, `person_id`, `is_field_goal`, `shot_value` and `is_made_shot`: `~sportsdataverse.nba.nba_loaders.load_nba_stats_pbp`. Must hold `season`; up to three seasons before it are read when given, later ones never. Only regular-season games count. WNBA plays carry no `possession_number`, so they don't fit. |
| `season` | `int` |  | The season's ending year. |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of a polars one. |

**Returns**

`possessions` in its own order with one more column: |col_name |types |description | |:---|:---|:---| |`three_point_luck` |`float` |Points from threes less what these shooters usually get from them. |

| col_name | type | description |
|---|---|---|
| `three_point_luck` | Float64 | Points the possession's threes brought in above what these shooters usually get from them; 0 without a three. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `plays` has no rows for `season` or no regular-season three in it. |

**Example**

```python
import polars as pl
from sportsdataverse.nba import load_nba_stats_pbp, load_nba_stats_possessions, three_point_luck
plays = {y: load_nba_stats_pbp([y - 1]) for y in range(2023, 2027)}  # the loaders take the starting year
possessions = load_nba_stats_possessions([2025]).filter(pl.col("game_id").str.starts_with("002"))
possessions = three_point_luck(possessions, plays, 2026)
print(possessions["three_point_luck"].describe())
```

### tracking_box_prior {#tracking_box_prior}

`tracking_box_prior(box_prior: 'pl.DataFrame', tracking: 'pl.DataFrame', hustle: 'pl.DataFrame', targets: 'pl.DataFrame', season: 'int', *, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

A season's box priors with the defensive one corrected by hustle and tracking stats.

The box score sees steals, blocks and rebounds but not who contests, boxes out or protects the rim. Fourteen stats
of `nba_tracking_value` and `nba_stats_hustle` are read as rates a minute, each player's own padded with 400
league-average minutes. A ridge learns from the seasons before `season`, and from other players only, how far the
box prior was off a player's career RAPM. What it predicts for `season` is added to `d_box_prior`. Offense stays
as it is.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `box_prior` | `DataFrame` |  | `player_id`, `season`, `o_box_prior`, `d_box_prior` for `season` and the seasons before it, as `~sportsdataverse.nba.nba_joint_impact.joint_impact_season` takes them. |
| `tracking` | `DataFrame` |  | `~sportsdataverse.nba.nba_loaders.load_nba_tracking_value` rows of those seasons. |
| `hustle` | `DataFrame` |  | `~sportsdataverse.nba.nba_loaders_extra.load_nba_stats_hustle_player` rows of those seasons, the regular season's totals. |
| `targets` | `DataFrame` |  | `~sportsdataverse.nba.nba_box_prior.career_rapm_target` over earlier seasons only, centered on `season`. The tests used 2013-14 to the season before. |
| `season` | `int` |  | The season's ending year. |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of a polars one. |

**Returns**

The rows of `box_prior` for `season`, `d_box_prior` corrected, with one more column. Fewer than three seasons to learn from (before 2018-19), too few players to learn from, or a player without tracking stats gives a correction of 0. |col_name |types |description | |:---|:---|:---| |`d_tracking_correction` |`float` |What was added to `d_box_prior`, points per 100 possessions. |

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | NBA stats person id. |
| `season` | Int64 | Ending year of the season. |
| `o_box_prior` | Float64 | Offensive box prior, as it was given. |
| `d_box_prior` | Float64 | Defensive box prior with the correction added, points per 100 possessions (positive = good defense). |
| `d_tracking_correction` | Float64 | What the hustle and tracking stats added to the defensive box prior, points per 100 possessions. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `targets` holds `season` or a later one: it would tell the answer. |

**Example**

```python
import polars as pl
from sportsdataverse.nba import (
    load_nba_player_impact, load_nba_stats_hustle_player, load_nba_stats_possessions,
    load_nba_tracking_value, nba_player_ages, tracking_box_prior
)
from sportsdataverse.nba.nba_box_prior import career_rapm_target, season_gram
past = range(2014, 2026)
grams = {
    y: season_gram(load_nba_stats_possessions([y - 1]).filter(pl.col("game_id").str.starts_with("002")))
    for y in past
}
ages = pl.concat(nba_player_ages(f"{y - 1}-{y % 100}").with_columns(season=pl.lit(y)) for y in past)
targets = career_rapm_target(grams, ages, seasons=past, center=2026)
years = list(range(2016, 2027))
prior = load_nba_player_impact(years).filter(pl.col("season_type") == "Regular Season")
hustle = load_nba_stats_hustle_player([y - 1 for y in years])
corrected = tracking_box_prior(prior, load_nba_tracking_value(years), hustle, targets, 2026)
print(corrected.select("player_id", "d_box_prior", "d_tracking_correction").head())
```

### train_box_prior {#train_box_prior}

`train_box_prior(panel: 'pl.DataFrame', *, season: 'int', half_life: 'float' = 4.0, alpha: 'float' = 1.0, folds: 'int' = 5, features: 'Sequence[str] | None' = None) -> 'BoxPriorModel'`

Possession-weighted ridge of the career target on the box-prior features, cross-fit by player.

Fold `k`'s rule is fit on every row whose player is NOT in fold `k` (`player_id % folds`) and
is applied only to fold `k`'s players, so no player's prior saw his own target. Each row is
weighted by its possessions times the time weight of its season relative to `season`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `panel` | `DataFrame` |  | Training rows: `player_id`, `season`, `poss`, `def_poss`, `o_target`, `d_target` and `BOX_PRIOR_FEATURES`; seasons from `box_prior_training_seasons` (a row of `season` itself raises). |
| `season` | `int` |  | The season the prior is for. |
| `half_life` | `float` | `4.0` | Half-life of the row time weight, in seasons. |
| `alpha` | `float` | `1.0` | Ridge penalty on the standardized features. |
| `folds` | `int` | `5` | Player folds. |
| `features` | `Sequence[str] \| None` | `None` | The columns of `panel` the rule reads. Default `BOX_PRIOR_FEATURES`. |

**Returns**

A `BoxPriorModel`.

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `panel` holds a row of `season` or a fold has no training rows. |

**Example**

```python
from sportsdataverse.nba.nba_box_prior import apply_box_prior, train_box_prior
model = train_box_prior(panel, season=2015)
prior = apply_box_prior(features_2015, model)
```

### train_spm {#train_spm}

`train_spm(box_features: 'pl.DataFrame', rapm_target: 'pl.DataFrame', *, feature_names: 'list[str] | None' = None, alpha: 'float' = 100.0, weight: 'str | None' = None) -> 'SpmCoefficients'`

Ridge-fit box features onto `o_rapm` and `d_rapm` (two regressions).

The two models share the same feature matrix but separate target vectors,
producing independent offense and defense coefficient vectors.

The default fits every row with the same weight at `SPM_ALPHA`, the fit behind every
published `player_impact` SPM. `weight="min", alpha=SPM_ALPHA_WEIGHTED` is the opt-in
minute-weighted alternative. Low-minute players' per-100 rates and RAPM targets are both
noisy, so weighting by minutes widens the SPM (its spread about doubles). It is not the default
because, as the adjusted-RAPM prior, it fails the NBA producer's publish floor (see
`SPM_ALPHA_WEIGHTED`).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `box_features` | `DataFrame` |  | Per-player per-100 features. Must contain `player_id` and every column in *feature_names*. |
| `rapm_target` | `DataFrame` |  | Per-player RAPM target frame with columns `player_id`, `o_rapm`, and `d_rapm`. Only the rows whose `player_id` appears in *box_features* are used (inner join). |
| `feature_names` | `list[str] \| None` | `None` | Ordered list of feature columns to regress on. Defaults to `SPM_FEATURES` (= `_STATS` from `nba_box_logs`). |
| `alpha` | `float` | `100.0` | Ridge regularization strength (`sklearn.linear_model.Ridge`) on the raw per-100 features (with any weights normalized to mean 1). Defaults to `SPM_ALPHA`; pass `SPM_ALPHA_WEIGHTED` with `weight="min"`. Lower values approach OLS; higher values shrink toward zero. |
| `weight` | `str \| None` | `None` | `None` (the default) fits every row with the same weight. Otherwise, the column (of *box_features*, or of *rapm_target* when *box_features* lacks it) holding each row's sample weight, e.g. `"min"` or `"off_poss"`. |

**Returns**

`SpmCoefficients` with offense and defense coefficient vectors, intercepts, and the ordered `feature_names`.

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If *feature_names* lists a column absent from *box_features*, *rapm_target* is missing required columns, or the *weight* column is missing, negative, non-finite or sums to zero over the joined rows. |

**Example**

```python
from sportsdataverse.nba import train_spm
coef = train_spm(box_feats, rapm_ratings)

# With custom regularization, or the minute-weighted alternative

coef = train_spm(box_feats, rapm_ratings, alpha=50.0)
coef_weighted = train_spm(box_feats, rapm_ratings, weight="min", alpha=SPM_ALPHA_WEIGHTED)
```

### validate_model {#validate_model}

`validate_model(model: 'AnyModel', season_frames: 'list[pl.DataFrame]', *, model_name: 'str' = 'model', oracles: 'tuple[str, ...]' = ('retrodiction', 'reliability', 'cross_season', 'calibration'), seed: 'int' = 0, external_ratings: 'pl.DataFrame | None' = None, external_oracle: 'pl.DataFrame | None' = None, external_rating_col: 'str' = 'rating', external_oracle_col: 'str' = 'oracle_value', external_join: 'str' = 'id', walk_forward_horizon_days: 'int' = 14, walk_forward_min_games: 'int' = 15, reliability_prior_for: 'PriorBuilder | None' = None) -> 'ValidationReport'`

Run the selected oracles and assemble a `ValidationReport`.

`retrodiction`/`reliability`/`calibration` run on the pooled possessions
(all seasons concatenated); `cross_season` runs on the ordered per-season
frames. Any oracle not selected is left `None`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `model` | `AnyModel` |  | A fitted or unfitted RAPM-family estimator (`fit(X, y)` protocol). |
| `season_frames` | `list[DataFrame]` |  | Ordered list of per-season possession frames. All frames are concatenated into a single pooled frame for Oracles 1, 2, and 4. |
| `model_name` | `str` | `'model'` | Label written into the returned report and markdown card. |
| `oracles` | `tuple[str, ...]` | `('retrodiction', 'reliability', 'cross_season', 'calibration')` | Tuple of oracle names to run. Omit a name to skip that oracle and leave its result field `None`. Accepts `"external"` and `"walk_forward"` in addition to the four original names; the default tuple is unchanged, so existing callers are unaffected. |
| `seed` | `int` | `0` | RNG seed forwarded to each oracle for determinism. |
| `external_ratings` | `DataFrame \| None` | `None` | The model's own ratings frame -- required when `"external"` is in `oracles`. |
| `external_oracle` | `DataFrame \| None` | `None` | A loaded oracle frame (from `nba_oracle_data`) -- required when `"external"` is in `oracles`. |
| `external_rating_col` | `str` | `'rating'` | Rating column name in `external_ratings`. |
| `external_oracle_col` | `str` | `'oracle_value'` | Value column name in `external_oracle`. |
| `external_join` | `str` | `'id'` | `"id"` or `"name"`, forwarded to `external_validity`. |
| `walk_forward_horizon_days` | `int` | `14` | Forwarded to `walk_forward`. |
| `walk_forward_min_games` | `int` | `15` | Forwarded to `walk_forward` as `min_games_before_first_checkpoint`. |
| `reliability_prior_for` | `PriorBuilder \| None` | `None` | Forwarded to `reliability` as `prior_for`: a separate prior for each half. |

**Returns**

A `ValidationReport` whose fields are populated for every selected oracle and `None` for every skipped oracle.

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `"external"` is in `oracles` but `external_ratings` or `external_oracle` is `None`. |

**Example**

```python
from sportsdataverse.nba.nba_model_validation import (
    RidgeRapmModel, validate_model,
)

# season_frames is a list[pl.DataFrame] of possession stints
rep = validate_model(RidgeRapmModel(), season_frames, model_name="plain_rapm")
print(rep.retrodiction.game_margin_rmse)   # out-of-sample margin RMSE
print(rep.reliability.spearman_brown)      # split-half Spearman-Brown
print(rep.calibration)                     # None — RidgeRapmModel has no posterior

# Skip slow oracles when iterating quickly

rep = validate_model(
    RidgeRapmModel(), season_frames,
    oracles=("retrodiction", "reliability"),
)
print(rep.cross_season)   # None — not selected
```

### walk_forward {#walk_forward}

`walk_forward(model: 'AnyModel', possessions: 'pl.DataFrame', *, checkpoint_dates: 'list[datetime.date] | None' = None, horizon_days: 'int' = 14, min_games_before_first_checkpoint: 'int' = 15) -> 'WalkForwardResult'`

Oracle 6: time-ordered "predict tomorrow" retrodiction.

For each checkpoint date D: fit on games with `game_date <= D`, predict
games with `D < game_date <= D + horizon_days`, aggregate to
per-(game, team) margins -- reusing `_fit_on` / `_design_with_ids`
/ `predict_points` / `_team_game_margins` (the same machinery
`retrodiction` uses). `carry_forward_rmse` reapplies the PREVIOUS
checkpoint's fit (no refit) to the current window. `random_fold_rmse` is
`retrodiction`'s pooled game-margin RMSE on the same possessions.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `model` | `AnyModel` |  | A harness model (`RapmModel`/`RatingsModel`/`PriorModel`). |
| `possessions` | `DataFrame` |  | A season possession+lineup frame with `game_date` (from `compile_nba_season`), `game_id`, `offense_team_id`, `points`, and the ten lineup columns. |
| `checkpoint_dates` | `list[date] \| None` | `None` | Explicit checkpoint grid; derived from `possessions` via `horizon_days`/`min_games_before_first_checkpoint` when `None` (default). |
| `horizon_days` | `int` | `14` | Days-ahead prediction window per checkpoint (default 14). |
| `min_games_before_first_checkpoint` | `int` | `15` | Distinct-game-date index of the first checkpoint when deriving the default grid (default 15, "~game 15 of the season"). |

**Returns**

`WalkForwardResult`. All metrics `nan` and counts `0` when `possessions` is empty, lacks a `game_date` column, or the derived/given grid produces zero non-degenerate checkpoints.

**Example**

```python
from sportsdataverse.nba.nba_model_validation import RidgeRapmModel, walk_forward
res = walk_forward(RidgeRapmModel(), season_possessions)
print(res.game_margin_rmse, res.carry_forward_rmse, res.random_fold_rmse)
```

### win_prob_from_margin {#win_prob_from_margin}

`win_prob_from_margin(exp_margin: 'float', *, league_id: 'str' = '00') -> 'float'`

Home win probability from an expected margin (normal-CDF closed form).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `exp_margin` | `float` |  | Expected home-minus-away margin in points. |
| `league_id` | `str` | `'00'` | `"00"`/`"10"`/`"20"` -- selects the fitted margin sigma. |

**Returns**

Probability the home team wins, in `(0, 1)`.

**Example**

```python
from sportsdataverse.nba.nba_game_predict import win_prob_from_margin
win_prob_from_margin(5.0)
```

### wp_variants {#wp_variants}

`wp_variants(pbp: 'pl.DataFrame', market_home_prob: 'float | None' = None, *, league: 'str | None' = None, regulation_periods: 'int | None' = None, neutral_site: 'bool | None' = False) -> 'pl.DataFrame'`

Two extra per-play home WP columns for one game: naive (prior 0.5) and market-anchored.

Both rescore the plays with `~sportsdataverse.nba.nba_game_page.score_win_prob`, the same
in-game model as `home_win_prob`, with only the pregame prior swapped: 0.5 for
`home_win_prob_naive` (the game state alone: score, clock and possession), `market_home_prob` for
`home_win_prob_market`. End-of-game rows settle to 1 / 0 as in `score_win_prob`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | One game in the basketball pbp schema, as `score_win_prob` takes it. |
| `market_home_prob` | `float \| None` | `None` | The game's pregame no-vig market home WP (`game_lines` `market_home_wp_close`); `None` or NaN leaves `home_win_prob_market` null. |
| `league` | `str \| None` | `None` | `"nba"`, `"wnba"`, `"mbb"` or `"wbb"` (default NBA). |
| `regulation_periods` | `int \| None` | `None` | The game's regulation periods; see `score_win_prob`. |
| `neutral_site` | `bool \| None` | `False` | Passed to `score_win_prob` (it does not change a given prior). |

**Returns**

`game_id` (when present), `game_play_number` (when present), `home_win_prob_naive` and `home_win_prob_market`, one row per play in play order; empty with those columns for an empty `pbp`.

| col_name | type | description |
|---|---|---|
| `game_id` | Int32 / Int64 | ESPN game id, the join key to the play-by-play and the play_wp table (the dtype the pbp carries). |
| `game_play_number` | Int32 / Int64 | Play order within the game, as in the play-by-play (the dtype the pbp carries). |
| `home_win_prob_naive` | Float64 | Home win probability from the game state alone (score, clock and possession), the in-game model with a 0.5 prior. |
| `home_win_prob_market` | Float64 | Home win probability with the closing no-vig market WP as the prior; null without a line. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If the league is unknown, `market_home_prob` is outside [0, 1], or `pbp` holds more than one game. |
| `polars.exceptions.ColumnNotFoundError` | If a column `score_win_prob` needs is missing. |

**Example**

```python
import polars as pl
from sportsdataverse.nba.nba_game_lines import wp_variants
from sportsdataverse.nba.nba_loaders import load_nba_pbp
one = load_nba_pbp([2025]).filter(pl.col("game_id") == 401704638)
wp = wp_variants(one, 0.31, league="nba")

# Where the market prior moved the curve most

wp.with_columns((pl.col("home_win_prob_market") - pl.col("home_win_prob_naive")).alias("d")).sort("d")
```
