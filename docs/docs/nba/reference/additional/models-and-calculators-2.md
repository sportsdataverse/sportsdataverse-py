---
title: "NBA — additional Python functions — Models and calculators: box_prior–get_constants"
sidebar_label: "Models and calculators: box_prior–get_constants"
sidebar_position: 16
description: "NBA — additional Python functions — Models and calculators: box_prior–get_constants — function reference in sdv-py, the SportsDataverse Python package."
---
# NBA — additional Python functions — Models and calculators: box_prior–get_constants

### box_prior_features {#box_prior_features}

`box_prior_features(player_logs: 'pl.DataFrame', team_logs: 'pl.DataFrame', possessions: 'pl.DataFrame', bio: 'pl.DataFrame', *, game_ids: 'Sequence[str] | None' = None, pad_poss: 'float' = 1000.0, line: 'pl.DataFrame | None' = None, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

One season's box-prior features: league-relative, padded box rates plus player and lineup context.

Per-100 rates come from `~sportsdataverse.nba.nba_box_logs.box_features`. Each rate (and
minutes per game) is taken relative to the season's on-court-possession-weighted league mean and
padded toward it: `(x - league) * poss / (poss + pad_poss)`, `poss` the player's offensive
on-court possessions. Context: age (centered at 27, and squared), height relative to the league mean,
listed position (1-5, centered at 3), and the mean over his offensive possessions of his four
teammates' and five opponents' padded points, assists and rebounds per 100.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `player_logs` | `DataFrame` |  | Per-player-game box lines (`leaguegamelog` `P`). |
| `team_logs` | `DataFrame` |  | Per-team-game lines (`leaguegamelog` `T`). |
| `possessions` | `DataFrame` |  | The season's possession+lineup rows. |
| `bio` | `DataFrame` |  | `player_id` (Int64), `age`, `height_in`, `position_num` (Float64; nulls allowed). |
| `game_ids` | `Sequence[str] \| None` | `None` | Restrict logs and possessions to these games (a fold's training games: the leakage guard of the held-out and chronological tests). |
| `pad_poss` | `float` | `1000.0` | Padding possessions. |
| `line` | `DataFrame \| None` | `None` | Already filtered league-relative rates (`~sportsdataverse.nba.nba_stat_memory.stat_line`) to use instead of the padded window rates; a player without a row is league average. |
| `return_as_pandas` | `bool` | `False` | Return a `pandas.DataFrame` instead of polars. |

**Returns**

One row per player on court in `possessions`: `player_id` (Int64), `poss` / `def_poss` (Float64, on-court possessions), and `BOX_PRIOR_FEATURES` (Float64, no nulls).

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | NBA stats person id. |
| `poss` | Float64 | Offensive on-court possessions in the games used. |
| `def_poss` | Float64 | Defensive on-court possessions in the games used. |
| `pts_rel` | Float64 | pts per 100 possessions minus the season's on-court-possession-weighted league mean, padded toward it: (x - league) * poss / (poss + pad_poss), pad_poss 1,000 by default. |
| `fg3m_rel` | Float64 | fg3m per 100 possessions minus the season's on-court-possession-weighted league mean, padded toward it: (x - league) * poss / (poss + pad_poss), pad_poss 1,000 by default. |
| `fga_rel` | Float64 | fga per 100 possessions minus the season's on-court-possession-weighted league mean, padded toward it: (x - league) * poss / (poss + pad_poss), pad_poss 1,000 by default. |
| `fta_rel` | Float64 | fta per 100 possessions minus the season's on-court-possession-weighted league mean, padded toward it: (x - league) * poss / (poss + pad_poss), pad_poss 1,000 by default. |
| `ast_rel` | Float64 | ast per 100 possessions minus the season's on-court-possession-weighted league mean, padded toward it: (x - league) * poss / (poss + pad_poss), pad_poss 1,000 by default. |
| `oreb_rel` | Float64 | oreb per 100 possessions minus the season's on-court-possession-weighted league mean, padded toward it: (x - league) * poss / (poss + pad_poss), pad_poss 1,000 by default. |
| `dreb_rel` | Float64 | dreb per 100 possessions minus the season's on-court-possession-weighted league mean, padded toward it: (x - league) * poss / (poss + pad_poss), pad_poss 1,000 by default. |
| `stl_rel` | Float64 | stl per 100 possessions minus the season's on-court-possession-weighted league mean, padded toward it: (x - league) * poss / (poss + pad_poss), pad_poss 1,000 by default. |
| `blk_rel` | Float64 | blk per 100 possessions minus the season's on-court-possession-weighted league mean, padded toward it: (x - league) * poss / (poss + pad_poss), pad_poss 1,000 by default. |
| `tov_rel` | Float64 | tov per 100 possessions minus the season's on-court-possession-weighted league mean, padded toward it: (x - league) * poss / (poss + pad_poss), pad_poss 1,000 by default. |
| `pf_rel` | Float64 | pf per 100 possessions minus the season's on-court-possession-weighted league mean, padded toward it: (x - league) * poss / (poss + pad_poss), pad_poss 1,000 by default. |
| `mpg_rel` | Float64 | Minutes per game minus the league mean, padded as the rates are. |
| `age_c` | Float64 | (Age - 27) / 10, age from leaguedashplayerbiostats; 0 when unknown. |
| `age_c2` | Float64 | Square of age_c: the quadratic term of the aging curve. |
| `height_rel` | Float64 | Height in inches minus the season's possession-weighted league mean (a missing height takes the mean). |
| `position_c` | Float64 | Listed position on the 1-5 scale minus 3 (unknown = 0). |
| `tm_pts` | Float64 | Mean over the player's offensive possessions of their four teammates' padded points per 100 (pts_rel). |
| `tm_ast` | Float64 | Mean over the player's offensive possessions of their four teammates' padded assists per 100. |
| `tm_reb` | Float64 | Mean over the player's offensive possessions of their four teammates' padded rebounds per 100. |
| `opp_pts` | Float64 | Mean over the player's offensive possessions of the five defenders' padded points per 100. |
| `opp_ast` | Float64 | Mean over the player's offensive possessions of the five defenders' padded assists per 100. |
| `opp_reb` | Float64 | Mean over the player's offensive possessions of the five defenders' padded rebounds per 100. |

**Example**

```python
from sportsdataverse.nba.nba_box_prior import box_prior_features
feats = box_prior_features(logs["player"], logs["team"], possessions, bio)
```

### box_prior_training_seasons {#box_prior_training_seasons}

`box_prior_training_seasons(season: 'int', available: 'Iterable[int]') -> 'list[int]'`

The seasons a prior for `season` may learn from: earlier ones, or every other one through 2005.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `season` | `int` |  | The season (end year) the prior is for. |
| `available` | `Iterable[int]` |  | Seasons with a complete career-target fit (complete regular seasons). |

**Returns**

Sorted season list, never containing `season`.

### calibrate_pts_per_win {#calibrate_pts_per_win}

`calibrate_pts_per_win(team_season: 'pl.DataFrame') -> 'float'`

Regress team wins on season point margin; return points-per-marginal-win.

Fits `wins ~ total_margin` via ordinary least squares over one (or more,
pooled) season's team-level rows and returns `1 / slope` — the amount of
full-season point differential associated with one additional win. This is
`nba_war`'s `pts_per_win` input.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `team_season` | `DataFrame` |  | One row per team-season with `team_id` (any dtype), `wins` (numeric), and `total_margin` (numeric — the team's full-season point differential: points scored minus points allowed across all its games, NOT a per-game average). |

**Returns**

`float` points of season margin per marginal win.

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `team_season` has fewer than 3 rows (a degenerate regression), if `total_margin` has zero variance, or if the fitted slope is exactly zero (undefined points-per-win). |

**Example**

```python
from sportsdataverse.nba.nba_war import calibrate_pts_per_win
pts_per_win = calibrate_pts_per_win(team_standings)  # team_id/wins/total_margin
print(pts_per_win)
```

### calibrate_replacement_level {#calibrate_replacement_level}

`calibrate_replacement_level(ratings: 'pl.DataFrame', poss: 'pl.DataFrame', *, pts_per_win: 'float', target_total_war: 'float', rating_col: 'str' = 'rating', poss_col: 'str' = 'poss') -> 'float'`

Solve for the `replacement_level` that makes summed league WAR hit a target.

WAR is affine in `replacement_level`:
`war_i = (rating_i - replacement) * poss_i / 100 / pts_per_win`. Summed
over all players this is a single linear equation in `replacement_level`;
this function solves it in closed form (not an iterative search) for the
`replacement_level` that makes `sum(war_i) == target_total_war`.

`target_total_war` is a value the CALLER computes from real standings
(e.g. total league wins above a chosen replacement-team win percentage) —
this function does not assume or invent any such win-percentage convention.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `ratings` | `DataFrame` |  | Frame with `player_id` and `rating_col`. |
| `poss` | `DataFrame` |  | Frame with `player_id` and `poss_col` (possessions played, each counted once: see `nba_war`). |
| `pts_per_win` | `float` |  | Points of season margin per marginal win (`calibrate_pts_per_win`'s output). |
| `target_total_war` | `float` |  | The desired sum of every player's WAR. |
| `rating_col` | `str` | `'rating'` | Column in `ratings` holding the per-100-possession rating. |
| `poss_col` | `str` | `'poss'` | Column in `poss` holding total possessions played. |

**Returns**

`float` replacement_level solving the equation exactly.

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `ratings` and `poss` share no `player_id` (an inner join on two non-empty frames producing zero rows — a probable id-source/dtype mismatch), or if the resulting total possession weight sums to zero (the equation is then degenerate). |

**Example**

```python
from sportsdataverse.nba.nba_war import calibrate_replacement_level
repl = calibrate_replacement_level(
    ratings, poss, pts_per_win=250.0, target_total_war=300.0,
)
```

### career_blend {#career_blend}

`career_blend(ratings: 'pl.DataFrame', on_court: 'pl.DataFrame', box_prior: 'pl.DataFrame', *, weight: 'float', half: 'tuple[float, float]' = (10000.0, 6000.0)) -> 'pl.DataFrame'`

Move projections toward a blend of box score and plus-minus that trusts plus-minus more as a career grows.

On each side the blend is `h` times the plus-minus and `1 - h` times the box prior, with `h` the faded
possessions over themselves plus `half`. `weight` of its gap to `joint_impact` is added to
`projected_rating`; the gap is centered, so the league's level stays.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `ratings` | `DataFrame` |  | A season of `~sportsdataverse.nba.nba_joint_impact.joint_impact_season`. |
| `on_court` | `DataFrame` |  | The same season of `fading_rapm` without a prior. |
| `box_prior` | `DataFrame` |  | `player_id`, `season`, `o_box_prior`, `d_box_prior`. |
| `weight` | `float` |  | How far projections move, 0 to 1. |
| `half` | `tuple[float, float]` | `(10000.0, 6000.0)` | Faded possessions at which both count the same, offense and defense. |

**Returns**

`ratings` with `o_career_blend` and `d_career_blend`, null without a box prior, and a new `projected_rating`.

| col_name | type | description |
|---|---|---|
| `projected_rating` | Float64 | Next season's rating, moved toward the blend. |
| `o_career_blend` | Float64 | Offense: plus-minus and box prior together, plus-minus counting more the longer the career, points per 100 possessions. |
| `d_career_blend` | Float64 | Defense: the same blend (positive = good defense). |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `weight` is outside [0, 1]. |

**Example**

```python
rows = career_blend(ratings, fading_rapm(grams, 2026, decay=0.6), box_prior, weight=0.15)
```

### career_rapm_target {#career_rapm_target}

`career_rapm_target(grams: 'Mapping[int, SeasonGram]', ages: 'pl.DataFrame', *, seasons: 'Sequence[int]', center: 'int', half_life: 'float' = 4.0, penalty: 'float | None' = None, toward: 'pl.DataFrame | None' = None, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Age-adjusted, time-weighted career RAPM over `seasons`: the box prior's training target.

One ridge fit over every possession of `seasons`. Each player has one offensive and one defensive
career coefficient (penalty `penalty`, the plain-RAPM per-possession penalty by default); the
on-court players' ages enter through a quadratic aging curve per side, and each season has its own
points-per-possession level (both unpenalized). A season's possessions are weighted
`0.5 ** (|t - center| / half_life)`, so the career rating leans toward the seasons near
`center`. The fit is assembled from the per-season `SeasonGram` blocks (no possession is
re-read) and solved by one Cholesky factorization.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `grams` | `Mapping[int, SeasonGram]` |  | `{season: SeasonGram}`; must hold every season of `seasons`. |
| `ages` | `DataFrame` |  | `player_id` (Int64), `season` (Int64), `age` (Float64) rows. A missing age is taken as `BOX_PRIOR_AGE_CENTER`. |
| `seasons` | `Sequence[int]` |  | The seasons to fit over. |
| `center` | `int` |  | The season the time weight is centered on (the season the prior is for). |
| `half_life` | `float` | `4.0` | Half-life of the time weight, in seasons. |
| `penalty` | `float \| None` | `None` | Ridge penalty on the career coefficients; default the NBA plain-RAPM penalty. |
| `toward` | `DataFrame \| None` | `None` | What a career is shrunk to instead of 0: `player_id`, `o_toward` and `d_toward` in points per 100 possessions, such as the average of a first box prior fitted to this target. A player it lacks goes to 0. |
| `return_as_pandas` | `bool` | `False` | Return a `pandas.DataFrame` instead of polars. |

**Returns**

One row per player-season of `seasons`: `player_id` (Int64), `season` (Int64), `o_target` / `d_target` (Float64, per 100, `d` positive = good defense), `off_poss` / `def_poss` (Float64, that season's possessions).

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | NBA stats person id. |
| `season` | Int64 | Season (end year) of the row. |
| `o_target` | Float64 | Career offensive RAPM per 100 plus the league aging curve at the player's age that season: the box prior's offensive target. |
| `d_target` | Float64 | Career defensive RAPM per 100 (positive = good defense) plus the defensive aging curve at their age that season. |
| `off_poss` | Float64 | Offensive possessions that season. |
| `def_poss` | Float64 | Defensive possessions that season. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `seasons` is empty or a season has no gram. |

**Example**

```python
from sportsdataverse.nba.nba_box_prior import box_prior_training_seasons, career_rapm_target
train = box_prior_training_seasons(2015, grams)
target = career_rapm_target(grams, ages, seasons=train, center=2015)
```

### center_current_impact {#center_current_impact}

`center_current_impact(ratings: 'pl.DataFrame', possessions: 'pl.DataFrame', *, window_days: 'int' = 365, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Shift current impact so 0 is the league average on each date.

On each `as_of`, the average offense rating (weighted by offensive possessions) and the average defense
rating (weighted by defensive possessions) of the games in the `window_days` before the date are subtracted
from every player on that date. The window, not the season so far, sets the weights, so opening night is
centered too and the shift moves slowly. Every player on a date moves by the same amount: ranks and gaps on a
date do not change, and only games before the date are read. `o_prior` / `d_prior` move with the ratings,
so `o_current_impact - o_prior` is still the filter's deviation.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `ratings` | `DataFrame` |  | `nba_current_impact` rows, or a table with its `as_of`, `player_id`, `o_current_impact`, `d_current_impact`, `current_impact`, `o_prior` and `d_prior`. |
| `possessions` | `DataFrame` |  | The possessions the ratings were built from, covering `window_days` before every date. Pass the same season type as the filter read. |
| `window_days` | `int` | `365` | Days of games before each date that set the average (default `CURRENT_IMPACT_PRIOR_WINDOW_DAYS`). |
| `return_as_pandas` | `bool` | `False` | Return a `pandas.DataFrame` instead of polars. |

**Returns**

`ratings` with the five rating columns shifted; same rows, order and columns.

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | NBA stats person id. |
| `as_of` | Date | The rating date: only games dated strictly before it are used. |
| `season` | Int64 | Season (end year) of the last game before as_of. |
| `o_current_impact` | Float64 | Expected offensive impact per 100 on as_of, against the average offensive possession of the games in the window before it (0 = league average). |
| `d_current_impact` | Float64 | Expected defensive impact per 100 on as_of (positive = good defense), against the average defensive possession of the games in the window before it (0 = league average). |
| `current_impact` | Float64 | o_current_impact + d_current_impact; 0 = league average. |
| `o_prior` | Float64 | The offensive box prior in force on as_of, per 100, less the same shift as o_current_impact. |
| `d_prior` | Float64 | The defensive box prior in force on as_of, per 100 (positive = good defense), less the same shift as d_current_impact. |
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
| `ValueError` | If a date has no possessions by its rated players in the window, so has no average. |

**Example**

```python
from sportsdataverse.nba import center_current_impact, nba_current_impact
cur = center_current_impact(nba_current_impact(possessions, priors, "2025-03-01"), possessions)
print(cur.sort("current_impact", descending=True).head())
```

### coached_seasons {#coached_seasons}

`coached_seasons(games: 'pl.DataFrame', coaches: 'pl.DataFrame') -> 'pl.DataFrame'`

The seasons each player began under another coach of the team he ended the season before with.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `games` | `DataFrame` |  | One row per player-game: `player_id`, `team_id`, `season` and `game_date`. |
| `coaches` | `DataFrame` |  | One row per run of games of a head coach: `season`, `team_id`, `coach_id` and `first_date`. |

**Returns**

`player_id` and `coached_seasons`, a list of ending years, for every player of `games`. A player who changed teams isn't listed for it: `~sportsdataverse.nba.nba_joint_impact_steps.moved_seasons` has him.

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | NBA stats person id. |
| `coached_seasons` | List | Ending years of the seasons the player began with the same team as he ended his last one, but under another coach. |

**Example**

```python
players = bio.join(moved_seasons(games), on="player_id", how="left")
players = players.join(coached_seasons(games, coaches), on="player_id", how="left")
```

### combine_box_priors {#combine_box_priors}

`combine_box_priors(base: 'pl.DataFrame', changes: 'Mapping[str, tuple[pl.DataFrame, pl.DataFrame]]', amounts: 'Mapping[str, float]') -> 'pl.DataFrame'`

One box prior from several: the base plus an amount of each change.

A change is the difference between two priors that differ in one step, so steps that overlap can be weighed together
instead of picking one of them. The amounts are fitted on next season's games with the rating's other settings.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `base` | `DataFrame` |  | `player_id`, `season`, `o_box_prior`, `d_box_prior`. |
| `changes` | `Mapping[str, tuple[DataFrame, DataFrame]]` |  | By name, the priors with and without the step, both with those columns. A player missing from either keeps what he has. |
| `amounts` | `Mapping[str, float]` |  | By name, how much of the change to add; 1 takes all of it. |

**Returns**

`base` with new `o_box_prior` and `d_box_prior`.

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | NBA stats person id. |
| `season` | Int64 | Ending year of the season. |
| `o_box_prior` | Float64 | Offensive box prior with the amount of every change added, points per 100 possessions. |
| `d_box_prior` | Float64 | Defensive box prior with the amount of every change added, points per 100 possessions (positive = good defense). |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If a change has no amount, an amount has no change, or a frame lists a player-season twice. |

**Example**

```python
prior = combine_box_priors(window, {"playoffs": (with_playoffs, window)}, {"playoffs": 0.5})
```

### combined_stat_line {#combined_stat_line}

`combined_stat_line(inputs: 'CombineInputs', combiner: 'StatCombiner | None', as_of: 'dt.date', season: 'int', *, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Every player's combined, league-relative box line as of a date.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `inputs` | `CombineInputs` |  | The games' `CombineInputs`. |
| `combiner` | `StatCombiner \| None` |  | The season's `fit_stat_combiner` output. `None` gives the `~sportsdataverse.nba.nba_stat_memory.stat_line` of `NBA_STAT_MEMORY`. |
| `as_of` | `date` |  | The date; only games before it count. |
| `season` | `int` |  | The season (end year) the date belongs to. |
| `return_as_pandas` | `bool` | `False` | Return a `pandas.DataFrame` instead of polars. |

**Returns**

`player_id` (Int64) and `~sportsdataverse.nba.nba_stat_memory.STAT_LINE_COLUMNS` (Float64), as `stat_line` returns them.

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | NBA stats person id. |
| `pts_rel` | Float64 | Points per 100 possessions above the league rate, as the fitted combiner estimates it for the date. |
| `fg3m_rel` | Float64 | Three-pointers made per 100 possessions above the league rate, from the combined attempts and percentage. |
| `fga_rel` | Float64 | Field goal attempts per 100 possessions above the league rate, as the fitted combiner estimates it for the date. |
| `fta_rel` | Float64 | Free throw attempts per 100 possessions above the league rate, as the fitted combiner estimates it for the date. |
| `ast_rel` | Float64 | Assists per 100 possessions above the league rate, as the fitted combiner estimates it for the date. |
| `oreb_rel` | Float64 | Offensive rebounds per 100 possessions above the league rate, as the fitted combiner estimates it for the date. |
| `dreb_rel` | Float64 | Defensive rebounds per 100 possessions above the league rate, as the fitted combiner estimates it for the date. |
| `stl_rel` | Float64 | Steals per 100 possessions above the league rate, as the fitted combiner estimates it for the date. |
| `blk_rel` | Float64 | Blocks per 100 possessions above the league rate, as the fitted combiner estimates it for the date. |
| `tov_rel` | Float64 | Turnovers per 100 possessions above the league rate, as the fitted combiner estimates it for the date. |
| `pf_rel` | Float64 | Personal fouls per 100 possessions above the league rate, as the fitted combiner estimates it for the date. |
| `mpg_rel` | Float64 | Minutes per game above the league mean, as the fitted combiner estimates it for the date. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If the combiner was fitted for another season, or lacks a stat. |

**Example**

```python
from sportsdataverse.nba.nba_box_prior import box_prior_features
line = combined_stat_line(inputs, combiner, dt.date(2013, 1, 15), 2013)
feats = box_prior_features(logs_p, logs_t, possessions, bio, line=line)
```

### current_impact_prior {#current_impact_prior}

`current_impact_prior(player_logs: 'pl.DataFrame', team_logs: 'pl.DataFrame', possessions: 'pl.DataFrame', bio: 'pl.DataFrame', model: 'BoxPriorModel', as_of: 'dt.date | str', *, window_days: 'int' = 365, pad_poss: 'float | None' = None, line: 'pl.DataFrame | None' = None, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

The box prior v2 as of a date: features from the box lines of the `window_days` before it.

Only games dated before `as_of` (and on or after `as_of - window_days`) are read, so the prior holds
nothing from the date itself or later. The logs and possessions may span two seasons.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `player_logs` | `DataFrame` |  | Per-player-game box lines (`leaguegamelog` `P`) with `game_id` and `game_date`. |
| `team_logs` | `DataFrame` |  | Per-team-game lines (`leaguegamelog` `T`). |
| `possessions` | `DataFrame` |  | Possession+lineup rows of the same games (`game_id`, `points`, the lineups). |
| `bio` | `DataFrame` |  | `player_id`, `age`, `height_in`, `position_num` for the season of `as_of`. |
| `model` | `BoxPriorModel` |  | The `~sportsdataverse.nba.nba_box_prior.BoxPriorModel` for that season (one that did not learn from it: `~sportsdataverse.nba.nba_box_prior.box_prior_training_seasons`). |
| `as_of` | `date \| str` |  | The date the prior is for. |
| `window_days` | `int` | `365` | Days of box lines to score. |
| `pad_poss` | `float \| None` | `None` | The features' padding possessions (the `pad_poss` the `model` was trained at). Default the NBA's `~sportsdataverse.nba.nba_box_prior.BOX_PRIOR_PAD_POSS`; WNBA possessions need theirs passed (or `~sportsdataverse.wnba.wnba_current_impact.wnba_current_impact_prior`). |
| `line` | `DataFrame \| None` | `None` | The players' filtered box line as of the same `as_of` (`~sportsdataverse.nba.nba_stat_memory.stat_line`), used instead of the window's rates. The window still sets who is rated and the lineup context. `model` must be trained on features built the same way: a rule learned on window rates does not fit filtered ones. |
| `return_as_pandas` | `bool` | `False` | Return a `pandas.DataFrame` instead of polars. |

**Returns**

`CURRENT_IMPACT_PRIOR_SCHEMA`: one row per player on court in the window, `prior_date` = `as_of`, `o_prior` / `d_prior` per 100 (`d` positive = good defense). Zero rows when the window has no games.

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | NBA stats person id. |
| `prior_date` | Date | The date the prior is for: it reads only box lines of games dated before it (and within the window before it). |
| `o_prior` | Float64 | Box prior v2 offense per 100, scored on the window's box lines with the season's out-of-fold rule. |
| `d_prior` | Float64 | Box prior v2 defense per 100 (positive = good defense), scored the same way. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `game_id` has a different dtype in the logs and the possessions, or the window has games but none of their possessions (a silent empty prior otherwise; a window game without possessions is left out of the box lines too, so both come from the same games), or the possessions are not NBA games and `pad_poss` is not given (the NBA padding would apply). |

**Example**

```python
from sportsdataverse.nba.nba_current_impact import current_impact_prior
prior = current_impact_prior(logs_p, logs_t, possessions, bio, model_2025, "2024-10-22")
```

### darko_forecast_accuracy {#darko_forecast_accuracy}

`darko_forecast_accuracy(panel: 'pl.DataFrame', ages: 'pl.DataFrame', *, aging_curve: 'AgingCurve | None' = None, process_var: 'float | None' = None, obs_base: 'float | None' = None, rating_penalty: 'float | None' = None, min_history: 'int' = 1) -> 'ForecastResult'`

Holdout forecast accuracy: for each transition, forecast N+1 from history <= N vs actual.

For each player and each split at index `t` (prefix seasons `0..t` used to forecast
season `t+1`), run the Kalman filter on the prefix then forecast; the baseline is
carry-forward (`ratings[t]`).  Global `aging_curve` and `(q, obs_base)` are fit on
the full panel (low-dim parameters — standard practice; the holdout is on each player's
rating-history prefix).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `panel` | `DataFrame` |  | `player_id`, `season`, `rating` (+ optional `weight`) panel. |
| `ages` | `DataFrame` |  | `player_id`, `season`, `age`. |
| `aging_curve` | `AgingCurve \| None` | `None` | Fitted `AgingCurve`; fit from `panel` if None. |
| `process_var` | `float \| None` | `None` | Kalman process variance `q`; MLE-fit from `panel` if None. |
| `obs_base` | `float \| None` | `None` | Kalman base observation variance; MLE-fit from `panel` if None. |
| `rating_penalty` | `float \| None` | `None` | Ridge penalty behind the ratings, as in `nba_darko`. The forecast is then of skill, while the rating it is compared with is still shrunken. |
| `min_history` | `int` | `1` | Minimum prefix length before a forecast is scored (default 1). |

**Returns**

`ForecastResult` with `forecast_rmse` / `forecast_corr` vs the actual next-season rating, `baseline_rmse` = carry-forward RMSE, and `n_forecasts` (total held-out transitions across all players).

**Example**

```python
from sportsdataverse.nba.nba_darko import darko_forecast_accuracy
res = darko_forecast_accuracy(rating_panel, ages_panel)
print(res.forecast_rmse, res.baseline_rmse, res.forecast_corr)

# Pass pre-fitted params to skip the global MLE step

from sportsdataverse.nba.nba_darko import fit_aging_curve, _fit_noise_params
curve = fit_aging_curve(panel, ages)
q, ob = _fit_noise_params(panel, ages, curve)
res = darko_forecast_accuracy(panel, ages, aging_curve=curve, process_var=q, obs_base=ob)
```

### decay_weights {#decay_weights}

`decay_weights(game_date: 'pl.Series', asof: 'datetime.date | None', half_life_days: 'float') -> 'np.ndarray'`

Exponential time-decay sample weights `w = 0.5 ** (days_ago / half_life)`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `game_date` | `Series` |  | Per-possession game dates (`pl.Date` Series), aligned row-for-row with the design the weights will be applied to. |
| `asof` | `date \| None` |  | Reference "today". `None` disables decay (all weights `1.0`). Games dated after `asof` are clamped to `days_ago = 0` (weight `1.0`); callers that want a strict as-of cutoff must filter first. |
| `half_life_days` | `float` |  | Days at which a possession's weight halves. Must be > 0. |

**Returns**

Float64 array of weights, one per row of `game_date`.

**Example**

```python
import datetime
import polars as pl
from sportsdataverse.nba.nba_rapm_variants import decay_weights

dates = pl.Series("game_date", [datetime.date(2023, 1, 1)])
w = decay_weights(dates, datetime.date(2023, 1, 31), half_life_days=30.0)
print(round(float(w[0]), 3))  # 0.5
```

### entry_profile {#entry_profile}

`entry_profile(player_ids: 'pl.Series', season: 'int', ages: 'pl.DataFrame', players: 'pl.DataFrame | None') -> 'pl.DataFrame'`

What is known of newcomers before their first game, each number 0 for the usual newcomer or when unknown.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `player_ids` | `Series` |  | Who to look up. |
| `season` | `int` |  | The season they enter, by ending year. |
| `ages` | `DataFrame` |  | `player_id`, `season`, `age`. |
| `players` | `DataFrame \| None` |  | `player_id`, `draft_pick` (overall; null when undrafted) and `height_in`, one row per player. |

**Returns**

`player_id`, `draft` (1 for the first pick, falling with the log of the slot to 0 at 61 and for the undrafted), `age` (years from 23, over 3) and `height` (inches from 79, over 3.5).

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | NBA stats person id. |
| `draft` | Float64 | Draft slot: 1 for the first pick, falling with the log of the slot to 0 for the undrafted. |
| `age` | Float64 | Age on entry, years from 23, over 3; 0 when unknown. |
| `height` | Float64 | Height, inches from 79, over 3.5; 0 when unknown. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `players` is missing or lists a player twice. |

**Example**

```python
entry_profile(pl.Series([1641705]), 2024, ages, players)
```

### estimated_impact {#estimated_impact}

`estimated_impact(ratings: 'pl.DataFrame', box_prior: 'pl.DataFrame') -> 'pl.DataFrame'`

Add what the box score alone says of each player, beside the rating that also read the lineups and his past.

The two differ where the lineups, or earlier seasons, disagree with the box score.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `ratings` | `DataFrame` |  | Rows of `~sportsdataverse.nba.nba_joint_impact.joint_impact_season`. |
| `box_prior` | `DataFrame` |  | The box prior those ratings read: `player_id`, `season`, `o_box_prior`, `d_box_prior`. |

**Returns**

`ratings` with `o_estimated_impact`, `d_estimated_impact` and `estimated_impact` in points per 100 possessions, centered over each season's possessions; null for a player without both sides of a box prior.

| col_name | type | description |
|---|---|---|
| `o_estimated_impact` | Float64 | Offense as the box score alone has it, points per 100 possessions above the season's average. |
| `d_estimated_impact` | Float64 | Defense as the box score alone has it (positive = good defense). |
| `estimated_impact` | Float64 | Offense and defense of the estimate together, points per 100 possessions. |

**Example**

```python
rows = estimated_impact(ratings, box_prior)
rows.with_columns(beyond=pl.col("joint_impact") - pl.col("estimated_impact")).sort("beyond")
```

### expected_possessions {#expected_possessions}

`expected_possessions(home_pace: 'float', away_pace: 'float', *, league_id: 'str' = '00', avg_pace: 'float | None' = None) -> 'float'`

Expected regulation possessions for a matchup: `home_pace * away_pace / avg_pace`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `home_pace` | `float` |  | Home team's adjusted pace (possessions per regulation game). |
| `away_pace` | `float` |  | Away team's adjusted pace. |
| `league_id` | `str` | `'00'` | `"00"` NBA / `"10"` WNBA / `"20"` G-League -- selects the default average pace. |
| `avg_pace` | `float \| None` | `None` | The season's average pace. `None` uses the league constant, the 2024 average. |

**Returns**

Expected possessions for the matchup in regulation.

**Example**

```python
from sportsdataverse.nba.nba_game_predict import expected_possessions
expected_possessions(100.0, 98.0)
```

### external_validity {#external_validity}

`external_validity(ratings: 'pl.DataFrame', oracle: 'pl.DataFrame', *, rating_col: 'str', oracle_col: 'str', join: 'str' = 'id', ratings_id_col: 'str' = 'player_id', oracle_id_col: 'str' = 'player_id', ratings_name_col: 'str' = 'player_name', oracle_name_col: 'str' = 'player_name', n_permutations: 'int' = 200, seed: 'int' = 0) -> 'ExternalValidityResult'`

Oracle 5: correlate a model's ratings against a published external metric.

`join="id"` inner-joins on `ratings_id_col`/`oracle_id_col` (both
cast to Int64 defensively, per the project's join-key dtype discipline).
`join="name"` normalizes both name columns with
`~sportsdataverse.nba.nba_oracle_data.normalize_player_name` and
inner-joins on the normalized key -- the DARKO-family case: no shared id,
a brittle display-name join whose `coverage_pct` is the signal to watch.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `ratings` | `DataFrame` |  | The model's own per-player ratings frame (from `nba_rapm`, `nba_adj_rapm`, `nba_spm`, `nba_darko`, etc.). |
| `oracle` | `DataFrame` |  | A tidy oracle frame from one of the `nba_oracle_data` loaders. |
| `rating_col` | `str` |  | Column in `ratings` holding the model's rating value. |
| `oracle_col` | `str` |  | Column in `oracle` holding the published metric value. |
| `join` | `str` | `'id'` | `"id"` (default) or `"name"`. |
| `ratings_id_col` | `str` | `'player_id'` | Player-id column name in `ratings` (`join="id"`). |
| `oracle_id_col` | `str` | `'player_id'` | Player-id column name in `oracle` (`join="id"`). |
| `ratings_name_col` | `str` | `'player_name'` | Player-name column name in `ratings` (`join="name"`). |
| `oracle_name_col` | `str` | `'player_name'` | Player-name column name in `oracle` (`join="name"`). |
| `n_permutations` | `int` | `200` | Number of random shuffles for the self-computed null ceiling. |
| `seed` | `int` | `0` | RNG seed for the permutation shuffle. |

**Returns**

`ExternalValidityResult`. `corr` and `permutation_p95` are `nan` when fewer than 3 rows matched; `coverage_pct` is `0.0` when `ratings` is empty.

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `join` is not `"id"` or `"name"`. |

**Example**

```python
import polars as pl
from sportsdataverse.nba.nba_oracle_data import load_rapm_ryan_davis
from sportsdataverse.nba.nba_model_validation import external_validity

oracle = load_rapm_ryan_davis(f"{oracle_dir}/rapm_ryan_davis.csv").filter(
    pl.col("season") == "2022-23"
)
res = external_validity(ratings, oracle, rating_col="rapm", oracle_col="RAPM")
print(res.corr, res.coverage_pct)

# A name-keyed family (DARKO)

res = external_validity(
    ratings, darko_oracle, rating_col="projected_rating", oracle_col="dpm",
    join="name", ratings_name_col="player_name", oracle_name_col="player_name",
)
```

### fading_rapm {#fading_rapm}

`fading_rapm(grams: 'Mapping[int, SeasonGram]', season: 'int', *, decay: 'float', penalty: 'float' = 3000.0, prior: 'pl.DataFrame | None' = None) -> 'pl.DataFrame'`

Plus-minus over every season given up to `season`, each older one counting `decay` times as much.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `grams` | `Mapping[int, SeasonGram]` |  | `~sportsdataverse.nba.nba_box_prior.season_gram` by season. Seasons after `season` are left out. With one season this is an ordinary regularized plus-minus. |
| `season` | `int` |  | The season rated. |
| `decay` | `float` |  | Weight of a season against the one after it, above 0 and at most 1. |
| `penalty` | `float` | `3000.0` | Ridge penalty in possessions. |
| `prior` | `DataFrame \| None` | `None` | What ratings are pulled toward: `player_id`, `o_prior`, `d_prior` per 100 possessions. Zero without it, and for players it lacks. |

**Returns**

One row per player of `season`: `player_id`, `season`, `o_fading_rapm`, `d_fading_rapm` per 100 possessions (above zero is good on both sides) and `faded_poss`, possessions on both sides over the seasons with the same weights.

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | NBA stats person id. |
| `season` | Int64 | Ending year of the season. |
| `o_fading_rapm` | Float64 | Offensive plus-minus over the seasons given, older ones counting less, points per 100 possessions. |
| `d_fading_rapm` | Float64 | Defensive plus-minus over the same seasons, points per 100 possessions (positive = good defense). |
| `faded_poss` | Float64 | Possessions on both sides over those seasons, each season with its weight. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `season` has no sums or `decay` is outside (0, 1]. |

**Example**

```python
rating = fading_rapm({y: season_gram(possessions[y]) for y in range(2019, 2027)}, 2026, decay=0.6)
```

### fit_aging_curve {#fit_aging_curve}

`fit_aging_curve(panel: 'pl.DataFrame', ages: 'pl.DataFrame', *, smooth: 'int' = 3) -> 'AgingCurve'`

Fit the aging curve by the delta method: avg YoY rating change grouped by starting age.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `panel` | `DataFrame` |  | `player_id`, `season`, `rating` (per-player-season ratings). |
| `ages` | `DataFrame` |  | `player_id`, `season`, `age`. |
| `smooth` | `int` | `3` | Positive odd window for a centered moving average over observed ages. A window of one or a window wider than the series leaves the raw means intact. At the edges of a smoothed series, missing neighbors contribute zero. |

**Returns**

An `AgingCurve` mapping each integer starting age to its mean YoY delta.

**Example**

```python
import polars as pl
from sportsdataverse.nba.nba_darko import fit_aging_curve

panel = pl.DataFrame({"player_id": [1, 1], "season": [2020, 2021], "rating": [10.0, 11.0]})
ages = pl.DataFrame({"player_id": [1, 1], "season": [2020, 2021], "age": [24.0, 25.0]})
curve = fit_aging_curve(panel, ages, smooth=1)
print(curve.delta(24))  # ~1.0
```

### fit_reml_prior_ridge {#fit_reml_prior_ridge}

`fit_reml_prior_ridge(X: 'csr_matrix', y: 'np.ndarray', prior_mean: 'np.ndarray', *, lambdas: 'tuple[float, float] | None' = None, bounds: 'tuple[float, float]' = (10.0, 10000000.0)) -> 'RemlFit'`

Ridge toward `prior_mean` with one penalty for offense and one for defense, chosen by REML.

The model is `y = c + X b + e`, `e ~ N(0, s2)`, with each offensive coefficient
`b_j ~ N(prior_j, s2 / lambda_o)` and each defensive one `~ N(prior_j, s2 / lambda_d)`, and a flat
prior on the intercept `c`. The restricted (REML) likelihood integrates `b` and `c` out; with
`s2` profiled, `-2` times it is, up to a constant,

.. code-block:: text

    (n - 1) log RSS + log |M| - P log lambda_o - P log lambda_d,
    M = Xc'Xc + diag(lambda),  RSS = min_d |yc' - Xc d|^2 + d' diag(lambda) d,

`Xc` / `yc'` the centered design and prior-residualized response. Its gradient in
`log lambda_o` is `lambda_o ((n - 1) |d_o|^2 / RSS + tr_o(M^-1)) - P` (and likewise for defense),
so a bounded quasi-Newton search finds the pair in a few dozen `2P x 2P` Cholesky factorizations.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `X` | `csr_matrix` |  | Sparse design `(n, 2P)` from `~sportsdataverse.nba.nba_rapm.build_rapm_design`. |
| `y` | `ndarray` |  | Possession points `(n,)`. |
| `prior_mean` | `ndarray` |  | Prior mean per possession `(2P,)` (offense `o / 100`, defense `-d / 100`). |
| `lambdas` | `tuple[float, float] \| None` | `None` | `(lambda_o, lambda_d)` to fit at instead of the REML choice. |
| `bounds` | `tuple[float, float]` | `(10.0, 10000000.0)` | Search bounds on each penalty. |

**Returns**

A `RemlFit`.

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `X` has no rows or an odd number of columns, or a given penalty is not positive. |

**Example**

```python
from sportsdataverse.nba.nba_rapm import build_rapm_design
from sportsdataverse.nba.nba_reml_rapm import fit_reml_prior_ridge
X, y, pids = build_rapm_design(possessions)
fit = fit_reml_prior_ridge(X, y, prior_mean)
print(fit.lambda_o, fit.lambda_d)
```

### fit_stat_combiner {#fit_stat_combiner}

`fit_stat_combiner(inputs: 'CombineInputs', season: 'int', *, first: 'int' = 2000, min_seasons: 'int' = 3, stats: 'Sequence[str] | None' = None) -> 'StatCombiner | None'`

Fit a season's combiner on every earlier season.

Each training row is a player's game: the features as of that day against what came next, weighted by the
game's exposure. The ridge's penalty is chosen by cross-validation, and the trees stop early on a held-out tenth.
The trees are seeded, so the same games give the same model to rounding.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `inputs` | `CombineInputs` |  | The games' `CombineInputs`. |
| `season` | `int` |  | The season (end year) to forecast. Its games are not read. |
| `first` | `int` | `2000` | The first season to learn from. |
| `min_seasons` | `int` | `3` | Fewer finished seasons than this gives `None`. |
| `stats` | `Sequence[str] \| None` | `None` | Fit only these stats (default all, which `combined_stat_line` needs). |

**Returns**

A `StatCombiner`, or `None` when there are too few earlier seasons.

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If the inputs learned anything from `season` or a later one. |

**Example**

```python
combiner = fit_stat_combiner(CombineInputs(games, bio), 2013)
print(combiner.trained_on)
```

### free_throw_luck {#free_throw_luck}

`free_throw_luck(possessions: 'pl.DataFrame', plays: 'Mapping[int, pl.DataFrame]', season: 'int', *, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Points of each possession that came from free throws going in more or less often than usual.

As `three_point_luck`, for free throws: a shooter's usual rate is over this season and the three before, a
season older counting 0.6 times as much, after adding 25 free throws at the season's league rate. Technical and
flagrant ones count too. 0 without a free throw.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `possessions` | `DataFrame` |  | The season's possession rows with `game_id`, `period` and `possession_number`. |
| `plays` | `Mapping[int, DataFrame]` |  | Play-by-play rows by ending year with those three columns, `person_id`, `action_type` and `description`: `~sportsdataverse.nba.nba_loaders.load_nba_stats_pbp`. Must hold `season`; up to three seasons before it are read when given, later ones never. Only regular-season games count. |
| `season` | `int` |  | The season's ending year. |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of a polars one. |

**Returns**

`possessions` in its own order with one more column: |col_name |types |description | |:---|:---|:---| |`free_throw_luck` |`float` |Points from free throws less what these shooters usually get from them. |

| col_name | type | description |
|---|---|---|
| `free_throw_luck` | Float64 | Points the possession's free throws brought in above what these shooters usually get from them; 0 without one. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `plays` has no rows for `season` or no regular-season free throw in it. |

**Example**

```python
import polars as pl
from sportsdataverse.nba import free_throw_luck, load_nba_stats_pbp, load_nba_stats_possessions, three_point_luck
plays = {y: load_nba_stats_pbp([y - 1]) for y in range(2023, 2027)}  # the loaders take the starting year
possessions = load_nba_stats_possessions([2025]).filter(pl.col("game_id").str.starts_with("002"))
possessions = free_throw_luck(three_point_luck(possessions, plays, 2026), plays, 2026)
print(possessions.select("three_point_luck", "free_throw_luck").describe())
```

### free_throw_trip_points {#free_throw_trip_points}

`free_throw_trip_points(possessions: 'pl.DataFrame', plays: 'Mapping[int, pl.DataFrame]', season: 'int') -> 'pl.DataFrame'`

Points each possession's free throws are expected to add, or cost, because of their number in the trip.

The second of two goes in about five points in a hundred more often than the first. Who is fouled how says nothing
about the players on the floor, so `trip_share` can take this out. The effect of each number (first of one, second
of two and so on) is the league's makes less the shooters' usual rates over the three seasons before.

`free_throw_luck` is measured against the shooter's usual rate for any free throw, so it holds this effect too. With
both in use `free_throw_share + trip_share` of it is taken out: to take it out once, their sum should be 1.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `possessions` | `DataFrame` |  | The season's rows with `game_id`, `period` and `possession_number`. |
| `plays` | `Mapping[int, DataFrame]` |  | Play-by-play rows by ending year, as for `~sportsdataverse.nba.nba_joint_impact_inputs.free_throw_luck`, with `ft_number`, `ft_attempts` and `is_technical` too. Without an earlier season the effect is the season's own. |
| `season` | `int` |  | The season's ending year. |

**Returns**

`possessions` in its own order with `trip_points`, 0 without a free throw.

| col_name | type | description |
|---|---|---|
| `trip_points` | Float64 | Points the possession's free throws are expected to add, or cost, because of their number in the trip; 0 without one. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `plays` has no rows for `season`. |

**Example**

```python
rows = free_throw_trip_points(free_throw_luck(possessions, plays, 2026), plays, 2026)
```

### game_decided {#game_decided}

`game_decided(possessions: 'pl.DataFrame') -> 'pl.DataFrame'`

How nearly over the game is before each possession: 0 when tied, near 1 for a big lead late.

With `z` the lead over the standard deviation of what the rest of the game can still add, it is
`1 - exp(-z**2 / 2)`. Ten points with a quarter to go is 0.69, the same ten after one quarter 0.33.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `possessions` | `DataFrame` |  | Rows with `game_id`, `period`, `possession_number`, `start_seconds_remaining` (in the period), `points` and `offense_team_id`. Give whole games, or the lead is wrong. |

**Returns**

`possessions` in its own order with `decided`. `blowout_share` reads it.

| col_name | type | description |
|---|---|---|
| `decided` | Float64 | How nearly over the game is before the possession, from 0 (tied) to 1 (a lead the time left cannot undo). |

**Example**

```python
rows = game_decided(possessions)
p = replace(JOINT_IMPACT_PARAMS["00"], blowout_share=0.5)
ratings, state = joint_impact_season(rows, box_prior, ages, 2026, params=p)
```

### game_excitement {#game_excitement}

`game_excitement(scored: 'pl.DataFrame', *, league_id: 'str | None' = None, league: 'str | None' = None, regulation_periods: 'int | None' = None, completed: 'bool | None' = None) -> 'dict[str, Any]'`

How exciting one game was, with no direction: the game excitement index, lead changes and the biggest swing.

Football's GEI (Game on Paper's `calculateGEI` / `excitement.py`) on the basketball WP
series: `GEI_SCALE[league] / n * sum(|home WP change|)` over the game's `n` plays. Each
play's change is measured from the previous play's home WP (the pregame prior for the first
play). The last play of a completed game swings to the result (1 if home won, 0 if it lost, 0.5
for a tie); while the game is live the swings so far are summed. The scale is the league's mean
plays per game (`GEI_SCALE`), so the index reads as the total WP movement of a game of
average length.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `scored` | `DataFrame` |  | One game from `score_win_prob`, in play order (needs `home_win_prob`, `pregame_home_prob`, `home_score`, `away_score`; `type_text` and `period_number` to tell a completed game). |
| `league_id` | `str \| None` | `None` | Legacy alias: `"00"` NBA / `"10"` WNBA. |
| `league` | `str \| None` | `None` | `"nba"`, `"wnba"`, `"mbb"` or `"wbb"` (default NBA). |
| `regulation_periods` | `int \| None` | `None` | The game's regulation periods; default from the frame's `season` via `game_regulation_periods`. |
| `completed` | `bool \| None` | `None` | Whether the game is final. `None` reads it from the plays: final when a row ends the game ("End Game" / "End Period" from the last regulation period on, score not tied), the rule `score_win_prob` settles WP on. Without `type_text` it is live. |

**Returns**

`{"gei", "lead_changes", "max_swing_pts", "completed", "winner_team_id", "winner_low_wp", "winner_low_period", "winner_low_clock"}`: the index (`None` for no plays), how often the leader flipped (a tie is not a lead, so A ahead, tied, then B ahead counts once), the largest of the changes the index sums in percentage points (the last play's swing to the result included; `None` for no plays), whether the last play was taken to the result, and the comeback low: the winner's `home_team_id` / `away_team_id`, its lowest WP after any play (0-1, the prior is not a play) and that play's (the earliest at the low) `period_number` and `clock_display_value`; `None` for a column the frame lacks, and all four `None` for a game not completed or ending tied.

**Raises**

| Exception | Description |
|---|---|
| `polars.exceptions.ColumnNotFoundError` | If a required column is missing. |
| `ValueError` | If the league is unknown, `league` contradicts `league_id`, or `scored` holds more than one `game_id`. |

**Example**

```python
import polars as pl
from sportsdataverse.nba.nba_game_page import game_excitement, score_win_prob
from sportsdataverse.nba.nba_loaders import load_nba_pbp
one = load_nba_pbp([2024]).filter(pl.col("game_id") == 401585828)
game_excitement(score_win_prob(one))

# A men's college game

from sportsdataverse.mbb.mbb_loaders import load_mbb_pbp
one = load_mbb_pbp([2026]).filter(pl.col("game_id") == 401830342)
game_excitement(score_win_prob(one, league="mbb"), league="mbb")
```

### game_lines {#game_lines}

`game_lines(lines_checkpoints: 'pl.DataFrame', crosswalk: 'pl.DataFrame', schedule: 'pl.DataFrame', *, league: 'str | None' = None) -> 'pl.DataFrame'`

Per ESPN game: opening and closing spread, total and moneylines, the no-vig market WP, and the result.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `lines_checkpoints` | `DataFrame` |  | The odds store's `lines_checkpoints` rows (any sports and years: rows of other sports are ignored). Needs `event_id`, `sport_key`, `home_team`, `away_team`, `bookmaker_key`, `market_key`, `outcome_name`, `open_price` / `open_point`, `close_price` / `close_point` and `close_mins_before`. |
| `crosswalk` | `DataFrame` |  | The odds store's `espn_crosswalk` (`sport_key`, `event_id`, `espn_game_id`, `match_method`). |
| `schedule` | `DataFrame` |  | The league's ESPN schedule (`load_<league>_schedule`): `game_id`, `season`, `home_score`, `away_score`, `status_type_completed`. Only its games are returned, with its `season`. |
| `league` | `str \| None` | `None` | `"nba"`, `"wnba"`, `"mbb"` or `"wbb"` (default NBA). |

**Returns**

One row per game with a line, `GAME_LINES_SCHEMA`: `game_id`, `season`, the odds `event_id` (the one with the most quotes when the crosswalk maps two events to a game), `n_books` (books with a closing quote), `spread_home_open` / `_close` (betting convention, negative when home is favored), `total_open` / `_close`, `ml_home` / `ml_away` `_open` / `_close` (American), `market_home_wp` / `market_away_wp` `_open` / `_close` (no vig, the pair sums to 1), and for completed games `home_margin`, `ats_result` (`"home"` / `"away"` / `"push"`: who covered the closing spread) and `total_result` (`"over"` / `"under"` / `"push"` against the closing total). A column the books did not quote is null; an empty frame with those columns when nothing matches.

| col_name | type | description |
|---|---|---|
| `game_id` | Int32 | ESPN game id, the join key to the schedule, play-by-play and box-score frames. |
| `season` | Int32 | ESPN season of the game, from the schedule. |
| `event_id` | String | Odds-store event id the lines come from (the one with the most quotes when two map to the game). |
| `n_books` | UInt32 | Sportsbooks with a closing (pre-tip) quote on the game. |
| `spread_home_open` | Float64 | Median opening spread on ESPN's home team, betting convention (negative when home is favored). |
| `spread_home_close` | Float64 | Median closing spread on ESPN's home team, betting convention (negative when home is favored). |
| `total_open` | Float64 | Median opening game total (over/under points). |
| `total_close` | Float64 | Median closing game total (over/under points). |
| `ml_home_open` | Float64 | Median opening moneyline on the home team, American odds (median taken on the decimal price). |
| `ml_away_open` | Float64 | Median opening moneyline on the away team, American odds. |
| `ml_home_close` | Float64 | Median closing moneyline on the home team, American odds. |
| `ml_away_close` | Float64 | Median closing moneyline on the away team, American odds. |
| `market_home_wp_open` | Float64 | No-vig home win probability from the opening moneylines, median over books. |
| `market_away_wp_open` | Float64 | No-vig away win probability from the opening moneylines (1 - market_home_wp_open). |
| `market_home_wp_close` | Float64 | No-vig home win probability from the closing moneylines, median over books. |
| `market_away_wp_close` | Float64 | No-vig away win probability from the closing moneylines (1 - market_home_wp_close). |
| `home_margin` | Int32 | Final home score minus away score; null until the game is completed. |
| `ats_result` | String | Who covered the closing spread (home, away or push); null until completed. |
| `total_result` | String | The final total against the closing total (over, under or push); null until completed. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If the league is unknown. |
| `polars.exceptions.ColumnNotFoundError` | If a required column is missing. |

**Example**

```python
import polars as pl
from sportsdataverse.nba.nba_game_lines import game_lines
from sportsdataverse.nba.nba_loaders import load_nba_schedule
odds = "odds-data/odds"  # a local checkout of the odds store
lines = game_lines(
    pl.read_parquet(f"{odds}/lines_checkpoints_202[45].parquet"),
    pl.read_parquet(f"{odds}/espn_crosswalk.parquet"),
    load_nba_schedule([2025]),
    league="nba",
)

# Against the spread

lines.group_by("ats_result").len()
```

### game_minutes {#game_minutes}

`game_minutes(periods: 'int', *, league_id: 'str | None' = None, league: 'str | None' = None, regulation_periods: 'int | None' = None) -> 'int'`

Minutes played in a game of `periods` periods: the league's regulation length plus five per overtime.

Regulation is 48 minutes in the NBA and 40 in the WNBA and both college leagues (two 20-minute
halves or four 10-minute quarters); every overtime is 5 minutes. A period past the game's
`regulation_periods` is an overtime, so period 3 of a halves game is the first overtime.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `periods` | `int` |  | Highest period number played. |
| `league_id` | `str \| None` | `None` | Legacy alias: `"00"` NBA / `"10"` WNBA. |
| `league` | `str \| None` | `None` | `"nba"`, `"wnba"`, `"mbb"` or `"wbb"` (default NBA). |
| `regulation_periods` | `int \| None` | `None` | The game's regulation periods (2 or 4); default `game_regulation_periods` for the league without a season (MBB 2, otherwise 4). |

**Returns**

Game minutes.

**Raises**

| Exception | Description |
|---|---|
| `TypeError` | If `periods` is `None` or another non-numeric type. |
| `ValueError` | If `periods` is a string that is not an integer, the league is unknown, or `league` contradicts `league_id`. |

**Example**

```python
from sportsdataverse.nba.nba_game_page import game_minutes
game_minutes(5)  # 53

# A double-overtime men's college game (two halves + two OTs)

game_minutes(4, league="mbb")  # 50
```

### game_page_frames {#game_page_frames}

`game_page_frames(final: 'dict', *, league_id: 'str | None' = None, league: 'str | None' = None, rated_home_prob: 'float | None' = None, shot_cells: 'pl.DataFrame | None' = None) -> 'dict[str, object]'`

Everything the Game on Paper basketball game page needs, from one `espn_<league>_pbp` payload.

Reads the game's regulation (`format.regulation.periods`, else the season cutoff of
`game_regulation_periods`) and neutral site (`header.competitions[0].neutralSite`),
runs the league's hoopR / wehoop converters (`helper_<league>_play_by_play` /
`helper_<league>_team_box` / `helper_<league>_player_box`) and then
`game_page_tables`. The sdv-db nightly stage calls `game_page_tables` directly on
the warehouse's copies of the same frames.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `final` | `dict` |  | The dict `espn_<league>_pbp(..., return_parsed=False)` returns (for example `~sportsdataverse.nba.nba_pbp.espn_nba_pbp`). |
| `league_id` | `str \| None` | `None` | Legacy alias: `"00"` NBA / `"10"` WNBA. |
| `league` | `str \| None` | `None` | `"nba"`, `"wnba"`, `"mbb"` or `"wbb"` (default NBA). |
| `rated_home_prob` | `float \| None` | `None` | The game's rated pregame home win probability, the prior when there is no line (NBA / WNBA: `~sportsdataverse.nba.nba_rated_prior.nba_rated_priors`). |
| `shot_cells` | `DataFrame \| None` | `None` | The league's shot counts as of the game date (`~sportsdataverse.nba.nba_game_expected.shot_cells`), for the expected points of `team_game_expected`; `None` leaves its expected columns null. |

**Returns**

`{"pbp", "team_box", "team_game_rates", "player_box", "player_game_rates", "team_game_splits", "player_game_splits", "team_game_expected", "periods", "prior", "league", "regulation_periods", "period_kind", "neutral_site"}`; see `game_page_tables` for the shared keys. Missing boxes retain empty identifier columns. Team rates need both team rows, and player rates also need player rows. Unavailable rates are empty frames with their documented columns.

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If the league is unknown or `league` contradicts `league_id`. |
| `KeyError` | If `final` lacks the `header` or `plays` keys the converters read. |
| `polars.exceptions.ColumnNotFoundError` | If a converter frame lacks a column the derivations need. |

**Example**

```python
from sportsdataverse.nba.nba_game_page import game_page_frames
from sportsdataverse.nba.nba_pbp import espn_nba_pbp
frames = game_page_frames(espn_nba_pbp(401766458, return_parsed=False))
frames["pbp"].select("text", "home_win_prob", "wp_delta").head()

# A men's college game

from sportsdataverse.mbb.mbb_pbp import espn_mbb_pbp
frames = game_page_frames(espn_mbb_pbp(401830342, return_parsed=False), league="mbb")
frames["regulation_periods"], frames["period_kind"], frames["periods"]  # (2, 'half', 4)
```

### game_page_tables {#game_page_tables}

`game_page_tables(pbp: 'pl.DataFrame', team_box: 'pl.DataFrame', player_box: 'pl.DataFrame', *, league_id: 'str | None' = None, league: 'str | None' = None, regulation_periods: 'int | None' = None, neutral_site: 'bool | None' = False, rated_home_prob: 'float | None' = None, shot_cells: 'pl.DataFrame | None' = None) -> 'dict[str, object]'`

Every game-page table for one game, from its basketball pbp / team box / player box frames.

The warehouse path: the sdv-db nightly stage reads one game's rows from `<league>.pbp` /
`team_box` / `player_box` and its schedule row (`season`, `format_regulation_periods`,
`neutral_site`) and calls this. `game_page_frames` builds the same frames live from ESPN
and calls this too, so a game renders identically from either source. Runs
`score_win_prob`, `shot_coordinates`, `team_game_rates`,
`player_game_rates`, `~sportsdataverse.nba.nba_game_splits.team_game_splits`,
`~sportsdataverse.nba.nba_game_splits.player_game_splits` and
`~sportsdataverse.nba.nba_game_expected.team_game_expected` on the game's own regulation. Rows
without a `game_id` (in any of the three frames) are dropped with one UserWarning.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | One game's plays in the basketball pbp schema, in play order (empty before tip-off). |
| `team_box` | `DataFrame` |  | The game's team box rows (rates need exactly two). |
| `player_box` | `DataFrame` |  | The game's player box rows. |
| `league_id` | `str \| None` | `None` | Legacy alias: `"00"` NBA / `"10"` WNBA. |
| `league` | `str \| None` | `None` | `"nba"`, `"wnba"`, `"mbb"` or `"wbb"` (default NBA). |
| `regulation_periods` | `int \| None` | `None` | The game's regulation periods; default `game_regulation_periods` from the frame's `season`. Pass the schedule's `format_regulation_periods` through `game_regulation_periods` when you have it. |
| `neutral_site` | `bool \| None` | `False` | Whether the game was at a neutral site (no home-court advantage in a lineless prior); `None`, NaN or `pd.NA` counts as false. |
| `rated_home_prob` | `float \| None` | `None` | The game's rated pregame home win probability, the prior when there is no line (NBA / WNBA: `~sportsdataverse.nba.nba_rated_prior.nba_rated_priors`). |
| `shot_cells` | `DataFrame \| None` | `None` | The league's shot counts as of the game date (`~sportsdataverse.nba.nba_game_expected.shot_cells`), for the expected points of `team_game_expected`; `None` leaves its expected columns null. |

**Returns**

`{"pbp", "team_game_rates", "player_game_rates", "team_game_splits", "player_game_splits", "team_game_expected", "periods", "regulation_periods", "period_kind", "prior"}`: the scored plays with shot coordinates, the two rate frames (empty with their documented columns without two team rows), the two split frames (counted from the plays so far; the team frame is empty before tip-off, the player frame then holds the boxed players with zero counts), the expected points by zone and situation (empty before tip-off), the highest period played (the regulation count before tip-off), the regulation periods, `"half"` or `"quarter"`, and `{"home_win_prob", "source", "home_team_spread", "game_spread_available"}`.

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If the league is unknown, `league` contradicts `league_id`, or `pbp` holds more than one game. |
| `polars.exceptions.ColumnNotFoundError` | If a frame lacks a column the derivations need. |

**Example**

```python
import polars as pl
from sportsdataverse.nba.nba_game_page import game_page_tables, game_regulation_periods
from sportsdataverse.wbb.wbb_loaders import load_wbb_pbp, load_wbb_player_boxscore, load_wbb_team_boxscore
gid = 293170052
pbp = load_wbb_pbp([2010]).filter(pl.col("game_id") == gid)
tb = load_wbb_team_boxscore([2010]).filter(pl.col("game_id") == gid)
pb = load_wbb_player_boxscore([2010]).filter(pl.col("game_id") == gid)
tables = game_page_tables(pbp, tb, pb, league="wbb", regulation_periods=game_regulation_periods("wbb", season=2010))

# The win-probability chart

tables["pbp"].select("game_play_number", "home_win_prob", "wp_delta", "wp_regime")
```

### game_regulation_periods {#game_regulation_periods}

`game_regulation_periods(league: 'str', *, season: 'int | None' = None, format_regulation_periods: 'float | None' = None) -> 'int'`

Regulation periods of one game: 2 (halves) or 4 (quarters).

The game's own value wins: ESPN's summary `format.regulation.periods` on the live path, the
schedule's `format_regulation_periods` in the warehouse. Without it (null, NaN, or anything
other than 2 or 4) the season decides: the NBA always plays quarters, men's college basketball
always halves, the WNBA halves before 2006 and women's college basketball halves before the
2015-16 season (`season` 2016, ESPN's end year). With neither, WNBA and WBB default to quarters.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `league` | `str` |  | `"nba"`, `"wnba"`, `"mbb"` or `"wbb"`; `None` means NBA. |
| `season` | `int \| None` | `None` | ESPN `season.year` of the game (the end year for college); null or NaN counts as unknown. |
| `format_regulation_periods` | `float \| None` | `None` | The game's own regulation period count, if known. |

**Returns**

`2` or `4`.

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `league` is a string other than the four. |

**Example**

```python
from sportsdataverse.nba.nba_game_page import game_regulation_periods
game_regulation_periods("wbb", season=2015)  # 2: halves before 2015-16
game_regulation_periods("wnba", season=2024, format_regulation_periods=4.0)  # 4

# A warehouse schedule row

game_regulation_periods("mbb", season=2024, format_regulation_periods=2.0)  # 2
```

### get_constants {#get_constants}

`get_constants(league_id: 'str') -> 'LeagueConstants'`

Return the `LeagueConstants` for a `league_id`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `league_id` | `str` |  | stats.nba.com league id -- `"00"` NBA, `"10"` WNBA, `"20"` G-League. |

**Returns**

The league's `LeagueConstants`.

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `league_id` is not a known key of `LEAGUE_CONSTANTS`. |

**Example**

```python
from sportsdataverse.nba.nba_prediction_constants import get_constants
get_constants("00").hfa
```
