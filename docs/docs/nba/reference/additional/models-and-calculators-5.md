---
title: "NBA — additional Python functions — Models and calculators: team_second–wp_variants"
sidebar_label: "Models and calculators: team_second–wp_variants"
sidebar_position: 17
description: "NBA — additional Python functions — Models and calculators: team_second–wp_variants — function reference in sdv-py, the SportsDataverse Python package."
---
# NBA — additional Python functions — Models and calculators: team_second–wp_variants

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

Two rows per game with a play that names an offense (an empty frame with these columns otherwise): |col_name |type |description | |:-------------------|:-------|:-----------------------------------------------------------------| |game_id |Int32 |ESPN game id. | |team_id |Int32 |ESPN team id. | |opp_team_id |Int32 |The opponent's ESPN team id. | |sc_poss |Int64 |Possessions with an offensive rebound (`team_game_splits`' `second_chance_poss`). | |sc_fga |Int64 |Second-chance field-goal attempts (a missed end-of-period heave left out). | |sc_fgm |Int64 |Second-chance field goals made. | |sc_fg3a |Int64 |Second-chance three-point attempts. | |sc_fg3m |Int64 |Second-chance threes made. | |sc_fta |Int64 |Second-chance free-throw attempts (technical free throws included). | |sc_ftm |Int64 |Second-chance free throws made. | |sc_fg_pts |Int64 |`2 * sc_fgm + sc_fg3m`. | |sc_ft_pts |Int64 |`sc_ftm`. | |sc_pts |Int64 |Second-chance points from the running score (the game story's `second_chance_points`). | |sc_ast |Int64 |Assisted second-chance field goals. | |sc_pts_unattributed |Int64 |`sc_pts - sc_fg_pts - sc_ft_pts`: 0 unless the feed's score and its plays disagree. | |sc_fg_pct |Float64 |`sc_fgm / sc_fga` (null without an attempt). | |sc_fg3_pct |Float64 |`sc_fg3m / sc_fg3a`. | |sc_ft_pct |Float64 |`sc_ftm / sc_fta`. | |sc_ppp |Float64 |`sc_pts / sc_poss`. | |opp_sc_poss |Int64 |The opponent's `sc_poss` (and `opp_sc_fga` ... `opp_sc_ast` likewise for every count above but `sc_pts_unattributed`). | |opp_sc_fg_pct |Float64 |The opponent's `sc_fg_pct`. | |opp_sc_ppp |Float64 |The opponent's `sc_ppp`. |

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

One row per `(season, season_type, team_id)` (an empty frame with these columns when there is none): |col_name |type |description | |:---------------|:-------|:--------------------------------------------------------------------| |season |Int64 |Season. | |season_type |Int64 |ESPN season type (2 regular season, 3 postseason). | |team_id |Int32 |ESPN team id. | |games |Int64 |Games counted. | |sc_poss |Int64 |The season's sum of `team_second_chance_box`'s `sc_poss` (every count likewise, `sc_fga` ... `sc_pts_unattributed` and `opp_sc_poss` ... `opp_sc_ast`). | |sc_fg_pct |Float64 |`sc_fgm / sc_fga` over the season (`sc_fg3_pct`, `sc_ft_pct`, `sc_ppp`, `opp_sc_fg_pct` and `opp_sc_ppp` likewise). | |sc_pts_per_game |Float64 |`sc_pts / games`. | |sc_pts_share |Float64 |`sc_pts / points` (null when the input carries no `points` or a game lacks it). |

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

### train_box_prior {#train_box_prior}

`train_box_prior(panel: 'pl.DataFrame', *, season: 'int', half_life: 'float' = 4.0, alpha: 'float' = 1.0, folds: 'int' = 5) -> 'BoxPriorModel'`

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

`train_spm(box_features: 'pl.DataFrame', rapm_target: 'pl.DataFrame', *, feature_names: 'Optional[List[str]]' = None, alpha: 'float' = 100.0, weight: 'Optional[str]' = None) -> 'SpmCoefficients'`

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
| `feature_names` | `Optional[List[str]]` | `None` | Ordered list of feature columns to regress on. Defaults to `SPM_FEATURES` (= `_STATS` from `nba_box_logs`). |
| `alpha` | `float` | `100.0` | Ridge regularization strength (`sklearn.linear_model.Ridge`) on the raw per-100 features (with any weights normalized to mean 1). Defaults to `SPM_ALPHA`; pass `SPM_ALPHA_WEIGHTED` with `weight="min"`. Lower values approach OLS; higher values shrink toward zero. |
| `weight` | `Optional[str]` | `None` | `None` (the default) fits every row with the same weight. Otherwise, the column (of *box_features*, or of *rapm_target* when *box_features* lacks it) holding each row's sample weight, e.g. `"min"` or `"off_poss"`. |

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

`validate_model(model: 'AnyModel', season_frames: 'List[pl.DataFrame]', *, model_name: 'str' = 'model', oracles: 'Tuple[str, ...]' = ('retrodiction', 'reliability', 'cross_season', 'calibration'), seed: 'int' = 0, external_ratings: 'Optional[pl.DataFrame]' = None, external_oracle: 'Optional[pl.DataFrame]' = None, external_rating_col: 'str' = 'rating', external_oracle_col: 'str' = 'oracle_value', external_join: 'str' = 'id', walk_forward_horizon_days: 'int' = 14, walk_forward_min_games: 'int' = 15) -> 'ValidationReport'`

Run the selected oracles and assemble a `ValidationReport`.

`retrodiction`/`reliability`/`calibration` run on the pooled possessions
(all seasons concatenated); `cross_season` runs on the ordered per-season
frames. Any oracle not selected is left `None`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `model` | `AnyModel` |  | A fitted or unfitted RAPM-family estimator (`fit(X, y)` protocol). |
| `season_frames` | `List[DataFrame]` |  | Ordered list of per-season possession frames. All frames are concatenated into a single pooled frame for Oracles 1, 2, and 4. |
| `model_name` | `str` | `'model'` | Label written into the returned report and markdown card. |
| `oracles` | `Tuple[str, ...]` | `('retrodiction', 'reliability', 'cross_season', 'calibration')` | Tuple of oracle names to run. Omit a name to skip that oracle and leave its result field `None`. Accepts `"external"` and `"walk_forward"` in addition to the four original names; the default tuple is unchanged, so existing callers are unaffected. |
| `seed` | `int` | `0` | RNG seed forwarded to each oracle for determinism. |
| `external_ratings` | `Optional[DataFrame]` | `None` | The model's own ratings frame -- required when `"external"` is in `oracles`. |
| `external_oracle` | `Optional[DataFrame]` | `None` | A loaded oracle frame (from `nba_oracle_data`) -- required when `"external"` is in `oracles`. |
| `external_rating_col` | `str` | `'rating'` | Rating column name in `external_ratings`. |
| `external_oracle_col` | `str` | `'oracle_value'` | Value column name in `external_oracle`. |
| `external_join` | `str` | `'id'` | `"id"` or `"name"`, forwarded to `external_validity`. |
| `walk_forward_horizon_days` | `int` | `14` | Forwarded to `walk_forward`. |
| `walk_forward_min_games` | `int` | `15` | Forwarded to `walk_forward` as `min_games_before_first_checkpoint`. |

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

`walk_forward(model: 'AnyModel', possessions: 'pl.DataFrame', *, checkpoint_dates: 'Optional[List[datetime.date]]' = None, horizon_days: 'int' = 14, min_games_before_first_checkpoint: 'int' = 15) -> 'WalkForwardResult'`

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
| `checkpoint_dates` | `Optional[List[date]]` | `None` | Explicit checkpoint grid; derived from `possessions` via `horizon_days`/`min_games_before_first_checkpoint` when `None` (default). |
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
