---
title: "NBA — additional Python functions — Models and calculators: darko_forecast–nba_darko"
sidebar_label: "Models and calculators: darko_forecast–nba_darko"
sidebar_position: 16
description: "NBA — additional Python functions — Models and calculators: darko_forecast–nba_darko — function reference in sdv-py, the SportsDataverse Python package."
---
# NBA — additional Python functions — Models and calculators: darko_forecast–nba_darko

### darko_forecast_accuracy {#darko_forecast_accuracy}

`darko_forecast_accuracy(panel: 'pl.DataFrame', ages: 'pl.DataFrame', *, aging_curve: 'AgingCurve | None' = None, process_var: 'float | None' = None, obs_base: 'float | None' = None, min_history: 'int' = 1) -> 'ForecastResult'`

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

**Example**

```python
combiner = fit_stat_combiner(CombineInputs(games, bio), 2013)
print(combiner.trained_on)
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

`nba_darko(panel: 'pl.DataFrame', ages: 'pl.DataFrame', *, aging_curve: 'AgingCurve | None' = None, process_var: 'float | None' = None, obs_base: 'float | None' = None, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Project each player's next-season rating via a per-player Kalman filter + aging curve.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `panel` | `DataFrame` |  | `player_id, season, rating` (+ optional `weight`) — a multi-season rating panel. |
| `ages` | `DataFrame` |  | `player_id, season, age` (from `nba_player_ages`). |
| `aging_curve` | `AgingCurve \| None` | `None` | an `AgingCurve`; fitted from `panel` if None. |
| `process_var` | `float \| None` | `None` | Kalman process variance `q`; MLE-fit from `panel` if None. |
| `obs_base` | `float \| None` | `None` | Kalman base observation variance; MLE-fit from `panel` if None. |
| `return_as_pandas` | `bool` | `False` | return pandas instead of polars. |

**Returns**

`player_id, last_season, forecast_season, filtered_skill, projected_rating, projected_sd`.

No returns table is published for this function: no capture: its input is a multi-season player rating panel with ages per season that no package function produces.

**Example**

```python
from sportsdataverse.nba import nba_darko, nba_player_ages
proj = nba_darko(rating_panel, ages_panel)
print(proj.sort("projected_rating", descending=True).head())
```
