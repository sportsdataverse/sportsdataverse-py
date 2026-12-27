---
title: "College football — additional Python functions — Models and calculators: cfb_predict–fit_field"
sidebar_label: "Models and calculators: cfb_predict–fit_field"
sidebar_position: 11
description: "College football — additional Python functions — Models and calculators: cfb_predict–fit_field — function reference in sdv-py, the SportsDataverse Python package."
---
# College football — additional Python functions — Models and calculators: cfb_predict–fit_field

### cfb_predict_games {#cfb_predict_games}

`cfb_predict_games(games: 'pl.DataFrame', ratings: 'pl.DataFrame', *, era: 'str' = 'modern', model: "Literal['closed_form', 'hierarchical']" = 'closed_form', hierarchical: 'pl.DataFrame | None' = None, strict: 'bool' = False, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Predict a whole schedule of games from a ratings frame (vectorized).

Applies the three closed-form predictors across every row of `games` in
one pass. `ratings` is joined twice -- once on `home_team_id` and once on
`away_team_id` -- so each game carries both teams' `adj_net` / `adj_off_epa`
/ `adj_def_epa` / `off_pace`. The totals model's `game_pace` factor is
computed here as `home_off_pace * away_off_pace / league_avg_pace`, where the
league average is the mean `off_pace` of the passed ratings frame.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `games` | `DataFrame` |  | Schedule frame with `game_id`, `home_team_id`, `away_team_id`, and `neutral_site` columns. ESPN's `home_id` / `away_id` (what `~sportsdataverse.cfb.cfb_loaders.load_cfb_schedule` ships) are accepted, and both team ids are cast to the dtype of `ratings["team_id"]` before the join (an integer id becomes text, never through a float). |
| `ratings` | `DataFrame` |  | A `cfb_ratings.cfb_ratings`-style frame with `team_id`, `adj_net`, `adj_off_epa`, `adj_def_epa`, and `off_pace`. |
| `era` | `str` | `'modern'` | Era key into `cfb_prediction_constants.CFB_CONSTANTS`. |
| `model` | `Literal['closed_form', 'hierarchical']` | `'closed_form'` | `"closed_form"` (the default and the served path) or `"hierarchical"` (opt-in). With `"hierarchical"`, `exp_margin` is `theta_home - theta_away + hfa` off neutral sites from `hierarchical`, and `home_win_prob` is `Phi(exp_margin / HIER_MARGIN_SD)`. `exp_total` stays closed-form, since the hierarchical model has no totals. |
| `hierarchical` | `DataFrame \| None` | `None` | The `~sportsdataverse.cfb.cfb_hierarchical.cfb_hierarchical_ratings` frame for the slot being predicted. Required when `model="hierarchical"`. When `games` carries `season`, `week` and `season_type` (schedule names; a postseason game is slot `100 + week`), every game must be at or after the fit's `(season, asof_t)`: the fit read every completed game before that slot. Without those columns the check cannot run and a `UserWarning` says so. |
| `strict` | `bool` | `False` | Raise ValueError for a known ratings-engine mismatch. |
| `return_as_pandas` | `bool` | `False` | If True, return a pandas DataFrame; otherwise polars. |

**Returns**

One row per game with `game_id`, `home_team_id`, `away_team_id`, `neutral_site`, `exp_margin`, `home_win_prob`, `exp_total`. The team ids are in the dtype of `ratings["team_id"]` (also when the input named them `home_id` / `away_id`). A game with a team missing from `ratings` has a null `exp_total`, and on the closed-form path a null `exp_margin` and `home_win_prob`.

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | Game identifier carried through from the input schedule. |
| `home_team_id` | String | Home team ESPN id, in the dtype of the ratings `team_id` join key (text from cfb_ratings, Int64 from load_cfb_ratings). |
| `away_team_id` | String | Away team ESPN id, in the dtype of the ratings `team_id` join key (text from cfb_ratings, Int64 from load_cfb_ratings). |
| `neutral_site` | Boolean | Whether the game is at a neutral site (home-field advantage is dropped when true). |
| `exp_margin` | Float64 | Expected home scoring margin in points (net_points_scale * net rating differential + the ridge-native home-field advantage on non-neutral fields). |
| `home_win_prob` | Float64 | Home win probability, Phi(exp_margin / margin_sd) under a Gaussian margin model. |
| `exp_total` | Float64 | Expected combined point total from the fitted efficiency + pace totals model. |

**Raises**

| Exception | Description |
|---|---|
| `AssertionError` | If, after the cast, a team-id join key's dtype still disagrees with `ratings["team_id"]` (an internal guard on the cast; not expected to fire). |
| `ValueError` | If `games` has neither `home_team_id` / `away_team_id` nor `home_id` / `away_id`, or has both and a null `home_team_id` / `away_team_id` where ESPN's column has an id (a mixed concat); a team id has no safe cast to `ratings["team_id"]`'s dtype (a non-numeric text id against integer ratings, a fractional id); `model` is unknown; a `hierarchical` frame is passed without `model="hierarchical"`, or `model="hierarchical"` has no `hierarchical` frame; that frame holds more than one as-of fit; a team in `games` has no hierarchical strength; or a game is before the fit's slot (or has a null slot). It never falls back to the closed form. |
| `polars.exceptions.InvalidOperationError` | With `model="hierarchical"`, if a `hierarchical` team id is not integer text while `ratings["team_id"]` is an integer. |

**Example**

```python
from sportsdataverse.cfb.cfb_game_predict import cfb_predict_games
from sportsdataverse.cfb import cfb_ratings, load_cfb_schedule
ratings = cfb_ratings(2023)
preds = cfb_predict_games(load_cfb_schedule(2023), ratings)

# Opt-in hierarchical margins (as of week 13, from completed games before it)

import polars as pl
from sportsdataverse.cfb import cfb_hierarchical_ratings, cfb_ratings, load_cfb_schedule
hier = cfb_hierarchical_ratings(load_cfb_schedule(list(range(2014, 2027))), 2026, 13)
week13_games = load_cfb_schedule(2026).filter(
    (pl.col("season_type") == "regular") & (pl.col("week") == 13)
)
ratings_2026 = cfb_ratings(2026)  # still feeds exp_total
preds = cfb_predict_games(week13_games, ratings_2026, model="hierarchical", hierarchical=hier)
```

### cfb_ratings {#cfb_ratings}

`cfb_ratings(seasons: 'int | list[int]', *, as_of_date: 'datetime.date | None' = None, config: 'RatingsConfig | None' = None, fbs_only: 'bool' = True, drop_kneels: 'bool' = True, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

One row per team: the full CFB ratings spine (off/def/ST EPA + FEI).

Public orchestrator over `efficiency_ratings`,
`special_teams_ratings`, and `fei_ratings`. Loads play-by-play
+ schedule via `sportsdataverse.cfb.cfb_loaders.load_cfb_pbp` /
`sportsdataverse.cfb.cfb_loaders.load_cfb_schedule`, joins the
schedule's per-game date onto the plays, optionally applies the
as-of-date leakage boundary
(`sportsdataverse.cfb.cfb_prediction_constants.as_of_ratings_split`),
then fits all three component ratings on the (optionally filtered) plays
and reshapes them into one wide per-team table with dense ranks and a
net-rating z-score.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `seasons` | `int \| list[int]` |  | A single season (e.g. `2023`) or a list of seasons to pool into one combined fit. |
| `as_of_date` | `date \| None` | `None` | When given, the leakage boundary -- only plays from games with `date < as_of_date` are used to fit the ratings (mirrors what was knowable heading into that date). `None` (default) uses the full season(s), unfiltered. |
| `config` | `RatingsConfig \| None` | `None` | Ratings tuning knobs forwarded to all three component functions. Defaults to `RatingsConfig` when omitted. |
| `fbs_only` | `bool` | `True` | Keep only FBS-vs-FBS games (gameonpaper `cfb-team-summaries` parity) -- both of the schedule's `home_division` / `away_division` must be `"fbs"`. Default True. Skipped (all games kept) when the schedule lacks the division columns; pass False to rate FCS opponents as regular teams. |
| `drop_kneels` | `bool` | `True` | Strip kneel-downs before fitting (gameonpaper parity). Default True. Uses a pipeline `kneel_down` flag when present, otherwise the play-text regex (`kneel` / `takes a knee`) plus the end-of-half anonymized-TEAM-run clock heuristic; skipped when neither a flag nor a play-text column exists. Pass False to let kneels with non-null EPA flow into the fit. |
| `return_as_pandas` | `bool` | `False` | If True, returns a pandas DataFrame; otherwise polars. |

**Returns**

A DataFrame with one row per `team_id`, columns in this order: `season` (Int64 -- the single passed season for the common single-season call; `null` for a pooled multi-season call, since no single season applies to every row), `team_id` (Utf8), `adj_off_epa`, `adj_def_epa` (Float64, from `efficiency_ratings`), `adj_st_epa` (Float64, from `special_teams_ratings`), `adj_net` (Float64 -- offense minus defense only; special teams is a separate column, not folded in), `fei_off`, `fei_def`, `fei_net` (Float64, from `fei_ratings`), `games` (Int64), `off_pace` (Float64 -- scrimmage plays per game, the tempo input the totals model uses), `off_rank` (Int64, dense rank on `adj_off_epa` descending), `def_rank` (Int64, dense rank on `adj_def_epa` **ascending** -- fewer EPA allowed ranks better), `net_rank` (Int64, dense rank on `adj_net` descending), `net_z` (Float64, z-score of `adj_net`), `fei_off_rank` (Int64, dense rank on `fei_off` descending), `fei_def_rank` (Int64, dense rank on `fei_def` **ascending** -- fewer drive EPA allowed ranks better), `fei_net_rank` (Int64, dense rank on `fei_net` descending), and `ratings_engine` (Utf8, efficiency-fit provenance). Zero-row (correctly-typed) when the requested season(s) have no published pbp/schedule asset, or when `as_of_date` filters out every play.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season (4-digit year). |
| `team_id` | String | ESPN team id. |
| `adj_off_epa` | Float64 | Adjusted offensive EPA rating fit by the efficiency-ratings model on the plays of the requested season(s); higher means a stronger offense. |
| `adj_def_epa` | Float64 | Adjusted defensive EPA rating, the EPA the team's defense allows, fit by the efficiency-ratings model; lower means a stronger defense. |
| `adj_st_epa` | Float64 | Adjusted special-teams EPA rating from the special-teams ratings fit; set to 0.0 when the team has no special-teams rating. |
| `adj_net` | Float64 | Net efficiency rating, computed as adj_off_epa minus adj_def_epa; special teams is not folded in. |
| `fei_off` | Float64 | Drive-based offensive FEI rating from the FEI ratings fit; higher is better, and it is 0.0 when the team has no FEI rating. |
| `fei_def` | Float64 | Drive-based defensive FEI rating, reflecting drive EPA allowed; lower is better, and it is 0.0 when the team has no FEI rating. |
| `fei_net` | Float64 | Net drive-based FEI rating from the FEI ratings fit; higher is better, and it is 0.0 when the team has no FEI rating. |
| `games` | Int64 | Number of games the team played in the plays the ratings were fit on. |
| `off_pace` | Float64 | Offensive tempo, measured as scrimmage plays per game; this is the pace input the totals model uses. |
| `off_rank` | Int64 | Dense rank of adj_off_epa among the rated teams, with 1 the highest offensive rating. |
| `def_rank` | Int64 | Dense rank of adj_def_epa in ascending order, so 1 is the team allowing the least EPA. |
| `net_rank` | Int64 | Dense rank of adj_net among the rated teams, with 1 the highest net rating. |
| `net_z` | Float64 | Z-score of adj_net relative to the mean and standard deviation across all teams in the table; 0.0 when the spread is zero. |
| `fei_off_rank` | Int64 | Dense rank of fei_off among the rated teams, with 1 the highest offensive FEI rating. |
| `fei_def_rank` | Int64 | Dense rank of fei_def in ascending order, so 1 is the team allowing the least drive EPA. |
| `fei_net_rank` | Int64 | Dense rank of fei_net among the rated teams, with 1 the highest net FEI rating. |
| `ratings_engine` | String | Identifier of the efficiency-ratings engine used to produce this snapshot. |

**Raises**

| Exception | Description |
|---|---|
| `KeyError` | If the loaded plays frame is missing a required column. |
| `ImportError` | If `scikit-learn` is not installed. |

**Example**

```python
from sportsdataverse.cfb.cfb_ratings import cfb_ratings
ratings = cfb_ratings(2023)
ratings.sort("net_rank").head()

# As-of-date leakage boundary

import datetime as dt
week3 = cfb_ratings(2023, as_of_date=dt.date(2023, 9, 18))

# Pandas round-trip

ratings_pd = cfb_ratings(2023, return_as_pandas=True)
```

### cfb_ratings_compute_results {#cfb_ratings_compute_results}

`cfb_ratings_compute_results(teams: 'pl.DataFrame', games: 'pl.DataFrame', week_num: 'int', *, ratings: 'FrameLike', rating_type: 'str' = 'points', scale: 'float | dict[str, float] | None' = None, home_field: 'float | None' = None, margin_sd: 'float | dict[str, float] | None' = None, rating_sd: 'float | dict[str, float] | str | None' = None, rng: 'np.random.Generator | None' = None, **kwargs: 'Any') -> 'dict[str, pl.DataFrame]'`

Results generator driven by fixed team ratings (points, adjusted EPA or raw EPA).

An alternative to `cfb_compute_results` (dynamic ELO), with cfbseedR's
`cfbseedR_ratings_compute_results()` semantics and defaults: each unplayed `week == week_num`
game gets `Normal(scale * (rating_home - rating_away) + home_field, margin_sd)` (no home field at
a neutral site), rounded away from zero; a postseason draw of exactly 0 is re-decided by
`Phi(expected / margin_sd)` with a 1-point margin. Ratings are fixed; `teams` passes through.

With `rating_sd` every team gets one draw of rating error per simulated season, shared by all of its
remaining games. Without it win totals are too narrow, most of all early on: on 2024-2025 (not used in
the fit) the 80% range of remaining wins held 71% of teams without it and 82% with it.

`scale` / `margin_sd` buckets use the smaller `games` of the two teams (unrated or null counts
skipped), then the bucket with the largest lower bound at or below it (bottom bucket below all;
top bucket when no count). Defaults: `"adj_epa"` (the scale of `cfb_ratings` `adj_net`)
reads the modern-era `slope_by_games` / `margin_sd` / `hfa_points` of
`sportsdataverse.cfb.cfb_prediction_constants.CFB_CONSTANTS`; `"points"` and `"raw_epa"`
are `_RATINGS_DEFAULTS`, cfbseedR's walk-forward fit (FBS-vs-FBS 2014-2025). In that test the ELO
formula on CollegeFootballData's pregame ELO had the smallest error (MAE 12.94 vs 13.10 for a
least-squares points rating); from about six games on the points rating is level with it.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `teams` | `DataFrame` |  | Per-sim team table (`sim`, `team`, `conference`); returned unchanged. |
| `games` | `DataFrame` |  | Per-sim games table (engine schema; see `sportsdataverse.cfb.cfb_standings`). |
| `week_num` | `int` |  | The week to fill. |
| `ratings` | `FrameLike` |  | One row per team: `team`, `rating` (numeric, no nulls) and optionally `games` (non-negative games behind the rating; null = unknown). Polars or pandas. Teams missing from it rate 0 (league average). |
| `rating_type` | `str` | `'points'` | `"points"` (default), `"adj_epa"` or `"raw_epa"`; picks the defaults. |
| `scale` | `float \| dict[str, float] \| None` | `None` | Points of margin per rating unit: a number or `{"lo-hi": value}` buckets. `None` uses the default for `rating_type`. |
| `home_field` | `float \| None` | `None` | Home-field advantage in points for non-neutral games. `None` = default. |
| `margin_sd` | `float \| dict[str, float] \| None` | `None` | Margin SD in points (at least 0): a number or buckets. `None` = default. |
| `rating_sd` | `float \| dict[str, float] \| str \| None` | `None` | SD of a team's rating error in points: a number or `{"lo-hi": value}` buckets of its own `games` (no count = lowest bucket). `"fitted"` (`"adj_epa"` only) uses the 2014-2023 fit, with its game noise (14.495) as the `margin_sd` default. `None` = no rating error. |
| `rng` | `Generator \| None` | `None` | numpy Generator (seeded by `cfb_simulations`); a fresh default one when omitted. |

**Returns**

`{"teams": teams, "games": games}` with `result` (Float64 home margin) filled for this week's previously unplayed games. With `rating_sd`, `teams` also carries `_rating_shock` (points), drawn on the first call and reused by later ones.

| col_name | type | description |
|---|---|---|
| `sim` | Int64 | Simulation identifier the game row belongs to (1..n simulated seasons). |
| `week` | Int64 | Week of the season the game is played in; only games matching the requested week_num are filled. |
| `game_type` | String | Game classification in the seedr engine schema - REG (regular season), CONF_CHAMP (conference championship) or POST (postseason/CFP). |
| `home_team` | String | Team name of the home team in the simulated game (returned games frame). |
| `away_team` | String | Team name of the away team in the simulated game (returned games frame). |
| `result` | Float64 | Home-team margin of victory (home score minus away score) - real results are preserved and the target week's unplayed games are filled from the fixed team ratings. |
| `neutral` | Int64 | Neutral-site flag (1 = neutral site, 0 = true home game; only non-neutral games receive home_field). |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | On an unknown `rating_type`, missing `team` / `rating` columns, a null, NaN or duplicated rating, a bad `games` count, malformed or NaN constants, a negative `margin_sd` or `rating_sd`, or `rating_sd="fitted"` with another `rating_type`. |

**Example**

```python
import polars as pl
from sportsdataverse.cfb.cfb_simulations import cfb_ratings_compute_results
ratings = pl.DataFrame({"team": ["A", "B"], "rating": [7.0, -7.0], "games": [8, 8]})
out = cfb_ratings_compute_results(teams, games, 3, ratings=ratings, rating_type="points")

# Simulate a season with it (``cfb_simulations`` passes only ``rng``, so bind the ratings with ``functools.partial``)

import functools
from sportsdataverse.cfb.cfb_simulations import cfb_ratings_compute_results, cfb_simulations
cr = functools.partial(cfb_ratings_compute_results, ratings=ratings, rating_type="points")
sims = cfb_simulations(games, teams, compute_results=cr, seed=1)
```

### cfb_recruiting_projection {#cfb_recruiting_projection}

`cfb_recruiting_projection(target_season: 'int', *, division: 'str' = 'fbs', history_seasons: 'list[int] | None' = None, alpha: 'float' = 1.0, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Project team wins / scoring margin for a season from preseason roster features.

Fits a ridge regression of realized wins (and average scoring margin) on
`[talent_composite, blue_chip_ratio, off_returning, def_returning,
prior_wins]` over strictly-prior seasons, then predicts the target season
from its preseason-known features. The as-of boundary is enforced
internally: rows with `season >= target_season` never enter training even
if `history_seasons` includes them.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `target_season` | `int` |  | Season to project. |
| `division` | `str` | `'fbs'` | Division slug for constants lookups. |
| `history_seasons` | `list[int] \| None` | `None` | Seasons to draw training rows from (default: the six seasons before `target_season`). |
| `alpha` | `float` | `1.0` | Ridge L2 penalty. |
| `return_as_pandas` | `bool` | `False` | If True, return a pandas DataFrame; otherwise polars. |

**Returns**

Per team: `season` (Int64, = target), `team_id` (Utf8 ESPN id), `pred_wins`, `pred_margin` (Float64), `pred_net_epa` (Float64, currently null -- the adjusted-EPA target's hosted pbp source 404s). Zero-row (typed) when no history is available.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Target season being projected (equals the requested target_season). |
| `team_id` | String | ESPN team id as a string (integer-origin). |
| `pred_wins` | Float64 | Ridge-projected season win total from preseason roster features. |
| `pred_margin` | Float64 | Ridge-projected average scoring margin per game. |
| `pred_net_epa` | Float64 | Reserved adjusted-EPA projection - currently null (the hosted pbp source 404s). |

**Example**

```python
from sportsdataverse.cfb import cfb_recruiting_projection
proj = cfb_recruiting_projection(2024)
proj.sort("pred_wins", descending=True).head(10)
```

### cfb_roster_talent {#cfb_roster_talent}

`cfb_roster_talent(seasons: 'int | list[int]', *, division: 'str' = 'fbs', composite_247: 'pl.DataFrame | None' = None, max_class_size: 'int' = 25, rank_decay: 'float' = 0.75, recruits: 'pl.DataFrame | None' = None, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Team-talent composite per team-season (247 Team Talent Composite style).

Talent is the class-recency-weighted sum of per-recruit star points over the
trailing eligible recruiting classes (window = the length of the division's
`class_recency_weights`). When a 247 team-talent snapshot is supplied via
`composite_247`, its value overrides the derived composite for matched
team-seasons (the derived value remains the fallback).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `seasons` | `int \| list[int]` |  | Target season or list of seasons to rate. |
| `division` | `str` | `'fbs'` | Division slug for `get_constants` (star points, weights). |
| `composite_247` | `DataFrame \| None` | `None` | Optional frame with `season` (Int64), `team_id` (Utf8), `talent_247` (Float64). Join-key dtypes are asserted. |
| `max_class_size` | `int` | `25` | Top-N recruits per class that count toward `talent_composite`, ranked by star points. Defaults to the FBS limit of 25 initial counters. Raise it only deliberately: an uncapped sum measures class VOLUME, which put Air Force 7th nationally on 200 signees at a 0.000 blue-chip ratio. Largely superseded by `rank_decay`; retained as a hard floor. |
| `rank_decay` | `float` | `0.75` | Diminishing-returns exponent on a recruit's rank within their class (see `_RANK_DECAY`). 0.0 restores the flat sum. The default 0.75 was selected by sweeping against Spearman with actual wins, not chosen by taste. |
| `recruits` | `DataFrame \| None` | `None` | Pre-loaded per-recruit frame (the `load_recruit_classes` contract). Supplying it SKIPS the 247 fetch entirely, which is what the cfbfastR-cfb-data producer does when compiling from the raw store: a class is immutable once signed, but the composite spans a 4-season window, so fetching live re-pulled the same frozen classes once per target season (~20 min per call). Callers passing this own the frame's completeness. |
| `return_as_pandas` | `bool` | `False` | If True, return a pandas DataFrame; otherwise polars. |

**Returns**

Per `(season, team_id)`: `team` (Utf8), `talent_composite` (Float64), `talent_rank` (Int64 dense rank desc within season), `blue_chip_ratio` (Float64), `n_recruits` (Int64). Zero-row (typed) when no recruits load.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season the talent composite describes (trailing eligible classes aggregated). |
| `team_id` | String | 247Sports signed-institution team key as a string (integer-origin; joins to the recruit feed, not ESPN). |
| `team` | String | 247Sports full team name - the cross-source name-join key (the recruit-feed and talent-feed id spaces differ). |
| `talent_composite` | Float64 | Class-recency-weighted sum of per-recruit star points (247 Team Talent Composite style); the 247 snapshot value when composite_247 is supplied. |
| `talent_rank` | Int64 | Dense rank on talent_composite descending within season (best = 1). |
| `blue_chip_ratio` | Float64 | Share of the trailing four signing classes rated 4+ stars. |
| `n_recruits` | Int64 | Total signees across the trailing recruiting-class window. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `composite_247` is supplied without the documented schema. |

**Example**

```python
from sportsdataverse.cfb.cfb_roster_talent import cfb_roster_talent
tal = cfb_roster_talent(2023)
tal.sort("talent_rank").head(10)
```

### cfb_simulations {#cfb_simulations}

`cfb_simulations(games: 'FrameLike', teams: 'FrameLike', compute_results: 'ComputeResultsFn | None' = None, *, simulations: 'int' = 10000, playoff_seeds: 'int' = 12, tiebreaker_depth: 'str' = 'SOS', sim_include: 'str' = 'POST', rankings: 'FrameLike | RankingsFn | None' = None, tiebreaker_data: 'dict[str, FrameLike] | None' = None, seed: 'int | None' = None, return_as_pandas: 'bool' = False) -> 'dict[str, pl.DataFrame | Any]'`

Simulate college football seasons (nflseedR-style week loop).

Replicates the input season `simulations` times, fills unplayed games
week by week through the pluggable `compute_results`, then simulates
the postseason (conference championships + CFP bracket) and aggregates
per-team probabilities. See the module docstring for every documented
CFB simplification.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `games` | `FrameLike` |  | One season of games in the engine schema (`season` or `sim`, `week`, `game_type`, `home_team`, `away_team`, `result` — null = unplayed, `neutral`). Played results are kept as-is. A `season` column picks that season's tiebreakers and CFP rule; `sim`-keyed input uses the current ones. The optional `home_points`/`away_points`/`conf_game` columns of `sportsdataverse.cfb.cfb_games_from_schedule` pass through to `sportsdataverse.cfb.cfb_standings`. |
| `teams` | `FrameLike` |  | Team table (`team`, `conference`, plus the optional `sportsdataverse.cfb.cfb_standings` columns). |
| `compute_results` | `ComputeResultsFn \| None` | `None` | Results generator with the signature `fn(teams, games, week_num, **kwargs) -> {"teams": ..., "games": ...}` filling `result` for that week's unplayed games only. Defaults to `cfb_compute_results` (dynamic ELO). |
| `simulations` | `int` | `10000` | Number of simulated seasons (sequential, no chunking). |
| `playoff_seeds` | `int` | `12` | CFP field size passed to `cfb_playoff_seeds`. |
| `tiebreaker_depth` | `str` | `'SOS'` | nflseedR depth ladder (`RANDOM` < `PRE-SOV` < `SOS` < `POINTS`) used by every standings computation. |
| `sim_include` | `str` | `'POST'` | How deep to simulate: `"REG"` (regular season only), `"CONF"` (+ conference championships) or `"POST"` (+ CFP bracket, default). |
| `rankings` | `FrameLike \| RankingsFn \| None` | `None` | Optional committee rankings (`team`, `rank`) forwarded to `cfb_playoff_seeds`; with a `sim` column (1 to `simulations`) each simulation is seeded from its own rows. Or a function `fn(standings, games, teams)` that returns such a frame from each simulation's results before the bracket, e.g. `cfb_committee_rankings` with its ratings bound. When None, seeding falls back to the per-sim standings ordering (documented in `cfb_playoff_seeds`). |
| `tiebreaker_data` | `dict[str, FrameLike] \| None` | `None` | Optional tiebreaker inputs (`"analytics_ratings"`, `"cfp_rankings"`, `"apr"` frames) forwarded unchanged to every `sportsdataverse.cfb.cfb_standings` call, so the official rungs run. |
| `seed` | `int \| None` | `None` | Seed for the numpy RNG (deterministic runs). |
| `return_as_pandas` | `bool` | `False` | Return pandas DataFrames instead of polars. |

**Returns**

Dict of frames mirroring the nflseedR summary list: * `"standings"` — per (sim, team) standings incl. `conf_rank`, `conf_champ` and (`sim_include="POST"`) `seed`. * `"games"` — all games incl. simulated results and generated postseason rows. * `"overall"` — per-team probabilities (`won_conf`, `made_playoff`, `first_round_bye`, `won_cfp`) and mean record columns. * `"game_summary"` — per unique matchup: games played, home win / tie rates and mean margin.

| col_name | type | description |
|---|---|---|
| `team` | String | Team name the simulated probabilities belong to (overall summary frame). |
| `conference` | String | Conference the team belongs to; null or "FBS Independents" marks an independent. |
| `wins` | Float64 | Mean wins per simulated season (all game types through the conference championship). |
| `losses` | Float64 | Mean losses per simulated season (all game types through the conference championship). |
| `ties` | Float64 | Mean ties per simulated season. |
| `win_pct` | Float64 | Mean overall win percentage across the simulated seasons. |
| `won_conf` | Float64 | Share of simulations in which the team won its conference (CONF_CHAMP game winner, or rank-1 fallback). |
| `made_playoff` | Float64 | Share of simulations in which the team made the College Football Playoff field. |
| `first_round_bye` | Float64 | Share of simulations in which the team earned a CFP first-round bye (seeds 1-4 in the 12-team field; in general the top P - n seeds, P being the smallest power of two at or above the field size n). |
| `won_cfp` | Float64 | Share of simulations in which the team won the College Football Playoff national championship. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | On invalid `sim_include` / `tiebreaker_depth`, multi-season input, missing columns, or duplicate team rows. |

**Example**

```python
from sportsdataverse.cfb import cfb_simulations
out = cfb_simulations(games, teams, simulations=100, seed=42,
                      playoff_seeds=12)
print(out["overall"].sort("won_cfp", descending=True).head())

# Regular season only

out = cfb_simulations(games, teams, simulations=100,
                      sim_include="REG", seed=1)
```

### cfb_special_teams_phase {#cfb_special_teams_phase}

`cfb_special_teams_phase(plays: 'pl.DataFrame | pd.DataFrame', *, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Season special-teams value per team by phase (punt, kickoff, punt return, kick return) and FG makes over expected.

Each phase is EPA per opportunity from the side of the team being rated (the kicking team for punts and
kickoffs, the returning team for returns), on punt and kickoff plays outside garbage time by the score-margin
rule. The displayed value is shrunk toward the phase's league mean by `n / (n + k)`; the per-game value is
that shrunk deviation times the team's opportunities per game, and `st_epa_per_game` sums the four phases.
Field goals are rated as makes over expected per attempt (`fg_made - fg_make_prob`), each kicker shrunk with a
beta-binomial prior and combined per team by attempts. No opponent adjustment. In-sample and descriptive.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `plays` | `DataFrame \| DataFrame` |  | A cfbfastR-schema play-by-play frame (polars or pandas), one season, every play type (the punt, kickoff and FG rows are selected here) with `game_id`, `pos_team`, `pos_team_id`, `def_pos_team_id`, `EPA`, `punt`, `kickoff_play`, `fg_attempt`, `fg_made`, `fg_make_prob`, `fg_kicker_player_id`, `period` and `pos_score_diff_start`. With `season` and `start.yardsToEndzone` the field goals tried before fourth down, which have no `fg_make_prob`, are rated too; without them they are left out, with a warning. |
| `return_as_pandas` | `bool` | `False` | Return a pandas `DataFrame` instead of polars. |

**Returns**

One row per team on either side of a kept punt or kickoff or with a rated FG attempt: `team_id`, `pos_team`, `games` (games in `plays`), then for each phase `<phase>_n` (opportunities), `<phase>_epa_raw` (mean EPA per opportunity), `<phase>_epa_shrunk` (the display value), `<phase>_epa_per_game` (shrunk deviation from the league mean per game) and `<phase>_rank` (on `_shrunk`, highest first); `st_epa_per_game` and `st_rank`; `fg_att`, `fg_moe_raw`, `fg_moe_shrunk` and `fg_rank`. A phase with no opportunities is null and adds 0 to the total.

| col_name | type | description |
|---|---|---|
| `team_id` | String | Team ESPN id (character join key). |
| `pos_team` | String | Team name as ESPN spells it in the play-by-play. |
| `games` | Int64 | Games the team appears in within the input plays (the per-game denominator). |
| `punt_n` | Int64 | Opportunities in the phase: punts outside garbage time (the n in the shrinkage); null when none. |
| `punt_epa_raw` | Float64 | Raw value: the punting team's EPA per punt, mean over its opportunities outside garbage time. |
| `punt_epa_shrunk` | Float64 | Display value: punt EPA per opportunity shrunk toward the league mean of the phase by n / (n + 62.7). |
| `punt_epa_per_game` | Float64 | The shrunk punt EPA per opportunity above the league mean, times the team's opportunities per game: EPA the phase adds per game. |
| `punt_rank` | Float64 | Rank of punt_epa_shrunk (highest = 1, ties averaged). |
| `kickoff_n` | Int64 | Opportunities in the phase: kickoffs outside garbage time (the n in the shrinkage); null when none. |
| `kickoff_epa_raw` | Float64 | Raw value: the kicking team's EPA per kickoff (the negative of the receiving team's EPA on the play), mean over its opportunities outside garbage time. |
| `kickoff_epa_shrunk` | Float64 | Display value: kickoff EPA per opportunity shrunk toward the league mean of the phase by n / (n + 155.4). |
| `kickoff_epa_per_game` | Float64 | The shrunk kickoff EPA per opportunity above the league mean, times the team's opportunities per game: EPA the phase adds per game. |
| `kickoff_rank` | Float64 | Rank of kickoff_epa_shrunk (highest = 1, ties averaged). |
| `punt_return_n` | Int64 | Opportunities in the phase: opponent punts received outside garbage time (the n in the shrinkage); null when none. |
| `punt_return_epa_raw` | Float64 | Raw value: the returning team's EPA per punt received (the negative of the punting team's EPA), mean over its opportunities outside garbage time. |
| `punt_return_epa_shrunk` | Float64 | Display value: punt return EPA per opportunity shrunk toward the league mean of the phase by n / (n + 216.7). |
| `punt_return_epa_per_game` | Float64 | The shrunk punt return EPA per opportunity above the league mean, times the team's opportunities per game: EPA the phase adds per game. |
| `punt_return_rank` | Float64 | Rank of punt_return_epa_shrunk (highest = 1, ties averaged). |
| `kick_return_n` | Int64 | Opportunities in the phase: opponent kickoffs received outside garbage time (the n in the shrinkage); null when none. |
| `kick_return_epa_raw` | Float64 | Raw value: the receiving team's EPA per kickoff received, mean over its opportunities outside garbage time. |
| `kick_return_epa_shrunk` | Float64 | Display value: kick return EPA per opportunity shrunk toward the league mean of the phase by n / (n + 123.5). Unlike the other three phases, its shrunk value was less reliable split-half than the raw value on 2014-2023 (.251 vs .260), so it is published labeled as noisier. |
| `kick_return_epa_per_game` | Float64 | The shrunk kick return EPA per opportunity above the league mean, times the team's opportunities per game: EPA the phase adds per game. |
| `kick_return_rank` | Float64 | Rank of kick_return_epa_shrunk (highest = 1, ties averaged). |
| `st_epa_per_game` | Float64 | Special-teams EPA per game: the sum of the four phases' per-game values (a phase with no opportunities adds 0). Field goals are not included. |
| `st_rank` | Float64 | Rank of st_epa_per_game (highest = 1, ties averaged). |
| `fg_att` | Int64 | Field-goal attempts rated: attempts outside garbage time with EPA, a make probability and a kicker id. |
| `fg_moe_raw` | Float64 | Raw field-goal makes over expected per attempt: mean of fg_made minus fg_make_prob over the team's rated attempts. |
| `fg_moe_shrunk` | Float64 | Display value: each kicker's makes over expected per attempt shrunk toward the season's league mean with a beta-binomial prior of 99.1 attempts (n / (n + 99.1)), averaged over the team's kickers by attempts. |
| `fg_rank` | Float64 | Rank of fg_moe_shrunk (highest = 1, ties averaged). |

**Raises**

| Exception | Description |
|---|---|
| `KeyError` | If `plays` is missing a required column. |

**Example**

```python
import sportsdataverse.cfb as cfb
plays = cfb.load_cfb_pbp(seasons=2025)
st = cfb.cfb_special_teams_phase(plays)
st.sort("st_rank").select("pos_team", "st_epa_per_game", "punt_epa_shrunk", "fg_moe_shrunk").head()
```

### cfb_touchback_yardline_expr {#cfb_touchback_yardline_expr}

`cfb_touchback_yardline_expr(season: polars.expr.expr.Expr) -> polars.expr.expr.Expr`

Kickoff-touchback yards-to-endzone per row: 80 through 2011, 75 from 2012.

Reads `TOUCHBACK_YARDLINE_BY_SEASON` (the NCAA 2012 kickoff rule). Named with the `cfb_`
prefix so the top-level `sportsdataverse` namespace keeps NFL's `touchback_yardline_expr`
(2016 cut) distinct from this one.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `season` | `Expr` |  | Integer season expression (`pl.col("season")`). |

**Returns**

An integer expression of the touchback yards-to-endzone per row.

**Example**

```python
import polars as pl
from sportsdataverse.cfb import cfb_touchback_yardline_expr

df = pl.DataFrame({"season": [2011, 2012]})
print(df.select(cfb_touchback_yardline_expr(pl.col("season"))).to_series().to_list())  # [80, 75]
```

### efficiency_ratings {#efficiency_ratings}

`efficiency_ratings(plays: 'pl.DataFrame', *, config: 'RatingsConfig | None' = None) -> 'pl.DataFrame'`

One row per team: opponent-adjusted offensive/defensive efficiency.

The same fit as `sportsdataverse.cfb.cfb_adjusted_epa`: one ridge of
per-play EPA on offense, defense and home-field indicators over the pass
and rush plays that are not garbage time (score margin at the snap above
43 / 37 / 27 / 21 in Q1-Q4 and overtime, the
`~sportsdataverse.cfb.cfb_opponent_adjust.flag_garbage_time` rule; no
win probability, so the pregame line never decides which plays count),
every team shrunk toward the league average by its own play count
(`_ADJ_EPA_LAMBDA`). Each team's raw per-game EPA on those same plays is
then netted against the opponent's fitted strength and averaged across
games -- the R `adjust_epa` statistic. `games` and `off_pace` still
count every pass/rush play. Through 0.2.0b1 this function fit a separate
standardized ridge (lambda 0.035) on `0.1 <= wp_before <= 0.9`, which
priced the pregame spread into the fit and predicted next week's margins
0.67 points worse.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `plays` | `DataFrame` |  | A cfbfastR-schema play-by-play frame carrying every column in `cfb_adjusted_epa._ADJ_REQUIRED` (`game_id`, `pos_team`, `pos_team_id`, `def_pos_team_id`, `home`, `neutral_site`, `EPA`, `pass`, `rush`, `period`, `pos_score_diff_start`). Callers pass an already as-of-date-filtered frame; this function is pure. |
| `config` | `RatingsConfig \| None` | `None` | Accepted for signature parity with `fei_ratings`; not read here (the penalty is `cfb_adjusted_epa`'s, so the two entry points cannot disagree). |

**Returns**

A `polars.DataFrame` with one row per `team_id`: `team_id` (Utf8), `adj_off_epa` / `adj_def_epa` / `adj_net` (Float64), `games` (Int64), `off_pace` (Float64 -- scrimmage plays per game, the tempo input the totals model consumes), and `ratings_engine` (Utf8, efficiency-fit provenance). Empty (zero-row, correctly-typed) when every play is garbage time.

No returns table is published for this function: no capture: it needs play-by-play joined with schedule fields (home, neutral_site, pos_team_id) that neither load_cfb_pbp nor load_cfb_pbp_r carries; only cfb_ratings builds that join, internally.

**Raises**

| Exception | Description |
|---|---|
| `KeyError` | If `plays` is missing a required column. |

**Example**

```python
from sportsdataverse.cfb.cfb_ratings import efficiency_ratings
ratings = efficiency_ratings(pbp)
ratings.sort("adj_net", descending=True).head()
```

### fei_ratings {#fei_ratings}

`fei_ratings(plays: 'pl.DataFrame', *, config: 'RatingsConfig | None' = None) -> 'pl.DataFrame'`

One row per team: opponent-adjusted per-drive efficiency (FEI-style).

The Fremeau Efficiency Index rates teams on drive value above expectation
given starting field position. The cfbfastR-schema `plays` frame this
package works with carries no starting-field-position column, so this
function uses the documented fallback: per-play EPA summed within each
`(game_id, drive_id)` group stands in for drive value, and that
aggregate is fit through the same opponent-adjustment ridge as
`efficiency_ratings` / `special_teams_ratings` -- no forked
solver. Offline validation against the Fremeau FEI oracle put this
fallback's team ranking at Spearman 0.967.

`cfb_adjusted_epa._prepare` filters to individual pass/rush plays and
is not reused here (drive value should reflect every play on the drive,
special-teams snaps included); the `hfa` treatment is reproduced
directly, matching `special_teams_ratings`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `plays` | `DataFrame` |  | A cfbfastR-schema play-by-play frame carrying every column in `cfb_adjusted_epa._REQUIRED_COLUMNS` (`game_id`, `pos_team`, `pos_team_id`, `def_pos_team_id`, `home`, `neutral_site`, `EPA`, `pass`, `rush`, `wp_before`) plus `drive_id`. Not pre-aggregated to drives -- this function does that grouping itself. |
| `config` | `RatingsConfig \| None` | `None` | Ratings tuning knobs. Only `ridge_lambda` is consulted here; defaults to `RatingsConfig` when omitted. |

**Returns**

A `polars.DataFrame` with one row per `team_id` appearing as `pos_team_id` on at least one drive: `team_id` (Utf8), `fei_off` / `fei_def` / `fei_net` (Float64): EPA per drive over the fit's average offense / defense (`fei_def` lower is better; `fei_net = fei_off - fei_def`), so the average team is 0 on all three; NFL `sportsdataverse.nfl.nfl_ratings.fei_ratings` keeps absolute levels. Zero-row (correctly-typed) when `plays` has no rows with a non-null `EPA`.

No returns table is published for this function: no capture: it needs play-by-play joined with schedule fields (home, neutral_site, pos_team_id) that neither load_cfb_pbp nor load_cfb_pbp_r carries; only cfb_ratings builds that join, internally.

**Raises**

| Exception | Description |
|---|---|
| `ImportError` | If `scikit-learn` is not installed. |

**Example**

```python
from sportsdataverse.cfb.cfb_ratings import fei_ratings
fei = fei_ratings(pbp)
fei.sort("fei_net", descending=True).head()
```

### fit_field_position_ep {#fit_field_position_ep}

`fit_field_position_ep(drives: 'pl.DataFrame', *, start_col: 'str' = 'drive_start_yardline', pts_col: 'str' = 'drive_next_score_pts') -> 'pl.DataFrame'`

Fit the monotone EP-by-starting-yardline curve from a drives frame.

Groups drives by starting yard line (from own goal), takes the mean
next-score points, and applies sample-count-weighted isotonic regression
(weight = number of drives at each starting yard line, non-decreasing),
interpolated onto the full 1..99 grid.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `drives` | `DataFrame` |  | one row per drive. |
| `start_col` | `str` | `'drive_start_yardline'` | starting yard line from own goal (1..99). |
| `pts_col` | `str` | `'drive_next_score_pts'` | net next-score points for the drive's offense. |

**Returns**

`yardline_own: Int64 (1..99), ep: Float64` -- monotone non-decreasing. Empty input returns a zero-row frame.

| col_name | type | description |
|---|---|---|
| `yardline_own` | Int64 | Starting yard line from the offense's own goal (1-99). |
| `ep` | Float64 | Fitted expected points for a drive starting at this yard line (isotonic, non-decreasing). |

**Example**

```python
import polars as pl
from sportsdataverse.cfb.cfb_field_position import fit_field_position_ep
curve = fit_field_position_ep(drives_frame)
```
