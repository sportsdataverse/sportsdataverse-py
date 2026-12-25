---
title: "Men's college basketball — additional Python functions — Models and calculators: mbb_draft–simulate_game"
sidebar_label: "Models and calculators: mbb_draft–simulate_game"
sidebar_position: 16
description: "Men's college basketball — additional Python functions — Models and calculators: mbb_draft–simulate_game — function reference in sdv-py, the SportsDataverse Python package."
---
# Men's college basketball — additional Python functions — Models and calculators: mbb_draft–simulate_game

### mbb_draft_projection {#mbb_draft_projection}

`mbb_draft_projection(seasons: "'Union[int, list[int]]'", *, league: 'str' = 'mens', return_as_pandas: 'bool' = False) -> "'Union[pl.DataFrame, pd.DataFrame]'"`

Draft probability, projected pick, and pro tier per player-season.

`draft_prob` is the probability of being selected in the draft
immediately following the college season; `projected_pick` is the
expected overall pick conditional on being drafted (lower = better);
`pro_tier` buckets the pick through the bundled tier edges.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `seasons` | `Union[int, list[int]]` |  | A season (e.g. `2025`, feeding the June 2025 draft) or list of seasons. |
| `league` | `str` | `'mens'` | `"mens"` or `"womens"` (selects the bundled artifact; womens = WNBA draft). |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per qualifying player-season: `player_id:Utf8, player, season, team_id:Utf8, draft_prob, projected_pick, pro_tier`. Empty input returns the schema with zero rows.

| col_name | type | description |
|---|---|---|
| `player_id` | String | Unique player identifier. |
| `player` | String | Player name. |
| `season` | Int64 | Season year. |
| `team_id` | String | Unique team identifier. |
| `draft_prob` | Float64 | Modeled probability (0 to 1) that the player is selected in the draft immediately following this college season, from a logistic model on the player's season box-score profile. |
| `projected_pick` | Float64 | Expected overall draft pick conditional on being drafted, floored at 1; lower is better. |
| `pro_tier` | String | Projected professional tier label, assigned by bucketing projected_pick through the bundled model's tier edges. |

**Example**

```python
from sportsdataverse.mbb import mbb_draft_projection
board = mbb_draft_projection(2025)

# Pipeline next step (one line)

board.sort("draft_prob", descending=True).head(30)
```

### mbb_in_game_win_prob {#mbb_in_game_win_prob}

`mbb_in_game_win_prob(pbp: 'pl.DataFrame', pregame_home_prob: 'float', *, league: 'str' = 'mens', return_as_pandas: 'bool' = False) -> 'Union[pl.DataFrame, pd.DataFrame]'`

Per-play home win probability from the bundled in-game model.

Scores `in_game_features` through the committed artifact
(`sportsdataverse/mbb/models/mbb_in_game_wp.ubj` men's,
`wbb_in_game_wp.ubj` women's): a shallow monotone-constrained xgboost
booster fit by `tools/models/mbb_prediction/train_in_game_wp.py` on
2022, 2023 and 2025, held out on 2026 (2024, the pregame constants' fit
season and the confirmation season, is in neither). It is the NBA / WNBA model's contract, except that
the college booster reads `home_possession` (who has the ball) in place of `home_has_ball`: within
the final minute the clock reaches the model only through
`margin_per_sqrt_sec`, so at a fixed lead and possession the probability moves toward
the leader as time runs out. This is the raw model output: it never
applies the game result (`nba_game_page.score_win_prob` settles a
finished game's last play).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | Play-by-play for ONE game in the `load_mbb_pbp` schema (`start_game_seconds_remaining`, `home_score`, `away_score`, `team_id`, `home_team_id`, `type_text`, `scoring_play`, `shooting_play`), in play order. Without any of the three play columns `home_possession` is 0 (unknown) on every row, with a `UserWarning`. |
| `pregame_home_prob` | `float` |  | Pregame home win probability (e.g. from `win_prob_from_margin`). |
| `league` | `str` | `'mens'` | `"mens"` or `"womens"` (selects the bundled artifact). |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per play: the `in_game_features` columns plus `home_win_prob`.

| col_name | type | description |
|---|---|---|
| `score_diff` | Float64 | Home score minus away score on the play (home_score - away_score), stored as a float; positive values mean the home team leads. |
| `sec_left` | Float64 | Game seconds remaining at the start of the play (start_game_seconds_remaining), clipped at 0, so overtime plays count as 0 seconds left. |
| `sqrt_sec_left` | Float64 | Square root of sec_left, the game seconds remaining clipped at 0. |
| `pregame_logit` | Float64 | Log-odds of the pregame home win probability passed to the function, clipped to [1e-6, 1 - 1e-6] before the logit; the same constant on every row of the game. |
| `home_has_ball` | Int64 | Int flag that is 1 when the play's event team is the home team and 0 otherwise; dead-ball and unknown-team plays are 0. The college model reads home_possession in its place. |
| `margin_per_sqrt_sec` | Float64 | Score margin over the time left, score_diff / sqrt(sec_left + 1): a fixed lead grows as the clock runs down. The basketball in-game boosters read the final minute only through this column. |
| `sqrt_sec_left_60` | Float64 | Square root of the seconds left, floored at one minute (sqrt(max(sec_left, 60))): the clock the basketball in-game boosters read outside the final minute. |
| `home_possession` | Int8 | Who has the ball after the play: 1 home, -1 away, 0 unknown. A rebound or steal gives the ball to the play's team, a made field goal or turnover to the other team, and a free throw to the other team only when it ends the trip (after a same-team free throw or made field goal; otherwise the shooter keeps it); a missed field goal, jump ball, dead-ball rebound, period end or game end makes it unknown, and other plays keep it. A play with no team (null or 0) sets no side. College only: the college in-game boosters read it in place of home_has_ball. 0 on every row without type_text, scoring_play and shooting_play. |
| `home_win_prob` | Float64 | Model-estimated probability (0 to 1) that the home team wins, scored for each play by the bundled in-game model; this is raw model output and is not set to the final result on a finished game's last play. |

**Raises**

| Exception | Description |
|---|---|
| `ImportError` | If the bundled artifact is an xgboost tree (`.ubj`) and `xgboost` is not installed (`pip install sportsdataverse[models]`). |

**Example**

```python
import polars as pl
from sportsdataverse.mbb.mbb_game_predict import mbb_in_game_win_prob
from sportsdataverse.mbb.mbb_loaders import load_mbb_pbp
pbp = load_mbb_pbp([2024]).filter(pl.col("game_id") == 401638643)
wp = mbb_in_game_win_prob(pbp, 0.62)
```

### mbb_predict_games {#mbb_predict_games}

`mbb_predict_games(games: 'pl.DataFrame', ratings: 'pl.DataFrame', *, league: 'str' = 'mens', return_as_pandas: 'bool' = False) -> 'Union[pl.DataFrame, pd.DataFrame]'`

Vectorized pregame predictions for a schedule of games.

Joins the ratings frame twice (home / away) and applies the closed-form
`predict_margin` / `win_prob_from_margin` /
`predict_total` math column-wise.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `games` | `DataFrame` |  | One row per game with `game_id`, `home_team_id`, `away_team_id` and optionally `neutral_site` (missing column means every game is a true home game). ESPN's `home_id` / `away_id` (what the package schedules ship) are accepted, and the team ids are cast to the dtype of `ratings['team_id']` (an integer id becomes text, never through a float). |
| `ratings` | `DataFrame` |  | One row per team with `team_id, adj_o, adj_d, adj_em, adj_tempo` (the `mbb_team_ratings` output for one season / as-of date). Pass the whole league: the season's average tempo in `exp_total` is the mean of these ratings, weighted by `games` (without that column, or with fewer than five teams, the league constant). |
| `league` | `str` | `'mens'` | `"mens"` or `"womens"`. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per input game (`home_team_id` / `away_team_id` in the ratings' id dtype, also when the input named them `home_id` / `away_id`): `game_id, home_team_id, away_team_id, exp_margin, home_win_prob, exp_total`. Games whose teams are missing from `ratings` carry nulls.

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | Unique game identifier. |
| `home_team_id` | String | Unique identifier for the home team. |
| `away_team_id` | String | Unique identifier for the away team. |
| `exp_margin` | Float64 | Predicted home margin in points: the home-minus-away adj_em gap times the league's fitted scale, plus the home edge unless the game is at a neutral site. |
| `home_win_prob` | Float64 | Predicted chance the home team wins: the normal CDF of exp_margin over the league's margin standard deviation. |
| `exp_total` | Float64 | Predicted combined points: each side's adj_o averaged with the opponent's defense, times the expected possessions (adj_tempo of the two teams multiplied, over the season's average as of the ratings, times the average game length). |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If a team id has no safe cast to `ratings['team_id']`'s dtype, or if `ratings` has duplicate `team_id` rows (e.g. multiple seasons passed at once). |

**Example**

```python
from sportsdataverse.mbb.mbb_game_predict import mbb_predict_games
from sportsdataverse.mbb.mbb_team_ratings import mbb_team_ratings
preds = mbb_predict_games(games, mbb_team_ratings([2024]))
```

### mbb_pregame_projections {#mbb_pregame_projections}

`mbb_pregame_projections(season: 'int', *, league: 'str' = 'mens', prior_games: 'float | None' = None, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Rated pregame projection for every ESPN game of a college season, as of each game's date.

The number the game page's pregame card prints: the closed form on each team's adjusted
efficiency margin before the game, with the preseason prior blended in; see the module
docstring for the model and the as-of boundary.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `season` | `int` |  | The season, named by the year it ends (`2027` is 2026-27). |
| `league` | `str` | `'mens'` | `"mens"` (MBB) or `"womens"` (WBB). |
| `prior_games` | `float \| None` | `None` | The prior's weight in games; `None` (default) takes the fitted weight (4 men, 3 women), `0` turns the blend off. |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars. |

**Returns**

One row per game of the ESPN schedule release (scheduled games included): `season`, `game_id`, `game_date`, `as_of_date` (the ratings use completed games dated strictly before it), `home_team_id` / `away_team_id` (ESPN ids, Utf8, the `mbb_ratings` key), `neutral_site`, each side's `rating` (AdjEM with the prior), `rank` (dense, 1 best), `games` and `rating_raw` (AdjEM without the prior), `prior_games`, `hfa` (points, 0 at a neutral site), `exp_home_margin` (points) and `rated_home_prob`.

| col_name | type | description |
|---|---|---|
| `season` | Int32 | Season, named by the year it ends (2027 is 2026-27; the WNBA season is its calendar year). |
| `game_id` | Int32 | ESPN game id (Int32). |
| `game_date` | Date | Game date (ESPN schedule). |
| `as_of_date` | Date | The ratings use the completed games dated strictly before this date: the game's date, or the day after the last completed game for a game not yet reached. |
| `home_team_id` | String | ESPN home team id (Utf8, the mbb_ratings / wbb_ratings team_id key). |
| `away_team_id` | String | ESPN away team id (Utf8). |
| `neutral_site` | Boolean | Neutral-site flag; a neutral game gets no home term. |
| `home_rating` | Float64 | Home team's adjusted efficiency margin before the game with the preseason prior blended in (AdjEM, points per 100 over an average opponent); its prior alone before its first game. |
| `away_rating` | Float64 | Away team's adjusted efficiency margin before the game, on the same basis. |
| `home_rank` | Int64 | Dense rank of home_rating among the teams rated as of the date (1 = best). |
| `away_rank` | Int64 | Dense rank of away_rating among the teams rated as of the date. |
| `home_games` | Int64 | Home team's games behind its rating (0 before its first game). |
| `away_games` | Int64 | Away team's games behind its rating. |
| `home_rating_raw` | Float64 | Home team's AdjEM before the game without the prior: the season-to-date mbb_ratings number. |
| `away_rating_raw` | Float64 | Away team's AdjEM before the game without the prior. |
| `prior_games` | Float64 | The preseason prior's weight in games (4 men, 3 women); 0 when the blend is off or the previous season is not released. |
| `hfa` | Float64 | Home-court term in points (the league's fitted hfa), 0 at a neutral site. |
| `exp_home_margin` | Float64 | Expected home margin in points, the producer's closed form on the two ratings (positive favors the home team). |
| `rated_home_prob` | Float64 | Pregame home win probability, Phi(k * exp_home_margin / margin_sd) with the league's fitted margin_sd and its pre-registered temperature k (PREGAME_PROB_CALIBRATION: 1.0 men, the closed form; 1.1603 women, fit on 2015-2020 and 2022-2025 and held out on 2026); null when a side has no rating. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `league` is not `"mens"` or `"womens"`. |

**Example**

```python
from sportsdataverse.mbb.mbb_pregame_projection import mbb_pregame_projections
out = mbb_pregame_projections(2026)
out.select("game_id", "game_date", "exp_home_margin", "rated_home_prob").head()

# Women's, with no blend

mbb_pregame_projections(2026, league="womens", prior_games=0)
```

### mbb_preseason_outlook {#mbb_preseason_outlook}

`mbb_preseason_outlook(season: 'int', *, league: 'str' = 'mens', n_sims: 'int' = 10000, seed: 'int' = 0, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Every Division I team before its season: rating, projected wins, and an 80% range for both.

Loads the released ESPN schedule and team box of the season and the one before, and stands in the
summer before: no result of the season is used, whenever this is run. The rating is the final
AdjEM last season's results point to (`PRESEASON_RANGE`); it does not know the roster. The wins
are the regular season's, without conference tournaments, over the schedule as released, so a past
season's holds the opponents its early tournaments turned out to bring.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `season` | `int` |  | Season to look ahead to, named by the year it ends (e.g. `2027`). |
| `league` | `str` | `'mens'` | `"mens"` or `"womens"`. |
| `n_sims` | `int` | `10000` | Simulated seasons. |
| `seed` | `int` | `0` | RNG seed; the same arguments give the same table. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per Division I team, best rating first: `rating` (expected final AdjEM, points per 100 possessions against an average team) with `rating_lo` / `rating_hi` and its rank, `games`, `proj_wins` / `proj_losses` with `wins_lo` / `wins_hi`, and the conference record. Each range is meant to hold for 8 teams in 10. Zero rows when the season before has no box scores.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, named by the year it ends. |
| `team_id` | String | ESPN team id (Utf8). |
| `team` | String | ESPN's name for the school, without the nickname, e.g. Duke. |
| `conference_id` | String | ESPN conference id, read off the schedule (Utf8). |
| `conference` | String | Conference short name; null for independents. |
| `opening_date` | Date | Date of the season's first game. No result from it on is used. |
| `rating` | Float64 | Preseason rating: the final AdjEM (points per 100 possessions against an average team) that last season's results point to. It does not know the roster. |
| `rating_lo` | Float64 | Low end of the 80% range for the final rating. |
| `rating_hi` | Float64 | High end of the 80% range for the final rating. |
| `rating_rank` | Float64 | Rank of rating within Division I, 1 is best. |
| `rating_pct` | Float64 | Percentile of rating within Division I. |
| `games` | Int64 | Regular-season games on the schedule, conference tournaments left out; a game called off is not one. |
| `proj_wins` | Float64 | Projected regular-season wins: the mean over the simulated seasons. |
| `proj_losses` | Float64 | Projected regular-season losses: games - proj_wins. |
| `wins_lo` | Int64 | Low end of the 80% range for regular-season wins. |
| `wins_hi` | Int64 | High end of the 80% range for regular-season wins. |
| `conf_games` | Int64 | Regular-season conference games on the schedule. |
| `proj_conf_wins` | Float64 | Projected regular-season conference wins: the mean over the simulated seasons. |
| `proj_conf_losses` | Float64 | Projected regular-season conference losses. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `league` is not `"mens"` or `"womens"`. |

**Example**

```python
from sportsdataverse.mbb import mbb_preseason_outlook
mbb_preseason_outlook(2027).head(25)

# Pipeline next step (one line)

mbb_preseason_outlook(2027).group_by("conference").agg(pl.col("rating").mean())
```

### mbb_recruiting_projection {#mbb_recruiting_projection}

`mbb_recruiting_projection(seasons: "'Union[int, list[int]]'", *, league: 'str' = 'mens', return_as_pandas: 'bool' = False) -> "'Union[pl.DataFrame, pd.DataFrame]'"`

Expected freshman box-BPM per recruit + over/under-performance residual.

Scores each recruit of the season's incoming class through the bundled
recruiting ridge (composite grade + log national rank; missing values
imputed with the class median / the bubble rank). When the freshman
season is already observable, `resume_residual = realized box_bpm -
exp_box_bpm` (null otherwise, and `player_id` carries the matched
college athlete id).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `seasons` | `Union[int, list[int]]` |  | Freshman college season(s) (e.g. `2025` = the class arriving for 2024-25). |
| `league` | `str` | `'mens'` | `"mens"` or `"womens"` (selects the bundled artifact). |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per recruit: `recruit_id:Utf8, player_id:Utf8 (nullable), player, season, team_id:Utf8, composite, rank_nat, exp_box_bpm, resume_residual`. Empty input returns the schema with zero rows.

| col_name | type | description |
|---|---|---|
| `recruit_id` | String | ESPN athlete id of the recruit, taken from the recruit payload's athlete node and stored as a string. |
| `player_id` | String | Unique player identifier. |
| `player` | String | Player name. |
| `season` | Int64 | Season year. |
| `team_id` | String | Unique team identifier. |
| `composite` | Float64 | Recruit's composite grade from the recruiting payload, or null when the recruit is ungraded. The raw value is returned; the class median for the season is used only internally when scoring. |
| `rank_nat` | Int64 | Recruit's national rank from the recruiting payload's rank attribute. It is null when the recruit has no composite grade, because ranks on ungraded players are unreliable. |
| `exp_box_bpm` | Float64 | Expected freshman box plus-minus (box BPM) from the bundled recruiting ridge model. The model uses composite grade, log national rank and height, with missing values imputed. Rows are sorted descending by this value within each season. |
| `resume_residual` | Float64 | Realized freshman box BPM minus exp_box_bpm, where positive means the player outperformed the projection. It is null when the freshman season can't be matched by name, team and season, or the player fell below the model's minutes threshold. |

**Example**

```python
from sportsdataverse.mbb import mbb_recruiting_projection
proj = mbb_recruiting_projection(2026)

# Pipeline next step (one line)

proj.sort("exp_box_bpm", descending=True).head(15)
```

### mbb_season_projections {#mbb_season_projections}

`mbb_season_projections(season: 'int', *, as_of_date: 'datetime.date | None' = None, n_sims: 'int' = 10000, seed: 'int' = 0, league: 'str' = 'mens', ineligible: 'Iterable[str] | None' = None, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

The daily `season_sim` table: projected W-L, conference standings, title and bid odds.

Loads the released ESPN schedule and team box, rates every team on the games strictly
before `as_of_date`, and runs
`~sportsdataverse.mbb.mbb_college_season.simulate_season`: the remaining regular
season, the regular-season conference titles, every unfinished conference tournament
(the auto-bid), and the 68-team field and its seeds, `n_sims` times from
`numpy.random.default_rng(seed)`. The same arguments give the same table.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `season` | `int` |  | Season to project (e.g. `2024`). |
| `as_of_date` | `date \| None` | `None` | Only use games strictly before this date; `None` uses every completed game (today's table). |
| `n_sims` | `int` | `10000` | Simulated seasons. |
| `seed` | `int` | `0` | RNG seed. |
| `league` | `str` | `'mens'` | `"mens"` or `"womens"`. |
| `ineligible` | `Iterable[str] \| None` | `None` | Team ids barred from the NCAA tournament (no bid; see `~sportsdataverse.mbb.mbb_bracketology.mbb_bracketology`). `None` (default) reads the bundled list. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per Division I team: current and projected overall and conference W-L, the projected conference standing (`proj_conf_win_pct_rank`, 1 best within the conference), `reg_season_title_prob` (co-champions count), `conf_tourney_title_prob`, `auto_bid_prob` (the champion's, or the runner-up's when the champion is ineligible), `at_large_prob`, `bid_prob`, `seed_mean` (over sims with a bid), `seed_1_prob` .. `seed_16_prob`, and the chance to reach each NCAA tournament round, `reach_s16_prob` .. `reach_final_prob` and `champion_prob` (each sim's field plays the First Four and the 64-team bracket, seeded on the S-curve).

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, named by its end year (2024 is 2023-24). |
| `as_of_date` | Date | The as-of date: only games strictly before it count as played. Null when every completed game is used. |
| `team_id` | String | ESPN team id (Utf8). |
| `team` | String | Team (ESPN location name). |
| `conference_id` | String | ESPN conference id, read off the schedule (Utf8). |
| `conference` | String | Conference short name. Null for independents, which get no auto-bid. |
| `wins` | Int64 | Wins as of the date (every opponent). |
| `losses` | Int64 | Losses as of the date. |
| `conf_wins` | Int64 | Regular-season conference wins as of the date. |
| `conf_losses` | Int64 | Regular-season conference losses as of the date. |
| `proj_wins` | Float64 | Projected wins: played wins plus the mean simulated wins in the remaining regular-season games (conference tournaments not counted). |
| `proj_losses` | Float64 | Projected losses, on the same games. |
| `proj_conf_wins` | Float64 | Projected regular-season conference wins. |
| `proj_conf_losses` | Float64 | Projected regular-season conference losses. |
| `proj_conf_win_pct` | Float64 | proj_conf_wins / (proj_conf_wins + proj_conf_losses). |
| `proj_conf_win_pct_rank` | Float64 | Projected conference standing: rank of proj_conf_win_pct within the conference, 1 is best, average ties. Null for independents. |
| `proj_conf_win_pct_pct` | Float64 | Percentile of proj_conf_win_pct within the conference. |
| `reg_season_title_prob` | Float64 | Share of sims with the conference's best regular-season conference winning percentage; co-champions all count, so a conference can sum past 1. |
| `conf_tourney_title_prob` | Float64 | Share of sims winning the conference tournament (a played final is certain). Ineligible teams play it too, so this can differ from auto_bid_prob. |
| `auto_bid_prob` | Float64 | Share of sims holding the conference's auto-bid: the tournament champion, or the runner-up when the champion is ineligible. |
| `at_large_prob` | Float64 | Share of sims with an at-large bid. |
| `bid_prob` | Float64 | Share of sims in the 68-team field (auto_bid_prob + at_large_prob). |
| `seed_mean` | Float64 | Mean seed line over the sims with a bid; null when never in the field. |
| `seed_1_prob` | Float64 | Share of all sims with a 1 seed (unconditional; the 16 lines sum to bid_prob). |
| `seed_2_prob` | Float64 | Share of all sims with a 2 seed (unconditional; the 16 lines sum to bid_prob). |
| `seed_3_prob` | Float64 | Share of all sims with a 3 seed (unconditional; the 16 lines sum to bid_prob). |
| `seed_4_prob` | Float64 | Share of all sims with a 4 seed (unconditional; the 16 lines sum to bid_prob). |
| `seed_5_prob` | Float64 | Share of all sims with a 5 seed (unconditional; the 16 lines sum to bid_prob). |
| `seed_6_prob` | Float64 | Share of all sims with a 6 seed (unconditional; the 16 lines sum to bid_prob). |
| `seed_7_prob` | Float64 | Share of all sims with a 7 seed (unconditional; the 16 lines sum to bid_prob). |
| `seed_8_prob` | Float64 | Share of all sims with a 8 seed (unconditional; the 16 lines sum to bid_prob). |
| `seed_9_prob` | Float64 | Share of all sims with a 9 seed (unconditional; the 16 lines sum to bid_prob). |
| `seed_10_prob` | Float64 | Share of all sims with a 10 seed (unconditional; the 16 lines sum to bid_prob). |
| `seed_11_prob` | Float64 | Share of all sims with a 11 seed (unconditional; the 16 lines sum to bid_prob). |
| `seed_12_prob` | Float64 | Share of all sims with a 12 seed (unconditional; the 16 lines sum to bid_prob). |
| `seed_13_prob` | Float64 | Share of all sims with a 13 seed (unconditional; the 16 lines sum to bid_prob). |
| `seed_14_prob` | Float64 | Share of all sims with a 14 seed (unconditional; the 16 lines sum to bid_prob). |
| `seed_15_prob` | Float64 | Share of all sims with a 15 seed (unconditional; the 16 lines sum to bid_prob). |
| `seed_16_prob` | Float64 | Share of all sims with a 16 seed (unconditional; the 16 lines sum to bid_prob). |
| `reach_s16_prob` | Float64 | Share of all sims in which the team reaches the Sweet 16 (unconditional: a sim without a bid counts as not reaching it). Null once an NCAA tournament game has been played. |
| `reach_e8_prob` | Float64 | Share of all sims in which the team reaches the Elite Eight (unconditional, as reach_s16_prob). Null once an NCAA tournament game has been played. |
| `reach_f4_prob` | Float64 | Share of all sims in which the team reaches the Final Four (unconditional, as reach_s16_prob). Null once an NCAA tournament game has been played. |
| `reach_final_prob` | Float64 | Share of all sims in which the team reaches the national final (unconditional, as reach_s16_prob). Null once an NCAA tournament game has been played. |
| `champion_prob` | Float64 | Share of all sims in which the team wins the NCAA tournament: the First Four, then the 64-team bracket, the seed lines snaked across the regions (S-curve, no conference or geography rules), every game neutral-site at the sim's ratings. Null once an NCAA tournament game has been played. |
| `n_sims` | Int64 | Simulated seasons. |

**Example**

```python
import datetime
from sportsdataverse.mbb import mbb_season_projections
odds = mbb_season_projections(2024, as_of_date=datetime.date(2024, 2, 1), n_sims=2000)

# Pipeline next step (one line)

odds.sort("bid_prob", descending=True).head(68)
```

### mbb_season_sim {#mbb_season_sim}

`mbb_season_sim(ratings: 'pl.DataFrame', remaining_schedule: 'pl.DataFrame', *, n_sims: 'int' = 10000, seed: 'int' = 0, league: 'str' = 'mens', return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Monte Carlo the remaining schedule: expected wins + title odds.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `ratings` | `DataFrame` |  | One row per team: `season, team_id, adj_em` and optionally `conference` (enables `conf_title_prob`) and `current_wins` (added to the simulated remaining wins). |
| `remaining_schedule` | `DataFrame` |  | Games to simulate: `home_team_id, away_team_id, neutral_site` (ESPN's `home_id` / `away_id` are accepted; the team ids are cast to the dtype of `ratings['team_id']`). |
| `n_sims` | `int` | `10000` | Number of simulated seasons. |
| `seed` | `int` | `0` | Seed for `numpy.random.default_rng` (deterministic output). |
| `league` | `str` | `'mens'` | `"mens"` or `"womens"`. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per team: `season, team_id, exp_wins` (mean simulated total wins), `playoff_prob` (share of sims finishing in the top 68 win totals -- a field-size proxy, ties broken by `adj_em`) and `conf_title_prob` (share of sims with the most wins among conference members; ties count for every tied team; null without a `conference` column).

No returns table is published for this function: no capture: it needs a remaining schedule whose every team has a ratings row, and the package schedule also carries non-Division I opponents the ratings do not rate (KeyError naming them); filter the schedule to rated teams first.

**Raises**

| Exception | Description |
|---|---|
| `KeyError` | If a scheduled team is missing from `ratings` -- every `home_team_id` / `away_team_id` must have a ratings row. |
| `ValueError` | If a team id is null, or has no safe cast to `ratings['team_id']`'s dtype. |

**Example**

```python
from sportsdataverse.mbb.mbb_season_sim import mbb_season_sim
odds = mbb_season_sim(ratings, remaining, n_sims=5000, seed=42)
```

### mbb_shooter_talent {#mbb_shooter_talent}

`mbb_shooter_talent(scored: 'pl.DataFrame', *, league: 'str' = 'mens', k: "'float | None'" = None, return_as_pandas: 'bool' = False) -> "'Union[pl.DataFrame, pd.DataFrame]'"`

Per-shooter EB-regressed make% over expected + points over expected.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `scored` | `DataFrame` |  | `mbb_shot_quality` output (needs `shooter_id, made, point_value, xmake, xpoints`). |
| `league` | `str` | `'mens'` | `"mens"` or `"womens"` (default `k` source). |
| `k` | `float \| None` | `None` | Shrinkage pseudo-shots; `None` uses `get_constants(league).shrink_k_talent` (fitted split-half). |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per shooter: `shooter_id:Utf8, n_shots, make_rate, xmake_mean, oe_pct, oe_pct_regressed, points_over_expected, poe_per_100`. Empty input returns the zero-row schema.

| col_name | type | description |
|---|---|---|
| `shooter_id` | String | Unique identifier for shooter. |
| `n_shots` | Int64 | Number of scored shot attempts by the shooter in the input frame, counting only rows with a non-null shooter id. |
| `make_rate` | Float64 | Share of the shooter's attempts that were made, as a fraction from 0 to 1. |
| `xmake_mean` | Float64 | Mean model-expected make probability (xmake) across the shooter's attempts, as a fraction from 0 to 1. |
| `oe_pct` | Float64 | Raw make rate over expected: make_rate minus xmake_mean, as a fraction (positive means the shooter made more than the shot-quality model predicted). |
| `oe_pct_regressed` | Float64 | Empirical-Bayes shrunk make rate over expected: oe_pct multiplied by n_shots / (n_shots + k), where k is the shrinkage pseudo-shot count (the league's fitted default unless overridden). Rows are sorted descending by this value. |
| `points_over_expected` | Float64 | Total points scored on made shots (point value times made) minus the sum of model-expected points (xpoints) across the shooter's attempts. |
| `poe_per_100` | Float64 | Points over expected per 100 shot attempts: 100 times points_over_expected divided by n_shots. |

**Example**

```python
from sportsdataverse.mbb import mbb_shot_data, mbb_shot_quality, mbb_shooter_talent
talent = mbb_shooter_talent(mbb_shot_quality(mbb_shot_data(2025)))

# Pipeline next step (one line)

talent.filter(pl.col("n_shots") >= 200).sort("oe_pct_regressed", descending=True).head(15)
```

### mbb_shot_quality {#mbb_shot_quality}

`mbb_shot_quality(shots: 'pl.DataFrame', *, model: "'pl.DataFrame | None'" = None, league: 'str' = 'mens', return_as_pandas: 'bool' = False) -> "'Union[pl.DataFrame, pd.DataFrame]'"`

Score each shot with `xmake` / `xpoints` from the cell table.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `shots` | `DataFrame` |  | Canonical shot frame. |
| `model` | `DataFrame \| None` | `None` | A `mbb_shot_quality_model` table. When `None` it is built from `shots` itself -- convenient, but leakage-safe evaluation should pass a model fit on PRIOR data. |
| `league` | `str` | `'mens'` | `"mens"` or `"womens"`. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

`shots`'s columns plus `xmake:Float64, xpoints:Float64` (null for cells absent from the model). Empty input returns the input schema plus the two columns, zero rows.

| col_name | type | description |
|---|---|---|
| `game_id` | String | Unique game identifier. |
| `season` | Int64 | Season year. |
| `team_id` | String | Unique team identifier. |
| `shooter_id` | String | Unique identifier for shooter. |
| `shot_x` | Float64 | X coordinate of the shot's location on the court. |
| `shot_y` | Float64 | Y coordinate of the shot's location on the court. |
| `dist_ft` | Float64 | Distance of the shot, in feet. |
| `shot_zone` | String | Court zone the shot falls in. It is one of the two join keys, with shot_type, used to look up the shot-quality model cell. |
| `shot_type` | String | Shot type label (e.g. 'Jump Shot', 'Layup'). |
| `made` | Boolean | Whether the shot went in (true) or was missed (false). |
| `point_value` | Int64 | Points the shot is worth if made, 2 or 3. |
| `period` | Int64 | Period of the game (1-4 quarters; 5+ for OT). |
| `sec_left` | Float64 |  |
| `source` | String |  |
| `xmake` | Float64 | Expected make probability for the shot's zone-by-type cell. It is the cell's raw make rate shrunk toward its parent-zone mean by n / (n + k) pseudo-attempts, and is null when the cell is absent from the model. |
| `xpoints` | Float64 | Expected points for the shot's zone-by-type cell: xmake times the cell's modal point value. It is null when the cell is absent from the model. |

**Example**

```python
from sportsdataverse.mbb import mbb_shot_data, mbb_shot_quality
scored = mbb_shot_quality(mbb_shot_data(2025))

# Pipeline next step (one line)

scored.group_by("team_id").agg(pl.col("xpoints").sum()).sort("xpoints", descending=True)
```

### mbb_shot_quality_model {#mbb_shot_quality_model}

`mbb_shot_quality_model(shots: 'pl.DataFrame', *, league: 'str' = 'mens', return_as_pandas: 'bool' = False) -> "'Union[pl.DataFrame, pd.DataFrame]'"`

Empirical-Bayes `zone x type` make-rate / xPoints table.

Each cell's raw make rate is shrunk toward its PARENT-ZONE mean by
`n / (n + k)` with `k = get_constants(league).shrink_k_zone`
pseudo-attempts, so sparse cells (e.g. tip-ins in the mid zone) borrow
strength from their zone; `xpoints = make_rate_shrunk * point_value`
(the cell's modal point value).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `shots` | `DataFrame` |  | Canonical shot frame (needs `shot_zone, shot_type, made, point_value`). |
| `league` | `str` | `'mens'` | `"mens"` or `"womens"` (selects the shrinkage `k`). |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per `(shot_zone, shot_type)`: `shot_zone, shot_type, n, make_rate_raw, make_rate_shrunk, point_value, xpoints`. Empty input returns the zero-row schema.

| col_name | type | description |
|---|---|---|
| `shot_zone` | String | Court zone of the shot, as carried on the input canonical shot frame; together with shot_type it defines one model cell. |
| `shot_type` | String | Shot type label (e.g. 'Jump Shot', 'Layup'). |
| `n` | Int64 | Number of shot attempts in the input frame that fall in this (shot_zone, shot_type) cell. |
| `make_rate_raw` | Float64 | Unshrunk field-goal make rate for the cell: made attempts divided by n, as a 0-1 fraction. |
| `make_rate_shrunk` | Float64 | Empirical-Bayes make rate for the cell, as a 0-1 fraction: the raw rate shrunk toward its zone's overall make rate by n / (n + k), where k is the league's zone shrinkage constant in pseudo-attempts. |
| `point_value` | Float64 | Modal point value of the cell's attempts (e.g., 2 or 3); when two values tie, the smaller one is kept. |
| `xpoints` | Float64 | Expected points per attempt for the cell, computed as make_rate_shrunk multiplied by point_value. |

**Example**

```python
from sportsdataverse.mbb import mbb_shot_data, mbb_shot_quality_model
model = mbb_shot_quality_model(mbb_shot_data(2025))

# Pipeline next step (one line)

model.sort("xpoints", descending=True).head(5)
```

### mbb_team_ratings {#mbb_team_ratings}

`mbb_team_ratings(seasons: 'int | list[int]', *, league: 'str' = 'mens', return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Opponent-adjusted team ratings (AdjO/AdjD/AdjEM/AdjTempo) per team-season.

Loads schedule + team boxscore for `seasons`, computes per-game efficiency,
runs the opponent-adjustment fixed points, and adds a per-season dense
`rank` (on `adj_em` descending) and `adj_em_z` (z-score of `adj_em`).

A finished game with no ESPN team box is rated from the player box when both teams' player
points add up to the final score and both have turnovers. Any other finished game without a box
is left out, and `games` counts only the rated ones.

ESPN has a women's team box for only 13% to 33% of the 2009-2016 games. Women's 2011-2016 and men's 2017
add the Division I games from the NCAA team box (`~sportsdataverse.mbb.mbb_rating_sources`). Women's
2009 and 2010 have no such box and are rated from the final scores of their Division I games at one pace:
`adj_em`, its rank and z-score and `adj_em_blend` are filled, and `adj_o`, `adj_d`, `adj_tempo`,
`raw_o`, `raw_d`, `adj_o_blend` and `adj_d_blend` are null.

The `_blend` columns are the same fixed point with the season sim's preseason prior
blended in (`load_preseason_prior`): each Division I team is shrunk toward last
season's regressed rating as if it had played `prior_games` extra games at it
(`~sportsdataverse.mbb.mbb_prediction_constants.PRESEASON_PRIOR`: 4 men, 3 women),
so a team with `g` games is rated about `g / (g + prior_games)` on this season. The
raw columns are unchanged.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `seasons` | `int \| list[int]` |  | A season (e.g. `2024`) or list of seasons. |
| `league` | `str` | `'mens'` | `"mens"` / `"womens"` -- selects the constants. |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars. |

**Returns**

One row per (season, team_id) with columns `season, team_id, adj_o, adj_d, adj_em, adj_tempo, raw_o, raw_d, games, rank, adj_em_z`, then `adj_o_blend, adj_d_blend, adj_em_blend, rank_blend` (dense, on `adj_em_blend`) and `prior_games`. A season whose previous season is not released has no prior: `prior_games` 0 and the blend equals the raw rating. Empty input returns that schema with zero rows.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season year. |
| `team_id` | String | Unique team identifier. |
| `adj_o` | Float64 | Adj o. |
| `adj_d` | Float64 | Adj d. |
| `adj_em` | Float64 | Adj em. |
| `adj_tempo` | Float64 | Opponent-adjusted tempo for the team-season, in estimated possessions per 40 minutes (overtime scaled out) after adjusting for opponents' pace. |
| `raw_o` | Float64 | Raw o. |
| `raw_d` | Float64 | Raw d. |
| `games` | Int64 | Games played. |
| `rank` | Int64 | Rank. |
| `adj_em_z` | Float64 | Z-score of adj_em within the season: the team's adjusted efficiency margin minus the season mean, divided by the season standard deviation. |
| `adj_o_blend` | Float64 | Adjusted offensive efficiency with the season sim's preseason prior blended in: the same fixed point as adj_o, each Division I team shrunk toward last season's regressed rating as if it had played prior_games extra games at it. |
| `adj_d_blend` | Float64 | Adjusted defensive efficiency with the preseason prior blended in, on the same basis as adj_o_blend (lower is better). |
| `adj_em_blend` | Float64 | adj_o_blend - adj_d_blend: the adjusted efficiency margin with the preseason prior, the rating the pregame projection uses. A team with g games is rated about g / (g + prior_games) on this season. |
| `rank_blend` | Int64 | Dense rank of adj_em_blend within the season (1 = best). |
| `prior_games` | Float64 | The preseason prior's weight in games (4 men, 3 women, fit by tools/fit_preseason_prior.py); 0 when the previous season is not released, and the blend then equals the raw rating. The five blend columns are in season assets built after 2026-11-13 (#1193); an asset published before then lacks them until the producer rebuilds it. |

**Raises**

| Exception | Description |
|---|---|
| `InsufficientInputError` | When more than 10% of a requested season's games have no turnovers under any turnover key (ESPN's pre-2009 women's box schema), so its possession estimate -- and every rating derived from it -- would be wrong rather than merely missing. |

**Example**

```python
from sportsdataverse.mbb.mbb_team_ratings import mbb_team_ratings
ratings = mbb_team_ratings(2024)
ratings.sort("rank").head()
```

### mbb_transfer_projection {#mbb_transfer_projection}

`mbb_transfer_projection(seasons: "'Union[int, list[int]]'", *, league: 'str' = 'mens', return_as_pandas: 'bool' = False) -> "'Union[pl.DataFrame, pd.DataFrame]'"`

Projected post-transfer box-BPM for each transfer arriving in `seasons`.

Detects the transfer cohort from BOXSCORE discontinuity -- a player who
logged qualifying minutes for different teams in consecutive seasons
(the roster release under-reports moves ~70x, so production is the
cohort source of record; bench-riders pre-move are excluded, which is
fine because they carry no pre production to project from). Joins each
player's pre-transfer (from-season) `box_bpm` and scores the bundled
ridge. `proj_delta = proj_box_bpm - pre_box_bpm` (the expected
move-related change; typically shrinks stars toward the mean).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `seasons` | `Union[int, list[int]]` |  | Destination season(s), e.g. `2026` = arrived for 2025-26. |
| `league` | `str` | `'mens'` | `"mens"` or `"womens"` (selects the bundled artifact). |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per transfer: `player_id:Utf8, player, from_team_id:Utf8, to_team_id:Utf8, to_season:Int64, pre_box_bpm, proj_box_bpm, proj_delta`. Transfers without a qualifying pre-season sample are dropped. Empty input returns the schema with zero rows.

| col_name | type | description |
|---|---|---|
| `player_id` | String | Unique player identifier. |
| `player` | String | Player name. |
| `from_team_id` | String | Unique identifier for from team. |
| `to_team_id` | String | Unique identifier for to team. |
| `to_season` | Int64 | Destination season the player transferred into, as the ending year of the academic season (e.g., 2026 = arrived for 2025-26); the from-season is the year before. |
| `pre_box_bpm` | Float64 | Player's box score plus-minus (box-BPM) at the origin team in the season before the transfer, among players meeting the model's minimum-minutes threshold. |
| `proj_box_bpm` | Float64 | Projected box score plus-minus (box-BPM) at the destination team in the arrival season, scored from the bundled ridge-regression transfer model. |
| `proj_delta` | Float64 | Expected move-related change in box-BPM, computed as proj_box_bpm minus pre_box_bpm; it typically pulls stars back toward the mean. |

**Example**

```python
from sportsdataverse.mbb import mbb_transfer_projection
proj = mbb_transfer_projection(2026)

# Pipeline next step (one line)

proj.sort("proj_box_bpm", descending=True).head(15)
```

### pick_ridge_regression {#pick_ridge_regression}

`pick_ridge_regression(off_weights: 'NDArray[np.float64]', def_weights: 'NDArray[np.float64]', ctx: 'RapmPlayerContext', adaptive_correl_weights: 'list[float] | None', diag_mode: 'bool', agg_value_key: 'ValueKey' = 'value', lineup_value_keys: 'tuple[ValueKey, ValueKey]' = ('value', 'value')) -> 'tuple[RapmProcessingInputs, RapmProcessingInputs]'`

Adaptively pick a ridge-regression lambda and blend in the RAPM priors.

Faithful port of `RapmUtils.pickRidgeRegression` (`RapmUtils.ts:1001-1540`)
-- the top-level driver that, per off/def side: scales a dimensionless
`lambda_range` by the design matrix's mean singular value
(`avg_eigen_val`) into an actual ridge strength, solves via
`slow_regression`/`calculate_rapm`, blends in each player's
strong prior (`_get_strong_weight`), reconciles the possession
-weighted team total against the actual team efficiency
(`[IMPORTANT-EQUATION-01]`, see below), nudges the result back towards
the weak priors on any remaining error (`apply_weak_priors`), and
decides whether to keep sweeping `lambda` upward, roll back to the
previous step, or stop.

**`[IMPORTANT-EQUATION-01]`** (`RapmUtils.ts:1306-1314`/`:1325-1333`):
`combined_adj_eff = sum(pct_by_player[i] * rapm[i] for i) +
add_low_volume_adj_rtg`, compared against `actual_eff[off_or_def]`
(the team's actual, prior-basis-adjusted efficiency, including
bench/removed-player possessions) to derive `adj_eff_err` -- the error
signal both the weak-prior nudge and the stopping rule react to.

**Stopping rule** (checked once per `lambda` step, in order): (1) once a
*second* step has run (`not_first_step`) and, unless in `diag_mode`,
the current step is past `lambda_range_to_use[3]`, roll back to the
*previous* step's `soln_matrix`/`ridge_lambda` (but **not**
`rapm_adj_ppp`/`rapm_raw_adj_ppp`/`sd_rapm`, which stay at the
current, over-threshold step's values -- a faithful, non-obvious TS
asymmetry, `RapmUtils.ts:1443-1448` vs `:1483-1484`) when
`adj_eff_err >= error_exit_thresh` (`1.35` for the low-possession
-count offense special case, else `1.05`) **and** the error is still
increasing (`>= last_error`); else (2) stop in place once
`mean_diff` (the mean per-player RAPM change since the previous step)
drops below `pick_ridge_thresh` (`0.061` off / `0.091` def --
"more confident in offensive priors"); else (3) keep sweeping.

**Adaptive-weight / prior asymmetry** (the deep-equality oracle's load
-bearing behavior): the per-player strong-prior blend
(`_get_strong_weight(ctx["prior_info"], adaptive_correl_weights[i])`)
only consults `adaptive_correl_weights` when
`ctx["prior_info"]["strong_weight"] < 0` (adaptive mode) -- a fixed,
non-negative `strong_weight` always wins. A fixture whose
`players_strong` entries carry no `def_adj_ppp` key makes the blend's
`stat.get(f"{off_or_def}_adj_ppp") or 0.0` term (and, transitively,
`calc_lineup_outputs`'s own `strong_val` term) contribute exactly
`0` on the def side regardless of `strong_weight` or
`adaptive_correl_weights` -- see the oracle test's `def_results1`/
`def_results2` invariance assertions.

**`svd` is `numpy.linalg.svd(..., compute_uv=False)`, singular values
only.** Upstream's `SVD(weights[side].valueOf())` (`svd-js`) also
computes `u`/`v`, but only `svd.q` (the singular values, via
`mean(svd.off.q)`/`mean(svd.def.q)` at `avg_eigen_val`,
`RapmUtils.ts:1077`) is ever read -- `u`/`v` are dead. Skipping them
is an efficiency-only deviation with an identical result (singular
values are unique to a matrix regardless of the underlying SVD
implementation).

**Dead-debug computation promoted to a real output (Python-side
addition, not upstream's own shape):** upstream also computes
`residuals`/`errSq`/`paramErrs`/`sdRapm` at this point
(`RapmUtils.ts:1363-1394`) purely to feed a `console.log` gated
behind the same hardcoded-`False` `debugMode` as
`apply_weak_priors` -- none of the four is ever stored on
`acc.output` upstream (`RapmProcessingInputs` has no `sdRapm`
field there either). Since this module builds
`calculate_predicted_out`/`calculate_residual_error`/
`calc_slow_pseudo_inverse`/`calculate_sd_rapm` specifically
so this task could surface real standard errors, this port keeps
calling all four (matching TS's actual computation, which reuses the
exact same `XᵀX + ridge_lambda·I` inverse `slow_regression`
already computed -- so no *new* failure mode is introduced by keeping
this) and additionally stores the result on `sd_rapm` -- a superset
of, not a divergence from, the upstream return shape.

**`soln_matrix`/`sd_rapm` are nested Python `list`s, not
`NDArray`s.** Every field on the returned `RapmProcessingInputs`
is a plain (possibly nested) Python `list`/`float` specifically so
the whole dict stays comparable via plain `==` -- the oracle's deep
-equality assertions (e.g. `off_results1 == off_results`) would
otherwise raise `ValueError: truth value of an array with more than one
element is ambiguous` the moment Python's dict/list equality machinery
tried to `bool()` a multi-element `ndarray` comparison.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `off_weights` | `NDArray[float64]` |  | The offensive design matrix (e.g. `calc_player_weights`'s first return value). |
| `def_weights` | `NDArray[float64]` |  | The defensive design matrix. |
| `ctx` | `RapmPlayerContext` |  | A `RapmPlayerContext`. |
| `adaptive_correl_weights` | `list[float] \| None` |  | Optional per-player adaptive-correlation weights (index-aligned with `ctx["col_to_player"]`) -- see the "adaptive-weight / prior asymmetry" note above. |
| `diag_mode` | `bool` |  | If `True`, keeps sweeping every remaining `lambda` step (collecting `prev_attempts` diagnostics for all of them) even after a stopping condition has already fired, and relaxes the rollback/pick eligibility guards for the first few (`< lambda_range_to_use[3]`) diagnostic-only steps. **Not exercised by this task's oracle** (always called with `False`) -- ported faithfully from TS, uncovered by test. |
| `agg_value_key` | `ValueKey` | `'value'` | `"value"` or `"old_value"` -- which key team/aggregate-level reads (`actual_eff`, the low-volume player adjustment) prefer when present. |
| `lineup_value_keys` | `tuple[ValueKey, ValueKey]` | `('value', 'value')` | `(off_key, def_key)` -- forwarded to `calc_lineup_outputs` as its `use_old_val_if_possible` flag (translated: `key == "old_value"`). |

**Returns**

`(off_results, def_results)` -- two `RapmProcessingInputs`.

**Example**

```python
from sportsdataverse.mbb.mbb_rapm import pick_ridge_regression

off_results, def_results = pick_ridge_regression(
    off_weights, def_weights, ctx, None, False
)
print(off_results["ridge_lambda"], off_results["rapm_adj_ppp"][:3])
```

### player_per100_features {#player_per100_features}

`player_per100_features(season_stats: 'pl.DataFrame') -> 'pl.DataFrame'`

Per-100 / rate features for every (player_id, season).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `season_stats` | `DataFrame` |  | One row per player-season with the canonical counting columns (`minutes, field_goals_made, field_goals_attempted, three_point_field_goals_made, free_throws_attempted, turnovers, points, fga_rim, fga_mid, fga_three, offensive_rebounds, defensive_rebounds, assists, blocks, steals`) -- built from the player-boxscore aggregation (see the Phase-0 fitters). |

**Returns**

One row per (player_id, season): ids as `Utf8` plus the 17 rate / per-100 features. Empty input returns the schema with zero rows.

| col_name | type | description |
|---|---|---|
| `player_id` | String | Unique player identifier. |
| `season` | Int64 | Season year. |
| `team_id` | String | Unique team identifier. |
| `min` | Float64 | Minutes played. |
| `usage` | Float64 | Usage rate. |
| `ts_pct` | Float64 | True shooting percentage (0-1). |
| `efg_pct` | Float64 | Effective field-goal percentage as a 0-1 fraction: (field goals made + 0.5 × three-pointers made) / field-goal attempts. It is 0 when the player has no field-goal attempts. |
| `ast_pct` | Float64 | Assist percentage. |
| `tov_pct` | Float64 | Turnover rate as a 0-1 fraction: turnovers divided by possessions used, where possessions used are field-goal attempts + 0.44 × free-throw attempts + turnovers. It is 0 when no possessions were used. |
| `oreb_pct` | Float64 | Share of the player's own total rebounds that were offensive rebounds, as a 0-1 fraction. This is not the share of available rebounds, and it is 0 when the player had no rebounds. |
| `dreb_pct` | Float64 | Share of the player's own total rebounds that were defensive rebounds, as a 0-1 fraction. This is not the share of available rebounds, and it is 0 when the player had no rebounds. |
| `blk_pct` | Float64 | Blocks percentage (0-1 decimal). |
| `stl_pct` | Float64 | Steals percentage (0-1 decimal). |
| `ftr` | Float64 | Free-throw rate (offense). |
| `rim_share` | Float64 | Fraction (0-1) of the player's classified shot attempts (rim + mid-range + three) that were taken at the rim. It is 0 when there are no classified attempts. |
| `mid_share` | Float64 | Fraction (0-1) of the player's classified shot attempts (rim + mid-range + three) that were mid-range attempts. It is 0 when there are no classified attempts. |
| `three_share` | Float64 | Fraction (0-1) of the player's classified shot attempts (rim + mid-range + three) that were three-point attempts. It is 0 when there are no classified attempts. |
| `pts_per100` | Float64 | Points scored per 100 minutes played, not per 100 possessions. Null when the player has no positive minutes. |
| `reb_per100` | Float64 | Total rebounds (offensive + defensive) per 100 minutes played, not per 100 possessions. Null when the player has no positive minutes. |
| `ast_per100` | Float64 | Assists per 100 minutes played, not per 100 possessions. Null when the player has no positive minutes. |

**Example**

```python
from sportsdataverse.mbb.mbb_player_value_constants import player_per100_features
feats = player_per100_features(season_stats)
```

### poss_calc_fragment_sum {#poss_calc_fragment_sum}

`poss_calc_fragment_sum(a: 'PossCalcFragment', b: 'PossCalcFragment') -> 'PossCalcFragment'`

Field-wise add two `PossCalcFragment`\ s

(`PossCalcFragment.sum`).

The Scala original uses `shapeless.Generic` to zip the two case
classes' fields and sum pairwise; since every field is a plain `Int`,
a plain `zip` over `dataclasses.astuple` reproduces the same
behavior without the generic-programming machinery.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `a` | `PossCalcFragment` |  | The left-hand fragment. |
| `b` | `PossCalcFragment` |  | The right-hand fragment. |

**Returns**

A new `PossCalcFragment` with each field summed.

**Example**

```python
from sportsdataverse.mbb.mbb_ncaa_models import (
    PossCalcFragment,
    poss_calc_fragment_sum,
)

frag1 = PossCalcFragment(1, 2, 3, 4, 5, 6, 7, 8)
frag2 = PossCalcFragment(1, 3, 5, 7, 9, 11, 13, 15)
poss_calc_fragment_sum(frag1, frag2)
# PossCalcFragment(2, 5, 8, 11, 14, 17, 20, 23)
```

### predict_margin {#predict_margin}

`predict_margin(home_adj_em: 'float', away_adj_em: 'float', neutral: 'bool' = False, *, league: 'str' = 'mens') -> 'float'`

Expected home-minus-away margin from two adjusted efficiency margins.

The AdjEM difference is scaled by the league's fitted `em_scale` (AdjEM
is per-100-possessions; a game margin scales by roughly tempo/100, further
attenuated for as-of estimation noise) before the home-court advantage is
added.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `home_adj_em` | `float` |  | Home team's adjusted efficiency margin (points / 100 poss). |
| `away_adj_em` | `float` |  | Away team's adjusted efficiency margin. |
| `neutral` | `bool` | `False` | True for a neutral-site game (no home-court advantage). |
| `league` | `str` | `'mens'` | `"mens"` or `"womens"` (selects the fitted em_scale / HFA). |

**Returns**

Expected margin in points (positive favors the home team).

**Example**

```python
from sportsdataverse.mbb.mbb_game_predict import predict_margin
predict_margin(20.0, 10.0)
```

### predict_total {#predict_total}

`predict_total(home_adj_o: 'float', home_adj_d: 'float', away_adj_o: 'float', away_adj_d: 'float', home_tempo: 'float', away_tempo: 'float', *, league: 'str' = 'mens', avg_tempo: 'float | None' = None) -> 'float'`

Expected total points from adjusted efficiencies and tempos.

Expected possessions are `home_tempo * away_tempo / avg_tempo` per 40 minutes, times the
league's `game_length` (a real total includes overtime); each side's expected points per 100 possessions blend its offense with the
opponent's defense (`0.5 * (off + opp_def)`).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `home_adj_o` | `float` |  | Home adjusted offensive efficiency (points / 100 poss). |
| `home_adj_d` | `float` |  | Home adjusted defensive efficiency. |
| `away_adj_o` | `float` |  | Away adjusted offensive efficiency. |
| `away_adj_d` | `float` |  | Away adjusted defensive efficiency. |
| `home_tempo` | `float` |  | Home adjusted tempo (possessions per 40 minutes). |
| `away_tempo` | `float` |  | Away adjusted tempo. |
| `league` | `str` | `'mens'` | `"mens"` or `"womens"` (selects the game length and the default average). |
| `avg_tempo` | `float \| None` | `None` | The season's average tempo. `None` uses the league constant, the 2024 average. |

**Returns**

Expected combined points scored by both teams.

**Example**

```python
from sportsdataverse.mbb.mbb_game_predict import predict_total
predict_total(110.0, 95.0, 105.0, 100.0, 68.0, 66.0)
```

### preseason_prior {#preseason_prior}

`preseason_prior(prev_eff: 'pl.DataFrame', teams: 'pl.DataFrame', prev_teams: 'pl.DataFrame', *, league: 'str' = 'mens', regression: 'float | None' = None, new_team_quantile: 'float | None' = None, target: 'str | None' = None) -> 'pl.DataFrame'`

The preseason prior for one season: last season's final ratings, regressed to the mean.

Each Division I team's prior-season final AdjO / AdjD (`adjust_efficiency` over every
game of that season, no prior of its own) is regressed toward a target by the league's fitted
`regression`: `target + regression * (rating - target)`. With the `"league"` target the
target is that season's league average; with `"conference"` it is the average of the team's
conference last season (`prev_teams`' `conference_id`), measured from the Division I
average of the same ratings, when that conference had at least
`~sportsdataverse._common.team_strength.CONFERENCE_MIN_TEAMS` rated Division I
teams, and the league average otherwise (always for the independents). So a conference as
strong as Division I as a whole gets exactly the league target. A team that was not
Division I last season (a program new to Division I, `new_team`) gets the
`new_team_quantile` of last season's Division I AdjEM, unregressed, split evenly between
offense and defense; so does a returning team with no rated game last season.
Both constants come from
`~sportsdataverse.mbb.mbb_prediction_constants.PRESEASON_PRIOR`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `prev_eff` | `DataFrame` |  | `raw_game_efficiency` over the prior season's played games. |
| `teams` | `DataFrame` |  | This season's Division I teams (`season`, `team_id`), e.g. `sportsdataverse.mbb.mbb_college_season.college_teams`. |
| `prev_teams` | `DataFrame` |  | The prior season's Division I teams. |
| `league` | `str` | `'mens'` | `"mens"` / `"womens"`. |
| `regression` | `float \| None` | `None` | Override the fitted regression factor (the fitting script scans it). |
| `new_team_quantile` | `float \| None` | `None` | Override the new-team quantile. |
| `target` | `str \| None` | `None` | Override the fitted target, `"league"` or `"conference"` (which needs a `conference_id` column on `prev_teams`). |

**Returns**

One row per team in `teams` in `PRIOR_SCHEMA` (`new_team` flags the default). Empty when `prev_eff` is empty: no prior is then applied.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | The season the prior is for (named by its end year). |
| `team_id` | String | ESPN team id of a Division I team this season. |
| `off_dev` | Float64 | The prior's offense, points per 100 possessions above the prior season's league average; last season's final AdjO deviation times the regression factor, or half the new-team default for a program new to Division I. |
| `def_dev` | Float64 | The prior's defense, points per 100 allowed above the prior season's league average (lower is better); last season's final AdjD deviation times the regression factor, or minus half the new-team default. |
| `prior_avg` | Float64 | The prior season's league-average efficiency, the ratings' baseline before this season has a game. |
| `new_team` | Boolean | True when the team was not Division I last season and starts at the new-team quantile of last season's AdjEM. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | `target` is neither `"league"` nor `"conference"`, or it is `"conference"` and `prev_teams` has no `conference_id`. |

**Example**

```python
from sportsdataverse.mbb.mbb_team_ratings import preseason_prior, raw_game_efficiency
prior = preseason_prior(raw_game_efficiency(prev_sched, prev_box), teams, prev_teams)
```

### rank_corr {#rank_corr}

`rank_corr(a: 'np.ndarray', b: 'np.ndarray') -> 'float'`

Spearman rank correlation between two arrays.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `a` | `ndarray` |  | First array of values. |
| `b` | `ndarray` |  | Second array of values (same length as `a`). |

**Returns**

The Spearman rank correlation coefficient.

**Example**

```python
import numpy as np
from sportsdataverse._common.metrics import spearman_corr
spearman_corr(np.array([1, 2, 3]), np.array([3, 1, 2]))
```

### raw_game_efficiency {#raw_game_efficiency}

`raw_game_efficiency(schedule: 'pl.DataFrame', team_box: 'pl.DataFrame', *, pace_prior_poss: 'float | None' = None) -> 'pl.DataFrame'`

Per-team, per-game possessions + raw offensive/defensive efficiency.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `schedule` | `DataFrame` |  | Frame with `game_id, season, date, home_team_id, away_team_id, neutral_site` (ids as strings or ints; cast to `Utf8` here), and ESPN's `status_period` and `format_regulation_periods` for the overtime count. |
| `team_box` | `DataFrame` |  | Per-team boxscore with `game_id, team_id, field_goals_attempted, offensive_rebounds, turnovers, free_throws_attempted, team_score`. When it also carries `total_turnovers` / `team_turnovers` (the loaders do), a row whose `turnovers` and `total_turnovers` are both 0 takes its count from `team_turnovers` -- where ESPN's 2009-2012 women's box files it. |
| `pace_prior_poss` | `float \| None` | `None` | The pace-prior fallback for a season whose box carries no turnovers (ESPN's women's box through 2008). When given, rows come from `schedule`'s `home_score`/`away_score` (every completed game, not only the boxed ones) and `team_box` is not read: each team-game counts this many possessions, so the ratings rank teams by scoring margin. `None` (default) keeps the box estimate. |

**Returns**

One row per (game_id, team_id): `game_id, season, date, team_id, opp_team_id, is_home, neutral_site, poss, off_eff, def_eff, ot_periods`. `poss` counts the whole game, overtime included, and `ot_periods` is 0 when the schedule does not say. Empty input returns that schema with zero rows. Team-game rows whose possession estimate is non-positive (an all-zero ESPN boxscore shell) are dropped with a `UserWarning` -- their efficiency is undefined, and one of them poisons the whole season's fixed point. Games in which either team still has 0 turnovers are dropped the same way: the possession estimate would miss its turnover term.

| col_name | type | description |
|---|---|---|
| `game_id` | String | Unique game identifier. |
| `season` | Int64 | Season year. |
| `date` | Date | Date in YYYY-MM-DD format. |
| `team_id` | String | Unique team identifier. |
| `opp_team_id` | String | Identifier of the opposing team in the game, stored as text and taken from the other team row of the same game in the team box score. |
| `is_home` | Boolean | Whether the team was home. |
| `neutral_site` | Boolean | Neutral site. |
| `poss` | Float64 | Poss. |
| `off_eff` | Float64 | Off eff. |
| `def_eff` | Float64 | Def eff. |
| `ot_periods` | Int64 | Overtimes the game went to: ESPN's status_period minus format_regulation_periods, 0 when the schedule lacks them. poss counts the overtime; adjust_tempo / adjust_pace scale it out. |

**Raises**

| Exception | Description |
|---|---|
| `InsufficientInputError` | When more than 10% of a season's games have 0 turnovers under every turnover key (ESPN's pre-2009 women's box), so no rating built from it would be meaningful. |

**Example**

```python
from sportsdataverse.mbb.mbb_loaders import load_mbb_schedule, load_mbb_team_boxscore
from sportsdataverse.mbb.mbb_team_ratings import raw_game_efficiency
eff = raw_game_efficiency(load_mbb_schedule([2024]), load_mbb_team_boxscore([2024]))
```

### ridge_cv_lambda {#ridge_cv_lambda}

`ridge_cv_lambda(X: 'np.ndarray', y: 'np.ndarray', groups: 'np.ndarray', lams: "'list[float]'") -> 'float'`

Pick lambda by leave-one-group-out CV (groups = seasons/classes).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `X` | `ndarray` |  | Feature matrix. |
| `y` | `ndarray` |  | Targets. |
| `groups` | `ndarray` |  | Group label per row (e.g. season); each held out once. |
| `lams` | `list[float]` |  | Candidate penalties. |

**Returns**

The candidate with the lowest mean held-out MSE.

**Example**

```python
lam = ridge_cv_lambda(X, y, seasons, [0.1, 1, 10, 100])
```

### ridge_fit {#ridge_fit}

`ridge_fit(X: 'np.ndarray', y: 'np.ndarray', lam: 'float') -> 'np.ndarray'`

Closed-form ridge with an unpenalized intercept (coefficient 0).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `X` | `ndarray` |  | Feature matrix `(n, d)`. |
| `y` | `ndarray` |  | Targets `(n,)`. |
| `lam` | `float` |  | L2 penalty on the non-intercept coefficients. |

**Returns**

Coefficient vector of length `d + 1` (intercept first).

**Example**

```python
import numpy as np
from sportsdataverse.mbb.mbb_player_value_constants import ridge_fit
beta = ridge_fit(np.random.rand(50, 3), np.random.rand(50), lam=1.0)
```

### roc_auc {#roc_auc}

`roc_auc(y_true: 'np.ndarray', score: 'np.ndarray') -> 'float'`

Area under the ROC curve via the rank-sum (Mann-Whitney) identity.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `y_true` | `ndarray` |  | Binary outcomes (0/1). |
| `score` | `ndarray` |  | Predicted scores (any monotone scale). |

**Returns**

AUC in `[0, 1]`; `nan` when only one class is present.

**Example**

```python
import numpy as np
from sportsdataverse.mbb.mbb_player_value_constants import roc_auc
roc_auc(np.array([0, 1]), np.array([0.2, 0.9]))
```

### save_artifact {#save_artifact}

`save_artifact(name: 'str', obj: 'dict') -> 'None'`

Write a bundled artifact (dev/fitter use -- writes into the source tree).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `name` | `str` |  | Artifact stem, e.g. `"mbb_box_bpm"`. |
| `obj` | `dict` |  | JSON-serializable artifact payload. |

**Example**

```python
save_artifact("mbb_box_bpm", {"league": "mens", "coef": [0.1]})
```

### score_to_tuple {#score_to_tuple}

`score_to_tuple(s: 'str') -> 'tuple[int, int]'`

Parse a `"scored-allowed"` score string (`ExtractorUtils.score_to_tuple`).

Scala's `str match { case regex(s1, s2) => ... }` on a compiled
`Regex` requires the ENTIRE string to match (`Regex.unapplySeq` calls
`Matcher.matches()`, not `find()`) -- ported here as
`re.fullmatch`, not `re.match`/`re.search`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `s` | `str` |  | The raw score string, e.g. `"55-68"`. |

**Returns**

`(scored, allowed)` as a tuple of ints, or `(0, 0)` if `s` doesn't fully match `([0-9]+)-([0-9]+)`.

**Example**

```python
from sportsdataverse.mbb.mbb_ncaa_models import score_to_tuple

score_to_tuple("55-68")   # (55, 68)
score_to_tuple("garbage")  # (0, 0)
```

### simulate_game {#simulate_game}

`simulate_game(home_em: 'float', away_em: 'float', neutral: 'bool', rng: 'np.random.Generator', *, league: 'str' = 'mens') -> 'bool'`

Sample one game outcome: margin `~ Normal(exp_margin, margin_sd)`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `home_em` | `float` |  | Home team's adjusted efficiency margin. |
| `away_em` | `float` |  | Away team's adjusted efficiency margin. |
| `neutral` | `bool` |  | True for a neutral-site game. |
| `rng` | `Generator` |  | A seeded `numpy.random.Generator` (caller owns determinism). |
| `league` | `str` | `'mens'` | `"mens"` or `"womens"`. |

**Returns**

True if the home team wins the sampled game.

**Example**

```python
import numpy as np
from sportsdataverse.mbb.mbb_season_sim import simulate_game
simulate_game(20.0, 5.0, False, np.random.default_rng(0))
```
