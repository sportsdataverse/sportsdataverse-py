---
title: "NBA — additional Python functions — Models and calculators: predict_margin–train_box"
sidebar_label: "Models and calculators: predict_margin–train_box"
sidebar_position: 20
description: "NBA — additional Python functions — Models and calculators: predict_margin–train_box — function reference in sdv-py, the SportsDataverse Python package."
---
# NBA — additional Python functions — Models and calculators: predict_margin–train_box

### predict_margin {#predict_margin}

`predict_margin(home_net: 'float', away_net: 'float', *, home_pace: 'float', away_pace: 'float', neutral: 'bool' = False, league_id: 'str' = '00') -> 'float'`

Expected home-minus-away margin from two adjusted net ratings.

The AdjNet difference (points/100 possessions) is scaled by
`home_pace * away_pace / margin_pace` before the home-court advantage
is added. `margin_pace` is the league's fixed margin divisor, not the season's
average pace `predict_total` uses.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `home_net` | `float` |  | Home team's adjusted net rating (`adj_net_rtg`). |
| `away_net` | `float` |  | Away team's adjusted net rating. |
| `home_pace` | `float` |  | Home team's adjusted pace. |
| `away_pace` | `float` |  | Away team's adjusted pace. |
| `neutral` | `bool` | `False` | True for a neutral-site game (no home-court advantage). |
| `league_id` | `str` | `'00'` | `"00"`/`"10"`/`"20"` -- selects the fitted HFA and `margin_pace`. |

**Returns**

Expected margin in points (positive favors the home team).

**Example**

```python
from sportsdataverse.nba.nba_game_predict import predict_margin
predict_margin(10.0, -2.0, home_pace=100.0, away_pace=98.0, neutral=False)
```

### predict_total {#predict_total}

`predict_total(home_off: 'float', home_def: 'float', away_off: 'float', away_def: 'float', home_pace: 'float', away_pace: 'float', *, league_id: 'str' = '00', avg_pace: 'float | None' = None) -> 'float'`

Expected total points from adjusted ratings and paces.

Expected possessions are `expected_possessions` times the league's
`game_length` (a real total includes overtime); each side's
expected points per 100 possessions blend its offense with the
opponent's defense (`0.5 * (off + opp_def)`).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `home_off` | `float` |  | Home adjusted offensive rating (points/100 poss). |
| `home_def` | `float` |  | Home adjusted defensive rating. |
| `away_off` | `float` |  | Away adjusted offensive rating. |
| `away_def` | `float` |  | Away adjusted defensive rating. |
| `home_pace` | `float` |  | Home team's adjusted pace. |
| `away_pace` | `float` |  | Away team's adjusted pace. |
| `league_id` | `str` | `'00'` | `"00"`/`"10"`/`"20"` -- selects the game length and the default average pace. |
| `avg_pace` | `float \| None` | `None` | The season's average pace. `None` uses the league constant, the 2024 average. |

**Returns**

Expected combined points scored by both teams.

**Example**

```python
from sportsdataverse.nba.nba_game_predict import predict_total
predict_total(118.0, 108.0, 110.0, 112.0, 100.0, 98.0)
```

### preseason_forecast {#preseason_forecast}

`preseason_forecast(forecast: 'pl.DataFrame', state: 'pl.DataFrame', possessions: 'pl.DataFrame | _Equations', ages: 'pl.DataFrame', *, params: 'JointImpactParams | None' = None, players: 'pl.DataFrame | None' = None) -> 'pl.DataFrame'`

Opening-night forecasts that have also read the preseason's lineups.

Each player starts at his forecast, as sure as the belief is of his skill, and the preseason's possessions move him
the way a season's do, each counting `preseason_share`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `forecast` | `DataFrame` |  | `~sportsdataverse.nba.nba_joint_impact.joint_impact_forecast` output. |
| `state` | `DataFrame` |  | The belief it was made from. |
| `possessions` | `DataFrame \| _Equations` |  | The coming season's preseason rows, as for `~sportsdataverse.nba.nba_joint_impact.joint_impact_season`. |
| `ages` | `DataFrame` |  | `player_id`, `season`, `age`. |
| `params` | `JointImpactParams \| None` | `None` | The settings of the ratings. Default the NBA's, whose `preseason_share` of 0 changes nothing. |
| `players` | `DataFrame \| None` | `None` | As for `~sportsdataverse.nba.nba_joint_impact.joint_impact_season`. |

**Returns**

`forecast` with a new `forecast` column. A player without a forecast, or without a preseason possession, keeps what he had.

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | NBA stats person id. |
| `season` | Int64 | Ending year of the coming season. |
| `forecast` | Float64 | Points per 100 possessions expected at the start of the season once the preseason is read; null when nothing is known. |
| `source` | String | Where it comes from: rated (played this season), returning (missed it) or new. |

**Example**

```python
p = replace(JOINT_IMPACT_FULL_PARAMS, preseason_share=0.25)
rows = possessions.filter(pl.col("game_id").str.starts_with("001"))
forecast = preseason_forecast(forecast, state, rows, ages, params=p, players=players)
```

### raw_game_efficiency {#raw_game_efficiency}

`raw_game_efficiency(schedule: 'pl.DataFrame', team_box: 'pl.DataFrame') -> 'pl.DataFrame'`

Per-team, per-game possessions + raw offensive/defensive rating.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `schedule` | `DataFrame` |  | Frame with `game_id, season, date, home_team_id, away_team_id, neutral_site` (ids cast to `Utf8` here), and ESPN's `status_period` and `format_regulation_periods` for the overtime count. |
| `team_box` | `DataFrame` |  | Per-team box score with `game_id, team_id, field_goals_attempted, offensive_rebounds, turnovers, free_throws_attempted, team_score`. |

**Returns**

One row per (game_id, team_id): `game_id, season, date, team_id, opp_team_id, is_home, neutral_site, poss, off_rtg, def_rtg, ot_periods`. `poss` counts the whole game, overtime included, and `ot_periods` is 0 when the schedule does not say. Empty input returns that schema with zero rows.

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
| `off_rtg` | Float64 | Raw (unadjusted) offensive rating: the team's points scored per 100 possessions in the game, computed as 100 * points / poss. |
| `def_rtg` | Float64 | Raw (unadjusted) defensive rating: the opponent's points per 100 possessions in the game, computed as 100 * opponent points / poss; lower is better. |
| `ot_periods` | Int64 | Overtimes the game went to: ESPN's status_period minus format_regulation_periods, 0 when the schedule lacks them. poss counts the overtime; adjust_tempo / adjust_pace scale it out. |

**Example**

```python
from sportsdataverse.nba.nba_loaders import load_nba_schedule, load_nba_team_boxscore
from sportsdataverse.nba.nba_team_ratings import raw_game_efficiency
eff = raw_game_efficiency(load_nba_schedule([2024]), load_nba_team_boxscore([2024]))
```

### render_report {#render_report}

`render_report(report: 'ValidationReport') -> 'str'`

Render a `ValidationReport` as a human-readable markdown validation card.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `report` | `ValidationReport` |  | A populated `ValidationReport` from `validate_model`. |

**Returns**

A multi-section markdown string with one `##` heading per oracle. Sections whose oracle result is `None` (either skipped or not applicable for a point-estimate model) are rendered as `- n/a`.

**Example**

```python
from sportsdataverse.nba.nba_model_validation import (
    RidgeRapmModel, validate_model, render_report,
)

rep = validate_model(RidgeRapmModel(), season_frames, model_name="plain_rapm")
md = render_report(rep)
print(md)

# Capture the markdown string for downstream use

with open("validation_card.md", "w") as f:
    f.write(render_report(rep))
```

### run_current_impact {#run_current_impact}

`run_current_impact(possessions: 'pl.DataFrame', priors: 'pl.DataFrame', as_of: 'Sequence[dt.date]', *, params: 'CurrentImpactParams | None' = None) -> 'dict[dt.date, tuple[int, dict[int, Rating]]]'`

One pass of the filter over `possessions`, snapshotting before each `as_of` date.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `possessions` | `DataFrame` |  | Possessions with `game_id`, `game_date`, `season`, `points`, `offense_team_id`, `defense_team_id` and the lineups, any number of seasons. |
| `priors` | `DataFrame` |  | `CURRENT_IMPACT_PRIOR_SCHEMA` rows; a game uses the latest `prior_date` on or before its date (the caller builds each from games before that date: `current_impact_prior`). |
| `as_of` | `Sequence[date]` |  | Snapshot dates; a snapshot holds every game dated strictly before it. |
| `params` | `CurrentImpactParams \| None` | `None` | The shock and decay SDs (default the NBA's; other leagues must pass theirs). |

**Returns**

`{as_of: (season, ratings)}`: `ratings` as `CurrentImpactFilter.ratings`, `season` of the last game before the date (0 when none).

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If the possessions are not NBA games and `params` is not given (the NBA SDs would apply). |

### schedule_adjusted_games {#schedule_adjusted_games}

`schedule_adjusted_games(games: 'pl.DataFrame', mix: 'pl.DataFrame', *, kalman: 'Mapping[str, StatMemory]' = {'pts': StatMemory(form='kalman', pad=202.5, half_life=365.0, drift=3.832e-06, season=7.809e-07, team=0.0008935, cap=inf), 'fga': StatMemory(form='kalman', pad=120.8, half_life=365.0, drift=7.536e-06, season=3.676e-08, team=0.002225, cap=inf), 'fg3a': StatMemory(form='kalman', pad=31.79, half_life=365.0, drift=1.198e-05, season=6.072e-08, team=0.002317, cap=inf), 'fta': StatMemory(form='kalman', pad=368.0, half_life=365.0, drift=2.482e-06, season=1.794e-07, team=0.0002564, cap=inf), 'ast': StatMemory(form='kalman', pad=45.99, half_life=365.0, drift=3.241e-06, season=5.846e-07, team=0.001299, cap=inf), 'oreb': StatMemory(form='kalman', pad=97.47, half_life=365.0, drift=1.446e-06, season=2.769e-06, team=2.526e-07, cap=inf), 'tov': StatMemory(form='kalman', pad=497.1, half_life=365.0, drift=5.819e-07, season=0.0001362, team=0.0001758, cap=inf), 'dreb': StatMemory(form='kalman', pad=130.6, half_life=365.0, drift=1.359e-06, season=0.0002002, team=7.587e-05, cap=inf), 'stl': StatMemory(form='kalman', pad=724.8, half_life=365.0, drift=1.305e-07, season=5.066e-05, team=2.23e-05, cap=inf), 'blk': StatMemory(form='kalman', pad=134.4, half_life=365.0, drift=1.821e-06, season=3.723e-06, team=1.711e-06, cap=inf), 'pf': StatMemory(form='kalman', pad=189.4, half_life=365.0, drift=2.675e-06, season=1.799e-08, team=0.0004825, cap=inf), 'fg3_pct': StatMemory(form='kalman', pad=138.2, half_life=365.0, drift=5.502e-07, season=8.618e-05, team=1.938e-07, cap=inf), 'mpg': StatMemory(form='kalman', pad=0.8781, half_life=365.0, drift=0.002268, season=3.022e-06, team=0.2888, cap=inf)}, opponent_pad: 'Mapping[str, float]' = {'pts': 100.0, 'fga': 100.0, 'fg3a': 100.0, 'fta': 100.0, 'ast': 100.0, 'oreb': 300.0, 'tov': 100.0, 'dreb': 100.0, 'stl': 300.0, 'blk': 100.0, 'pf': 100.0, 'fg3_pct': 1000.0, 'mpg': 10000.0}, warm_up: 'int' = 4) -> 'pl.DataFrame'`

The games table with home court, both teams' rest and travel, and the opponent taken out of every total.

Each game is compared with what the player's earlier games said to expect. What is left is explained by home
court, back-to-backs and travel, with effects from earlier seasons, and by the opponent, with what it allowed on
earlier days of the season. Both are taken out, and once more with the cleaned totals as the history.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `games` | `DataFrame` |  | `~sportsdataverse.nba.nba_stat_memory.player_stat_games` output. |
| `mix` | `DataFrame` |  | `shot_mix_games` of the same games. A game it lacks is left as it is. |
| `kalman` | `Mapping[str, StatMemory]` | `{'pts': StatMemory(form='kalman', pad=202.5, half_life=365.0, drift=3.832e-06, season=7.809e-07, team=0.0008935, cap=inf), 'fga': StatMemory(form='kalman', pad=120.8, half_life=365.0, drift=7.536e-06, season=3.676e-08, team=0.002225, cap=inf), 'fg3a': StatMemory(form='kalman', pad=31.79, half_life=365.0, drift=1.198e-05, season=6.072e-08, team=0.002317, cap=inf), 'fta': StatMemory(form='kalman', pad=368.0, half_life=365.0, drift=2.482e-06, season=1.794e-07, team=0.0002564, cap=inf), 'ast': StatMemory(form='kalman', pad=45.99, half_life=365.0, drift=3.241e-06, season=5.846e-07, team=0.001299, cap=inf), 'oreb': StatMemory(form='kalman', pad=97.47, half_life=365.0, drift=1.446e-06, season=2.769e-06, team=2.526e-07, cap=inf), 'tov': StatMemory(form='kalman', pad=497.1, half_life=365.0, drift=5.819e-07, season=0.0001362, team=0.0001758, cap=inf), 'dreb': StatMemory(form='kalman', pad=130.6, half_life=365.0, drift=1.359e-06, season=0.0002002, team=7.587e-05, cap=inf), 'stl': StatMemory(form='kalman', pad=724.8, half_life=365.0, drift=1.305e-07, season=5.066e-05, team=2.23e-05, cap=inf), 'blk': StatMemory(form='kalman', pad=134.4, half_life=365.0, drift=1.821e-06, season=3.723e-06, team=1.711e-06, cap=inf), 'pf': StatMemory(form='kalman', pad=189.4, half_life=365.0, drift=2.675e-06, season=1.799e-08, team=0.0004825, cap=inf), 'fg3_pct': StatMemory(form='kalman', pad=138.2, half_life=365.0, drift=5.502e-07, season=8.618e-05, team=1.938e-07, cap=inf), 'mpg': StatMemory(form='kalman', pad=0.8781, half_life=365.0, drift=0.002268, season=3.022e-06, team=0.2888, cap=inf)}` | The filter per stat, for what a player's history says. `kalman` memories only, not decaying averages. |
| `opponent_pad` | `Mapping[str, float]` | `{'pts': 100.0, 'fga': 100.0, 'fg3a': 100.0, 'fta': 100.0, 'ast': 100.0, 'oreb': 300.0, 'tov': 100.0, 'dreb': 100.0, 'stl': 300.0, 'blk': 100.0, 'pf': 100.0, 'fg3_pct': 1000.0, 'mpg': 10000.0}` | `OPPONENT_PAD`, in player-games of the average exposure over `games`. |
| `warm_up` | `int` | `4` | The first seasons of the table share one set of effects, because they have no earlier ones. |

**Returns**

`games` with new `{stat}_x`.

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | NBA stats person id. |
| `game_id` | String | NBA stats game id (10 characters, leading zeros kept). |
| `game_date` | Date | Date of the game. |
| `season` | Int64 | Season (end year) of the game. |
| `team_id` | Int64 | NBA stats id of the team the player played for in the game. |
| `pts_x` | Float64 | Points in the game minus the league rate times the player's offensive on-court possessions, with home court, both teams' rest and travel, and the opponent taken out. |
| `fga_x` | Float64 | Field goal attempts in the game minus the league rate times the player's offensive on-court possessions, with home court, both teams' rest and travel, and the opponent taken out. |
| `fg3a_x` | Float64 | Three-point attempts in the game minus the league rate times the player's offensive on-court possessions, with home court, both teams' rest and travel, and the opponent taken out. |
| `fta_x` | Float64 | Free throw attempts in the game minus the league rate times the player's offensive on-court possessions, with home court, both teams' rest and travel, and the opponent taken out. |
| `ast_x` | Float64 | Assists in the game minus the league rate times the player's offensive on-court possessions, with home court, both teams' rest and travel, and the opponent taken out. |
| `oreb_x` | Float64 | Offensive rebounds in the game minus the league rate times the player's offensive on-court possessions, with home court, both teams' rest and travel, and the opponent taken out. |
| `tov_x` | Float64 | Turnovers in the game minus the league rate times the player's offensive on-court possessions, with home court, both teams' rest and travel, and the opponent taken out. |
| `dreb_x` | Float64 | Defensive rebounds in the game minus the league rate times the player's defensive on-court possessions, with home court, both teams' rest and travel, and the opponent taken out. |
| `stl_x` | Float64 | Steals in the game minus the league rate times the player's defensive on-court possessions, with home court, both teams' rest and travel, and the opponent taken out. |
| `blk_x` | Float64 | Blocks in the game minus the league rate times the player's defensive on-court possessions, with home court, both teams' rest and travel, and the opponent taken out. |
| `pf_x` | Float64 | Personal fouls in the game minus the league rate times the player's defensive on-court possessions, with home court, both teams' rest and travel, and the opponent taken out. |
| `fg3_pct_x` | Float64 | Three-pointers made minus the league three-point percentage times the player's attempts in the game, with home court, both teams' rest and travel, and the opponent taken out. |
| `mpg_x` | Float64 | Minutes in the game minus the league's minutes per player-game, with home court, both teams' rest and travel, and the opponent taken out. |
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

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `kalman` holds a decaying average. |

**Example**

```python
inputs = RoleInputs(schedule_adjusted_games(games, mix), bio, mix, season=2026)
```

### score_win_prob {#score_win_prob}

`score_win_prob(pbp: 'pl.DataFrame', *, league_id: 'str | None' = None, league: 'str | None' = None, regulation_periods: 'int | None' = None, neutral_site: 'bool | None' = False, rated_home_prob: 'float | None' = None) -> 'pl.DataFrame'`

Per-play home win probability, its play-to-play delta, and the prior, for one game.

NBA and WNBA games score with the NBA formula / WNBA booster
(`~sportsdataverse.nba.nba_game_predict.nba_in_game_win_prob`), men's and women's college
games with the men's / women's college booster
(`~sportsdataverse.mbb.mbb_game_predict.mbb_in_game_win_prob`).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | One game in the basketball pbp schema (needs `home_team_spread`, `game_spread_available`, `period_number`, `start_game_seconds_remaining`, the period clock (`start_quarter_seconds_remaining` or `start_period_seconds_remaining`), `home_score`, `away_score`, `team_id`, `home_team_id`), in play order. |
| `league_id` | `str \| None` | `None` | Legacy alias: `"00"` NBA / `"10"` WNBA. |
| `league` | `str \| None` | `None` | `"nba"`, `"wnba"`, `"mbb"` or `"wbb"` (default NBA). |
| `regulation_periods` | `int \| None` | `None` | The game's regulation periods (2 halves, 4 quarters); default from the frame's `season` via `game_regulation_periods`. |
| `neutral_site` | `bool \| None` | `False` | Whether the game is at a neutral site: no home-court advantage in a lineless prior; see `home_prior`. |
| `rated_home_prob` | `float \| None` | `None` | The game's rated pregame home win probability (NBA / WNBA: `~sportsdataverse.nba.nba_rated_prior.nba_rated_priors`), the prior when there is no line; see `home_prior`. |

**Returns**

The input plus `pregame_home_prob`, `prior_source` (`"spread"`, `"rated"`, `"neutral"` or `"hfa"`), `wp_regime`, `home_win_prob` and `wp_delta` (the first play's delta is measured from the prior). `home_win_prob` is settled to 1.0 / 0.0 on "End Game" / "End Period" rows (`type_text`) from the last regulation period on (period 2 in a halves game, 4 in a quarters game) where the score is not tied, before `wp_delta` is taken; tied rows go to overtime and keep the model value. A frame without `type_text` is not settled. An empty input returns an empty frame with those columns. A null `home_score` / `away_score` means "no change" and is carried forward within the game for the model (a null before the first score is 0), and a null clock takes the last known one of its period (the next one at the start of a period); the returned score and clock columns are left as given.

| col_name | type | description |
|---|---|---|
| `pregame_home_prob` | Float64 | Pregame home win probability fed to the in-game model: Phi(home_team_spread / margin_sd) when a line existed, else rated_home_prob when the caller passed one (nba_rated_priors), else home-court advantage alone (0.5 at a neutral site). |
| `prior_source` | String | Where the prior came from: "spread" (a real line), "rated" (no line; the as-of team-ratings prior passed as rated_home_prob), "hfa" (no line and no rating; home-court advantage only, so the default +2.5 never reaches the model) or "neutral" (no line or rating at a neutral site; prior 0.5). |
| `wp_regime` | String | "reg" for regulation plays; "ot" for plays after the last regulation period (period 3 on in a halves game, 5 on in a quarters game), scored on the overtime period clock as a five-minute endgame. |
| `home_win_prob` | Float64 | Home win probability before the play from the bundled in-game model (score margin, time left, the prior, possession). |
| `wp_delta` | Float64 | Change in home win probability from the previous play; the first play's delta is measured from the pregame prior. |

**Raises**

| Exception | Description |
|---|---|
| `polars.exceptions.ColumnNotFoundError` | If a required column is missing (`home_team_spread`, `game_spread_available`, `period_number`, `start_game_seconds_remaining`, `home_score`, `away_score`, `team_id`, `home_team_id`, or neither period clock column). |
| `ValueError` | If the league is unknown, `league` contradicts `league_id`, or `pbp` holds more than one `game_id`. |

**Example**

```python
import polars as pl
from sportsdataverse.nba.nba_game_page import score_win_prob
from sportsdataverse.nba.nba_loaders import load_nba_pbp
one = load_nba_pbp([2024]).filter(pl.col("game_id") == 401585828)
wp = score_win_prob(one)

# Biggest swings

wp.sort(pl.col("wp_delta").abs(), descending=True).select("text", "wp_delta").head(10)

# A men's college tournament game

from sportsdataverse.mbb.mbb_loaders import load_mbb_pbp
one = load_mbb_pbp([2026]).filter(pl.col("game_id") == 401830342)
score_win_prob(one, league="mbb", neutral_site=True)
```

### season_game_excitement {#season_game_excitement}

`season_game_excitement(pbp: 'pl.DataFrame', *, league_id: 'str | None' = None, league: 'str | None' = None, schedule: 'pl.DataFrame | None' = None, rated_home_probs: 'Mapping[int, float | None] | None' = None) -> 'pl.DataFrame'`

Every game's excitement index, lead changes and biggest swing, ranked within its season.

Scores each game with `score_win_prob` and `game_excitement`, then ranks the
completed games of each season by GEI. A game whose pbp stops before the end (a truncated
release) keeps its GEI so far but is not ranked. For NBA and WNBA, the exhibitions the
`schedule` marks (All-Star games and Rising Stars: `type_abbreviation` `ALLSTAR` or a
`notes_headline` naming one) are left out, so they neither appear nor take a rank; college
schedules carry no such games.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | Plays of one league in the basketball pbp schema (a season's `load_<league>_pbp` release, or any set of games), the columns `score_win_prob` needs plus `game_id` and `season`. Each game is read in its corrected play order, `order_index`, where every row has a distinct one, else by `game_play_number`; without a `game_play_number` column, in the order given. |
| `league_id` | `str \| None` | `None` | Legacy alias: `"00"` NBA / `"10"` WNBA. |
| `league` | `str \| None` | `None` | `"nba"`, `"wnba"`, `"mbb"` or `"wbb"` (default NBA). |
| `schedule` | `DataFrame \| None` | `None` | Optional `load_<league>_schedule` frame; its `game_id` / `neutral_site` give each game's neutral site for the prior (games it lacks are not neutral), and its `type_abbreviation` / `notes_headline` (when present) the NBA / WNBA exhibitions to drop. Without a schedule nothing is dropped. |
| `rated_home_probs` | `Mapping[int, float \| None] \| None` | `None` | Optional rated pregame home win probability per `game_id` (NBA / WNBA: `wp_prior_home_prob` of `~sportsdataverse.nba.nba_pregame_projection.nba_pregame_projections`), the prior of a game without a line, as `score_win_prob`'s `rated_home_prob`. Pass the ones the game pages were scored with, so a game's GEI fits its win-probability chart. A game it lacks, or gives as `None`, starts from home court. |

**Returns**

One row per game, sorted by `season` then `game_id`: `game_id`, `season`, `gei`, `lead_changes`, `max_swing_pts`, `completed`, `gei_rank` (1 = the season's most exciting completed game, ties share the best rank), `gei_pct` (the share of the season's completed games with a GEI at or below this one, so the top game is 1.0), `gei_n` (the season's completed games), then `game_excitement`'s comeback low: `winner_team_id`, `winner_low_wp` (0-1), `winner_low_period` and `winner_low_clock`. The three rank columns are null for a game that is not completed, the four winner columns for one that is not completed or ends tied. An empty input returns an empty frame with these columns.

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | ESPN game id, the join key to the play-by-play and box-score frames. |
| `season` | Int64 | Season year as the pbp release labels it (the year the season ends). |
| `gei` | Float64 | Game excitement index: the league's mean plays per game (GEI_SCALE) / the game's plays x the sum of the absolute play-to-play home win-probability changes, the first from the pregame prior and, in a completed game, the last play to the result; football's Game on Paper formula with a per-league scale. |
| `lead_changes` | Int64 | How often the scoring leader flipped; a tie is not a lead, so one side ahead, tied, then the other ahead counts once. |
| `max_swing_pts` | Float64 | Largest single-play home win-probability change, in percentage points, with no team named. |
| `completed` | Boolean | Whether the pbp reaches the end of the game (an End Game / End Period row from the last regulation period on with the score not tied), so the last play was taken to the result. |
| `gei_rank` | Int64 | Rank of gei among the season's completed games, 1 = most exciting, ties share the best rank; null for a game that is not completed. |
| `gei_pct` | Float64 | Share of the season's completed games with a gei at or below this one (the top game is 1.0); null for a game that is not completed. |
| `gei_n` | Int64 | Number of completed games in the season the rank and percentile are taken over; null for a game that is not completed. |
| `winner_team_id` | Int64 | ESPN team id of the eventual winner; null for a game that is not completed or ends tied. |
| `winner_low_wp` | Float64 | The comeback low: the lowest win probability (0-1) the eventual winner had after any play, from the same WP series gei sums (the pregame prior is not a play); null for a game that is not completed or ends tied. |
| `winner_low_period` | Int64 | Period of the play at the winner's low (the earliest, on a tie); null with no winner. |
| `winner_low_clock` | String | Game clock (ESPN clock_display_value) of the play at the winner's low; null with no winner. |

**Raises**

| Exception | Description |
|---|---|
| `polars.exceptions.ColumnNotFoundError` | If a required column is missing. |
| `ValueError` | If the league is unknown or `league` contradicts `league_id`. |

**Example**

```python
from sportsdataverse.nba.nba_game_page import season_game_excitement
from sportsdataverse.wnba.wnba_loaders import load_wnba_pbp, load_wnba_schedule
gei = season_game_excitement(load_wnba_pbp([2025]), league="wnba", schedule=load_wnba_schedule([2025]))

# The season's best games

gei.sort("gei_rank", nulls_last=True).head(10)
```

### season_gram {#season_gram}

`season_gram(possessions: 'pl.DataFrame') -> 'SeasonGram'`

The `SeasonGram` of a possession frame (rows with a full lineup).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `possessions` | `DataFrame` |  | Possession+lineup rows (`points`, `off_player_1..5`, `def_player_1..5`). |

**Returns**

The season's `SeasonGram`.

### second_chance_plays {#second_chance_plays}

`second_chance_plays(pbp: 'pl.DataFrame', *, league: 'str | None' = None) -> 'pl.DataFrame'`

The plays with their possession, chance number and second-chance flags (works mid-game).

As the module docstring defines them. One or many games; each game's plays are read in
`order_index` order where the game's is complete and distinct (`order_repairs`), else
`game_play_number` order, and the rows come back in their input order. Rows without a `game_id` are
dropped with a UserWarning.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | Plays in the hoopR / wehoop pbp schema (`load_<league>_pbp` or `game_page_frames(...)["pbp"]`): `game_id`, `game_play_number`, `period_number`, a period clock (`start_quarter_seconds_remaining` or `start_period_seconds_remaining`), `team_id`, `type_text`, `text`, `shooting_play`, `scoring_play`, `home_score`, `away_score`, `home_team_id`, `away_team_id`; `score_value` and `points_attempted` if present (a play without either is a three by its text and its `coordinate_x_raw` / `coordinate_y_raw`). |
| `league` | `str \| None` | `None` | `"nba"`, `"wnba"`, `"mbb"` or `"wbb"` (default NBA); every league counts alike. |

**Returns**

`pbp` (less its rows without a `game_id`) plus these columns (null on a play before its period's first play that names an offense, as a possession ends with its period; `sc_play_pts` is 0 there):

| col_name | type | description |
|---|---|---|
| `possession_number` | Int64 | The play's possession, 1-based within the game (a field-goal attempt, a non-technical free throw, a turnover or a rebound names the offense; the possession runs until such a play is the other team's or the period ends). Null before the game's first play that names an offense. |
| `offense_team_id` | Int64 | ESPN team id of the possession's offense. Null where possession_number is null. |
| `chance_number` | Int64 | 1 + the possession's offensive rebounds before this play (team rebounds included; not the dead-ball one between two free throws, one after a technical free throw or one with no time left). Null where possession_number is null. |
| `is_second_chance_possession` | Boolean | The play's possession has an offensive rebound (true on every play of it, before the rebound too). Null where possession_number is null. |
| `is_second_chance_play` | Boolean | The play is after the possession's first offensive rebound, to the end of the possession (chance_number >= 2); the rebound itself is not, nor are the free throws of a technical called after the side's own basket. Defensive plays in the window are flagged but count nothing. Null where possession_number is null. |
| `sc_play_pts` | Int64 | Points the offense scored on this play as a counted second-chance make: 2, 3 or 1 (a free throw), else 0. A free throw's row whose text tells other baskets too counts each: at least 1, less what the other team's score rose on the row, at most what the offense's rose. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If the league is unknown. |
| `polars.exceptions.ColumnNotFoundError` | If a column the count reads is missing. |

**Example**

```python
import polars as pl
from sportsdataverse.nba.nba_loaders import load_nba_pbp
from sportsdataverse.nba.nba_second_chance import second_chance_plays
pbp = load_nba_pbp([2025]).filter(pl.col("game_id") == 401705034)
second_chance_plays(pbp).filter(pl.col("is_second_chance_play") == True).select("text")

# A live game

from sportsdataverse.nba.nba_game_page import game_page_frames
from sportsdataverse.wnba.wnba_pbp import espn_wnba_pbp
fr = game_page_frames(espn_wnba_pbp(401726992, return_parsed=False), league="wnba")
second_chance_plays(fr["pbp"], league="wnba")
```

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
