---
title: "PWHL — additional Python functions — HockeyTech / LeagueStat: shot_value–unit_ratings"
sidebar_label: "HockeyTech / LeagueStat: shot_value–unit_ratings"
sidebar_position: 3
description: "PWHL — additional Python functions — HockeyTech / LeagueStat: shot_value–unit_ratings — function reference in sdv-py, the SportsDataverse Python package."
---
# PWHL — additional Python functions — HockeyTech / LeagueStat: shot_value–unit_ratings

### pwhl_shot_value {#pwhl_shot_value}

`pwhl_shot_value(pbp: 'pl.DataFrame', *, model_dir: "'str | None'" = None, xg_model: 'Any' = None, return_as_pandas: 'bool' = False) -> "'pl.DataFrame | pd.DataFrame'"`

PWHL shot rows with danger, rebound, outcome, flurry and score-adjusted xG -- shim over `nhl_shot_value`.

The rows feed `nhl_shot_value_summary` and `nhl_deserve_to_win` unchanged. Three things differ from the NHL.
The feed has no missed shots, so unblocked attempts are shots on goal. It has no whistle rows, so `outcome` is
never `frozen`; `stopped` is a faceoff or a penalty within 3 seconds. The 5v5 score and venue weights are
the NHL's: PWHL teams' share of attempts by score, 2023-24 to 2026-27, is within two standard errors of them.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | a `load_pwhl_pbp` frame (adapted, see the module docstring) or a frame already shaped like `load_nhl_pbp_full`. |
| `model_dir` | `str \| None` | `None` | booster directory for NHL-shaped input (the borrowed NHL xG boosters). |
| `xg_model` | `Any` | `None` | a fitted `PwhlCoordXGModel` scoring HockeyTech input; `None` fits one on `pbp`. |
| `return_as_pandas` | `bool` | `False` | return a pandas DataFrame instead of polars. |

**Returns**

the schema of `nhl_shot_value`, one row per attempt.

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | Game id. |
| `event_id` | Int64 | Event id, unique within a game. |
| `season` | Int64 | Season as its two years, 20252026 for 2025-26. |
| `period` | Int64 | Period number; 4 is overtime and 5 the shootout of a regular-season game. |
| `period_type` | String | REGULAR, OVERTIME or SHOOTOUT. |
| `game_seconds` | Int64 | Seconds played since the opening faceoff. |
| `event_type` | String | SHOT, MISSED_SHOT, GOAL or BLOCKED_SHOT. |
| `team_abbr` | String | Team that took the attempt, for a blocked shot too. |
| `opponent_abbr` | String | Team the attempt was taken against. |
| `is_home` | Boolean | True when the home team took the attempt. |
| `shooter_id` | Int64 | Player id of the shooter. |
| `goalie_id` | Int64 | Player id of the opponent's goalie; null when the net was empty. |
| `strength_state` | String | Skaters on the ice, the shooting team's first (5v4). |
| `empty_net` | Boolean | True when the net shot at had no goalie. |
| `score_diff` | Int64 | Shooting team's lead before the attempt. |
| `is_unblocked` | Boolean | True for a shot on goal, a miss or a goal. |
| `is_on_goal` | Boolean | True for a shot on goal or a goal. |
| `is_goal` | Boolean | True for a goal. |
| `xg` | Float64 | Expected goals: the chance the shot scores. Null for a blocked shot. |
| `danger` | String | low (xg under 0.08), medium (0.08 up to 0.20) or high (0.20 and over). |
| `is_rebound` | Boolean | True when the same team's previous unblocked shot was at most three seconds earlier with nothing but live play between. |
| `outcome` | String | What came of the unblocked shot: goal, rebound, frozen, stopped, in_zone or out_of_zone. Null for a blocked shot. |
| `flurry_id` | Int64 | Number of the flurry within its game: the unblocked shots of one team in one stretch of pressure. |
| `flurry_adjusted_xg` | Float64 | xg times the chance that none of the earlier shots of the flurry scored. |
| `attempt_weight` | Float64 | 5v5 weight of a shot attempt for the score and venue; 1 at other strengths. |
| `unblocked_weight` | Float64 | 5v5 weight of an unblocked attempt for the score and venue; 1 at other strengths. |
| `score_venue_adjusted_xg` | Float64 | xg times the 5v5 weight of expected goals for the score and venue. |
| `flurry_score_venue_adjusted_xg` | Float64 | flurry_adjusted_xg times the 5v5 weight of expected goals for the score and venue. |
| `x_rebound` | Float64 | Chance the same team takes a rebound shot within three seconds. Null when the plays were scored by nhl_xg, which does not give it. |
| `x_frozen` | Float64 | Chance the goalie covers the puck within three seconds. Null when the plays were scored by nhl_xg, which does not give it. |
| `x_stopped` | Float64 | Chance of another whistle within three seconds. Null when the plays were scored by nhl_xg, which does not give it. |
| `x_in_zone` | Float64 | Chance play goes on in the attacking zone. Null when the plays were scored by nhl_xg, which does not give it. |
| `x_out_of_zone` | Float64 | Chance play goes on outside the attacking zone. Null when the plays were scored by nhl_xg, which does not give it. |
| `x_on_goal` | Float64 | Chance the shot is on goal; null for a penalty shot, and for every shot when the plays were scored by nhl_xg. |
| `created_xg` | Float64 | Expected goals the shooter made: xg unless the shot was a rebound, plus x_rebound times the expected goals of an average rebound shot. Null when the plays were scored by nhl_xg, which does not give it. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | A column the calculation needs is missing. |

**Example**

```python
from sportsdataverse.pwhl import load_pwhl_pbp, pwhl_shot_value
shots = pwhl_shot_value(load_pwhl_pbp(2025))

# Each game's chance of being won on the shots taken

from sportsdataverse.nhl import nhl_deserve_to_win
nhl_deserve_to_win(shots).head()
```

### pwhl_skater_games {#pwhl_skater_games}

`pwhl_skater_games(pbp: 'pl.DataFrame', shifts: 'pl.DataFrame', *, positions: "'pl.DataFrame | None'" = None, xg_model: 'Any' = None, return_as_pandas: 'bool' = False) -> "'pl.DataFrame | pd.DataFrame'"`

One row per PWHL skater, game and situation -- shim over `nhl_skater_games`.

Ice time, shifts, goals, assists, hits, blocks, faceoffs and penalty minutes match the league's own box
scores (2024-25 and 2025-26: ice time to the second in 98% of player games). The feed has no giveaways or
takeaways, so those columns are 0, and no missed shots. Its shift chart leaves goalies out, so six skaters
count as `other` but a net emptied for a skater the chart never names cannot be seen. The model's outcome
columns (`x_rebound` and the rest) are null.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | a `load_pwhl_pbp` frame. |
| `shifts` | `DataFrame` |  | the `load_pwhl_shifts` frame of the same games. |
| `positions` | `DataFrame \| None` | `None` | a frame with `player_id` and `position`, such as `load_pwhl_rosters`; see `nhl_skater_games`. |
| `xg_model` | `Any` | `None` | a fitted `PwhlCoordXGModel`; `None` fits one on `pbp`. |
| `return_as_pandas` | `bool` | `False` | return a pandas DataFrame instead of polars. |

**Returns**

the schema of `nhl_skater_games`. Sum it with `nhl_skater_totals`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season as its two years, 20252026 for 2025-26. |
| `game_id` | Int64 | Game id. |
| `player_id` | Int64 | Player id of the skater. |
| `position` | String | Position, as `positions` gives it; null without one. |
| `team_abbr` | String | The skater's team. |
| `opponent_abbr` | String | The other team. |
| `is_home` | Boolean | True for the home team. |
| `situation` | String | all, 5v5, 5v4 (own power play), 4v5 (own penalty kill) or other (any other strength, or an empty net). |
| `ice_time` | Int64 | Seconds on the ice. |
| `bench_time` | Int64 | Seconds the team played in this situation without the skater. |
| `ice_time_rank` | Int64 | Rank of the ice time within the team and game, 1 for the most; forwards and defenders apart when positions are given. |
| `game_score` | Float64 | Game Score (Dom Luszczyszyn, 2016), on `all` rows; null on the others. |
| `shifts` | Int64 | Shifts begun. |
| `shift_starts_offensive` | Int64 | Shifts begun on a faceoff in the attacking zone. |
| `shift_starts_defensive` | Int64 | Shifts begun on a faceoff in the defensive zone. |
| `shift_starts_neutral` | Int64 | Shifts begun on a faceoff in the neutral zone. |
| `shift_starts_fly` | Int64 | Shifts begun on a change on the fly. |
| `shift_ends_offensive` | Int64 | Shifts ended on a faceoff in the attacking zone. |
| `shift_ends_defensive` | Int64 | Shifts ended on a faceoff in the defensive zone. |
| `shift_ends_neutral` | Int64 | Shifts ended on a faceoff in the neutral zone. |
| `shift_ends_fly` | Int64 | Shifts ended on a change on the fly. |
| `hits` | Int64 | Hits given. |
| `takeaways` | Int64 | Takeaways. |
| `giveaways` | Int64 | Giveaways. |
| `defensive_zone_giveaways` | Int64 | Giveaways in the own zone. |
| `faceoffs_won` | Int64 | Faceoffs won. |
| `faceoffs_lost` | Int64 | Faceoffs lost. |
| `primary_assists` | Int64 | First assists. |
| `secondary_assists` | Int64 | Second assists. |
| `blocks` | Int64 | Opponent shots blocked. |
| `penalties_taken` | Int64 | Penalties taken. |
| `penalties_drawn` | Int64 | Penalties drawn. |
| `penalty_minutes` | Int64 | Minutes of the penalties taken. |
| `penalty_minutes_drawn` | Int64 | Minutes of the penalties drawn. |
| `shot_attempts` | Int64 | The skater's own: shot attempts, blocked ones included. |
| `unblocked_attempts` | Int64 | The skater's own: unblocked attempts: shots on goal, misses and goals. |
| `shots_on_goal` | Int64 | The skater's own: shots on goal, goals included. |
| `goals` | Int64 | The skater's own: goals. |
| `xg` | Float64 | The skater's own: expected goals. |
| `flurry_adjusted_xg` | Float64 | The skater's own: expected goals with each shot of a flurry counted only as far as the earlier ones had not scored. |
| `score_venue_adjusted_xg` | Float64 | The skater's own: expected goals weighted for the score and venue at 5v5. |
| `flurry_score_venue_adjusted_xg` | Float64 | The skater's own: flurry-adjusted expected goals weighted for the score and venue at 5v5. |
| `score_venue_adjusted_attempts` | Float64 | The skater's own: shot attempts weighted for the score and venue at 5v5. |
| `score_venue_adjusted_unblocked` | Float64 | The skater's own: unblocked attempts weighted for the score and venue at 5v5. |
| `rebound_shots` | Int64 | The skater's own: unblocked shots that were rebounds. |
| `rebound_goals` | Int64 | The skater's own: goals scored on rebounds. |
| `rebound_xg` | Float64 | The skater's own: expected goals of the rebound shots. |
| `low_danger_shots` | Int64 | The skater's own: unblocked shots with an xg under 0.08. |
| `low_danger_xg` | Float64 | The skater's own: expected goals of the low-danger shots. |
| `low_danger_goals` | Int64 | The skater's own: goals on low-danger shots. |
| `medium_danger_shots` | Int64 | The skater's own: unblocked shots with an xg from 0.08 up to 0.20. |
| `medium_danger_xg` | Float64 | The skater's own: expected goals of the medium-danger shots. |
| `medium_danger_goals` | Int64 | The skater's own: goals on medium-danger shots. |
| `high_danger_shots` | Int64 | The skater's own: unblocked shots with an xg of 0.20 and over. |
| `high_danger_xg` | Float64 | The skater's own: expected goals of the high-danger shots. |
| `high_danger_goals` | Int64 | The skater's own: goals on high-danger shots. |
| `rebounds_generated` | Int64 | The skater's own: shots the same team followed with a rebound shot. |
| `shots_frozen` | Int64 | The skater's own: shots the goalie covered within three seconds. |
| `shots_play_stopped` | Int64 | The skater's own: shots followed by another whistle within three seconds. |
| `shots_continued_in_zone` | Int64 | The skater's own: shots after which play went on in the attacking zone. |
| `shots_continued_out_of_zone` | Int64 | The skater's own: shots after which play went on outside the attacking zone. |
| `x_rebound` | Float64 | The skater's own: expected rebounds generated. Null when the plays were scored by nhl_xg. |
| `x_frozen` | Float64 | The skater's own: expected shots covered by the goalie. Null when the plays were scored by nhl_xg. |
| `x_stopped` | Float64 | The skater's own: expected other whistles. Null when the plays were scored by nhl_xg. |
| `x_in_zone` | Float64 | The skater's own: expected shots after which play goes on in the attacking zone. Null when the plays were scored by nhl_xg. |
| `x_out_of_zone` | Float64 | The skater's own: expected shots after which play goes on outside it. Null when the plays were scored by nhl_xg. |
| `x_on_goal` | Float64 | The skater's own: expected shots on goal. Null when the plays were scored by nhl_xg. |
| `created_xg` | Float64 | The skater's own: expected goals made: shots that were not rebounds, plus the expected goals of the rebounds expected from every shot. Null when the plays were scored by nhl_xg. |
| `on_for_shot_attempts` | Int64 | Skater on the ice, their team: shot attempts, blocked ones included. |
| `on_for_unblocked_attempts` | Int64 | Skater on the ice, their team: unblocked attempts: shots on goal, misses and goals. |
| `on_for_shots_on_goal` | Int64 | Skater on the ice, their team: shots on goal, goals included. |
| `on_for_goals` | Int64 | Skater on the ice, their team: goals. |
| `on_for_xg` | Float64 | Skater on the ice, their team: expected goals. |
| `on_for_flurry_adjusted_xg` | Float64 | Skater on the ice, their team: expected goals with each shot of a flurry counted only as far as the earlier ones had not scored. |
| `on_for_score_venue_adjusted_xg` | Float64 | Skater on the ice, their team: expected goals weighted for the score and venue at 5v5. |
| `on_for_flurry_score_venue_adjusted_xg` | Float64 | Skater on the ice, their team: flurry-adjusted expected goals weighted for the score and venue at 5v5. |
| `on_for_score_venue_adjusted_attempts` | Float64 | Skater on the ice, their team: shot attempts weighted for the score and venue at 5v5. |
| `on_for_score_venue_adjusted_unblocked` | Float64 | Skater on the ice, their team: unblocked attempts weighted for the score and venue at 5v5. |
| `on_for_rebound_shots` | Int64 | Skater on the ice, their team: unblocked shots that were rebounds. |
| `on_for_rebound_goals` | Int64 | Skater on the ice, their team: goals scored on rebounds. |
| `on_for_rebound_xg` | Float64 | Skater on the ice, their team: expected goals of the rebound shots. |
| `on_for_low_danger_shots` | Int64 | Skater on the ice, their team: unblocked shots with an xg under 0.08. |
| `on_for_low_danger_xg` | Float64 | Skater on the ice, their team: expected goals of the low-danger shots. |
| `on_for_low_danger_goals` | Int64 | Skater on the ice, their team: goals on low-danger shots. |
| `on_for_medium_danger_shots` | Int64 | Skater on the ice, their team: unblocked shots with an xg from 0.08 up to 0.20. |
| `on_for_medium_danger_xg` | Float64 | Skater on the ice, their team: expected goals of the medium-danger shots. |
| `on_for_medium_danger_goals` | Int64 | Skater on the ice, their team: goals on medium-danger shots. |
| `on_for_high_danger_shots` | Int64 | Skater on the ice, their team: unblocked shots with an xg of 0.20 and over. |
| `on_for_high_danger_xg` | Float64 | Skater on the ice, their team: expected goals of the high-danger shots. |
| `on_for_high_danger_goals` | Int64 | Skater on the ice, their team: goals on high-danger shots. |
| `on_for_rebounds_generated` | Int64 | Skater on the ice, their team: shots the same team followed with a rebound shot. |
| `on_for_shots_frozen` | Int64 | Skater on the ice, their team: shots the goalie covered within three seconds. |
| `on_for_shots_play_stopped` | Int64 | Skater on the ice, their team: shots followed by another whistle within three seconds. |
| `on_for_shots_continued_in_zone` | Int64 | Skater on the ice, their team: shots after which play went on in the attacking zone. |
| `on_for_shots_continued_out_of_zone` | Int64 | Skater on the ice, their team: shots after which play went on outside the attacking zone. |
| `on_for_x_rebound` | Float64 | Skater on the ice, their team: expected rebounds generated. Null when the plays were scored by nhl_xg. |
| `on_for_x_frozen` | Float64 | Skater on the ice, their team: expected shots covered by the goalie. Null when the plays were scored by nhl_xg. |
| `on_for_x_stopped` | Float64 | Skater on the ice, their team: expected other whistles. Null when the plays were scored by nhl_xg. |
| `on_for_x_in_zone` | Float64 | Skater on the ice, their team: expected shots after which play goes on in the attacking zone. Null when the plays were scored by nhl_xg. |
| `on_for_x_out_of_zone` | Float64 | Skater on the ice, their team: expected shots after which play goes on outside it. Null when the plays were scored by nhl_xg. |
| `on_for_x_on_goal` | Float64 | Skater on the ice, their team: expected shots on goal. Null when the plays were scored by nhl_xg. |
| `on_for_created_xg` | Float64 | Skater on the ice, their team: expected goals made: shots that were not rebounds, plus the expected goals of the rebounds expected from every shot. Null when the plays were scored by nhl_xg. |
| `on_against_shot_attempts` | Int64 | Skater on the ice, the other team: shot attempts, blocked ones included. |
| `on_against_unblocked_attempts` | Int64 | Skater on the ice, the other team: unblocked attempts: shots on goal, misses and goals. |
| `on_against_shots_on_goal` | Int64 | Skater on the ice, the other team: shots on goal, goals included. |
| `on_against_goals` | Int64 | Skater on the ice, the other team: goals. |
| `on_against_xg` | Float64 | Skater on the ice, the other team: expected goals. |
| `on_against_flurry_adjusted_xg` | Float64 | Skater on the ice, the other team: expected goals with each shot of a flurry counted only as far as the earlier ones had not scored. |
| `on_against_score_venue_adjusted_xg` | Float64 | Skater on the ice, the other team: expected goals weighted for the score and venue at 5v5. |
| `on_against_flurry_score_venue_adjusted_xg` | Float64 | Skater on the ice, the other team: flurry-adjusted expected goals weighted for the score and venue at 5v5. |
| `on_against_score_venue_adjusted_attempts` | Float64 | Skater on the ice, the other team: shot attempts weighted for the score and venue at 5v5. |
| `on_against_score_venue_adjusted_unblocked` | Float64 | Skater on the ice, the other team: unblocked attempts weighted for the score and venue at 5v5. |
| `on_against_rebound_shots` | Int64 | Skater on the ice, the other team: unblocked shots that were rebounds. |
| `on_against_rebound_goals` | Int64 | Skater on the ice, the other team: goals scored on rebounds. |
| `on_against_rebound_xg` | Float64 | Skater on the ice, the other team: expected goals of the rebound shots. |
| `on_against_low_danger_shots` | Int64 | Skater on the ice, the other team: unblocked shots with an xg under 0.08. |
| `on_against_low_danger_xg` | Float64 | Skater on the ice, the other team: expected goals of the low-danger shots. |
| `on_against_low_danger_goals` | Int64 | Skater on the ice, the other team: goals on low-danger shots. |
| `on_against_medium_danger_shots` | Int64 | Skater on the ice, the other team: unblocked shots with an xg from 0.08 up to 0.20. |
| `on_against_medium_danger_xg` | Float64 | Skater on the ice, the other team: expected goals of the medium-danger shots. |
| `on_against_medium_danger_goals` | Int64 | Skater on the ice, the other team: goals on medium-danger shots. |
| `on_against_high_danger_shots` | Int64 | Skater on the ice, the other team: unblocked shots with an xg of 0.20 and over. |
| `on_against_high_danger_xg` | Float64 | Skater on the ice, the other team: expected goals of the high-danger shots. |
| `on_against_high_danger_goals` | Int64 | Skater on the ice, the other team: goals on high-danger shots. |
| `on_against_rebounds_generated` | Int64 | Skater on the ice, the other team: shots the same team followed with a rebound shot. |
| `on_against_shots_frozen` | Int64 | Skater on the ice, the other team: shots the goalie covered within three seconds. |
| `on_against_shots_play_stopped` | Int64 | Skater on the ice, the other team: shots followed by another whistle within three seconds. |
| `on_against_shots_continued_in_zone` | Int64 | Skater on the ice, the other team: shots after which play went on in the attacking zone. |
| `on_against_shots_continued_out_of_zone` | Int64 | Skater on the ice, the other team: shots after which play went on outside the attacking zone. |
| `on_against_x_rebound` | Float64 | Skater on the ice, the other team: expected rebounds generated. Null when the plays were scored by nhl_xg. |
| `on_against_x_frozen` | Float64 | Skater on the ice, the other team: expected shots covered by the goalie. Null when the plays were scored by nhl_xg. |
| `on_against_x_stopped` | Float64 | Skater on the ice, the other team: expected other whistles. Null when the plays were scored by nhl_xg. |
| `on_against_x_in_zone` | Float64 | Skater on the ice, the other team: expected shots after which play goes on in the attacking zone. Null when the plays were scored by nhl_xg. |
| `on_against_x_out_of_zone` | Float64 | Skater on the ice, the other team: expected shots after which play goes on outside it. Null when the plays were scored by nhl_xg. |
| `on_against_x_on_goal` | Float64 | Skater on the ice, the other team: expected shots on goal. Null when the plays were scored by nhl_xg. |
| `on_against_created_xg` | Float64 | Skater on the ice, the other team: expected goals made: shots that were not rebounds, plus the expected goals of the rebounds expected from every shot. Null when the plays were scored by nhl_xg. |
| `after_shift_for_shot_attempts` | Int64 | In the five seconds after the skater changed on the fly, their team: shot attempts, blocked ones included. |
| `after_shift_for_unblocked_attempts` | Int64 | In the five seconds after the skater changed on the fly, their team: unblocked attempts: shots on goal, misses and goals. |
| `after_shift_for_xg` | Float64 | In the five seconds after the skater changed on the fly, their team: expected goals. |
| `after_shift_against_shot_attempts` | Int64 | In the five seconds after the skater changed on the fly, the other team: shot attempts, blocked ones included. |
| `after_shift_against_unblocked_attempts` | Int64 | In the five seconds after the skater changed on the fly, the other team: unblocked attempts: shots on goal, misses and goals. |
| `after_shift_against_xg` | Float64 | In the five seconds after the skater changed on the fly, the other team: expected goals. |
| `bench_for_shot_attempts` | Int64 | Skater off the ice, their team: shot attempts, blocked ones included. |
| `bench_for_unblocked_attempts` | Int64 | Skater off the ice, their team: unblocked attempts: shots on goal, misses and goals. |
| `bench_for_goals` | Int64 | Skater off the ice, their team: goals. |
| `bench_for_xg` | Float64 | Skater off the ice, their team: expected goals. |
| `bench_against_shot_attempts` | Int64 | Skater off the ice, the other team: shot attempts, blocked ones included. |
| `bench_against_unblocked_attempts` | Int64 | Skater off the ice, the other team: unblocked attempts: shots on goal, misses and goals. |
| `bench_against_goals` | Int64 | Skater off the ice, the other team: goals. |
| `bench_against_xg` | Float64 | Skater off the ice, the other team: expected goals. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | `pbp` is not a HockeyTech frame, or a column the calculation needs is missing. |

**Example**

```python
from sportsdataverse.pwhl import load_pwhl_pbp, load_pwhl_shifts, pwhl_skater_games
games = pwhl_skater_games(load_pwhl_pbp(2025), load_pwhl_shifts(2025))

# The season's totals

from sportsdataverse.nhl import nhl_skater_totals
nhl_skater_totals(games).head()
```

### pwhl_skater_rapm {#pwhl_skater_rapm}

`pwhl_skater_rapm(pbp: 'pl.DataFrame', shifts: 'pl.DataFrame', *, model_dir: "'str | None'" = None, xg_model: 'Any' = None, **kwargs: 'Any') -> "'pl.DataFrame | pd.DataFrame'"`

② PWHL skater xG RAPM -- shim over `nhl_skater_rapm` with `league='pwhl'`.

Guards on PWHL shift-chart coverage (see the module docstring); returns a documented
empty frame + `cli_warn` rather than fitting a degenerate ridge when `shifts` is
too thin.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | a `load_pwhl_pbp` frame (adapted, see the module docstring) or a frame already shaped like `load_nhl_pbp_full`. |
| `shifts` | `DataFrame` |  | the matching `load_pwhl_shifts` frame, or one shaped like `load_nhl_shifts`. |
| `model_dir` | `str \| None` | `None` | booster directory for NHL-shaped input (the borrowed NHL xG boosters). |
| `xg_model` | `Any` | `None` | a fitted `PwhlCoordXGModel` scoring HockeyTech input; `None` fits one on `pbp` (see `sportsdataverse.pwhl.pwhl_xg_proxy.pwhl_shot_xg`). That default is an in-sample fit: the goals in `pbp` shape the xG the ratings are fit to. For a backtest, pass a model fit on prior seasons only. |

**Returns**

Same schema as `nhl_skater_rapm`: `player_id:Int64, xg_rapm_off:Float64, xg_rapm_def:Float64, xg_rapm:Float64, toi_minutes:Float64`. A zero-row frame with this schema (+ a `cli_warn`) when PWHL shift coverage is insufficient.

No returns table is published for this function: no capture: since #846 it runs on the published PWHL pbp and shift releases (tested on five real 2025 games) and returns the same schema as its NHL engine, which has no capture of its own.

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | A HockeyTech pbp/shift column the NHL contract needs is missing. |

**Example**

```python
from sportsdataverse.pwhl import load_pwhl_pbp, load_pwhl_shifts
from sportsdataverse.pwhl.pwhl_player_impact import pwhl_skater_rapm
rapm = pwhl_skater_rapm(load_pwhl_pbp(2025), load_pwhl_shifts(2025))
```

### pwhl_skater_war {#pwhl_skater_war}

`pwhl_skater_war(pbp: 'pl.DataFrame', shifts: 'pl.DataFrame', *, model_dir: "'str | None'" = None, xg_model: 'Any' = None, **kwargs: 'Any') -> "'pl.DataFrame | pd.DataFrame'"`

③ PWHL GAR/WAR composite -- shim over `nhl_skater_war` with `league='pwhl'`.

Guards on PWHL shift-chart coverage (see the module docstring).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | a `load_pwhl_pbp` frame (adapted, see the module docstring) or a frame already shaped like `load_nhl_pbp_full`. |
| `shifts` | `DataFrame` |  | the matching `load_pwhl_shifts` frame, or one shaped like `load_nhl_shifts`. |
| `model_dir` | `str \| None` | `None` | booster directory for NHL-shaped input (the borrowed NHL xG boosters). |
| `xg_model` | `Any` | `None` | a fitted `PwhlCoordXGModel` scoring HockeyTech input; `None` fits one on `pbp` (see `sportsdataverse.pwhl.pwhl_xg_proxy.pwhl_shot_xg`). That default is an in-sample fit: the goals in `pbp` shape the xG the ratings are fit to. For a backtest, pass a model fit on prior seasons only. |

**Returns**

Same schema as `nhl_skater_war`: `player_id:Int64, ev_off:Float64, ev_def:Float64, pp:Float64, pk:Float64, pens:Float64, faceoffs:Float64, gar:Float64, war:Float64`. A zero-row frame with this schema (+ a `cli_warn`) when PWHL shift coverage is insufficient.

No returns table is published for this function: no capture: since #846 it runs on the published PWHL pbp and shift releases (tested on five real 2025 games) and returns the same schema as its NHL engine, which has no capture of its own.

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | A HockeyTech pbp/shift column the NHL contract needs is missing. |

**Example**

```python
from sportsdataverse.pwhl import load_pwhl_pbp, load_pwhl_shifts
from sportsdataverse.pwhl.pwhl_player_impact import pwhl_skater_war
war = pwhl_skater_war(load_pwhl_pbp(2025), load_pwhl_shifts(2025))
```

### pwhl_special_teams_value {#pwhl_special_teams_value}

`pwhl_special_teams_value(pbp: 'pl.DataFrame', shifts: 'pl.DataFrame', *, model_dir: "'str | None'" = None, xg_model: 'Any' = None, **kwargs: 'Any') -> "'pl.DataFrame | pd.DataFrame'"`

⑥ PWHL special-teams value -- shim over `nhl_special_teams_value` with `league='pwhl'`.

Guards on PWHL shift-chart coverage (see the module docstring).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | a `load_pwhl_pbp` frame (adapted, see the module docstring) or a frame already shaped like `load_nhl_pbp_full`. |
| `shifts` | `DataFrame` |  | the matching `load_pwhl_shifts` frame, or one shaped like `load_nhl_shifts`. |
| `model_dir` | `str \| None` | `None` | booster directory for NHL-shaped input (the borrowed NHL xG boosters). |
| `xg_model` | `Any` | `None` | a fitted `PwhlCoordXGModel` scoring HockeyTech input; `None` fits one on `pbp` (see `sportsdataverse.pwhl.pwhl_xg_proxy.pwhl_shot_xg`). That default is an in-sample fit: the goals in `pbp` shape the xG the ratings are fit to. For a backtest, pass a model fit on prior seasons only. |

**Returns**

Same schema as `nhl_special_teams_value`: `player_id:Int64, pp_toi_minutes:Float64, pk_toi_minutes:Float64, pp_value:Float64, pk_value:Float64`. A zero-row frame with this schema (+ a `cli_warn`) when PWHL shift coverage is insufficient.

No returns table is published for this function: no capture: since #846 it runs on the published PWHL pbp and shift releases (tested on five real 2025 games) and returns the same schema as its NHL engine, which has no capture of its own.

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | A HockeyTech pbp/shift column the NHL contract needs is missing. |

**Example**

```python
from sportsdataverse.pwhl import load_pwhl_pbp, load_pwhl_shifts
from sportsdataverse.pwhl.pwhl_player_impact import pwhl_special_teams_value
st = pwhl_special_teams_value(load_pwhl_pbp(2025), load_pwhl_shifts(2025))
```

### pwhl_standings {#pwhl_standings}

`pwhl_standings(season: 'Optional[int]' = None, season_id: 'Optional[int]' = None, return_as_pandas: 'bool' = False) -> 'Any'`

PWHL standings — one row per team.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `season` | `Optional[int]` | `None` | Season as an END year (2026 = the 2025-26 season). Defaults to the newest regular season when neither `season` nor `season_id` is given. |
| `season_id` | `Optional[int]` | `None` | The HockeyTech season id, when it is already known. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per team: `team`, `team_code`, `team_rank` and `wins` (Int64), and `games_played`, `losses`, `regulation_wins`, `non_reg_wins`, `non_reg_losses`, `points`, `goals_for`, `goals_against`, `games_remaining`, `percentage` and `overall_rank` (String, as the feed ships them). A pandas DataFrame when `return_as_pandas` is True.

| col_name | type | description |
|---|---|---|
| `team_code` | String | Team abbreviation. |
| `losses` | String | Losses. |
| `regulation_wins` | String | Wins in regulation. |
| `points` | Int64 | Total points (goals + assists). |
| `streak_wl` | String | Present but unpopulated in the sampled PWHL standings (empty string in every row); the name suggests a win/loss streak, but no value was observed to confirm a format. |
| `goals_for` | String | Goals for. |
| `goals_against` | String | Goals against. |
| `non_reg_wins` | String | Non-regulation wins. |
| `non_reg_losses` | String | Non-regulation losses. |
| `games_remaining` | String | Games remaining in the season. |
| `percentage` | String | Points percentage earned by the PWHL team (points divided by maximum possible points), expressed as a decimal between 0 and 1. |
| `overall_rank` | String | Team's overall position in the league standings, kept as the text string the HockeyTech standings feed ships rather than converted to a number. |
| `games_played` | String | Games played. |
| `team_rank` | Int64 | Team rank in the standings. |
| `team` | String | Team name. |
| `wins` | Int64 | Wins. |

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | The feed answered 404. |
| `AssetFetchError` | The fetch failed: a non-2xx status, an empty or unparseable body, or an `Undefined Tab` / `InvalidView` sentinel. |

**Example**

```python
from sportsdataverse.pwhl import pwhl_standings
df = pwhl_standings(season=2025)

# Next step

df.sort("team_rank").head()
```

### pwhl_stats {#pwhl_stats}

`pwhl_stats(season: 'Optional[int]' = None, season_id: 'Optional[int]' = None, position: 'str' = 'skaters', return_as_pandas: 'bool' = False) -> 'Any'`

PWHL aggregate stats by season and position.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `season` | `Optional[int]` | `None` | Season as an END year (2026 = the 2025-26 season). Defaults to the newest regular season when neither `season` nor `season_id` is given. |
| `season_id` | `Optional[int]` | `None` | The HockeyTech season id, when it is already known. |
| `position` | `str` | `'skaters'` | `"skaters"` (default) or `"goalies"`. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per player for that season and position, as the feed ships it (~90 columns; the `*_id` columns Int64, the others typed as the returns table lists): `player_id`, `name`, `team_id` / `team_name` / `team_code`, `position`, `games_played`, and the counting, per-game and ice-time stats of that position (skaters: `goals`, `assists`, `points`, `plus_minus`, `shots`, `hits`, `penalty_minutes` ...). A pandas DataFrame when `return_as_pandas` is True.

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | Unique player identifier. |
| `shortname` | String | Player short name. |
| `first_name` | String | Player first name. |
| `last_name` | String | Player last name. |
| `name` | String | Player full name (e.g. 'Jessie Eldridge'). |
| `phonetic_name` | String | Phonetic spelling of the player name. |
| `active` | String | Whether athlete is currently active. |
| `height` | String | Player height as feet-and-inches text (e.g. 5'11), not a number of inches. |
| `weight` | String | Player weight in pounds. |
| `last_years_club` | String | Player's club in the previous season. |
| `age` | String | Player age. |
| `shoots` | String | Shooting hand. |
| `position` | String | Player position. |
| `suspension_games_remaining` | String | Suspension games remaining. |
| `suspension_indefinite` | String | Whether the suspension is indefinite. |
| `rookie` | String | Whether the player is a rookie. |
| `veteran` | String | HockeyTech veteran-status code as text ('1' or '2' in the captured rows; the feed does not document the codes), not a boolean. |
| `draft_eligible` | String | Whether the player is draft eligible. |
| `jersey_number` | String | Jersey number. |
| `team_name` | String | Team name. |
| `team_code` | String | Team abbreviation. |
| `team_id` | Int64 | Unique team identifier. |
| `division` | String | Division name as text (e.g. 'PWHL'), not an identifier. |
| `birthdate` | String | Date of birth. |
| `birthdate_year` | String | Player birth year. |
| `hometown` | String | Player hometown as city and province, state or country abbreviation (e.g. 'Barrie, ON'). |
| `homeprov` | String | Player home province/state. |
| `homecntry` | String | Player home country. |
| `birthtown` | String | Player birth town. |
| `birthprov` | String | Player birth province/state. |
| `birthcntry` | String | Player birth country. |
| `hometownprov` | String | Player hometown and province/state. |
| `homeplace` | String | Player home place description. |
| `games_played` | String | Games played. |
| `game_winning_goals` | String | Game-winning goals. |
| `game_tieing_goals` | String | Game-tying goals. |
| `first_goals` | String | First goals of a game. |
| `insurance_goals` | String | Insurance goals. |
| `unassisted_goals` | String | Unassisted goals. |
| `empty_net_goals` | String | Empty-net goals. |
| `overtime_goals` | String | Overtime goals. |
| `ice_time` | String | Total ice time. |
| `ice_time_avg` | String | Average ice time. |
| `goals` | String | Goals scored. |
| `shots` | String | Shots on goal. |
| `loose_ball_recoveries` | String | Loose ball recoveries. |
| `caused_turnovers` | String | Turnovers caused. |
| `turnovers` | String | Turnovers committed. |
| `hits` | String | Hits. |
| `shots_blocked_by_player` | String | Shots blocked by the player. |
| `ice_time_minutes_seconds` | String | Ice time in minutes and seconds. |
| `shooting_percentage` | String | Shooting percentage. |
| `assists` | String | Assists. |
| `points` | String | Total points (goals + assists). |
| `points_per_game` | String | Points per game. |
| `plus_minus` | String | Plus/minus rating. |
| `penalty_minutes` | String | Penalty minutes. |
| `penalty_minutes_per_game` | String | Penalty minutes per game. |
| `ice_time_per_game_avg` | String | Average ice time per game. |
| `hits_per_game_avg` | String | Average hits per game. |
| `minor_penalties` | String | Minor penalties. |
| `major_penalties` | String | Major penalties. |
| `power_play_goals` | String | Power-play goals. |
| `power_play_assists` | String | Power-play assists. |
| `power_play_points` | String | Power play points. |
| `short_handed_goals` | String | Short-handed goals. |
| `short_handed_assists` | String | Short-handed assists. |
| `short_handed_points` | String | Short-handed points. |
| `shootout_goals` | String | Shootout goals. |
| `shootout_attempts` | String | Shootout attempts. |
| `shootout_winning_goals` | String | Shootout game-winning goals. |
| `shootout_games_played` | String | Games played that went to a shootout. |
| `faceoff_attempts` | String | Faceoff attempts. |
| `faceoff_wins` | String | Faceoff wins. |
| `faceoff_pct` | String | Faceoff win percentage. |
| `faceoff_wa` | String | Faceoff wins-to-attempts metric. |
| `shots_on` | String | Shots on goal count. |
| `shootout_percentage` | String | Shootout scoring percentage. |
| `latest_team_id` | Int64 | Most recent team identifier. |
| `num_teams` | String | Number of teams the player has played for. |
| `logo` | String | URL to the team logo. |
| `rank` | Int64 | 1-based position of the player in the feed's sorted stat table. |
| `player_page_link` | String | URL to the player page. |
| `player_image` | String | URL to the player's headshot image as served by the HockeyTech/PWHL data feed. |
| `namelink` | String | Player name as plain text (the text of the feed's player link; equals name in the captures), not HTML. |
| `teamlink` | String | HTML link for the team. |
| `team_breakdown` | List | Per-team statistical breakdown. |
| `is_total` | Float64 | Whether the row is a season total. |

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | The feed answered 404. |
| `AssetFetchError` | The fetch failed: a non-2xx status, an empty or unparseable body, or an `Undefined Tab` / `InvalidView` sentinel. |

**Example**

```python
from sportsdataverse.pwhl import pwhl_stats
df = pwhl_stats(season=2025)

# Next step

print(df.shape)
```

### pwhl_streaks {#pwhl_streaks}

`pwhl_streaks(return_as_pandas: 'bool' = False) -> 'Any'`

Current PWHL player/team streaks — **non-functional: no such upstream view**.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `return_as_pandas` | `bool` | `False` | If `True` return a `pandas.DataFrame` instead of a `polars.DataFrame`. |

**Returns**

An empty frame (the upstream view does not exist).

**Example**

```python
from sportsdataverse.pwhl import pwhl_streaks
df = pwhl_streaks()

# Next step

print(df.shape)
```

### pwhl_team_roster {#pwhl_team_roster}

`pwhl_team_roster(team_id: 'int', season: 'Optional[int]' = None, season_id: 'Optional[int]' = None, return_as_pandas: 'bool' = False) -> 'Any'`

PWHL team roster for a given team + season.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `team_id` | `int` |  | The HockeyTech team id. |
| `season` | `Optional[int]` | `None` | Season as an END year (2026 = the 2025-26 season). Defaults to the newest regular season when neither `season` nor `season_id` is given. |
| `season_id` | `Optional[int]` | `None` | The HockeyTech season id, when it is already known. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per rostered player: `player_id`, `person_id`, names (`first_name`, `last_name`, `display_name`), `position`, `tp_jersey_number`, `shoots` / `catches`, `height` / `weight`, `birthdate`, home and birth places, `rookie`, `veteran_status`, `draft_status` and `player_image`. The `id` / `*_id` columns are Int64; the rest are String, as the feed ships them. A pandas DataFrame when `return_as_pandas` is True.

| col_name | type | description |
|---|---|---|
| `id` | Int64 | Unique player identifier. |
| `person_id` | Int64 | Unique person identifier. |
| `active` | String | Whether athlete is currently active. |
| `first_name` | String | Player first name. |
| `last_name` | String | Player last name. |
| `phonetic_name` | String | Phonetic spelling of the player name. |
| `display_name` | String | Player display name. |
| `shoots` | String | Shooting hand. |
| `hometown` | String | Prospect hometown. |
| `homeprov` | String | Player home province/state. |
| `homecntry` | String | Player home country. |
| `homeplace` | String | Player home place description. |
| `birthtown` | String | Player birth town. |
| `birthprov` | String | Player birth province/state. |
| `birthcntry` | String | Player birth country. |
| `birthplace` | String | City, province/state, or country where the player was born, as recorded in the PWHL HockeyTech roster. |
| `height` | String | Player height in inches. |
| `weight` | String | Player weight in pounds. |
| `height_hyphenated` | String | Player's height formatted as feet-inches with a hyphen separator (e.g., '5-9'), as supplied by the PWHL HockeyTech API. |
| `hidden` | String | Flag indicating whether the player's roster entry is suppressed from public-facing displays in the PWHL HockeyTech system. |
| `current_team` | String | Name or identifier of the PWHL team to which the player is currently rostered. |
| `player_id` | Int64 | Unique player identifier. |
| `status` | String | Status string (e.g. captain markers). |
| `birthdate` | String | Date of birth. |
| `birthdate_year` | String | Player birth year. |
| `rawbirthdate` | String | Player's birth date as a raw string in the format returned by the PWHL HockeyTech API, typically YYYY-MM-DD. |
| `latest_team_id` | Int64 | Most recent team identifier. |
| `veteran_status` | String | Player veteran status. |
| `veteran_description` | String | Text label or descriptor indicating the player's veteran status or experience classification in the PWHL. |
| `team_id` | Int64 | Unique team identifier. |
| `team_name` | String | Team name. |
| `division` | String | Division identifier. |
| `tp_jersey_number` | String | Jersey number assigned to the player on the current PWHL team roster, as provided by the HockeyTech feed. |
| `rookie` | String | Whether the player is a rookie. |
| `position_id` | Int64 | Official position identifier. |
| `position` | String | Player position. |
| `nhlteam` | String | Name or identifier of the NHL organization that holds the player's NHL rights, if applicable. |
| `player_id_1` | String | Alternate or secondary HockeyTech player identifier, distinct from the primary person_id and player_id fields. |
| `is_rookie` | String | Whether the player is a rookie. |
| `h` | String |  |
| `w` | String |  |
| `draft_status` | String | Text description of the player's draft history or eligibility status (e.g., undrafted, drafted year and round). |
| `name` | String | Player full name, first then last (e.g. 'Megan Keller'). |
| `player_image` | String | URL of the player's official roster photograph from the PWHL HockeyTech feed. |
| `catches` | String | Catching hand (goalies). |

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | The feed answered 404. |
| `AssetFetchError` | The fetch failed: a non-2xx status, an empty or unparseable body, or an `Undefined Tab` / `InvalidView` sentinel. |

**Example**

```python
from sportsdataverse.pwhl import pwhl_team_roster
df = pwhl_team_roster(team_id=1, season=2025)

# Next step

import polars as pl
df.filter(pl.col("position") == "G")
```

### pwhl_teams {#pwhl_teams}

`pwhl_teams(season: 'Optional[int]' = None, season_id: 'Optional[int]' = None, return_as_pandas: 'bool' = False) -> 'Any'`

PWHL teams for a given season.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `season` | `Optional[int]` | `None` | Season as an END year (2026 = the 2025-26 season). Defaults to the newest regular season when neither `season` nor `season_id` is given. |
| `season_id` | `Optional[int]` | `None` | The HockeyTech season id, when it is already known. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per team: `team_id`, `team_name`, `team_code`, `team_nickname`, `team_label`, `division` and `team_logo`; `team_id` is Int64, the rest String. A pandas DataFrame when `return_as_pandas` is True.

| col_name | type | description |
|---|---|---|
| `team_name` | String | Team name. |
| `team_id` | Int64 | Unique team identifier. |
| `team_code` | String | Team abbreviation. |
| `team_nickname` | String | Team nickname. |
| `team_label` | String | Short city label. |
| `division` | String | Division identifier. |
| `team_logo` | String | URL to the team logo image. |

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | The feed answered 404. |
| `AssetFetchError` | The fetch failed: a non-2xx status, an empty or unparseable body, or an `Undefined Tab` / `InvalidView` sentinel. |

**Example**

```python
from sportsdataverse.pwhl import pwhl_teams
df = pwhl_teams(season=2025)

# Next step

df.select("team_id", "team_name", "team_code")
```

### pwhl_transactions {#pwhl_transactions}

`pwhl_transactions(return_as_pandas: 'bool' = False) -> 'Any'`

PWHL roster transactions.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per transaction on the feed's current page (the newest 20): `transaction_date` / `transaction_time`, `transaction_type` / `ttype_text`, `title`, `detail`, `player_id` / `player_name` / `position`, and `team_id` / `team_name` / `team_code` / `team_city` (`player_id` / `team_id` Int64, the rest String). A pandas DataFrame when `return_as_pandas` is True.

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | The feed answered 404. |
| `AssetFetchError` | The fetch failed: a non-2xx status, an empty or unparseable body, or an `Undefined Tab` / `InvalidView` sentinel. |

**Example**

```python
from sportsdataverse.pwhl import pwhl_transactions
df = pwhl_transactions()

# Next step

df.head()
```

### pwhl_unit_ratings {#pwhl_unit_ratings}

`pwhl_unit_ratings(pbp: 'pl.DataFrame', shifts: 'pl.DataFrame', *, model_dir: "'str | None'" = None, xg_model: 'Any' = None, **kwargs: 'Any') -> "'pl.DataFrame | pd.DataFrame'"`

⑤ PWHL line/pair ratings -- shim over `nhl_unit_ratings` with `league='pwhl'`.

Guards on PWHL shift-chart coverage (see the module docstring).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | a `load_pwhl_pbp` frame (adapted, see the module docstring) or a frame already shaped like `load_nhl_pbp_full`. |
| `shifts` | `DataFrame` |  | the matching `load_pwhl_shifts` frame, or one shaped like `load_nhl_shifts`. |
| `model_dir` | `str \| None` | `None` | booster directory for NHL-shaped input (the borrowed NHL xG boosters). |
| `xg_model` | `Any` | `None` | a fitted `PwhlCoordXGModel` scoring HockeyTech input; `None` fits one on `pbp` (see `sportsdataverse.pwhl.pwhl_xg_proxy.pwhl_shot_xg`). That default is an in-sample fit: the goals in `pbp` shape the xG the ratings are fit to. For a backtest, pass a model fit on prior seasons only. |

**Returns**

Same schema as `nhl_unit_ratings`: `team:Utf8, unit_ids:Utf8, unit_players:Utf8, toi_minutes:Float64, on_ice_xgf:Float64, on_ice_xga:Float64, on_ice_xgf_pct:Float64, summed_rapm:Float64, unit_value:Float64`. A zero-row frame with this schema (+ a `cli_warn`) when PWHL shift coverage is insufficient.

No returns table is published for this function: no capture: since #846 it runs on the published PWHL pbp and shift releases (tested on five real 2025 games) and returns the same schema as its NHL engine, which has no capture of its own.

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | A HockeyTech pbp/shift column the NHL contract needs is missing. |

**Example**

```python
from sportsdataverse.pwhl import load_pwhl_pbp, load_pwhl_shifts
from sportsdataverse.pwhl.pwhl_player_impact import pwhl_unit_ratings
units = pwhl_unit_ratings(load_pwhl_pbp(2025), load_pwhl_shifts(2025))
```
