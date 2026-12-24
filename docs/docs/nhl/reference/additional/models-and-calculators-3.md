---
title: "NHL — additional Python functions — Models and calculators: nhl_skater–prepare_xg"
sidebar_label: "Models and calculators: nhl_skater–prepare_xg"
sidebar_position: 9
description: "NHL — additional Python functions — Models and calculators: nhl_skater–prepare_xg — function reference in sdv-py, the SportsDataverse Python package."
---
# NHL — additional Python functions — Models and calculators: nhl_skater–prepare_xg

### nhl_skater_totals {#nhl_skater_totals}

`nhl_skater_totals(games: 'pl.DataFrame', by: 'str | Sequence[str]' = ('season', 'player_id', 'situation'), *, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Sum `nhl_skater_games` over a season or any other grouping, and add the shares.

`games_played` counts the games the skater dressed for, in every situation; `ice_time_rank` becomes the average rank, and four pairs of shares say
how much of the play belonged to the skater's team: `on_ice_*_share` with them on the ice,
`bench_*_share` with them off it, for shot attempts, unblocked attempts, goals and expected goals.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `games` | `DataFrame` |  | `nhl_skater_games` output, filtered first for one season type if you want one. |
| `by` | `str \| Sequence[str]` | `('season', 'player_id', 'situation')` | grouping columns. Keep `situation` among them: `all` already contains the other four. |
| `return_as_pandas` | `bool` | `False` | return a pandas DataFrame instead of polars. |

**Returns**

one row per group, most ice time first.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season as its two years, 20252026 for 2025-26. |
| `player_id` | Int64 | Player id of the skater. |
| `situation` | String | all, 5v5, 5v4 (own power play), 4v5 (own penalty kill) or other (any other strength, or an empty net). |
| `games_played` | Int64 | Games the skater dressed for, the same in every situation even where they never played in it. |
| `ice_time` | Int64 | Seconds on the ice. |
| `bench_time` | Int64 | Seconds the team played in this situation without the skater. |
| `ice_time_rank` | Float64 | Average rank of the ice time within the team, 1 for the most. |
| `game_score` | Float64 | Game Score added up over the games; null outside `all`. |
| `on_ice_attempt_share` | Float64 | Share of both teams' shot attempts that were the skater's team's, with the skater on the ice. |
| `on_ice_unblocked_share` | Float64 | Share of both teams' unblocked attempts that were the skater's team's, with the skater on the ice. |
| `on_ice_goal_share` | Float64 | Share of both teams' goals that were the skater's team's, with the skater on the ice. |
| `on_ice_xg_share` | Float64 | Share of both teams' expected goals that were the skater's team's, with the skater on the ice. |
| `bench_attempt_share` | Float64 | Share of both teams' shot attempts that were the skater's team's, with the skater off the ice. |
| `bench_unblocked_share` | Float64 | Share of both teams' unblocked attempts that were the skater's team's, with the skater off the ice. |
| `bench_goal_share` | Float64 | Share of both teams' goals that were the skater's team's, with the skater off the ice. |
| `bench_xg_share` | Float64 | Share of both teams' expected goals that were the skater's team's, with the skater off the ice. |
| `shifts` | Int64 | Shifts the player began. |
| `shift_starts_offensive` | Int64 | Shifts begun on a faceoff in the attacking zone. |
| `shift_starts_defensive` | Int64 | Shifts begun on a faceoff in the defensive zone. |
| `shift_starts_neutral` | Int64 | Shifts begun on a faceoff in the neutral zone. |
| `shift_starts_fly` | Int64 | Shifts begun on a change on the fly. |
| `shift_ends_offensive` | Int64 | Shifts ended on a faceoff in the attacking zone. |
| `shift_ends_defensive` | Int64 | Shifts ended on a faceoff in the defensive zone. |
| `shift_ends_neutral` | Int64 | Shifts ended on a faceoff in the neutral zone. |
| `shift_ends_fly` | Int64 | Shifts ended on a change on the fly. |
| `hits` | Int64 | Hits the player gave. |
| `takeaways` | Int64 | Takeaways by the player. |
| `giveaways` | Int64 | Giveaways by the player. |
| `defensive_zone_giveaways` | Int64 | Giveaways in the own zone. |
| `faceoffs_won` | Int64 | Faceoffs the player won. |
| `faceoffs_lost` | Int64 | Faceoffs the player lost. |
| `primary_assists` | Int64 | Goals the player had the first assist on. |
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
| `rebound_xg_generated` | Float64 | The skater's own: expected goals of the rebounds the shots really left. |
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
| `score_venue_adjusted_created_xg` | Float64 | The skater's own: created_xg weighted for the score and venue at 5v5. Null when the plays were scored by nhl_xg. |
| `flurry_score_venue_adjusted_created_xg` | Float64 | The skater's own: created_xg adjusted for flurries and weighted for the score and venue at 5v5. Null when the plays were scored by nhl_xg. |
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
| `on_for_rebound_xg_generated` | Float64 | Skater on the ice, their team: expected goals of the rebounds the shots really left. |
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
| `on_for_score_venue_adjusted_created_xg` | Float64 | Skater on the ice, their team: created_xg weighted for the score and venue at 5v5. Null when the plays were scored by nhl_xg. |
| `on_for_flurry_score_venue_adjusted_created_xg` | Float64 | Skater on the ice, their team: created_xg adjusted for flurries and weighted for the score and venue at 5v5. Null when the plays were scored by nhl_xg. |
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
| `on_against_rebound_xg_generated` | Float64 | Skater on the ice, the other team: expected goals of the rebounds the shots really left. |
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
| `on_against_score_venue_adjusted_created_xg` | Float64 | Skater on the ice, the other team: created_xg weighted for the score and venue at 5v5. Null when the plays were scored by nhl_xg. |
| `on_against_flurry_score_venue_adjusted_created_xg` | Float64 | Skater on the ice, the other team: created_xg adjusted for flurries and weighted for the score and venue at 5v5. Null when the plays were scored by nhl_xg. |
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
| `ValueError` | A `by` column is not in `games`, or `situation` is neither grouped nor constant. |

**Example**

```python
from sportsdataverse.nhl import load_nhl_pbp_full, nhl_shot_value, nhl_skater_games, nhl_skater_totals
pbp = load_nhl_pbp_full([2026])
nhl_skater_totals(nhl_skater_games(pbp, nhl_shot_value(pbp, xg_scored=True))).head()
```

### nhl_skater_war {#nhl_skater_war}

`nhl_skater_war(pbp: 'pl.DataFrame', shifts: 'pl.DataFrame', *, model_dir: "'str | None'" = None, league: 'str' = 'nhl', return_as_pandas: 'bool' = False, xg_scored: 'bool' = False, xg_model: 'str' = 'v1', players: 'pl.DataFrame | None' = None, _stints: 'pl.DataFrame | None' = None) -> "'pl.DataFrame | pd.DataFrame'"`

Per-skater GAR/WAR composite -- EV + special-teams + faceoffs + penalties.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | a `load_nhl_pbp_full`-shaped frame. |
| `shifts` | `DataFrame` |  | a `load_nhl_shifts`-shaped frame. |
| `model_dir` | `str \| None` | `None` | local models for the scorer `xg_model` names. |
| `league` | `str` | `'nhl'` | `"nhl"` or `"pwhl"`. |
| `return_as_pandas` | `bool` | `False` | return a pandas DataFrame instead of polars. |
| `xg_scored` | `bool` | `False` | `pbp` already carries the shot `xg` to use (another league's own xG model); skip re-scoring with the NHL boosters, which would replace it. |
| `xg_model` | `str` | `'v1'` | `"v1"` scores with `nhl_xg`; `"v2"` (NHL only) with `nhl_shot_quality` and measures against that model's league rates. With `xg_scored=True` it names the model the `xg` came from. |
| `players` | `DataFrame \| None` | `None` | `load_nhl_rosters`-shaped, for `xg_model="v2"`: shooters' positions and shooting sides. |
| `_stints` | `DataFrame \| None` | `None` | `build_stints` output to reuse (not part of the public contract). |

**Returns**

`player_id:Int64, ev_off:Float64, ev_def:Float64, pp:Float64, pk:Float64, pens:Float64, faceoffs:Float64, gar:Float64, war:Float64`. `ev_off`/`ev_def` are `(5v5-only RAPM rate - replacement level) * EV TOI/60`, the replacement level on the RAPM scale (`ImpactConfig.replacement_rapm`), so a league-average skater earns positive EV GAR; `gar` sums every component; `war = gar / goals_per_win`. Empty input returns a zero-row frame with this schema.

No returns table is published for this function: no capture: it runs longer than the capture allows even on 53 games (build_stints makes one eager filter per shift change).

**Example**

```python
import polars as pl
from sportsdataverse.nhl.nhl_war import nhl_skater_war
pbp = pl.read_parquet("tests/fixtures/nhl_player_impact/pbp_sample.parquet")
shifts = pl.read_parquet("tests/fixtures/nhl_player_impact/shifts_sample.parquet")
war = nhl_skater_war(pbp, shifts, model_dir="tests/fixtures/nhl_player_impact/xg_models")
print(war.sort("war", descending=True).head(10))
```

### nhl_team_games {#nhl_team_games}

`nhl_team_games(pbp: 'pl.DataFrame', shots: 'pl.DataFrame', *, shifts: 'pl.DataFrame | None' = None, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

One row per team, game and situation: time played, shot values for and against, box counts both ways.

`situation` is read from the team's side as in `nhl_skater_games`: `all`, `5v5`, `5v4` (this team
on the power play), `4v5` or `other`. The four add up to `all`.

`for_*` / `against_*` hold every column of `nhl_shot_value_summary` for the team's shots and the
opponent's, and hits, takeaways, giveaways, faceoffs won, blocks and penalties for each side. A bench penalty
counts here though no player took it. `*_share` is the team's part of the two; recompute it after summing.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | the `load_nhl_pbp_full`-shaped frame `shots` came from, line changes included. |
| `shots` | `DataFrame` |  | `nhl_shot_value` output for the same games. |
| `shifts` | `DataFrame \| None` | `None` | line changes for plays that carry none, as in `nhl_skater_games`. |
| `return_as_pandas` | `bool` | `False` | return a pandas DataFrame instead of polars. |

**Returns**

five rows per team and game, zeros where a situation never came up. Games without line changes are absent.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season as its two years, 20252026 for 2025-26. |
| `game_id` | Int64 | The league's id for the game. |
| `team_abbr` | String | The team the row is about. |
| `opponent_abbr` | String | The other team. |
| `is_home` | Boolean | True for the home team. |
| `situation` | String | all, 5v5, 5v4 (own power play), 4v5 (own penalty kill) or other (any other strength, or an empty net). |
| `ice_time` | Int64 | Seconds the team played in this situation. |
| `attempt_share` | Float64 | The team's part of both sides' shot attempts; null when there were none. |
| `unblocked_share` | Float64 | The team's part of both sides' unblocked attempts; null when there were none. |
| `goal_share` | Float64 | The team's part of both sides' goals; null when there were none. |
| `xg_share` | Float64 | The team's part of both sides' expected goals; null when there were none. |
| `for_shot_attempts` | Int64 | The team: shot attempts, blocked ones included. |
| `for_unblocked_attempts` | Int64 | The team: unblocked attempts: shots on goal, misses and goals. |
| `for_shots_on_goal` | Int64 | The team: shots on goal, goals included. |
| `for_goals` | Int64 | The team: goals. |
| `for_xg` | Float64 | The team: expected goals. |
| `for_flurry_adjusted_xg` | Float64 | The team: expected goals with each shot of a flurry counted only as far as the earlier ones had not scored. |
| `for_score_venue_adjusted_xg` | Float64 | The team: expected goals weighted for the score and venue at 5v5. |
| `for_flurry_score_venue_adjusted_xg` | Float64 | The team: flurry-adjusted expected goals weighted for the score and venue at 5v5. |
| `for_score_venue_adjusted_attempts` | Float64 | The team: shot attempts weighted for the score and venue at 5v5. |
| `for_score_venue_adjusted_unblocked` | Float64 | The team: unblocked attempts weighted for the score and venue at 5v5. |
| `for_rebound_shots` | Int64 | The team: unblocked shots that were rebounds. |
| `for_rebound_goals` | Int64 | The team: goals scored on rebounds. |
| `for_rebound_xg` | Float64 | The team: expected goals of the rebound shots. |
| `for_rebound_xg_generated` | Float64 | The team: expected goals of the rebounds the shots really left. |
| `for_low_danger_shots` | Int64 | The team: unblocked shots with an xg under 0.08. |
| `for_low_danger_xg` | Float64 | The team: expected goals of the low-danger shots. |
| `for_low_danger_goals` | Int64 | The team: goals on low-danger shots. |
| `for_medium_danger_shots` | Int64 | The team: unblocked shots with an xg from 0.08 up to 0.20. |
| `for_medium_danger_xg` | Float64 | The team: expected goals of the medium-danger shots. |
| `for_medium_danger_goals` | Int64 | The team: goals on medium-danger shots. |
| `for_high_danger_shots` | Int64 | The team: unblocked shots with an xg of 0.20 and over. |
| `for_high_danger_xg` | Float64 | The team: expected goals of the high-danger shots. |
| `for_high_danger_goals` | Int64 | The team: goals on high-danger shots. |
| `for_rebounds_generated` | Int64 | The team: shots the same team followed with a rebound shot. |
| `for_shots_frozen` | Int64 | The team: shots the goalie covered within three seconds. |
| `for_shots_play_stopped` | Int64 | The team: shots followed by another whistle within three seconds. |
| `for_shots_continued_in_zone` | Int64 | The team: shots after which play went on in the attacking zone. |
| `for_shots_continued_out_of_zone` | Int64 | The team: shots after which play went on outside the attacking zone. |
| `for_x_rebound` | Float64 | The team: expected rebounds generated. Null when the plays were scored by nhl_xg. |
| `for_x_frozen` | Float64 | The team: expected shots covered by the goalie. Null when the plays were scored by nhl_xg. |
| `for_x_stopped` | Float64 | The team: expected other whistles. Null when the plays were scored by nhl_xg. |
| `for_x_in_zone` | Float64 | The team: expected shots after which play goes on in the attacking zone. Null when the plays were scored by nhl_xg. |
| `for_x_out_of_zone` | Float64 | The team: expected shots after which play goes on outside it. Null when the plays were scored by nhl_xg. |
| `for_x_on_goal` | Float64 | The team: expected shots on goal. Null when the plays were scored by nhl_xg. |
| `for_created_xg` | Float64 | The team: expected goals made: shots that were not rebounds, plus the expected goals of the rebounds expected from every shot. Null when the plays were scored by nhl_xg. |
| `for_score_venue_adjusted_created_xg` | Float64 | The team: created_xg weighted for the score and venue at 5v5. Null when the plays were scored by nhl_xg. |
| `for_flurry_score_venue_adjusted_created_xg` | Float64 | The team: created_xg adjusted for flurries and weighted for the score and venue at 5v5. Null when the plays were scored by nhl_xg. |
| `for_hits` | Int64 | The team: hits given. |
| `for_takeaways` | Int64 | The team: takeaways. |
| `for_giveaways` | Int64 | The team: giveaways. |
| `for_defensive_zone_giveaways` | Int64 | The team: giveaways in the own zone. |
| `for_faceoffs_won` | Int64 | The team: faceoffs won. |
| `for_blocks` | Int64 | The team: opponent shots blocked. |
| `for_penalties_taken` | Int64 | The team: penalties taken, bench penalties included. |
| `for_penalty_minutes` | Int64 | The team: penalty minutes, bench penalties included. |
| `against_shot_attempts` | Int64 | The other team: shot attempts, blocked ones included. |
| `against_unblocked_attempts` | Int64 | The other team: unblocked attempts: shots on goal, misses and goals. |
| `against_shots_on_goal` | Int64 | The other team: shots on goal, goals included. |
| `against_goals` | Int64 | The other team: goals. |
| `against_xg` | Float64 | The other team: expected goals. |
| `against_flurry_adjusted_xg` | Float64 | The other team: expected goals with each shot of a flurry counted only as far as the earlier ones had not scored. |
| `against_score_venue_adjusted_xg` | Float64 | The other team: expected goals weighted for the score and venue at 5v5. |
| `against_flurry_score_venue_adjusted_xg` | Float64 | The other team: flurry-adjusted expected goals weighted for the score and venue at 5v5. |
| `against_score_venue_adjusted_attempts` | Float64 | The other team: shot attempts weighted for the score and venue at 5v5. |
| `against_score_venue_adjusted_unblocked` | Float64 | The other team: unblocked attempts weighted for the score and venue at 5v5. |
| `against_rebound_shots` | Int64 | The other team: unblocked shots that were rebounds. |
| `against_rebound_goals` | Int64 | The other team: goals scored on rebounds. |
| `against_rebound_xg` | Float64 | The other team: expected goals of the rebound shots. |
| `against_rebound_xg_generated` | Float64 | The other team: expected goals of the rebounds the shots really left. |
| `against_low_danger_shots` | Int64 | The other team: unblocked shots with an xg under 0.08. |
| `against_low_danger_xg` | Float64 | The other team: expected goals of the low-danger shots. |
| `against_low_danger_goals` | Int64 | The other team: goals on low-danger shots. |
| `against_medium_danger_shots` | Int64 | The other team: unblocked shots with an xg from 0.08 up to 0.20. |
| `against_medium_danger_xg` | Float64 | The other team: expected goals of the medium-danger shots. |
| `against_medium_danger_goals` | Int64 | The other team: goals on medium-danger shots. |
| `against_high_danger_shots` | Int64 | The other team: unblocked shots with an xg of 0.20 and over. |
| `against_high_danger_xg` | Float64 | The other team: expected goals of the high-danger shots. |
| `against_high_danger_goals` | Int64 | The other team: goals on high-danger shots. |
| `against_rebounds_generated` | Int64 | The other team: shots the same team followed with a rebound shot. |
| `against_shots_frozen` | Int64 | The other team: shots the goalie covered within three seconds. |
| `against_shots_play_stopped` | Int64 | The other team: shots followed by another whistle within three seconds. |
| `against_shots_continued_in_zone` | Int64 | The other team: shots after which play went on in the attacking zone. |
| `against_shots_continued_out_of_zone` | Int64 | The other team: shots after which play went on outside the attacking zone. |
| `against_x_rebound` | Float64 | The other team: expected rebounds generated. Null when the plays were scored by nhl_xg. |
| `against_x_frozen` | Float64 | The other team: expected shots covered by the goalie. Null when the plays were scored by nhl_xg. |
| `against_x_stopped` | Float64 | The other team: expected other whistles. Null when the plays were scored by nhl_xg. |
| `against_x_in_zone` | Float64 | The other team: expected shots after which play goes on in the attacking zone. Null when the plays were scored by nhl_xg. |
| `against_x_out_of_zone` | Float64 | The other team: expected shots after which play goes on outside it. Null when the plays were scored by nhl_xg. |
| `against_x_on_goal` | Float64 | The other team: expected shots on goal. Null when the plays were scored by nhl_xg. |
| `against_created_xg` | Float64 | The other team: expected goals made: shots that were not rebounds, plus the expected goals of the rebounds expected from every shot. Null when the plays were scored by nhl_xg. |
| `against_score_venue_adjusted_created_xg` | Float64 | The other team: created_xg weighted for the score and venue at 5v5. Null when the plays were scored by nhl_xg. |
| `against_flurry_score_venue_adjusted_created_xg` | Float64 | The other team: created_xg adjusted for flurries and weighted for the score and venue at 5v5. Null when the plays were scored by nhl_xg. |
| `against_hits` | Int64 | The other team: hits given. |
| `against_takeaways` | Int64 | The other team: takeaways. |
| `against_giveaways` | Int64 | The other team: giveaways. |
| `against_defensive_zone_giveaways` | Int64 | The other team: giveaways in the own zone. |
| `against_faceoffs_won` | Int64 | The other team: faceoffs won. |
| `against_blocks` | Int64 | The other team: the team's shots they blocked. |
| `against_penalties_taken` | Int64 | The other team: penalties taken, bench penalties included. |
| `against_penalty_minutes` | Int64 | The other team: penalty minutes, bench penalties included. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | `pbp` or `shifts` lacks a column the calculation needs. |

**Example**

```python
import polars as pl
from sportsdataverse.nhl import load_nhl_pbp_full, nhl_shot_value, nhl_team_games
pbp = load_nhl_pbp_full([2026])
teams = nhl_team_games(pbp, nhl_shot_value(pbp, xg_scored=True))

# Season share of expected goals at 5v5

five = teams.filter(pl.col("situation") == "5v5").group_by("team_abbr").agg(pl.col("for_xg", "against_xg").sum())
five.with_columns(share=pl.col("for_xg") / (pl.col("for_xg") + pl.col("against_xg"))).sort("share")
```

### nhl_team_ratings {#nhl_team_ratings}

`nhl_team_ratings(seasons: 'Union[int, list[int]]', *, league: 'str' = 'nhl', as_of_date: '_dt.date | None' = None, pbp: 'Union[pl.DataFrame, pd.DataFrame, None]' = None, schedule: 'Union[pl.DataFrame, pd.DataFrame, None]' = None, return_as_pandas: 'bool' = False) -> 'Union[pl.DataFrame, pd.DataFrame]'`

Opponent-adjusted, shrunk even-strength xG (+ goal) team ratings.

Loads pbp + schedule for `seasons` (or takes them preloaded), restricts
to even strength, applies the as-of-date leakage split if requested,
opponent-adjusts + shrinks both the xG rate (primary) and the
realized-goal rate (concurrent sanity rating) via
`adjust_rate_opponent`, and derives off/def/net ranks.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `seasons` | `Union[int, list[int]]` |  | an int or iterable of seasons (end year, e.g. 2024 for 2023-24). Only played regular-season games of these seasons are rated (a scheduled game with no pbp, not yet played or postponed, is left out). Several seasons are pooled into one solve and every row is labeled with the first season; call once per season, or use `nhl_team_ratings_history`, for per-season ratings. |
| `league` | `str` | `'nhl'` | `"nhl"` or `"pwhl"` -- resolves HFA/avg/shrink_k via `sportsdataverse.nhl.nhl_prediction_constants.get_constants`. |
| `as_of_date` | `date \| None` | `None` | if given, only games strictly before this date are used (the leakage boundary for a predictive backtest). |
| `pbp` | `Union[DataFrame, DataFrame, None]` | `None` | a preloaded `load_nhl_pbp_full(seasons)` frame; `None` loads it. Passing it skips the download, so many as-of calls can share one load. |
| `schedule` | `Union[DataFrame, DataFrame, None]` | `None` | a preloaded `load_nhl_schedules(seasons)` frame; `None` loads it. |
| `return_as_pandas` | `bool` | `False` | return a pandas DataFrame instead of polars. |

**Returns**

A polars (or pandas) DataFrame, one row per (season, team). Empty input seasons return a zero-row frame with the documented schema.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season year (echoed from arg). |
| `team` | String | Team name. |
| `adj_xgf` | Float64 | Opponent-adjusted, shrunk even-strength expected-goals-for rate of the team. It is the primary offensive rating, where higher is better. |
| `adj_xga` | Float64 | Opponent-adjusted, shrunk even-strength expected-goals-against rate of the team. It is the primary defensive rating, where lower is better. |
| `adj_xg_net` | Float64 | Net opponent-adjusted, shrunk even-strength expected-goals rating of the team, combining the for and against xG rates. Higher is better. |
| `adj_gf` | Float64 | Opponent-adjusted, shrunk even-strength rate of actual goals scored. It is computed alongside the xG rating as a realized-goal sanity check. |
| `adj_ga` | Float64 | Opponent-adjusted, shrunk even-strength rate of actual goals allowed. It is computed alongside the xG rating as a realized-goal sanity check, where lower is better. |
| `games` | Int64 | Games played. |
| `off_rank` | Int64 | Ordinal rank of the team's adj_xgf among the rated teams, where 1 is the highest adjusted xG-for rate. Ties get distinct ranks. |
| `def_rank` | Int64 | Ordinal rank of the team's adj_xga among the rated teams, where 1 is the lowest adjusted xG-against rate. Ties get distinct ranks. |
| `net_rank` | Int64 | Ordinal rank of the team's adj_xg_net among the rated teams, where 1 is the best net xG rating. Ties get distinct ranks. |
| `net_z` | Float64 | Z-score of the team's adj_xg_net relative to the mean and standard deviation across the rated teams. It is 0.0 when that spread is zero or undefined. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | `league` has no constants. |

**Example**

```python
import polars as pl
from sportsdataverse.nhl.nhl_team_ratings import nhl_team_ratings

ratings = nhl_team_ratings(2023)
print(ratings.sort("net_rank").head())

# As-of-date leakage-safe rating

import datetime as dt
ratings = nhl_team_ratings(2023, as_of_date=dt.date(2023, 1, 1))

# Several as-of dates from one download

from sportsdataverse.nhl import load_nhl_pbp_full, load_nhl_schedules
pbp, sched = load_nhl_pbp_full([2023]), load_nhl_schedules([2023])
jan = nhl_team_ratings(2023, as_of_date=dt.date(2023, 1, 1), pbp=pbp, schedule=sched)
feb = nhl_team_ratings(2023, as_of_date=dt.date(2023, 2, 1), pbp=pbp, schedule=sched)

# Pipeline next step (one line)

ratings.filter(pl.col("team") == "TOR")
```

### nhl_team_ratings_history {#nhl_team_ratings_history}

`nhl_team_ratings_history(seasons: 'Union[int, list[int]]', *, league: 'str' = 'nhl', as_of_dates: 'Iterable[_dt.date] | None' = None, pbp: 'Union[pl.DataFrame, pd.DataFrame, None]' = None, schedule: 'Union[pl.DataFrame, pd.DataFrame, None]' = None, return_as_pandas: 'bool' = False) -> 'Union[pl.DataFrame, pd.DataFrame]'`

The as-of team ratings for every game date of a season, from one load.

For each season and each as-of date `d`, the rows are exactly
`nhl_team_ratings(season, as_of_date=d)` with an `as_of_date` column
added: the ratings each team carried into that day, built only from
regular-season games strictly before `d`. The pbp and schedule are loaded
once per season (or taken preloaded) and the per-game rates are built once,
so a season costs one download instead of one per date. Each season is rated
on its own, as a per-season `nhl_team_ratings(season, ...)` call is.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `seasons` | `Union[int, list[int]]` |  | an int or iterable of seasons (end year, e.g. 2024 for 2023-24). |
| `league` | `str` | `'nhl'` | `"nhl"` or `"pwhl"` -- resolves the rating constants, as in `nhl_team_ratings`. |
| `as_of_dates` | `Iterable[date] \| None` | `None` | the dates to snapshot. `None` uses every scheduled regular-season game date through the first one after the season's last played game (so an in-progress season gets the snapshot for its next game day, and no repeats beyond it). Each date is applied to every season, as `nhl_team_ratings(season, as_of_date=d)` would be. A date with no earlier game in a season (such as the season's first game date) yields no rows for that season. |
| `pbp` | `Union[DataFrame, DataFrame, None]` | `None` | a preloaded `load_nhl_pbp_full(seasons)` frame; `None` loads each season's pbp once. |
| `schedule` | `Union[DataFrame, DataFrame, None]` | `None` | a preloaded `load_nhl_schedules(seasons)` frame; `None` loads each season's schedule once. |
| `return_as_pandas` | `bool` | `False` | return a pandas DataFrame instead of polars. |

**Returns**

A polars (or pandas) DataFrame, one row per (season, as_of_date, team), ordered by season, then as_of_date, then team. No rated date returns a zero-row frame with this schema.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season's end year (2024 for 2023-24). |
| `as_of_date` | Date | Date the snapshot is for; the ratings use only that season's regular-season games strictly before it. |
| `team` | String | Team abbreviation (e.g. "TOR"). |
| `adj_xgf` | Float64 | Opponent-adjusted even-strength xG for per game, shrunk toward the league mean by games played. |
| `adj_xga` | Float64 | Opponent-adjusted even-strength xG against per game, shrunk toward the league mean by games played. |
| `adj_xg_net` | Float64 | adj_xgf minus adj_xga. |
| `adj_gf` | Float64 | Opponent-adjusted even-strength goals for per game, shrunk the same way (a sanity rating beside the xG one). |
| `adj_ga` | Float64 | Opponent-adjusted even-strength goals against per game, shrunk the same way. |
| `games` | Int64 | Regular-season games the team played before as_of_date. |
| `off_rank` | Int64 | Rank of adj_xgf among the teams rated on that date, 1 the highest. |
| `def_rank` | Int64 | Rank of adj_xga among the teams rated on that date, 1 the lowest. |
| `net_rank` | Int64 | Rank of adj_xg_net among the teams rated on that date, 1 the highest. |
| `net_z` | Float64 | adj_xg_net as a z-score across the teams rated on that date. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | `league` has no constants. |

**Example**

```python
import polars as pl
from sportsdataverse.nhl.nhl_team_ratings import nhl_team_ratings_history

history = nhl_team_ratings_history(2024)
print(history.filter(pl.col("team") == "TOR").tail())
```

### nhl_unit_ratings {#nhl_unit_ratings}

`nhl_unit_ratings(pbp: 'pl.DataFrame', shifts: 'pl.DataFrame', *, model_dir: "'str | None'" = None, league: 'str' = 'nhl', unit_type: 'str' = 'forward_line', min_toi: 'float' = 20.0, return_as_pandas: 'bool' = False, xg_scored: 'bool' = False, xg_model: 'str' = 'v1', players: 'pl.DataFrame | None' = None, _stints: 'pl.DataFrame | None' = None, _rapm: 'pl.DataFrame | None' = None) -> "'pl.DataFrame | pd.DataFrame'"`

Per on-ice skater combination: observed xGF/xGA + shrinkage-blended summed RAPM.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | a `load_nhl_pbp_full`-shaped frame. |
| `shifts` | `DataFrame` |  | a `load_nhl_shifts`-shaped frame. |
| `model_dir` | `str \| None` | `None` | passed through to `nhl_xg`/`nhl_skater_rapm`. |
| `league` | `str` | `'nhl'` | `"nhl"` or `"pwhl"`. |
| `unit_type` | `str` | `'forward_line'` | `"forward_line"` (3-skater combinations) or `"defense_pair"` (2-skater combinations) -- see the module's data-availability caveat. |
| `min_toi` | `float` | `20.0` | minimum minutes-together for a unit to be reported. |
| `return_as_pandas` | `bool` | `False` | return a pandas DataFrame instead of polars. |
| `xg_scored` | `bool` | `False` | `pbp` already carries the shot `xg` to use (another league's own xG model); skip re-scoring with the NHL boosters, which would replace it. |
| `xg_model` | `str` | `'v1'` | `"v1"` scores with `nhl_xg`; `"v2"` (NHL only) with `nhl_shot_quality`. With `xg_scored=True` it names the model the `xg` came from. |
| `players` | `DataFrame \| None` | `None` | `load_nhl_rosters`-shaped, for `xg_model="v2"`: shooters' positions and shooting sides. |
| `_stints` | `DataFrame \| None` | `None` | internal test hook -- inject a pre-built stints frame. |
| `_rapm` | `DataFrame \| None` | `None` | internal test hook -- inject a pre-built skater-RAPM frame (paired with `_stints`; both must be given together to bypass real computation). |

**Returns**

`team:Utf8, unit_ids:Utf8 (sorted "id-id-id"), unit_players:Utf8, toi_minutes:Float64, on_ice_xgf:Float64, on_ice_xga:Float64, on_ice_xgf_pct:Float64, summed_rapm:Float64, unit_value:Float64`. Empty input returns a zero-row frame with this schema.

| col_name | type | description |
|---|---|---|
| `team` | String | Team name. |
| `unit_ids` | String | Player ids of the skaters in the unit, sorted ascending and joined with hyphens in "id-id-id" form; three ids for forward lines, two for defense pairs. |
| `unit_players` | String | Identifier string for the unit's skaters. It is currently built the same way as unit_ids, as sorted player ids joined with hyphens, not player names. |
| `toi_minutes` | Float64 | Time on ice in minutes. |
| `on_ice_xgf` | Float64 | Expected goals for while the unit was on ice together. Each stint's xG is split evenly across every same-size skater combination on the ice in that stint. |
| `on_ice_xga` | Float64 | Expected goals against while the unit was on ice together. Each stint's xG is split evenly across every same-size skater combination on the ice in that stint. |
| `on_ice_xgf_pct` | Float64 | Share of on-ice expected goals in the unit's favor, as a 0-1 fraction: on_ice_xgf / (on_ice_xgf + on_ice_xga). It is 0.5 when both are zero. |
| `summed_rapm` | Float64 | Sum of the unit members' individual xG-based RAPM ratings, which are per 60 minutes and combine offense and defense. Players without a rating count as 0. |
| `unit_value` | Float64 | Shrinkage-blended unit rating that weights summed_rapm by toi_minutes / (toi_minutes + K) and the team's mean summed_rapm by the remainder, so units with little ice time are pulled toward the team average. The table is sorted by this value, descending. |

**Example**

```python
import polars as pl
from sportsdataverse.nhl.nhl_unit_ratings import nhl_unit_ratings
pbp = pl.read_parquet("tests/fixtures/nhl_player_impact/pbp_sample.parquet")
shifts = pl.read_parquet("tests/fixtures/nhl_player_impact/shifts_sample.parquet")
units = nhl_unit_ratings(pbp, shifts, model_dir="tests/fixtures/nhl_player_impact/xg_models")
print(units.sort("unit_value", descending=True).head(10))
```

### nhl_xg {#nhl_xg}

`nhl_xg(pbp: 'pl.DataFrame', *, model_dir: 'str | Path | None' = None, league: 'str' = 'nhl', return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Score every unblocked shot in `pbp` with the published `nhl_xg_models` boosters.

Ports fastRhockey's `helper_nhl_calculate_xg` -- routes 5v5 shots (including missing strength) to the 5v5
booster and every other strength state to the special-teams booster, overrides
penalty shots with the constant `xg_model_ps`, then left-joins `xg` back onto
`pbp` by `(game_id, event_id)`. Attaches the danger/distance/angle expansion
(`add_shot_geometry`) after scoring.

**Historical calibration.** The 2026-11-13 release replaced the April
boosters after the producer corrected rink orientation and restricted the
5v5 fit to 5v5 shots. Replaying this scorer on the 17 completed seasons
from 2009-10 through 2025-26 reproduced the published shot probabilities.
Observed goals divided by summed xG on scored unblocked shots were 1.002
at 5v5 (1,431,744 shots) and 0.997 at other strengths (405,228 shots),
excluding shootouts and penalty shots. These are descriptive checks on
the historical corpus. See the
[producer holdout](https://github.com/sportsdataverse/fastRhockey-nhl-data/pull/27)
for independent evaluation.

Explicit local directories and offline caches can still contain the old
boosters, which inflated historical totals through 2023-24 by roughly
25-30% ([issue 444](https://github.com/sportsdataverse/sportsdataverse-py/issues/444)).
Use the default online cache to refresh from the release manifest. Recompute
saved aggregates from the corrected play-by-play if they used the old fit.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | a `load_nhl_pbp_full`-shaped frame. |
| `model_dir` | `str \| Path \| None` | `None` | booster directory; `None` downloads-and-caches on first use (see `ensure_xg_models`). Offline callers should pass the committed fixture dir. |
| `league` | `str` | `'nhl'` | `"nhl"` or `"pwhl"` -- selects the danger-zone geometry bands (the PWHL borrows the NHL boosters themselves; see `xg_booster_league`). |
| `return_as_pandas` | `bool` | `False` | return a pandas DataFrame instead of polars. |

**Returns**

`pbp` with `xg:Float64`, `distance_to_net:Float64`, `shot_angle:Float64`, `shot_danger:Utf8` appended (null/absent for non-shot rows). Empty input returns the input frame with a null `xg` column.

| col_name | type | description |
|---|---|---|
| `event_type` | String | Standardized event type code. |
| `event` | String | Event description label. |
| `secondary_type` | String | Secondary event type (e.g. shot type). |
| `event_team_abbr` | String | Abbreviation of the team credited with the event. |
| `event_team_type` | String | Whether the event team is home or away. |
| `description` | String | Full text description of the event. |
| `period` | Int64 | Period number. |
| `period_type` | String | Period type (REG/OT/SO). |
| `period_time` | String | Elapsed time in the period (MM:SS). |
| `period_seconds` | Int64 | Elapsed seconds in the period. |
| `period_seconds_remaining` | Int64 | Seconds remaining in the period. |
| `period_time_remaining` | String | Time remaining in the period (MM:SS). |
| `game_seconds` | Int64 | Elapsed seconds in the game. |
| `game_seconds_remaining` | Int64 | Seconds remaining in regulation. |
| `home_score` | Int64 | Home team final score. |
| `away_score` | Int64 | Away team final score. |
| `event_player_1_name` | String | Name of the primary event player. |
| `event_player_1_type` | String | Role of the primary event player. |
| `event_player_1_id` | Int64 | Player id of the primary event player. |
| `event_player_2_name` | String | Name of the secondary event player. |
| `event_player_2_type` | String | Role of the secondary event player. |
| `event_player_2_id` | Int64 | Player id of the secondary event player. |
| `event_player_3_name` | String | Name of the tertiary event player. |
| `event_player_3_type` | String | Role of the tertiary event player. |
| `event_player_3_id` | Int64 | Player ID of the tertiary event player. |
| `event_goalie_name` | String | Name of the goalie on the event. |
| `event_goalie_id` | Int64 | Player id of the goalie on the event. |
| `penalty_severity` | String | Severity of the penalty. |
| `penalty_minutes` | Int64 | Penalty minutes. |
| `strength_state` | String | Strength state (e.g. 5v5, 5v4). |
| `strength_code` | String | Strength state code (e.g., all, even, pp, pk). |
| `strength` | String | Strength label (Even, Power Play, Shorthanded). |
| `empty_net` | Boolean | Whether the net was empty. |
| `extra_attacker` | Boolean | Whether an extra attacker was on the ice. |
| `x` | Int64 | Raw x-coordinate of the event. |
| `y` | Int64 | Raw y-coordinate of the event. |
| `x_fixed` | Int64 | Normalized x coordinate (home shoots right). |
| `y_fixed` | Int64 | Normalized y coordinate (home shoots right). |
| `shot_distance` | Float64 | Distance of the shot from the net. |
| `shot_angle` | Float64 | Angle of the shot relative to the net. |
| `home_skaters` | Int64 | Number of home skaters on the ice. |
| `away_skaters` | Int64 | Number of away skaters on the ice. |
| `home_on_1` | String | Name of home skater 1 on the ice. |
| `home_on_2` | String | Name of home skater 2 on the ice. |
| `home_on_3` | String | Name of home skater 3 on the ice. |
| `home_on_4` | String | Name of home skater 4 on the ice. |
| `home_on_5` | String | Name of home skater 5 on the ice. |
| `home_on_6` | String | Name of home skater 6 on the ice. |
| `home_on_7` | String | Name of home skater 7 on the ice. |
| `away_on_1` | String | Name of away skater 1 on the ice. |
| `away_on_2` | String | Name of away skater 2 on the ice. |
| `away_on_3` | String | Name of away skater 3 on the ice. |
| `away_on_4` | String | Name of away skater 4 on the ice. |
| `away_on_5` | String | Name of away skater 5 on the ice. |
| `away_on_6` | String | Name of away skater 6 on the ice. |
| `away_on_7` | String | Name of away skater 7 on the ice. |
| `home_goalie` | String | Name of the home goalie on the ice. |
| `away_goalie` | String | Name of the away goalie on the ice. |
| `num_on` | Int64 | Number of players coming on (line change). |
| `players_on` | String | Names of players coming on. |
| `num_off` | Int64 | Number of players going off (line change). |
| `players_off` | String | Names of players going off. |
| `game_id` | Int64 | Unique game identifier. |
| `season` | String | Season year (echoed from arg). |
| `season_type` | String | Season type code (echoed from arg). |
| `home_abbr` | String | Home team abbreviation. |
| `away_abbr` | String | Away team abbreviation. |
| `event_idx` | Int64 | Sequential event index within the game. |
| `event_id` | Int64 | ESPN event id (echoed from arg). |
| `pptReplayUrl` | String | URL to the play replay, if available. |
| `away_goalie_in` | Int64 | Whether the away goalie is on the ice (1/0). |
| `home_goalie_in` | Int64 | Whether the home goalie is on the ice (1/0). |
| `reason` | String | Reason for the event (e.g. stoppage reason). |
| `secondaryReason` | String | Secondary reason for a stoppage. |
| `ids_on` | String | Player ids coming on. |
| `ids_off` | String | Player ids going off. |
| `home_on_1_id` | Int64 | Player id of home skater 1 on the ice. |
| `away_on_1_id` | Int64 | Player id of away skater 1 on the ice. |
| `home_on_2_id` | Int64 | Player id of home skater 2 on the ice. |
| `away_on_2_id` | Int64 | Player id of away skater 2 on the ice. |
| `home_on_3_id` | Int64 | Player id of home skater 3 on the ice. |
| `away_on_3_id` | Int64 | Player id of away skater 3 on the ice. |
| `home_on_4_id` | Int64 | Player id of home skater 4 on the ice. |
| `away_on_4_id` | Int64 | Player id of away skater 4 on the ice. |
| `home_on_5_id` | Int64 | Player id of home skater 5 on the ice. |
| `away_on_5_id` | Int64 | Player id of away skater 5 on the ice. |
| `home_on_6_id` | Int64 | Player id of home skater 6 on the ice. |
| `away_on_6_id` | Int64 | Player id of away skater 6 on the ice. |
| `home_on_7_id` | Int64 | Player id of home skater 7 on the ice. |
| `away_on_7_id` | Int64 | Player id of away skater 7 on the ice. |
| `home_goalie_id` | Int64 | Player ID of the home goalie on the ice. |
| `away_goalie_id` | Int64 | Player ID of the away goalie on the ice. |
| `game_date` | String | Game date. |
| `xg` | Float64 | Expected goals value for the shot event. |
| `distance_to_net` | Float64 | Distance in feet from the event location (x_fixed, y) to the center of the nearer goal, using the league's goal-line x coordinate. Computed for every row that has coordinates, not only shots; null when x_fixed or y is missing. |
| `shot_danger` | String | Danger-zone label for the shot, assigned from league-specific rink geometry bands based on shot location; null for non-shot rows. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | A shot frame lacks a required booster feature such as `shot_distance` or `shot_angle`. Supply the producer geometry before scoring. For HockeyTech play-by-play use `pwhl_shot_xg`. |

**Example**

```python
import polars as pl
from sportsdataverse.nhl.nhl_xg import nhl_xg
pbp = pl.read_parquet("tests/fixtures/nhl_player_impact/pbp_sample.parquet")
scored = nhl_xg(pbp, model_dir="tests/fixtures/nhl_player_impact/xg_models")
print(scored.filter(pl.col("xg").is_not_null()).height)

# Pandas round-trip

scored_pd = nhl_xg(pbp, return_as_pandas=True)
```

### prepare_xg_features {#prepare_xg_features}

`prepare_xg_features(pbp: 'pl.DataFrame') -> 'pl.DataFrame'`

Port of `helper_nhl_prepare_xg_data` -- one row per unblocked shot, model features.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | a `load_nhl_pbp_full`-shaped frame (`x`, `x_fixed`, `strength_state`, `home_skaters`/`away_skaters`, `game_seconds`, `event_id`, `secondary_type`, `event_team_abbr`, `home_abbr`/`away_abbr`, `season`, `empty_net` -- see `load_nhl_pbp_full`'s returns table). |

**Returns**

one row per unblocked shot (`SHOT`/`MISSED_SHOT`/`GOAL`) carrying every era one-hot, shot-type one-hot, last-event one-hot, and the derived `rebound`/`rush`/`cross_ice_event`/`total_skaters_on`/ `event_team_advantage`/`empty_net` columns the boosters expect. Empty/ malformed input returns a zero-row frame (never raises).

| col_name | type | description |
|---|---|---|
| `event_type` | String | Standardized event type code. |
| `event` | String | Event description label. |
| `secondary_type` | String | Secondary event type (e.g. shot type). |
| `event_team_abbr` | String | Abbreviation of the team credited with the event. |
| `event_team_type` | String | Whether the event team is home or away. |
| `description` | String | Full text description of the event. |
| `period` | Int64 | Period number. |
| `period_type` | String | Period type (REG/OT/SO). |
| `period_time` | String | Elapsed time in the period (MM:SS). |
| `period_seconds` | Int64 | Elapsed seconds in the period. |
| `period_seconds_remaining` | Int64 | Seconds remaining in the period. |
| `period_time_remaining` | String | Time remaining in the period (MM:SS). |
| `game_seconds` | Int64 | Elapsed seconds in the game. |
| `game_seconds_remaining` | Int64 | Seconds remaining in regulation. |
| `home_score` | Int64 | Home team final score. |
| `away_score` | Int64 | Away team final score. |
| `event_player_1_name` | String | Name of the primary event player. |
| `event_player_1_type` | String | Role of the primary event player. |
| `event_player_1_id` | Int64 | Player id of the primary event player. |
| `event_player_2_name` | String | Name of the secondary event player. |
| `event_player_2_type` | String | Role of the secondary event player. |
| `event_player_2_id` | Int64 | Player id of the secondary event player. |
| `event_player_3_name` | String | Name of the tertiary event player. |
| `event_player_3_type` | String | Role of the tertiary event player. |
| `event_player_3_id` | Int64 | Player ID of the tertiary event player. |
| `event_goalie_name` | String | Name of the goalie on the event. |
| `event_goalie_id` | Int64 | Player id of the goalie on the event. |
| `penalty_severity` | String | Severity of the penalty. |
| `penalty_minutes` | Int64 | Penalty minutes. |
| `strength_state` | String | Strength state (e.g. 5v5, 5v4). |
| `strength_code` | String | Strength state code (e.g., all, even, pp, pk). |
| `strength` | String | Strength label (Even, Power Play, Shorthanded). |
| `empty_net` | Int64 | Whether the net was empty. |
| `extra_attacker` | Boolean | Whether an extra attacker was on the ice. |
| `x` | Int64 | Raw x-coordinate of the event. |
| `y` | Int64 | Raw y-coordinate of the event. |
| `x_fixed` | Int64 | Normalized x coordinate (home shoots right). |
| `y_fixed` | Int64 | Normalized y coordinate (home shoots right). |
| `shot_distance` | Float64 | Distance of the shot from the net. |
| `shot_angle` | Float64 | Angle of the shot relative to the net. |
| `home_skaters` | Int64 | Number of home skaters on the ice. |
| `away_skaters` | Int64 | Number of away skaters on the ice. |
| `home_on_1` | String | Name of home skater 1 on the ice. |
| `home_on_2` | String | Name of home skater 2 on the ice. |
| `home_on_3` | String | Name of home skater 3 on the ice. |
| `home_on_4` | String | Name of home skater 4 on the ice. |
| `home_on_5` | String | Name of home skater 5 on the ice. |
| `home_on_6` | String | Name of home skater 6 on the ice. |
| `home_on_7` | String | Name of home skater 7 on the ice. |
| `away_on_1` | String | Name of away skater 1 on the ice. |
| `away_on_2` | String | Name of away skater 2 on the ice. |
| `away_on_3` | String | Name of away skater 3 on the ice. |
| `away_on_4` | String | Name of away skater 4 on the ice. |
| `away_on_5` | String | Name of away skater 5 on the ice. |
| `away_on_6` | String | Name of away skater 6 on the ice. |
| `away_on_7` | String | Name of away skater 7 on the ice. |
| `home_goalie` | String | Name of the home goalie on the ice. |
| `away_goalie` | String | Name of the away goalie on the ice. |
| `num_on` | Int64 | Number of players coming on (line change). |
| `players_on` | String | Names of players coming on. |
| `num_off` | Int64 | Number of players going off (line change). |
| `players_off` | String | Names of players going off. |
| `game_id` | Int64 | Unique game identifier. |
| `season` | String | Season year (echoed from arg). |
| `season_type` | String | Season type code (echoed from arg). |
| `home_abbr` | String | Home team abbreviation. |
| `away_abbr` | String | Away team abbreviation. |
| `event_idx` | Int64 | Sequential event index within the game. |
| `event_id` | Int64 | ESPN event id (echoed from arg). |
| `pptReplayUrl` | String | URL to the play replay, if available. |
| `away_goalie_in` | Int64 | Whether the away goalie is on the ice (1/0). |
| `home_goalie_in` | Int64 | Whether the home goalie is on the ice (1/0). |
| `reason` | String | Reason for the event (e.g. stoppage reason). |
| `secondaryReason` | String | Secondary reason for a stoppage. |
| `ids_on` | String | Player ids coming on. |
| `ids_off` | String | Player ids going off. |
| `home_on_1_id` | Int64 | Player id of home skater 1 on the ice. |
| `away_on_1_id` | Int64 | Player id of away skater 1 on the ice. |
| `home_on_2_id` | Int64 | Player id of home skater 2 on the ice. |
| `away_on_2_id` | Int64 | Player id of away skater 2 on the ice. |
| `home_on_3_id` | Int64 | Player id of home skater 3 on the ice. |
| `away_on_3_id` | Int64 | Player id of away skater 3 on the ice. |
| `home_on_4_id` | Int64 | Player id of home skater 4 on the ice. |
| `away_on_4_id` | Int64 | Player id of away skater 4 on the ice. |
| `home_on_5_id` | Int64 | Player id of home skater 5 on the ice. |
| `away_on_5_id` | Int64 | Player id of away skater 5 on the ice. |
| `home_on_6_id` | Int64 | Player id of home skater 6 on the ice. |
| `away_on_6_id` | Int64 | Player id of away skater 6 on the ice. |
| `home_on_7_id` | Int64 | Player id of home skater 7 on the ice. |
| `away_on_7_id` | Int64 | Player id of away skater 7 on the ice. |
| `home_goalie_id` | Int64 | Player ID of the home goalie on the ice. |
| `away_goalie_id` | Int64 | Player ID of the away goalie on the ice. |
| `xg` | Float64 | Expected goals value for the shot event. |
| `game_date` | String | Game date. |
| `event_zone` | String | Zone of the event relative to the event team: "NZ" when raw x is between -25 and 25, otherwise "OZ" or "DZ" from x_fixed and whether the event team is home or away. Null when none of these rules applies. |
| `last_event_type` | String | Event type of the preceding event in the same game and period (e.g., "SHOT"). Shootout, penalty-shot and line-change events are excluded before the lag is taken. |
| `last_event_team` | String | Team abbreviation of the preceding event in the same game and period, after shootout, penalty-shot and line-change events are dropped. |
| `time_since_last` | Int64 | Seconds of game time elapsed since the preceding event in the same game and period (game_seconds minus the previous row's game_seconds). |
| `last_x` | Int64 | Raw x coordinate of the preceding event in the same game and period. |
| `last_y` | Int64 | Raw y coordinate of the preceding event in the same game and period. |
| `last_event_zone` | String | Zone ("OZ", "NZ" or "DZ") of the preceding event in the same game and period, computed relative to that event's own team. |
| `distance_from_last` | Float64 | Straight-line distance between this shot's raw x/y and the preceding event's x/y, in rink coordinate units, rounded to one decimal. |
| `era_2011_2013` | Int64 | One-hot era flag: 1 when the season is 2010-11, 2011-12 or 2012-13, otherwise 0. |
| `era_2014_2018` | Int64 | One-hot era flag: 1 when the season is one of 2013-14 through 2017-18, otherwise 0. |
| `era_2019_2021` | Int64 | One-hot era flag: 1 when the season is 2018-19, 2019-20 or 2020-21, otherwise 0. |
| `era_2022_2024` | Int64 | One-hot era flag: 1 when the season is 2021-22, 2022-23 or 2023-24, otherwise 0. |
| `era_2025_on` | Int64 | One-hot era flag: 1 when the season comes after 2023-24 (2024-25 onward), otherwise 0. |
| `total_skaters_on` | Int64 | Total skaters on the ice at the time of the shot: the event team's skater count plus the opponent's. |
| `event_team_advantage` | Int64 | Skater differential from the shooting team's view: its skater count minus the opponent's. Positive values mean a man advantage. |
| `rebound` | Int64 | 1 when the preceding event was a SHOT, MISSED_SHOT or GOAL no more than 2 seconds earlier, otherwise 0. |
| `rush` | Int64 | 1 when the preceding event was in the neutral or defensive zone (relative to its own team) no more than 4 seconds earlier, otherwise 0. |
| `cross_ice_event` | Int64 | 1 when the preceding event was in the offensive zone, occurred no more than 2 seconds earlier, and the y coordinate switched sides across the middle (from above 3 to below -3, or the reverse), otherwise 0. |
| `wrist_shot` | Int64 | 1 when the shot was a wrist shot, 0 for any other recorded shot type. |
| `snap_shot` | Int64 | 1 when the shot was a snap shot, 0 for any other recorded shot type. |
| `slap_shot` | Int64 | 1 when the shot was a slap shot, 0 for any other recorded shot type. |
| `backhand` | Int64 | 1 when the shot was a backhand, 0 for any other recorded shot type. |
| `wrap_around` | Int64 | 1 when the shot was a wrap-around, 0 for any other recorded shot type. |
| `tip_in` | Int64 | 1 when the shot was a tip-in, 0 for any other recorded shot type. |
| `deflected` | Int64 | 1 when the shot type was recorded as deflected, 0 for any other recorded shot type. |
| `poke` | Int64 | 1 when the shot type was recorded as a poke, 0 for any other recorded shot type. |
| `batted` | Int64 | 1 when the shot type was recorded as batted, 0 for any other recorded shot type. |
| `between_legs` | Int64 | 1 when the shot type was recorded as between the legs, 0 for any other recorded shot type. |
| `cradle` | Int64 | 1 when the shot type was recorded as a cradle, 0 for any other recorded shot type. |
| `last_faceoff` | Int64 | 1 when the event immediately before the shot in the same period was a faceoff, otherwise 0. |
| `last_giveaway` | Int64 | 1 when the event immediately before the shot in the same period was a giveaway, otherwise 0. |
| `last_takeaway` | Int64 | 1 when the event immediately before the shot in the same period was a takeaway, otherwise 0. |
| `last_blocked_shot` | Int64 | 1 when the event immediately before the shot in the same period was a blocked shot, otherwise 0. |
| `last_hit` | Int64 | 1 when the event immediately before the shot in the same period was a hit, otherwise 0. |
| `last_missed_shot` | Int64 | 1 when the event immediately before the shot in the same period was a missed shot, otherwise 0. |
| `last_shot` | Int64 | 1 when the event immediately before the shot in the same period had type `SHOT`, otherwise 0, with missed shots, blocked shots and goals flagged separately. |
| `last_stop` | Int64 | 1 when the event immediately before the shot in the same period was a stoppage in play, otherwise 0. |
| `last_penalty` | Int64 | 1 when the event immediately before the shot in the same period was a penalty, otherwise 0. |
| `last_goal` | Int64 | 1 when the event immediately before the shot in the same game and period was a goal, otherwise 0. |

**Example**

```python
import polars as pl
from sportsdataverse.nhl.nhl_xg import prepare_xg_features
pbp = pl.read_parquet("tests/fixtures/nhl_player_impact/pbp_sample.parquet")
feat = prepare_xg_features(pbp)
print(feat.shape)
```
