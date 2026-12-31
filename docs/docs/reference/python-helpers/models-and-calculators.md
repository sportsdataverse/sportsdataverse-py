---
title: "Package — additional Python functions — Models and calculators"
sidebar_label: "Models and calculators"
sidebar_position: 14
description: "Package — additional Python functions — Models and calculators — function reference in sdv-py, the SportsDataverse Python package."
---
# Package — additional Python functions — Models and calculators

### cricket_expected_runs {#cricket_expected_runs}

`cricket_expected_runs(state_wp: 'pl.DataFrame', *, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Expected remaining runs + run rate from a win-probability-scored state frame.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `state_wp` | `DataFrame` |  | Output of `~sportsdataverse.cricket.cricket_win_prob.cricket_win_probability` (must carry `proj_final`, `runs`, `overs_left`). |
| `return_as_pandas` | `bool` | `False` | When True, return a `pandas.DataFrame`. |

**Returns**

The input rows plus `exp_runs_remaining:Float64` (`proj_final - runs`, floored at 0) and `exp_run_rate:Float64` (per remaining over; null when no overs remain). A zero-row input returns the schema with both columns appended (all null).

| col_name | type | description |
|---|---|---|
| `event_id` | String | Identifier of the match that the innings state belongs to. |
| `innings_number` | Int64 | Number of the innings within the match, with 1 for the first innings and 2 for the second. |
| `batting_team_id` | String | Identifier of the team batting in the innings. |
| `runs` | Int64 | Runs the batting team has scored so far in the innings. |
| `wickets` | Int64 | Wickets the batting team has lost so far in the innings. |
| `balls_bowled` | Int64 | Balls bowled so far in the innings. |
| `balls_total` | Int64 | Total balls available to the innings (e.g., 120 for a T20). |
| `target` | Int64 | Chase target in runs for the team batting in the 2nd innings, used there as the benchmark for win probability. |
| `fmt` | String | Lower-case match format slug, "t20" or "odi"; Test cricket is not supported and raises an error. |
| `overs_left` | Int64 | Overs remaining in the innings, used as the divisor for `exp_run_rate`. |
| `wickets_left` | Int64 | Wickets the batting team still has in hand in the innings. |
| `resources_left` | Float64 | Batting resources remaining in the innings, based on the match format, overs left and wickets left. |
| `proj_final` | Float64 | Projected final run total for the innings. |
| `win_prob_raw` | Float64 | Batting team's win probability before calibration, from 0 to 1, based on the projected total against the chase target or par score. |
| `win_prob` | Float64 | Batting team's calibrated win probability, from 0 to 1, adjusted from `win_prob_raw` to match empirical win rates. |
| `exp_runs_remaining` | Float64 | Expected runs still to come in the innings, computed as the projected final total minus current runs and floored at 0. |
| `exp_run_rate` | Float64 | Expected runs per remaining over, i.e. expected runs remaining divided by overs left; null when no overs remain. |

**Example**

```python
import polars as pl
from sportsdataverse.cricket.cricket_win_prob import cricket_win_probability
from sportsdataverse.cricket.cricket_wpa import cricket_expected_runs
scored = cricket_win_probability(state)
er = cricket_expected_runs(scored)
er.select("exp_runs_remaining", "exp_run_rate").head()
```

### cricket_match_state {#cricket_match_state}

`cricket_match_state(summary: 'dict', *, fmt: 'str', return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Extract over-level match state from an ESPN cricket summary/scoreboard payload.

One row per innings with a parseable competitor score string. The batting
side that carries a `target` in its score is the second innings (chasing);
the other is the first innings (setting). `match_date` is the competition's
`date` (null when the payload has none); `cricket_win_probability`
selects the ODI fielding-restriction regime from it.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `summary` | `dict` |  | Raw ESPN cricket `summary` or `scoreboard` payload (dict). |
| `fmt` | `str` |  | Format slug (`"t20"` / `"odi"`); validated via `~sportsdataverse.cricket.cricket_model_constants.get_format`. |
| `return_as_pandas` | `bool` | `False` | When True, return a `pandas.DataFrame`. |

**Returns**

A `polars.DataFrame` (or pandas) with the documented state schema; a zero-row frame when the payload is empty/malformed.

| col_name | type | description |
|---|---|---|
| `event_id` | String | ESPN event identifier of the match, stored as a string; taken from the competition id, falling back to the payload or header id. |
| `innings_number` | Int64 | Innings index: 2 when the side's score string carries a target (the chasing side), otherwise 1 (the side setting the total). |
| `batting_team_id` | String | ESPN team identifier of the side batting in this innings, stored as a string. |
| `runs` | Int64 | Runs scored by the batting side in this innings, parsed from the competitor's score string (e.g., 161 in "161/5 (18/20 ov, target 156)"). |
| `wickets` | Int64 | Wickets lost by the batting side, parsed from the score string; 0 when the string shows no wicket count. |
| `balls_bowled` | Int64 | Legal balls bowled so far in the innings, computed as completed overs times six plus the balls of any partial over (e.g., 18 overs -> 108). |
| `balls_total` | Int64 | Ball allocation for the innings: the over limit shown in the score string times six, so a DLS-reduced innings keeps its revised allocation. Falls back to the format default (e.g., 120 for T20, 300 for ODI) when the string shows no limit. |
| `target` | Int64 | Runs target the chasing side must reach, parsed from the score string; null for the first innings. |
| `fmt` | String | Canonical format slug the state was built for, "t20" or "odi" (Test is not supported). |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `fmt` is `"test"` (Test deferred) or unknown. |

**Example**

```python
from sportsdataverse.cricket import espn_cricket_summary
from sportsdataverse.cricket.cricket_win_prob import cricket_match_state
summary = espn_cricket_summary(league="8048", event_id=1535465, return_parsed=False)
state = cricket_match_state(summary, fmt="t20")
print(state.shape)
```

### cricket_win_probability {#cricket_win_probability}

`cricket_win_probability(state: 'pl.DataFrame', *, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

In-play win probability for the batting/chasing team from match state.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `state` | `DataFrame` |  | Over-level match state carrying the documented state schema (`event_id, innings_number, batting_team_id, runs, wickets, balls_bowled, balls_total, target, fmt, match_date`) — e.g. the output of `cricket_match_state`. `match_date` (Date, or a parseable string) selects the ODI regime; absent or null means the pooled surface. |
| `return_as_pandas` | `bool` | `False` | When True, return a `pandas.DataFrame`. |

**Returns**

The input rows plus `regime:Utf8` (the match's regime id, `~sportsdataverse.cricket.cricket_model_constants.cricket_regime`), `overs_left:Int64`, `wickets_left:Int64`, `resources_left:Float64`, `proj_final:Float64`, `win_prob_raw:Float64` (parametric core) and `win_prob:Float64` (calibrated, the shipped estimate). A zero-row input returns the schema with these columns appended (all null).

| col_name | type | description |
|---|---|---|
| `event_id` | String | Match identifier carried through from the input state, shared by every over-level row of the same match. |
| `innings_number` | Int64 | Innings the state belongs to; innings 2 with a non-null target is treated as the chase, any other innings as setting a total. |
| `batting_team_id` | String | Identifier of the team batting in this state, the team whose win probability is estimated. |
| `runs` | Int64 | Runs the batting team has scored so far in the innings at this state. |
| `wickets` | Int64 | Wickets the batting team has lost so far in the innings, from 0 to 10. |
| `balls_bowled` | Int64 | Legal balls bowled so far in the innings at this state. |
| `balls_total` | Int64 | Total balls available to the innings (e.g., 120 for a T20). |
| `target` | Int64 | Runs the chasing team needs to win, carried through from the input state. Null when no target applies, such as the first innings, and those rows are scored against the format's par score. |
| `fmt` | String | Lower-case match format slug, "t20" or "odi"; Test cricket is not supported and raises an error. |
| `overs_left` | Int64 | Whole overs remaining in the innings, computed as (balls_total - balls_bowled) integer-divided by 6. |
| `wickets_left` | Int64 | Wickets in hand for the batting team, computed as 10 minus wickets. |
| `resources_left` | Float64 | Share of batting resources remaining, looked up from the bundled resource surface by format, regime, overs left and wickets left; 0.0 when no surface cell matches. |
| `proj_final` | Float64 | Projected final innings total in runs, computed as runs plus resources_left times the format's par score. |
| `win_prob_raw` | Float64 | Uncalibrated parametric win probability (0–1) for the batting team. It is the normal CDF of the projected total's margin over the target (chase) or par score, divided by the phase's sigma, and is pinned to 1.0 or 0.0 once a chase has been won or lost. |
| `win_prob` | Float64 | Calibrated win probability (0–1) for the batting team, the shipped estimate. It is win_prob_raw passed through isotonic recalibration per format and phase, and is pinned to 1.0 or 0.0 once a chase has been won or lost. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If a row's `fmt` is `"test"` (deferred) or unknown. |

**Example**

```python
import polars as pl
from sportsdataverse.cricket.cricket_win_prob import cricket_win_probability
st = pl.DataFrame([{ "event_id": "M1", "innings_number": 2,
    "batting_team_id": "A", "runs": 120, "wickets": 3,
    "balls_bowled": 90, "balls_total": 120, "target": 160, "fmt": "t20"}])
cricket_win_probability(st).select("win_prob").item()
```

### cricket_wpa {#cricket_wpa}

`cricket_wpa(state_wp: 'pl.DataFrame', *, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Batting/bowling win-probability added per over/wicket transition.

`wpa_batting` is the change in the batting team's win probability since the
previous state within the same innings; `wpa_bowling` is its negation (the
bowling side gains exactly what the batting side loses). The lead is taken
`.over(["event_id", "innings_number"])` so no change leaks across matches or
innings, and the first state of each innings has `wpa_batting = 0`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `state_wp` | `DataFrame` |  | Output of `~sportsdataverse.cricket.cricket_win_prob.cricket_win_probability` (must carry `event_id`, `innings_number`, `balls_bowled`, `win_prob`). |
| `return_as_pandas` | `bool` | `False` | When True, return a `pandas.DataFrame`. |

**Returns**

The input rows (sorted by `event_id, innings_number, balls_bowled`) plus `win_prob_before:Float64`, `wpa_batting:Float64` and `wpa_bowling:Float64`. A zero-row input returns the schema with those columns appended (all null).

| col_name | type | description |
|---|---|---|
| `event_id` | String | Match identifier. Together with innings_number it groups the states, so win-probability changes never carry across matches. |
| `innings_number` | Int64 | Innings number within the match. Win-probability changes are computed separately for each innings. |
| `batting_team_id` | String | Identifier of the team batting in this innings. |
| `runs` | Int64 | Runs the batting team has scored in the innings as of this state. |
| `wickets` | Int64 | Wickets the batting team has lost in the innings as of this state. |
| `balls_bowled` | Int64 | Balls bowled in the innings as of this state. Rows are ordered by this value within each match and innings. |
| `balls_total` | Int64 | Total balls available to the innings (e.g., 120 for a T20). |
| `target` | Int64 | Runs target for the team chasing in the second innings, used as the benchmark for its win probability. |
| `fmt` | String | Lower-case match format slug, "t20" or "odi"; Test cricket is not supported and raises an error. |
| `overs_left` | Int64 | Whole overs remaining in the innings as of this state, rounded down. |
| `wickets_left` | Int64 | Wickets the batting side still has in hand at this state. |
| `resources_left` | Float64 | Share of batting resources remaining, looked up from the bundled resource surface by format, regime, overs left and wickets left; 0.0 when no surface cell matches. |
| `proj_final` | Float64 | Projected final run total for the batting team's innings as of this state. |
| `win_prob_raw` | Float64 | Batting team's win probability before calibration, from 0 to 1, based on how the projected final total compares with the chase target or first-innings par score. |
| `win_prob` | Float64 | Batting team's win probability at this state, from 0 to 1, after calibrating `win_prob_raw` to match empirical win rates. |
| `win_prob_before` | Float64 | Batting team's win probability at the previous state in the same match and innings. Null for the first state of each innings. |
| `wpa_batting` | Float64 | Win probability added for the batting team: change in win_prob since the previous state in the same innings. It is 0 for the first state of each innings. |
| `wpa_bowling` | Float64 | Win probability added for the bowling team. It is the negation of wpa_batting, so the bowling side gains exactly what the batting side loses. |

**Example**

```python
from sportsdataverse.cricket.cricket_win_prob import cricket_win_probability
from sportsdataverse.cricket.cricket_wpa import cricket_wpa
wpa = cricket_wpa(cricket_win_probability(state))
wpa.select("wpa_batting", "wpa_bowling").head()
```

### deserved_wins {#deserved_wins}

`deserved_wins(games: 'pl.DataFrame') -> 'pl.DataFrame'`

Season deserved wins and luck per team from `paper_index_games` rows.

With `p_i` the team's `paper_share` in game `i` of the season and `W` its
real wins: `deserved_wins = sum(p_i)`, `luck_wins = W - deserved_wins` and
`luck_z = luck_wins / sqrt(sum(p_i * (1 - p_i)))`. Under the model a season's
wins are a sum of independent Bernoulli(`p_i`) draws, so `luck_z` is luck in
standard deviations; it is null when that variance is 0 (every share exactly 0
or 1). `deserved_wins_sd = sqrt(sum(p_i * (1 - p_i)))` is that standard
deviation itself, so `deserved_wins +- 2 * deserved_wins_sd` is the range the
model expects the team's wins to fall in by chance: roughly 95% if the games are
independent and the normal approximation holds (enough games, shares away from 0
and 1; eight games at p = 0.98 fall short of it). In practice `luck_z`'s spread
runs 1.03-1.11 for college (a little under 95%) and 0.85-1.28 for the NFL (either
side), below. The band is centered on `deserved_wins`, so it carries the
home-field bias below too, and it covers game-to-game randomness only, not
uncertainty in the fitted weights.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `games` | `DataFrame` |  | `paper_index_games` output (needs `season`, `team_id`, `won`, `paper_share`), any number of seasons of ONE league: ESPN team ids overlap across leagues (2 is Auburn in college and Buffalo in the NFL). |

**Returns**

one row per `(season, team_id)`, sorted by them: `games`, `wins`, `deserved_wins`, `luck_wins`, `luck_z`, `deserved_wins_sd` (`DESERVED_WINS_SCHEMA`; `team_id` keeps its dtype). An empty frame with the same columns when `games` is empty. Read with care: * `games` / `wins` count only the games `paper_index_games` scored, so they can differ from the official record: ties and snap-floor games are out (NFL ties: 1 in 2021, 2 in 2022), postseason games are in. * Luck includes home field: the share has no intercept, and home teams beat their shares in every 2022-2025 season (+0.013 to +0.047 wins per home game; fit holdouts: college 1,204 home wins vs 1,171 deserved, NFL 628 vs 596). A team's `luck_wins` is biased by about that rate x (home - away games), and the nominal home side at a neutral site gets it too. * Small samples: college FCS opponents appear with 1-2 games; filter on a minimum `games` before ranking. Over 2022-2025 the spread of `luck_z` for teams with 8+ games was 1.03-1.11 (college) and 0.85-1.28 (NFL).

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season of the games rolled up, as the pbp keys it (CFB and NFL starting year). |
| `team_id` | Int64 | Team id as paper_index_games carries it (the released pbp's pos_team_id dtype, ESPN team id). |
| `games` | Int64 | Games the team played that season that paper_index_games scored (completed, not tied, both sides at least 20 scrimmage snaps; NFL Pro Bowl excluded). |
| `wins` | Int64 | Games the team won among those scored games. |
| `deserved_wins` | Float64 | Sum of the team's paper_share over the season: the wins the Paper Index says its play earned. |
| `luck_wins` | Float64 | wins minus deserved_wins; positive means the team won more games than its play deserved. |
| `luck_z` | Float64 | luck_wins / sqrt(sum(p * (1 - p))) over the team's game shares p: luck in standard deviations of a sum of independent Bernoulli(p) wins; null when that variance is 0. |
| `deserved_wins_sd` | Float64 | sqrt(sum(p * (1 - p))) over the team's game shares p, the luck_z denominator: the spread of wins the model expects from game-to-game chance alone (not from uncertainty in the fitted weights); 0 when every share is 0 or 1. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | `games` is missing a needed column. |

**Example**

```python
from sportsdataverse.cfb import load_cfb_pbp
from sportsdataverse.analytics.paper_index import PBP_COLUMNS, deserved_wins, paper_index_games

luck = deserved_wins(paper_index_games(load_cfb_pbp(2024).select(PBP_COLUMNS), "cfb"))
luck.sort("luck_z", descending=True).head(10)  # the season's luckiest teams
```

### paper_index_game {#paper_index_game}

`paper_index_game(pbp: 'pl.DataFrame', home_id: 'int | str', away_id: 'int | str', league: 'str') -> 'dict[str, Any] | None'`

Paper Index of one game: each side's deserved-win share and the eight margins.

The served path, as Game on Paper's `paper_index.compute`: no snap floor and
no tie rule, just the model applied to the plays given.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | one game's released `espn_{cfb,nfl}_pbp` plays: `game_play_number` and the `PBP_COLUMNS` from `pos_team_id` on (`fg_made` only for the NFL; `game_id` optional). |
| `home_id` | `int \| str` |  | the home team's id as `pos_team_id` carries it (int or str). |
| `away_id` | `int \| str` |  | the away team's id. |
| `league` | `str` |  | `"cfb"` or `"nfl"` -- picks the fitted weights, the field-position curve and the field-goal rule. |

**Returns**

dict | None: `{"home_share": float, "away_share": float, "margins": {name: float}}` with the eight `MARGINS` from the home side (home minus away; havoc and turnovers signed so positive favors home). `away_share` is `1 - home_share`. None when either side has no usable inputs (no scrimmage snap, no drive id, or no successful play).

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | Unknown `league`, missing columns, plays from more than one game, or `home_id` and `away_id` naming the same team. |
| `TypeError` | `pos_team_id` is float. |

**Example**

```python
import polars as pl
from sportsdataverse.cfb import load_cfb_pbp
from sportsdataverse.analytics.paper_index import paper_index_game

pbp = load_cfb_pbp(2024).filter(pl.col("game_id") == 401628337)
out = paper_index_game(pbp, 2, 25, "cfb")  # Auburn (home) vs California
out["home_share"], out["margins"]["success"]
```

### paper_index_games {#paper_index_games}

`paper_index_games(pbp: 'pl.DataFrame', league: 'str') -> 'pl.DataFrame'`

Paper Index of every completed game in a pbp frame, one row per team per game.

A game counts when it passes the trainer's filters (fit_paper_index.py
`season_game_rows`): it has a winner (ties dropped), both sides ran at least
`MIN_PLAYS_PER_TEAM` scrimmage snaps, and (NFL) both teams are franchises
(the Pro Bowl dropped). The port adds two checks of its own: the game's last
play is marked completed (`status_type_completed`), and both sides' eight
inputs are computable and finite (where the trainer required a finite mean EPA).
The home/away ids are the last play's (by `game_play_number`). So is the score,
unless the game has `FINAL_SCORE_COLUMNS` values. The last complete final
pair then decides the winner, as a feed can stop before the last score. Games
with only partial finals are skipped. If both finals are absent throughout,
the last play's running scores decide together.
On the NFL seasons the fit read, this selects exactly the fit's games.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | released `espn_{cfb,nfl}_pbp` plays, any number of games and seasons; project to `PBP_COLUMNS` first, plus `FINAL_SCORE_COLUMNS` for college (`load_cfb_pbp(s).select(*PBP_COLUMNS, *FINAL_SCORE_COLUMNS)`). |
| `league` | `str` |  | `"cfb"` or `"nfl"`. |

**Returns**

keyed by `(game_id, team_id)`, sorted by them; `game_id` and `team_id` keep the pbp's `game_id` / `pos_team_id` dtype (never through float), the rest is `GAMES_SCHEMA`: * `season`, `season_type` (ESPN `seasonType`: 2 regular, 3 post), `week`. * `won`: the team outscored its opponent. * `paper_share`: the team's deserved-win probability; `opp_share` the opponent's (they sum to 1). * eight `{margin}_margin` columns, team minus opponent, positive favors the team. An empty frame with the same columns when no game qualifies.

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | ESPN game id, typed as the released pbp's game_id (Int64 in espn_cfb_pbp and espn_nfl_pbp). |
| `team_id` | Int64 | ESPN id of the team the row describes, typed as the released pbp's pos_team_id (Int64 in espn_cfb_pbp and espn_nfl_pbp). |
| `season` | Int64 | Season of the game, as the pbp keys it (CFB and NFL starting year). |
| `season_type` | Int64 | ESPN season type of the game (seasonType): 2 regular season, 3 postseason. |
| `week` | Int64 | ESPN week number of the game within its season type. |
| `won` | Boolean | Whether the team outscored its opponent (final score from the game's last play). |
| `paper_share` | Float64 | The team's Paper Index share in [0, 1]: its deserved-win probability from the eight margins through the league's fitted intercept-free logistic. |
| `opp_share` | Float64 | The opponent's Paper Index share; paper_share + opp_share = 1. |
| `success_margin` | Float64 | Team EPA success rate minus the opponent's, over scrimmage snaps. |
| `explosive_margin` | Float64 | Team explosive-play rate (EPA_explosive) minus the opponent's, over scrimmage snaps. |
| `explosive_epa_margin` | Float64 | Team explosiveness (mean EPA per successful snap) minus the opponent's. |
| `opp_conversion_margin` | Float64 | Team scoring-opportunity conversion (share of opportunity drives that scored; 0.5 with no opportunities) minus the opponent's. |
| `pts_per_opp_margin` | Float64 | Team points per scoring opportunity minus the opponent's (NFL counts made field goals; no opportunities takes the league's train-season average). |
| `field_position_margin` | Float64 | Expected points of the team's average drive start on the league's bundled EP-by-yardline curve minus the opponent's. |
| `havoc_margin` | Float64 | Havoc rate the team's defense created (havoc allowed on opponent snaps) minus the havoc rate its offense allowed. |
| `turnovers_margin` | Float64 | Turnovers the opponent's offense committed minus the team's. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | Unknown `league` or missing columns. |
| `TypeError` | A float id column, or `homeTeamId` / `awayTeamId` typed unlike `pos_team_id` (the join would silently miss). |

**Example**

```python
import polars as pl
from sportsdataverse.analytics.paper_index import PBP_COLUMNS, paper_index_games

url = (
    "https://github.com/sportsdataverse/sportsdataverse-data/releases/download/"
    "espn_nfl_pbp/play_by_play_2024.parquet"
)
games = paper_index_games(pl.read_parquet(url, columns=list(PBP_COLUMNS), use_pyarrow=True), "nfl")

# Pipeline next step (one line)

games.filter(~pl.col("won") & (pl.col("paper_share") > 0.8))  # deserved to win, lost
```

### wch_ratings {#wch_ratings}

`wch_ratings(dates: 'list[str]', *, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

WCH opponent-adjusted goal-margin ratings over a set of scoreboard dates.

See the module docstring's coverage caveat -- ESPN's WCH scoreboard
coverage observed during this port was tournament-only.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `dates` | `list[str]` |  | `YYYYMMDD` date strings to fetch. |
| `return_as_pandas` | `bool` | `False` | Return pandas instead of polars. |

**Returns**

One row per team: `team_id, adj_off, adj_def, adj_net, raw_off, raw_def, games`.

| col_name | type | description |
|---|---|---|
| `team_id` | String | ESPN team identifier taken from the scoreboard events, one row per team that appears in the fetched games. |
| `adj_off` | Float64 | Opponent-adjusted offensive rating in goals per game: the team's goals for, corrected for the strength of the defenses it faced and for home-ice edge. |
| `adj_def` | Float64 | Opponent-adjusted defensive rating in goals per game: the team's goals against, corrected for the strength of the offenses it faced and for home-ice edge. Lower is better. |
| `adj_net` | Float64 | Opponent-adjusted goal-margin rating in goals per game, combining the adjusted offense and defense. Higher is better, so sort on it to rank teams. |
| `raw_off` | Float64 | Average goals scored per game across the team's fetched games, with no correction for opponent strength or home ice. |
| `raw_def` | Float64 | Average goals allowed per game across the team's fetched games, with no correction for opponent strength or home ice. |
| `games` | Int64 | Number of the team's games among the fetched scoreboard dates that fed its rating. |

**Example**

```python
from sportsdataverse.hockey.wch import wch_ratings
ratings = wch_ratings(["20250315", "20250321", "20250322", "20250323"])
ratings.sort("adj_net", descending=True).head()
```
