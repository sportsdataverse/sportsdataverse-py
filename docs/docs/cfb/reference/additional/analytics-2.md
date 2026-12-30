---
title: "College football — additional Python functions — Analytics: calculate_cfb–create_situational"
sidebar_label: "Analytics: calculate_cfb–create_situational"
sidebar_position: 17
description: "College football — additional Python functions — Analytics: calculate_cfb–create_situational — function reference in sdv-py, the SportsDataverse Python package."
---
# College football — additional Python functions — Analytics: calculate_cfb–create_situational

### calculate_cfb_team_stats {#calculate_cfb_team_stats}

`calculate_cfb_team_stats(pbp: 'pl.DataFrame', *, summary_level: 'str' = 'season', season_type: 'str' = 'both', return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Add up each college football team's offense, and what its defense allowed, from play-by-play.

Only runs and dropbacks count; kicks, punts and returns are left out. `total_yards` is passing plus rushing
with sack losses taken off, as in a box score.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | Plays from `sportsdataverse.cfb.load_cfb_pbp`, or from `sportsdataverse.cfb.load_cfb_pbp_r` cleaned by `sportsdataverse.cfb.clean_cfb_pbp`. Any subset of plays works. |
| `summary_level` | `str` | `'season'` | `"season"` for one row per team and season, or `"game"` for one per game. |
| `season_type` | `str` | `'both'` | `"regular"`, `"postseason"` or `"both"`. 2020's spring games count in the first two too, and all-star games in none. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. Defaults to `False`. |

**Returns**

One row per team, best offense by EPA first. The offense's columns have plain names and the defense's end in `_allowed`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season the plays are from. |
| `team_id` | Int64 | ESPN's team id. Null for a frame without team ids, such as load_cfb_pbp_r. |
| `team` | String | Team name, as the play-by-play has it. |
| `games` | Int64 | Games with at least one run or dropback by either side. |
| `plays` | Int64 | Runs and dropbacks on offense. |
| `epa` | Float64 | Expected points added over all runs and dropbacks. |
| `success_rate` | Float64 | Share of plays with a positive EPA, as a 0-1 fraction. |
| `completions` | Int64 | Passes completed. |
| `attempts` | Int64 | Pass attempts: completions, incompletions and interceptions, not sacks. |
| `passing_yards` | Float64 | Yards gained on completed passes. |
| `passing_tds` | Int64 | Passing touchdowns. |
| `interceptions` | Int64 | Interceptions thrown. |
| `sacks` | Int64 | Times the team's passers were sacked. |
| `sack_yards` | Float64 | Yards lost to sacks, as a negative number. |
| `passing_first_downs` | Int64 | Completions that gained the distance needed or scored. |
| `passing_epa` | Float64 | Expected points added over all attempts and sacks. |
| `carries` | Int64 | Rushing attempts. Sacks are not carries here; a college box score counts them as rushes. |
| `rushing_yards` | Float64 | Yards gained on carries, sacks left out. |
| `rushing_tds` | Int64 | Rushing touchdowns. |
| `rushing_first_downs` | Int64 | Carries that gained the distance needed or scored. |
| `rushing_epa` | Float64 | Expected points added over all carries. |
| `total_yards` | Float64 | Passing plus rushing yards, less the yards lost to sacks. |
| `yards_per_attempt` | Float64 | Passing yards per attempt. |
| `yards_per_carry` | Float64 | Rushing yards per carry, sacks left out. |
| `epa_per_play` | Float64 | EPA per run or dropback. |
| `epa_per_dropback` | Float64 | Passing EPA per attempt or sack. |
| `epa_per_carry` | Float64 | Rushing EPA per carry. |
| `plays_allowed` | Int64 | The same total for opponents against this defense: runs and dropbacks on offense. |
| `epa_allowed` | Float64 | The same total for opponents against this defense: expected points added over all runs and dropbacks. |
| `success_rate_allowed` | Float64 | The same total for opponents against this defense: share of plays with a positive EPA, as a 0-1 fraction. |
| `completions_allowed` | Int64 | The same total for opponents against this defense: passes completed. |
| `attempts_allowed` | Int64 | The same total for opponents against this defense: pass attempts: completions, incompletions and interceptions, not sacks. |
| `passing_yards_allowed` | Float64 | The same total for opponents against this defense: yards gained on completed passes. |
| `passing_tds_allowed` | Int64 | The same total for opponents against this defense: passing touchdowns. |
| `interceptions_allowed` | Int64 | Interceptions made by this defense (thrown by opponents). |
| `sacks_allowed` | Int64 | Sacks made by this defense (the opponents' sacks taken). |
| `sack_yards_allowed` | Float64 | The same total for opponents against this defense: yards lost to sacks, as a negative number. |
| `passing_first_downs_allowed` | Int64 | The same total for opponents against this defense: completions that gained the distance needed or scored. |
| `passing_epa_allowed` | Float64 | The same total for opponents against this defense: expected points added over all attempts and sacks. |
| `carries_allowed` | Int64 | The same total for opponents against this defense: rushing attempts. Sacks are not carries here; a college box score counts them as rushes. |
| `rushing_yards_allowed` | Float64 | The same total for opponents against this defense: yards gained on carries, sacks left out. |
| `rushing_tds_allowed` | Int64 | The same total for opponents against this defense: rushing touchdowns. |
| `rushing_first_downs_allowed` | Int64 | The same total for opponents against this defense: carries that gained the distance needed or scored. |
| `rushing_epa_allowed` | Float64 | The same total for opponents against this defense: expected points added over all carries. |
| `total_yards_allowed` | Float64 | The same total for opponents against this defense: passing plus rushing yards, less the yards lost to sacks. |
| `yards_per_attempt_allowed` | Float64 | The same total for opponents against this defense: passing yards per attempt. |
| `yards_per_carry_allowed` | Float64 | The same total for opponents against this defense: rushing yards per carry, sacks left out. |
| `epa_per_play_allowed` | Float64 | The same total for opponents against this defense: EPA per run or dropback. |
| `epa_per_dropback_allowed` | Float64 | The same total for opponents against this defense: passing EPA per attempt or sack. |
| `epa_per_carry_allowed` | Float64 | The same total for opponents against this defense: rushing EPA per carry. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If a needed column is missing, or `summary_level` or `season_type` is not one of the above. |

**Example**

```python
import polars as pl
from sportsdataverse.cfb import calculate_cfb_team_stats, load_cfb_pbp
teams = calculate_cfb_team_stats(load_cfb_pbp([2023]))
print(teams.select("team", "epa_per_play", "epa_per_play_allowed").head())

# Third downs only

pbp = load_cfb_pbp([2023])
calculate_cfb_team_stats(pbp.filter(pl.col("start.down") == 3))

# Best defenses (one line)

teams.filter(pl.col("games") >= 10).sort("epa_per_play_allowed").head()
```

### canonical_play_type_expr {#canonical_play_type_expr}

`canonical_play_type_expr(source: 'str' = 'type.text') -> 'pl.Expr'`

Build the polars expression mapping raw `type.text` to a canonical type.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `source` | `str` | `'type.text'` | Name of the raw play-type column. |

**Returns**

A `pl.Expr` aliased `play_type_canonical`. Values absent from `PLAY_TYPE_CANONICAL` (and nulls) yield null, so upstream vocabulary drift surfaces rather than silently creating a category.

**Raises**

| Exception | Description |
|---|---|
| `polars.exceptions.ColumnNotFoundError` | At collection time if `source` is absent from the frame. Use `add_play_type_canonical`, which checks first and returns the frame unchanged. |

**Example**

```python
import polars as pl
from sportsdataverse.cfb import canonical_play_type_expr

pbp = pl.DataFrame({"type.text": ["Pass Reception", "Punt Return"]})
pbp.with_columns(canonical_play_type_expr())
```

### cfb_adjusted_tempo {#cfb_adjusted_tempo}

`cfb_adjusted_tempo(seasons: 'int | list[int]', *, exclude_garbage: 'bool' = True, config: 'AdjustConfig | None' = None, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Team-season situation-neutral, opponent-adjusted tempo / pace.

Counts scrimmage plays per team-game (garbage time and kneels/spikes
dropped) and per-play elapsed seconds, then opponent-adjusts both with
the iterative solver on the per-game values (a fast team facing slow
defenses gets `adj_plays_game > raw_plays_game`).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `seasons` | `int \| list[int]` |  | season or list of seasons (hosted pbp covers 2002-2021). |
| `exclude_garbage` | `bool` | `True` | drop Connelly garbage-time plays. |
| `config` | `AdjustConfig \| None` | `None` | `AdjustConfig` for the solver. |
| `return_as_pandas` | `bool` | `False` | return a pandas `DataFrame` instead of polars. |

**Returns**

One row per (season, team_id): `games, raw_plays_game, adj_plays_game, raw_sec_play, adj_sec_play, pace_rank` (rank 1 = fastest adjusted pace). Zero-row frame with the documented schema on empty input.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season the pace covers. |
| `team_id` | String | Team ESPN id (character join key). |
| `games` | Int64 | Games with situation-neutral offensive snaps in the loaded seasons. |
| `raw_plays_game` | Float64 | Situation-neutral scrimmage plays per game (garbage time and kneels/spikes excluded). |
| `adj_plays_game` | Float64 | Opponent-adjusted situation-neutral plays per game (iterative solver; higher = faster). |
| `raw_sec_play` | Float64 | Mean seconds elapsed per situation-neutral play (season total seconds over total plays). |
| `adj_sec_play` | Float64 | Opponent-adjusted seconds elapsed per situation-neutral play (lower = faster). |
| `pace_rank` | Int64 | Dense rank on adj_plays_game descending (fastest adjusted pace = 1). |

**Example**

```python
from sportsdataverse.cfb import cfb_adjusted_tempo
df = cfb_adjusted_tempo([2021])
print(df.shape)

# Pipeline next step (one line)

df.sort("pace_rank").head()
```

### cfb_game_excitement {#cfb_game_excitement}

`cfb_game_excitement(pbp: 'pl.DataFrame', *, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Every college football game's excitement index, lead changes and biggest swing, ranked within its season.

Game on Paper's GEI on the ESPN-processed play frame, with the columns and ranks of the basketball
`~sportsdataverse.nba.nba_game_page.season_game_excitement` (the method is in the module
docstring).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | The ESPN-processed plays of one or many games: `load_cfb_pbp` (the `espn_cfb_pbp` release) or a live game's `CFBPlayProcess.plays_frame` (set by `run_processing_pipeline()`). Needs `game_id`, `season`, `game_play_number`, `period.number`, `homeTeamId`, `awayTeamId`, `homeScore`, `awayScore`, `home_wp_before`, `home_wp_after`, `status_type_completed` and `scoringPlay`; `clock.displayValue` and `homeFinalScore` / `awayFinalScore` are read when present. One row per play: a duplicated row adds a zero swing but counts toward the game's rows, lowering its GEI. |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars. |

**Returns**

One row per game, sorted by `season` then `game_id`: `game_id`, `season`, `gei`, `lead_changes`, `max_swing_pts` (the largest of the changes the index sums, in percentage points), `completed`, `gei_rank` (1 = the season's most exciting completed game, ties share the best rank), `gei_pct` (the share of the season's completed games with a GEI at or below this one), `gei_n` (the season's completed games), then the comeback low: `winner_team_id`, `winner_low_wp` (0-1, the winner's lowest WP after any play), `winner_low_period` and `winner_low_clock`. The rank columns are null for a game that is not completed, the winner columns for one that is not completed or ends tied. Rows without a `game_id` are dropped with a `UserWarning`; an empty input returns an empty frame with these columns.

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | ESPN game id, the join key to the play-by-play and schedule frames. |
| `season` | Int64 | Season year as the pbp release labels it. |
| `gei` | Float64 | Game excitement index, Game on Paper's calculateGEI: 179.01777401608126 / the game's rows x the sum of the absolute row-to-row home win-probability changes (home_wp_before, each row to the next), the last row of a completed game to the result (1 home win, 0 loss, 0.5 tie) and of a live game to its home_wp_after. |
| `lead_changes` | Int64 | How often the scoring leader flipped over scoringPlay rows (Game on Paper's football rule); a tie is not a lead, so one side ahead, tied, then the other ahead counts once. |
| `max_swing_pts` | Float64 | Largest of the home win-probability changes gei sums, in percentage points, with no team named. |
| `completed` | Boolean | Whether status_type_completed marks the game final and its plays reach the end (the fourth quarter, or the release's homeFinalScore / awayFinalScore; where the frame has that final, the last running score must name its winner), so the last row was taken to the result. |
| `gei_rank` | Int64 | Rank of gei among the season's completed games, 1 = most exciting, ties share the best rank; null for a game that is not completed. |
| `gei_pct` | Float64 | Share of the season's completed games with a gei at or below this one (the top game is 1.0); null for a game that is not completed. |
| `gei_n` | Int64 | Number of completed games in the season the rank and percentile are taken over; null for a game that is not completed. |
| `winner_team_id` | Int64 | ESPN team id of the eventual winner; null for a game that is not completed or ends tied. |
| `winner_low_wp` | Float64 | The comeback low: the lowest win probability (0-1) the eventual winner had after any play, from the series gei sums (the next row's home_wp_before); null for a game that is not completed or ends tied. |
| `winner_low_period` | Int64 | Quarter of the play at the winner's low (5 on for overtime; the earliest play when several share the low); null with no winner. |
| `winner_low_clock` | String | Game clock (clock.displayValue) of the play at the winner's low; null with no winner. |

**Raises**

| Exception | Description |
|---|---|
| `polars.exceptions.ColumnNotFoundError` | If `pbp` lacks a required column. |

**Example**

```python
from sportsdataverse.cfb import load_cfb_pbp
from sportsdataverse.cfb.cfb_game_excitement import cfb_game_excitement
gei = cfb_game_excitement(load_cfb_pbp([2025]))

# The season's best games

gei.sort("gei_rank", nulls_last=True).head(10)

# A live game

from sportsdataverse.cfb.cfb_pbp import CFBPlayProcess
proc = CFBPlayProcess(gameId=401752873)
proc.espn_cfb_pbp()
proc.run_processing_pipeline()
cfb_game_excitement(proc.plays_frame)
```

### cfb_game_story {#cfb_game_story}

`cfb_game_story(pbp: 'pl.DataFrame', *, schedule: 'pl.DataFrame | None' = None, return_as_pandas: 'bool' = False) -> 'dict[str, pl.DataFrame] | dict[str, pd.DataFrame]'`

How the winner won it, for one or many college football games: edges in EPA, the moment, periods, runs, performers.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | The ESPN-processed plays of one or many games: `load_cfb_pbp` (the `espn_cfb_pbp` release) or a live game's `CFBPlayProcess.plays_frame` (set by `run_processing_pipeline()`). Needs `game_id`, `id`, `game_play_number`, `period.number`, `clock.displayValue`, `text`, `pos_team_id` (the processor's frame calls it `pos_team`), `homeTeamId`, `awayTeamId`, `homeScore`, `awayScore`, `EPA`, `wpa`, `scrimmage_play`, `pass`, `rush`, `type.text`, `is_pos_team_turnover`, `EPA_explosive`, `EPA_success`, `start.yardsToEndzone`, `late_down` and the `passer` / `rusher` / `receiver` `_player_id` / `_player_name` columns. With `home_wp_before` and `home_wp_after` too (both releases and the processor carry them), plays whose after-state was misread are kept out of the moment. |
| `schedule` | `DataFrame \| None` | `None` | The games' schedule rows, to tell a partial play-by-play on the schedule's final: `load_cfb_schedule` (the `cfb_schedules` release) or any frame with `game_id`, `home_id`, `away_id`, `home_points` and `away_points` (and `completed`, read where present: a row that is not completed has no final). A game whose plays stop before the fourth quarter short of its final is then told when the schedule's row names its two teams and has both scores, neither below where the plays stop, and at least one of its plays carries an EPA, with `summary.pbp_partial` true (see the module docstring). `None` (the default) drops such games, as before. |
| `return_as_pandas` | `bool` | `False` | Return pandas frames instead of polars. |

**Returns**

`{"summary", "edges", "moment", "periods", "runs", "performers"}`, the frames of `~sportsdataverse._common.game_story.GAME_STORY_SCHEMAS`. `summary.pbp_partial` is true for a game told on a partial play-by-play and the schedule's final (only with `schedule`). Edges are the accounting phases (`passing`, `rushing`, `special_teams`, `other`) and the splits (`turnovers`, `explosive_plays`, `success_rate`, `red_zone`, `late_downs`), each in expected points and ranked by `points_worth`. The moment is the largest-`|wpa|` play from the first snap on (an opening kickoff only if it scores), never a timeout row, and never a play that leaves the score as it was while its `home_wp_after` sits more than 0.05 from the next play's `home_wp_before` in the same period (0.15 across a timeout; see the module docstring). The final score is the release's `homeFinalScore` / `awayFinalScore` where present, else the last running score (a partial game told on `schedule`: the schedule's). Plays without a `game_id`, games whose plays stop before the fourth quarter short of their final (a partial play-by-play, or a live game not yet in it) that `schedule` does not rescue, and games whose plays carry no period are dropped with a `UserWarning`.

`summary`:

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | The game's ESPN game id. |
| `home_team_id` | Int64 | Home team's ESPN team id. |
| `away_team_id` | Int64 | Away team's ESPN team id. |
| `home_score` | Int64 | Home team's official final score. |
| `away_score` | Int64 | Away team's official final score. |
| `winner_team_id` | Int64 | Winning team's id; null on a tie. |
| `loser_team_id` | Int64 | Losing team's id; null on a tie. |
| `margin` | Int64 | Winner's final score less the loser's; 0 on a tie. |
| `decided` | Boolean | True when the game has a winner (false on a tie). |
| `periods_agree` | Boolean | True when the period sums (from the play-by-play's running score) equal the official final; false flags a source whose plays end on another score. |
| `n_periods` | Int64 | Periods played, overtimes included. |
| `overtime` | Boolean | True when the game went past regulation. |
| `pbp_partial` | Boolean | True when the game is told on plays that stop short of its final (college football given the schedule's finals), so the final is the schedule's and the other frames cover only the plays there are; false otherwise. |

`edges`:

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | The game's ESPN game id. |
| `winner_team_id` | Int64 | Winning team's id (null on a tie, where the edges read from the home side's view). |
| `loser_team_id` | Int64 | Losing team's id (null on a tie). |
| `edge` | String | Edge name. Accounting: passing, rushing, special_teams, other (every play with an EPA once; their sum is the net EPA). Splits: turnovers, explosive_plays, success_rate, red_zone, late_downs. |
| `kind` | String | accounting for edges that split the game between them (their points_worth add up to the margin, exactly or nearly; see the function's docstring), split for overlapping cuts. |
| `unit` | String | Always points: expected points added, the unit the edges are priced in. |
| `winner_value` | Float64 | Winner's value for the edge in the edge's own unit: points for a points edge, a rate for a rate edge. |
| `loser_value` | Float64 | Loser's value for the edge, in the same unit as winner_value. |
| `points_worth` | Float64 | The winner's edge in the sport's scoring unit: the winner's points from the edge less the loser's. Positive favors the winner. |
| `rank` | Int64 | Rank of the edge within the game by points_worth, 1 = largest; equal worths keep the edge list's order. |

`moment`:

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | The game's ESPN game id. |
| `play_id` | Int64 | ESPN play id of the deciding moment. |
| `order` | Int64 | The play's position in the game's play order. |
| `period` | Int64 | Period of the play. |
| `clock` | String | Game clock of the play as the source shows it. |
| `team_id` | Int64 | Team of the play (the offense in football, the event's team in basketball). |
| `text` | String | Play description as the source writes it. |
| `wpa` | Float64 | Home win probability after the play less before it. |
| `winner_wpa` | Float64 | The same change from the winner's side (null on a tie). |
| `home_score` | Int64 | Home score after the play. |
| `away_score` | Int64 | Away score after the play. |
| `rule` | String | max_abs_wpa: the play with the largest absolute win-probability change (earliest on ties); deciding_score where no play has one: the winner's first score after it was last level or behind, so it leads from there to the end. |

`periods`:

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | The game's ESPN game id. |
| `period` | Int64 | Period number, from 1; overtimes follow regulation. |
| `period_label` | String | Q1-Q4, then OT, OT2, ... |
| `is_overtime` | Boolean | True for a period after regulation. |
| `home_pts` | Int64 | Home points in the period: its last running score less the previous period's. |
| `away_pts` | Int64 | Away points in the period. |
| `home_cum` | Int64 | Home running score at the end of the period. |
| `away_cum` | Int64 | Away running score at the end of the period. |

`runs`:

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | The game's ESPN game id. |
| `team_id` | Int64 | Team that made the run. |
| `points` | Int64 | The side's largest unanswered run: points it scored in a row with no score by the other side (a score correction stays in the run and counts against its side). |
| `start_order` | Int64 | Play order of the run's first score. |
| `end_order` | Int64 | Play order of the run's last score. |
| `start_period` | Int64 | Period of the run's first score. |
| `end_period` | Int64 | Period of the run's last score. |
| `home_score_after` | Int64 | Home score at the end of the run. |
| `away_score_after` | Int64 | Away score at the end of the run. |

`performers`:

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | The game's ESPN game id. |
| `team_id` | Int64 | Team of the top performer. |
| `player_id` | Int64 | ESPN athlete id of the side's top performer. |
| `player_name` | String | Player's display name. |
| `metric` | String | Always epa: the expected points added the performer is chosen by. |
| `value` | Float64 | The player's EPA as passer, rusher and receiver combined (a target credits both the passer and the receiver; ties go to touchdowns). |

**Raises**

| Exception | Description |
|---|---|
| `polars.exceptions.ColumnNotFoundError` | If `pbp` lacks a column named above, or `schedule` one of its five. |

**Example**

```python
import polars as pl
from sportsdataverse.cfb import load_cfb_pbp
from sportsdataverse.cfb.cfb_game_story import cfb_game_story
pbp = load_cfb_pbp([2025]).filter(pl.col("game_id") == 401752873)
story = cfb_game_story(pbp)
story["edges"].head(3)

# A live game

from sportsdataverse.cfb.cfb_pbp import CFBPlayProcess
proc = CFBPlayProcess(gameId=401752873)
proc.espn_cfb_pbp()
proc.run_processing_pipeline()
cfb_game_story(proc.plays_frame)["moment"]

# The deciding play of each game in a week

week = load_cfb_pbp([2025]).filter(pl.col("week") == 5)
cfb_game_story(week)["moment"].select("game_id", "text", "winner_wpa")

# A season with the old feed's partial play-by-plays told on the schedule's final

from sportsdataverse.cfb import load_cfb_schedule
story = cfb_game_story(load_cfb_pbp([2007]), schedule=load_cfb_schedule([2007]))
story["summary"].filter(pl.col("pbp_partial"))
```

### cfb_games_from_schedule {#cfb_games_from_schedule}

`cfb_games_from_schedule(schedule: 'FrameLike', *, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | Any'`

Map a `load_cfb_schedule()` frame into the seedr engine `games` schema.

Derives `game_type` heuristically: games whose `notes` mention a
championship (but not the CFP / national championship) are
`CONF_CHAMP`; otherwise `season_type == "regular"` maps to `REG`
and everything else to `POST`. `result` is the home margin
(`home_points - away_points`; null when either score is missing),
`neutral` comes from `neutral_site` and `conf_game` from
`conference_game` (null when the schedule has no such column).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `schedule` | `FrameLike` |  | Output of `sportsdataverse.cfb.load_cfb_schedule` (needs `season`, `week`, `season_type`, `home_team`, `away_team`, `home_points`, `away_points`, `neutral_site` and optionally `notes` and `conference_game`). |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

A polars (or pandas) DataFrame with columns `season`, `week`, `game_type`, `home_team`, `away_team`, `result`, `neutral`, `home_points`, `away_points`, `conf_game` — the `cfb_standings` / `cfb_simulations` input schema. The per-game points columns feed the SEC `capped_scoring_margin` official tiebreaker rung (see `CONFERENCE_TIEBREAKERS`); `cfb_standings` skips that rung when they're absent, so passing this frame straight through is always safe.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season the game belongs to; consumed as the sim/season identifier by cfb_standings and cfb_simulations. |
| `week` | Int64 | Week of the season the game is scheduled in, passed through from the schedule frame. |
| `game_type` | String | Derived game classification - CONF_CHAMP when the schedule notes mention a (non-CFP, non-national) championship, REG for regular-season rows, POST otherwise. |
| `home_team` | String | Team name of the home team, passed through from the schedule frame. |
| `away_team` | String | Team name of the away team, passed through from the schedule frame. |
| `result` | Float64 | Home-team margin (home_points minus away_points); null when either score is missing, marking the game as unplayed for the simulation engine. |
| `neutral` | Int64 | Neutral-site flag derived from the schedule's neutral_site column (1 = neutral site, 0 = home game). |
| `home_points` | Float64 | Home team's final score, passed through from the schedule frame; null when missing (unplayed game). Feeds the SEC capped_scoring_margin official conference tiebreaker rung in cfb_standings - the rung is skipped when absent. |
| `away_points` | Float64 | Away team's final score, passed through from the schedule frame; null when missing (unplayed game). Feeds the SEC capped_scoring_margin official conference tiebreaker rung in cfb_standings - the rung is skipped when absent. |
| `conf_game` | Boolean | The schedule's conference_game flag, passed through (null when the schedule has none). False keeps a game between two members of one conference out of the conference standings in cfb_standings (a non-conference meeting, the Pac-12's 2026 Flex Week). |

**Example**

```python
import polars as pl
from sportsdataverse.cfb import (
    load_cfb_schedule, cfb_games_from_schedule, cfb_standings,
)

sched = load_cfb_schedule(seasons=2024)
games = cfb_games_from_schedule(sched)
teams = (
    sched.select(team=pl.col("home_team"), conference=pl.col("home_conference"))
    .vstack(sched.select(team=pl.col("away_team"), conference=pl.col("away_conference")))
    .unique(subset=["team"], keep="first")
)
st = cfb_standings(games, teams)
print(st.head())
```

### cfb_player_havoc {#cfb_player_havoc}

`cfb_player_havoc(seasons: 'int | list[int]', *, min_games: 'int' = 6, player_box: 'pl.DataFrame | None' = None, defensive_players: 'pl.DataFrame | None' = None, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

CFB player havoc per season: tackles for loss, sacks, pass breakups, interceptions and forced fumbles, per game.

These are counting stats, not a grade. A defender's havoc is his tackles for loss, pass
breakups, interceptions and forced fumbles, the player version of the team havoc rate. Sacks
are listed and ranked on their own but not added again, because a sack is already a tackle for
loss. Events are counted, not plays: a strip-sack is two events for the same player, where team
havoc counts that play once. Nothing is adjusted for opponent, scheme or position, so an edge
rusher and a corner are ranked on the same scale.

Tackles for loss (half credit on a shared one), sacks, pass breakups and interceptions come
from ESPN's player box score. In the college box, `passesDefended` excludes the defender's
interceptions, so the two are added without double counting. Forced fumbles come from the
play-by-play (`load_cfb_adv_defensive_players`), which only credits a forced fumble when
ESPN's play text names the player. Measured on 2025, that is about 0.5 a game, so this column
undercounts. College football has no public snap counts, so every rate is per game, and a game
counts only when the player has a defensive or interception box line in it or the play text
credits him with a forced fumble in it. ESPN's defensive
box covers 935 of 958 games in 2025 but 473 in 2023 and 154 in 2021, so earlier seasons are
partial. No PFF data is used.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `seasons` | `int \| list[int]` |  | A season or list of seasons (2004 or later for the box release; the defensive box lines are near-complete from 2025). |
| `min_games` | `int` | `6` | A rate is ranked only for a player with at least this many games (its `_n`). Defaults to 6, half a regular season. |
| `player_box` | `DataFrame \| None` | `None` | An ESPN player box frame shaped like `load_cfb_player_box` (no download). |
| `defensive_players` | `DataFrame \| None` | `None` | A frame shaped like `load_cfb_adv_defensive_players` (no download). |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars. |

**Returns**

One row per `(season, team_id, athlete_id)` (ESPN ids, Int64): `athlete_name`, `games`, the season totals `havoc` / `tfl` / `sacks` / `pass_breakups` / `interceptions` / `forced_fumbles` (Float64, since a shared tackle for loss is a half), and for each total its `<stat>_per_game` with `_n` (games), `_rank` (1 is the most) and the Weibull `_pct`. These are ranked within the season among players with at least `min_games` games, and are null below that, or when fewer than 10 players qualify. A season with no box lines gives that schema with zero rows.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season of the player's games (every game in the box release, bowls included). |
| `team_id` | Int64 | ESPN team id of the defender's team (Int64). |
| `athlete_id` | Int64 | ESPN athlete id (Int64). |
| `athlete_name` | String | ESPN display name, from their last box line of the season. |
| `games` | Int64 | Games with a defensive or interception box line for the player (college football has no public snap counts); the denominator of every per-game rate. |
| `havoc` | Float64 | Havoc events: tfl + pass_breakups + interceptions + forced_fumbles. Sacks are not added again, as a sack is already a tackle for loss, and a strip-sack counts twice. A counting stat, not a grade. |
| `tfl` | Float64 | Tackles for loss from ESPN's player box, sacks included; a shared tackle for loss is a half. |
| `sacks` | Float64 | Sacks from ESPN's player box; a shared sack is a half. Already inside tfl. |
| `pass_breakups` | Float64 | Passes defended from ESPN's college player box, which excludes the defender's interceptions. |
| `interceptions` | Float64 | Interceptions made, from the box's interceptions category (never the passing category's thrown interceptions). |
| `forced_fumbles` | Float64 | Forced fumbles credited in ESPN's play text (load_cfb_adv_defensive_players), keyed to the box by team and name. Undercounts: about 0.5 a game in 2025. |
| `havoc_per_game` | Float64 | Per-game havoc events (tackles for loss + pass breakups + interceptions + forced fumbles): the season total over games. |
| `havoc_per_game_n` | Int64 | Sample size of havoc_per_game: the player's games. |
| `havoc_per_game_rank` | Float64 | Rank of havoc_per_game within the season, 1 = most, average ties; null under min_games or with fewer than 10 qualifiers. |
| `havoc_per_game_pct` | Float64 | Weibull percentile of havoc_per_game within the season, 100 * (n + 1 - rank) / (n + 1) over the n ranked players; null where the rank is. |
| `tfl_per_game` | Float64 | Per-game tackles for loss (sacks included; a shared one is a half): the season total over games. |
| `tfl_per_game_n` | Int64 | Sample size of tfl_per_game: the player's games. |
| `tfl_per_game_rank` | Float64 | Rank of tfl_per_game within the season, 1 = most, average ties; null under min_games or with fewer than 10 qualifiers. |
| `tfl_per_game_pct` | Float64 | Weibull percentile of tfl_per_game within the season, 100 * (n + 1 - rank) / (n + 1) over the n ranked players; null where the rank is. |
| `sacks_per_game` | Float64 | Per-game sacks (a shared one is a half): the season total over games. |
| `sacks_per_game_n` | Int64 | Sample size of sacks_per_game: the player's games. |
| `sacks_per_game_rank` | Float64 | Rank of sacks_per_game within the season, 1 = most, average ties; null under min_games or with fewer than 10 qualifiers. |
| `sacks_per_game_pct` | Float64 | Weibull percentile of sacks_per_game within the season, 100 * (n + 1 - rank) / (n + 1) over the n ranked players; null where the rank is. |
| `pass_breakups_per_game` | Float64 | Per-game pass breakups (ESPN's college passesDefended, which excludes interceptions): the season total over games. |
| `pass_breakups_per_game_n` | Int64 | Sample size of pass_breakups_per_game: the player's games. |
| `pass_breakups_per_game_rank` | Float64 | Rank of pass_breakups_per_game within the season, 1 = most, average ties; null under min_games or with fewer than 10 qualifiers. |
| `pass_breakups_per_game_pct` | Float64 | Weibull percentile of pass_breakups_per_game within the season, 100 * (n + 1 - rank) / (n + 1) over the n ranked players; null where the rank is. |
| `interceptions_per_game` | Float64 | Per-game interceptions made: the season total over games. |
| `interceptions_per_game_n` | Int64 | Sample size of interceptions_per_game: the player's games. |
| `interceptions_per_game_rank` | Float64 | Rank of interceptions_per_game within the season, 1 = most, average ties; null under min_games or with fewer than 10 qualifiers. |
| `interceptions_per_game_pct` | Float64 | Weibull percentile of interceptions_per_game within the season, 100 * (n + 1 - rank) / (n + 1) over the n ranked players; null where the rank is. |
| `forced_fumbles_per_game` | Float64 | Per-game forced fumbles named in ESPN's play text: the season total over games. |
| `forced_fumbles_per_game_n` | Int64 | Sample size of forced_fumbles_per_game: the player's games. |
| `forced_fumbles_per_game_rank` | Float64 | Rank of forced_fumbles_per_game within the season, 1 = most, average ties; null under min_games or with fewer than 10 qualifiers. |
| `forced_fumbles_per_game_pct` | Float64 | Weibull percentile of forced_fumbles_per_game within the season, 100 * (n + 1 - rank) / (n + 1) over the n ranked players; null where the rank is. |

**Raises**

| Exception | Description |
|---|---|
| `SeasonNotFoundError` | If a season is before 2004 (raised by the loaders). |

**Example**

```python
from sportsdataverse.cfb import cfb_player_havoc
havoc = cfb_player_havoc(2025)
havoc.sort("havoc_per_game_rank").select(
    "athlete_name", "games", "havoc", "havoc_per_game", "havoc_per_game_pct"
).head()
```

### cfb_playoff_seeds {#cfb_playoff_seeds}

`cfb_playoff_seeds(standings: 'FrameLike', rankings: 'FrameLike | None' = None, playoff_seeds: 'int | None' = None, *, season: 'int | None' = None, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | Any'`

Assign College Football Playoff seeds (12 teams, 24 from 2027), by season.

The selection rules are picked by `season`. The field is seeded straight by ranking order, except in 2024, when the
four highest-ranked conference champions took seeds 1 to 4 (and the first-round byes):

* **2027+** (`season >= 2027`): 24 teams. The ACC, Big Ten, Big 12 and SEC champions and the
  highest-ranked team of the six conferences below are in; the other 19 are the highest-ranked teams
  left. Notre Dame has no bid of its own.
* **2026** (`season=None` or `2026`, the current rule): the ACC,
  Big Ten, Big 12 and SEC champions are in regardless of ranking; so is
  the highest-ranked team (champion or not) of the American, Conference
  USA, MAC, Mountain West, Pac-12 and Sun Belt; and Notre Dame (`"Notre Dame"` or
  ESPN id `"87"`) when it ranks inside the top `playoff_seeds`; the
  rest of the field is at-large.
* **2024-2025** (`season < 2026`): the 5 highest-ranked conference
  champions are guaranteed inclusion, the rest is at-large.

An automatic qualifier ranked outside the top `playoff_seeds` displaces the lowest-ranked at-large team
and takes the lowest seed (in 2024, unless it is one of the four champions on top).
Conference names match both cfbd and short spellings (e.g. `"American
Athletic"` / `"American"`).

When `rankings` is None the ordering falls back to the standings tiebreaker metrics — `win_pct` desc,
then `sov`, `sos`, `pd` desc, then team name (documented deterministic fallback; a committee ranking
is the intended input). Notre Dame's "ranked inside the field" test reads its committee `rank` when
`rankings` is given, else its position in that ordering.

Differs from cfbseedR (0.3.0) in two places: it seeds 2024 straight too, and without `rankings` cfbseedR gives
Notre Dame no bid. Both match Notre Dame as `"Notre Dame"` or
`"87"`, and cfbseedR's `cfb_standings()` keys the rule by a `season`-keyed input as
`cfb_standings` does here; its `cfb_simulations()` takes an explicit `autobid` (default
`"2026"`) where `sportsdataverse.cfb.cfb_simulations` follows the season. Neither engine reads
`postseason_eligible` when seeding: an ineligible team can still take a bid.

Called on its own, this function cannot see a season: pass `season=` for standings of a pre-2026 season
(`cfb_standings(..., playoff_seeds=...)` reads it from `season`-keyed games instead).

The CFP has not said where an automatic qualifier ranked below the 24-team field is seeded. The 12-team
rule is carried over: it takes the lowest seed.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `standings` | `FrameLike` |  | Output of `cfb_standings` (needs `sim`, `team`, `conference`, `conf_champ`, `win_pct`, `sov`, `sos`, `pd`). An optional `division` column (from `cfb_standings`' `teams`) restricts seeding to FBS: a row whose `division` is not `"FBS"` (any case, leading/trailing whitespace ignored) is never seeded; null stays eligible. |
| `rankings` | `FrameLike \| None` | `None` | Optional frame with columns `team` and `rank` (1 = best). Unranked teams order after ranked ones by the fallback. With a `sim` column each simulation is seeded from its own rows (`sportsdataverse.cfb.cfb_committee_rankings` returns that shape), so every simulation needs some; leave the column out to use one ranking for all of them. |
| `playoff_seeds` | `int \| None` | `None` | Field size. The default (`None`) follows `season`: 24 from 2027, 12 before it and with no season. Automatic qualifiers are capped at this size. |
| `season` | `int \| None` | `None` | Season whose selection rule applies (default `None` = the current, 2026 rule). |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

The standings frame with a `seed` column (Int64; null outside the field, including every non-FBS row), sorted by sim and seed.

| col_name | type | description |
|---|---|---|
| `sim` | Int64 | Season or simulation identifier the standings row belongs to. |
| `team` | String | Team name (join key across the seedr engine frames). |
| `conference` | String | Conference the team belongs to; null or "FBS Independents" marks an independent. |
| `games` | Int64 | Total games played across all game types (regular season, conference championship and postseason). |
| `wins` | Int64 | Wins across all played games (conference championship and postseason included). |
| `losses` | Int64 | Losses across all played games. |
| `ties` | Int64 | Ties across all played games. |
| `win_pct` | Float64 | Overall win percentage - (wins + 0.5 * ties) / games, 0.0 when no games have been played. |
| `pd` | Float64 | Point differential (points for minus points against, via game margins) summed over all played games. |
| `conf_games` | Int64 | Number of conference regular-season games played (both teams in the same conference; CONF_CHAMP games excluded). |
| `conf_wins` | Int64 | Wins in conference regular-season games. |
| `conf_losses` | Int64 | Losses in conference regular-season games. |
| `conf_ties` | Int64 | Ties in conference regular-season games. |
| `conf_pct` | Float64 | Conference win percentage - (conf_wins + 0.5 * conf_ties) / conf_games, 0.0 with no conference games; the primary sort key for conference ranks. |
| `conf_pd` | Float64 | Point differential summed over conference regular-season games only; the POINTS-depth tiebreaker rung. |
| `sov` | Float64 | Strength of victory, conference-REG-scoped (unlike nflseedR's overall version) - the pooled sos formula over conference victories only; 0.0 for independents or teams without conference wins. |
| `sos` | Float64 | Strength of schedule, conference-REG-scoped (unlike nflseedR's overall version) - conference opponents' summed conference wins (ties half) over their summed conference games, one term per conference game played (pooled, as cfbseedR); 0.0 for independents. |
| `conf_rank` | Int64 | Rank within the conference from the tiebreaker cascade (1 = best); null for independents. |
| `conf_champ` | Boolean | Whether the team is its conference's champion - the CONF_CHAMP game winner when one was played, otherwise the conference's rank-1 team; always false for independents. |
| `seed` | Int64 | College Football Playoff seed under the straight-seeding rule (1 = best); null for teams outside the field. From 2026 the ACC / Big Ten / Big 12 / SEC champions and the highest-ranked Group-of-6 team (champion or not) are selected before at-large teams, and in 2026 alone so is a Notre Dame ranked within the field size; before 2026, the five highest-ranked conference champions. Automatic qualifiers are capped at the field size. Always null for a non-FBS division. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `rankings` has duplicate team rows, or a `sim` column with no rows for some simulation. |

**Example**

```python
import polars as pl
from sportsdataverse.cfb import cfb_standings, cfb_playoff_seeds
st = cfb_standings(games, teams)
seeded = cfb_playoff_seeds(st, rankings=ranks_df, playoff_seeds=12)
print(seeded.filter(pl.col("seed").is_not_null()))

# The 2024-2025 rule (5 highest-ranked champions)

seeded = cfb_playoff_seeds(st, rankings=ranks_df, season=2025)

# The 24-team field of 2027

seeded = cfb_playoff_seeds(st, rankings=ranks_df, season=2027)
```

### cfb_resume {#cfb_resume}

`cfb_resume(seasons: 'int | list[int]', *, as_of_date: 'datetime.date | None' = None, era: 'str' = 'modern', return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Rating-based résumé metrics: SoS, quality wins, game control, wins-above-bubble.

For each team, joins every played opponent to its `cfb_ratings.cfb_ratings`
strength and rolls the games up into:

- `sos` -- mean opponent `adj_net` over played games (rating-based strength
  of schedule; complements the record-based SOV/SOS in `cfb_standings`).
- `quality_wins` -- count of wins over opponents with `adj_net` at or above
  the era `quality_win_threshold`.
- `game_control` -- mean postgame win expectancy `Phi(actual_margin /
  margin_sd)`, i.e. how *dominant* the results were, not just win/loss.
- `wins_above_fixed_rating` -- wins above a fixed rating: actual wins minus
  the expected wins of a team rated `bubble_adj_net` (0.0 in the modern era,
  an average team) playing the same schedule, priced the original flat way (the
  flat `net_points_scale` slope, `2 * hfa_epa` home field on the team's
  actual side). Not a bubble measure: `wins_above_bubble` is. `wab` is a
  deprecated alias of it, returned for one more release.
- reference-team schedule strength, record difficulty and
  `wins_above_bubble`: the win probability of a fixed reference team (the
  5th, 25th or 12th-best rated FBS team, or an average one) on the team's
  schedule, `Phi((slope * (r_ref - r_opp) + h * hfa_points) / margin_sd)`,
  `slope` the games-played slope `cfb_game_predict.predict_margin`
  uses for the opponent's games played (the fewer of the two teams' for
  `expected_wins`; the flat `net_points_scale` when the ratings carry
  no `games`). Against an opponent rated on 8 or more games the fixed
  reference teams use the narrower `reference_margin_sd` (they carry no
  rating error of their own). `as_of_date` splits completed from remaining games for
  these columns only; the columns above use every completed game. The reference
  ratings come from the ratings passed in (pooled when several seasons are).
- `win_quality` / `loss_quality` -- over the completed games, the sum
  across wins of the 12th-best team's probability of losing that game, and
  across losses of its probability of winning it (larger = worse losses);
  `win_quality - loss_quality` equals `wins_above_bubble`.
- `expected_wins` / `luck` -- the team's own-rating win probabilities
  summed over its completed games (the same model, `r_ref` = the team's
  `adj_net`), and wins minus that.
- `capped_margin_net` / `capped_margin_net_fbs` -- a points rating by
  least squares on game margins clipped to a cap chosen by cross-validation
  (home field fitted, FBS mean 0), over the completed games: every non-FBS
  opponent pooled into one team, or FBS-vs-FBS games only. An extra view of
  strength; the game predictions stay on `adj_net`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `seasons` | `int \| list[int]` |  | A single season or list of seasons. |
| `as_of_date` | `date \| None` | `None` | Leakage boundary forwarded to `cfb_ratings.cfb_ratings` (ratings use only games before this date). `None` uses the full season. |
| `era` | `str` | `'modern'` | Era key into `cfb_prediction_constants.CFB_CONSTANTS`. |
| `return_as_pandas` | `bool` | `False` | If True, return a pandas DataFrame; otherwise polars. |

**Returns**

One row per team: `season`, `team_id` (Utf8), `sos`, `sos_rank` (Int64 dense rank, best = 1), `quality_wins` (Int64), `game_control` (Float64), `wins_above_fixed_rating` (Float64), then the reference-team columns (Float64): for each reference `top5` / `top25` / `bubble` (the 5th / 25th / 12th-best rated FBS team) / `average` (rating 0), `sos_<ref>_past` / `_remaining` / `_season` (the reference team's mean win probability over completed, unplayed and all games, at the team's site, an FCS opponent a sure win) and `record_difficulty_<ref>` (the probability it wins at least as many of the completed games as the team did), and `wins_above_bubble` (wins minus the 12th-best team's expected wins), `win_quality`, `loss_quality`, `expected_wins` and `luck` (these two null for an unrated team), `capped_margin_net` and `capped_margin_net_fbs` (points per game against an average FBS team on a neutral field; null for a non-FBS team, and for every team while the games do not yet link all of them). Last, `wab`: a deprecated copy of `wins_above_fixed_rating`, dropped in the next release. Zero-row (typed) when no games are available.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season the résumé covers (null for a pooled multi-season fit). |
| `team_id` | String | Team ESPN id (character join key). |
| `sos` | Float64 | Rating-based strength of schedule - mean opponent adj_net over played games. |
| `sos_rank` | Int64 | Dense rank on sos descending (toughest schedule = 1). |
| `quality_wins` | Int64 | Count of wins over opponents with adj_net at or above the era quality-win threshold. |
| `game_control` | Float64 | Mean postgame win expectancy Phi(actual_margin / margin_sd) across played games - how dominant the results were, not just win/loss. |
| `wins_above_fixed_rating` | Float64 | Wins above a fixed rating - actual wins minus the expected wins of a team rated bubble_adj_net (0.0 in the modern era, an average team) on the same schedule, priced with the flat net_points_scale slope. Not a bubble measure; wins_above_bubble is. |
| `sos_top5_past` | Float64 | Mean probability that the 5th-best rated FBS team would win the team's completed games (before as_of_date when it is set) at the team's site; an FCS opponent counts as a sure win; an unrated FBS opponent is left out. |
| `sos_top5_remaining` | Float64 | Mean probability that the 5th-best rated FBS team would win the team's games not yet played (null when none remain) at the team's site; an FCS opponent counts as a sure win; an unrated FBS opponent is left out. |
| `sos_top5_season` | Float64 | Mean probability that the 5th-best rated FBS team would win the team's every scheduled game at the team's site; an FCS opponent counts as a sure win; an unrated FBS opponent is left out. |
| `sos_top25_past` | Float64 | Mean probability that the 25th-best rated FBS team would win the team's completed games (before as_of_date when it is set) at the team's site; an FCS opponent counts as a sure win; an unrated FBS opponent is left out. |
| `sos_top25_remaining` | Float64 | Mean probability that the 25th-best rated FBS team would win the team's games not yet played (null when none remain) at the team's site; an FCS opponent counts as a sure win; an unrated FBS opponent is left out. |
| `sos_top25_season` | Float64 | Mean probability that the 25th-best rated FBS team would win the team's every scheduled game at the team's site; an FCS opponent counts as a sure win; an unrated FBS opponent is left out. |
| `sos_bubble_past` | Float64 | Mean probability that the 12th-best rated FBS team (a bubble benchmark sized to a 12-team field, not the committee's cut) would win the team's completed games (before as_of_date when it is set) at the team's site; an FCS opponent counts as a sure win; an unrated FBS opponent is left out. |
| `sos_bubble_remaining` | Float64 | Mean probability that the 12th-best rated FBS team (a bubble benchmark sized to a 12-team field, not the committee's cut) would win the team's games not yet played (null when none remain) at the team's site; an FCS opponent counts as a sure win; an unrated FBS opponent is left out. |
| `sos_bubble_season` | Float64 | Mean probability that the 12th-best rated FBS team (a bubble benchmark sized to a 12-team field, not the committee's cut) would win the team's every scheduled game at the team's site; an FCS opponent counts as a sure win; an unrated FBS opponent is left out. |
| `sos_average_past` | Float64 | Mean probability that an average team (rating 0) would win the team's completed games (before as_of_date when it is set) at the team's site; an FCS opponent counts as a sure win; an unrated FBS opponent is left out. |
| `sos_average_remaining` | Float64 | Mean probability that an average team (rating 0) would win the team's games not yet played (null when none remain) at the team's site; an FCS opponent counts as a sure win; an unrated FBS opponent is left out. |
| `sos_average_season` | Float64 | Mean probability that an average team (rating 0) would win the team's every scheduled game at the team's site; an FCS opponent counts as a sure win; an unrated FBS opponent is left out. |
| `record_difficulty_top5` | Float64 | Probability that the 5th-best rated FBS team would win at least as many of the team's completed games as the team did (exact Poisson-binomial; lower = harder record). |
| `record_difficulty_top25` | Float64 | Probability that the 25th-best rated FBS team would win at least as many of the team's completed games as the team did (exact Poisson-binomial; lower = harder record). |
| `record_difficulty_bubble` | Float64 | Probability that the 12th-best rated FBS team (a bubble benchmark sized to a 12-team field, not the committee's cut) would win at least as many of the team's completed games as the team did (exact Poisson-binomial; lower = harder record). |
| `record_difficulty_average` | Float64 | Probability that an average team (rating 0) would win at least as many of the team's completed games as the team did (exact Poisson-binomial; lower = harder record). |
| `wins_above_bubble` | Float64 | Wins minus the expected wins of the 12th-best rated FBS team over the team's completed games (an FCS opponent counts as a sure win; an unrated FBS opponent is left out). Differs from wins_above_fixed_rating in its reference and home-field term. |
| `win_quality` | Float64 | Sum over the team's completed wins of the probability that the 12th-best rated FBS team would have lost that game at the team's site (larger = better wins); games without a probability are left out. |
| `loss_quality` | Float64 | Sum over the team's completed losses of the probability that the 12th-best rated FBS team would have won that game at the team's site (larger = worse losses); win_quality minus loss_quality equals wins_above_bubble. |
| `expected_wins` | Float64 | Sum over the team's completed games of its own win probability from its adj_net and the opponent's (an FCS opponent a sure win); null for an unrated team. |
| `luck` | Float64 | Wins minus expected_wins over the same completed games (positive = more wins than the ratings expected). |
| `capped_margin_net` | Float64 | Points per game against an average FBS team on a neutral field, by least squares on game margins clipped to a cross-validated cap with home field fitted; every non-FBS opponent pooled into one team; null for a non-FBS team. |
| `capped_margin_net_fbs` | Float64 | As capped_margin_net, fit on FBS-vs-FBS games only. |
| `wab` | Float64 | Deprecated alias of wins_above_fixed_rating (same values), returned for one more release; it is not wins above bubble (that is wins_above_bubble). |

**Example**

```python
from sportsdataverse.cfb.cfb_resume import cfb_resume
resume = cfb_resume(2023)
resume.sort("sos_rank").head()
```

### cfb_returning_production {#cfb_returning_production}

`cfb_returning_production(seasons: 'int | list[int]', *, division: 'str' = 'fbs', return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Returning production per team-season (offense / defense / overall).

For each requested season S, computes the fraction of season S-1 unit
production attributable to players on the season-S roster (Bill Connelly's
returning-production concept; unit weights from `get_constants`).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `seasons` | `int \| list[int]` |  | Target season or list of seasons (production is drawn from S-1). |
| `division` | `str` | `'fbs'` | Division slug for constants lookups. |
| `return_as_pandas` | `bool` | `False` | If True, return a pandas DataFrame; otherwise polars. |

**Returns**

Per `(season, team_id)`: `off_returning`, `def_returning`, `overall_returning` (Float64 fractions in [0, 1]), `n_returning` (Int64 count of returning contributors), `def_basis`, `overall_basis` (Utf8, below), `is_estimated` (Boolean). `team_id` is the ESPN team id as Utf8 -- BREAKING vs the previous release, which emitted a normalized team NAME under `team` and joined at 57.7%. Zero-row (typed) when the box data is unavailable. `is_estimated` is True for **2004 only**, where season-2003 production is parsed from CFBD play text because ESPN's player box starts in 2004. Back-tested on 2005, where both sources exist, that route tracks the box route at r=0.73 (MAE 0.11) but reads about 0.085 LOW. It ranks teams well; it is not on the same level as its neighbors, so filter on this flag before comparing 2004 against another season. 2004 also carries a null `def_returning` -- 2003 play text has no defensive ids. `def_basis` names the defensive measure: `"participants"` when the production season is 2014+ (tackles, assists, tackles for loss, shared sacks, passes defended -- 92-100% of teams), `"pbp_splash"` for 2004-2013 (sacks, interceptions, pass breakups, forced fumbles; no tackle volume, so not on the same scale), `"box"` when that source's release is missing, null with `def_returning`. `overall_basis` is `"offense+defense"`, or `"offense"` for a team with no defensive value, whose overall then equals `off_returning`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season the returning fractions describe (production drawn from the prior season). |
| `team_id` | String | ESPN team id as a string (integer-origin). |
| `off_returning` | Float64 | Fraction of prior-season attributed offensive yardage (passing + rushing + receiving) returning on the current roster. |
| `def_returning` | Float64 | Fraction of prior-season weighted defensive production returning on the current roster; the measure is named in def_basis. |
| `overall_returning` | Float64 | Unit fractions combined with the fitted returning_prod_weights (FBS offense 0.49 / defense 0.51, the 2018-2025 fit in fit_returning_weights.py). |
| `n_returning` | Int64 | Count of prior-season contributors present on the current roster. |
| `def_basis` | String | Defensive measure behind def_returning: participants (production season 2014+: tackles, assists, tackles for loss, shared sacks, passes defended), pbp_splash (2004-2013: sacks, interceptions, pass breakups, forced fumbles; no tackle volume, so not on the same scale), box (the source release was missing), or null with def_returning. |
| `overall_basis` | String | Units in overall_returning: offense+defense, or offense for a team with no defensive value, whose overall then equals off_returning. |
| `is_estimated` | Boolean | True for 2004 only, where season-2003 production is parsed from play text; it reads about 0.085 low against the box route. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If the season-S CFBD roster cannot be resolved to team ids above the crosswalk match floor (the ESPN roster carries `team_id` and needs no resolution; the two are unioned, see `_roster_keys`). |

**Example**

```python
from sportsdataverse.cfb import cfb_returning_production
rp = cfb_returning_production(2023)
rp.sort("overall_returning", descending=True).head(10)
```

### cfb_season_odds {#cfb_season_odds}

`cfb_season_odds(seasons: 'int | list[int]', *, as_of_date: 'datetime.date | None' = None, n_sims: 'int' = 10000, playoff_seeds: 'int | None' = None, seed: 'int' = 0, era: 'str' = 'modern', return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Ratings-driven season Monte Carlo: conference / playoff / championship odds.

Thin wrapper over `cfb_simulations.cfb_simulations` -- it builds the ratings
with `cfb_ratings.cfb_ratings`, converts the schedule to the engine format
with `cfb_standings.cfb_games_from_schedule` (re-keyed on ESPN `team_id` so
the ratings align), and feeds `make_ratings_compute_results` as the sampler.
All season / standings / bracket machinery is reused; unplayed games are simulated,
played games (before `as_of_date`) are kept. Only FBS programs (schedule
`division == "fbs"`) enter the simulated universe; non-FBS opponents stay in the
game set -- their games still count toward FBS records -- but can never reach the
standings, the playoff field, or the output.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `seasons` | `int \| list[int]` |  | A single season (an `int`, or a one-element list). Multiple seasons raise `ValueError` -- the simulation engine is single-season. |
| `as_of_date` | `date \| None` | `None` | Leakage boundary applied to BOTH the ratings vintage and the game set. Ratings are fit only on plays from games with `date < as_of_date` (`cfb_ratings.cfb_ratings`), and schedule results from `start_date` on/after `as_of_date` are masked so those games are simulated instead of replayed; masked postseason rows are dropped (the matchup is itself an outcome) and regenerated from each sim's own standings. `None` uses the full season as-is. |
| `n_sims` | `int` | `10000` | Number of simulated seasons. |
| `playoff_seeds` | `int \| None` | `None` | CFP field size. The default (`None`) follows the season: 24 from 2027, else 12. |
| `seed` | `int` | `0` | RNG seed for reproducibility. |
| `era` | `str` | `'modern'` | Era key into `cfb_prediction_constants.CFB_CONSTANTS`. |
| `return_as_pandas` | `bool` | `False` | If True, return a pandas DataFrame; otherwise polars. |

**Returns**

One row per team: `season`, `team_id` (Utf8), `exp_wins`, `conf_title_prob`, `playoff_prob`, `first_round_bye_prob`, `cfp_champ_prob` (Float64 probabilities in [0, 1]). Zero-row (typed) when no ratings/schedule are available.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season simulated (null for a pooled multi-season call). |
| `team_id` | String | Team ESPN id (character join key). |
| `exp_wins` | Float64 | Mean wins per simulated season. |
| `conf_title_prob` | Float64 | Share of simulations in which the team won its conference. |
| `playoff_prob` | Float64 | Share of simulations in which the team made the College Football Playoff field. |
| `first_round_bye_prob` | Float64 | Share of simulations in which the team earned a CFP first-round bye. |
| `cfp_champ_prob` | Float64 | Share of simulations in which the team won the College Football Playoff national championship. |

**Example**

```python
from sportsdataverse.cfb.cfb_season_odds import cfb_season_odds
odds = cfb_season_odds(2023, n_sims=2000)
odds.sort("cfp_champ_prob", descending=True).head()
```

### cfb_transfer_impact {#cfb_transfer_impact}

`cfb_transfer_impact(target_season: 'int | list[int]', *, division: 'str' = 'fbs', alpha: 'float' = 1.0, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Net transfer talent and its projected win-total impact per team-season.

`pred_win_delta` comes from an on-demand ridge of realized win deltas on
`net_transfer_talent` fitted over strictly-prior seasons (the as-of
boundary is enforced internally per target season).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `target_season` | `int \| list[int]` |  | Season (or list) to score. |
| `division` | `str` | `'fbs'` | Division slug for the star-points constants. |
| `alpha` | `float` | `1.0` | Ridge L2 penalty. |
| `return_as_pandas` | `bool` | `False` | If True, return a pandas DataFrame; otherwise polars. |

**Returns**

Per (season, team_id): `net_transfer_talent` (Float64), `pred_win_delta` (Float64). Zero-row (typed) when no data.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season the net transfer talent describes. |
| `team_id` | String | ESPN team id as a string (rosters team_id, cast Int64 to Utf8). |
| `net_transfer_talent` | Float64 | Incoming minus outgoing transfer talent points for the season. |
| `pred_win_delta` | Float64 | Ridge-projected win-total change from net transfer talent (as-of fit; weak observed validity - see the strict-xfail gate). |

**Example**

```python
from sportsdataverse.cfb import cfb_transfer_impact
imp = cfb_transfer_impact(2024)
imp.sort("net_transfer_talent", descending=True).head(10)
```

### cfb_transfer_moves {#cfb_transfer_moves}

`cfb_transfer_moves(seasons: 'int | list[int]', *, division: 'str' = 'fbs', return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Transfer moves inferred from year-over-year roster diffs.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `seasons` | `int \| list[int]` |  | Destination season(s) to extract moves for (each compares S-1 -> S). |
| `division` | `str` | `'fbs'` | Division slug for the star-points constants. |
| `return_as_pandas` | `bool` | `False` | If True, return a pandas DataFrame; otherwise polars. |

**Returns**

One row per move side: `season` (Int64, the destination season), `team_id` (Utf8 ESPN team id), `player_id` (Utf8 ESPN athlete id), `direction` ("in" | "out"), `prior_team_id` (Utf8 ESPN team id of the season S-1 team), `talent_points` (Float64, name-joined to the `cfb_recruits` release; the 0-star default when the player has no recruit rating). Zero-row (typed) when rosters are unavailable.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Destination season of the move (compares rosters S-1 to S). |
| `team_id` | String | ESPN team id (as a string) of the side this row describes (destination for "in", origin for "out"). |
| `player_id` | String | ESPN athlete id as a string. |
| `direction` | String | Move side - "in" (arriving at team_id) or "out" (leaving team_id). |
| `prior_team_id` | String | ESPN team id (as a string) of the season S-1 team. |
| `talent_points` | Float64 | Recruit-star talent points (name-matched to the 247 recruit record; 0-star default when unrated). |

**Example**

```python
from sportsdataverse.cfb import cfb_transfer_moves
moves = cfb_transfer_moves(2024)
moves.filter(pl.col("direction") == "in").group_by("team_id").len()
```

### create_drive_summary {#create_drive_summary}

`create_drive_summary(drives: 'list[dict] | dict', frame: 'pl.DataFrame', home_id: 'str | int', away_id: 'str | int', periods: 'set[int] | str | None' = None) -> 'dict | None'`

Build the StatBroadcast-style drive summary, chart, and long-play lists.

A drive belongs to the quarter it STARTED in. On a windowed build the
full drive sequence still provides context (running score, the previous
drive for OBTAINED and points-off-turnovers), but only in-window drives
are counted, charted, or listed. `largest_lead` and the time-leading /
time-tied split window too: the score state is read from the whole
regulation play sequence and then clipped to the window's clock intervals
(one per contiguous run of quarters, so a gapped set never charges the
quarter it skipped). Under `"ot"` the clock has no axis to integrate over
and only `largest_lead` ships.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `drives` | `list[dict]` |  | the ESPN drives grouping, in game order (`previous` plus the in-progress `current` drive, if any). |
| `frame` | `pl.DataFrame` |  | the enriched plays frame from `CFBPlayProcess.run_processing_pipeline` (`plays_frame`). |
| `home_id` | `str \| int` |  | ESPN home team id. |
| `away_id` | `str \| int` |  | ESPN away team id. |
| `periods` | `set[int] \| str \| None` | `None` | optional window -- a set of quarter numbers (e.g. `{1, 2}`) or the string `"ot"` (every period > 4). `None` = full game. |

**Returns**

`{"teams": {...}, "chart": [...], "scores": [...], "longPlays": {...}}` keyed by team id, or `None` when the inputs are unusable (no drives, empty frame, or an empty window).

**Example**

```python
summary = create_drive_summary(drives, game.plays_frame, "52", "61")
```

### create_situational_stats {#create_situational_stats}

`create_situational_stats(frame: 'pl.DataFrame', home_id: 'str | int', away_id: 'str | int', window_expr: 'pl.Expr | None' = None) -> 'dict | None'`

Build the situational team-stats block from a plays frame.

`two_minute` and `middle_8` are omitted from a windowed build: both name
a clock window of their own, so intersecting them with another window
describes neither (middle-8 inside Q1 is empty). Every other section,
`pace` and `non_garbage` included, is computed on the windowed slice and
ships with it.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `frame` | `pl.DataFrame` |  | the enriched plays frame from `CFBPlayProcess.run_processing_pipeline` (`plays_frame`), or the NFL processor's. An NFL frame must keep its `play_type_nfl` column: without it the penalties are counted by the college rule. |
| `home_id` | `str \| int` |  | ESPN home team id. |
| `away_id` | `str \| int` |  | ESPN away team id. |
| `window_expr` | `Expr \| None` | `None` | optional polars filter expression windowing the windowable sections to that slice (e.g. `pl.col("period") == 3`). `None` = full game. |

**Returns**

`{"teams": {<team_id>: {<section>: ...}}}` or `None` when the frame is unusable or the window is empty.

**Example**

```python
stats = create_situational_stats(game.plays_frame, "52", "61")
```
