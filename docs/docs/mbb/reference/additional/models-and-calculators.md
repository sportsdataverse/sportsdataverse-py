---
title: "Men's college basketball — additional Python functions — Models and calculators: AssistEvent–build_d"
sidebar_label: "Models and calculators: AssistEvent–build_d"
sidebar_position: 14
description: "Men's college basketball — additional Python functions — Models and calculators: AssistEvent–build_d — function reference in sdv-py, the SportsDataverse Python package."
---
# Men's college basketball — additional Python functions — Models and calculators: AssistEvent–build_d

### AssistEvent {#AssistEvent}

`AssistEvent(player_code: 'str', count: 'ShotClockStats' = <factory>) -> None`

One assist relationship's counts (`LineupEventStats.AssistEvent`).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `player_code` | `str` |  | The other player in the assist event (by code). |
| `count` | `ShotClockStats` | `<factory>` | The assist counts, by shot-clock segment. |

### AssistInfo {#AssistInfo}

`AssistInfo(counts: 'ShotClockStats' = <factory>, target: 'list[AssistEvent] | None' = None, source: 'list[AssistEvent] | None' = None) -> None`

Detailed assist info, split into given/received

(`LineupEventStats.AssistInfo`).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `counts` | `ShotClockStats` | `<factory>` | Raw assist statistics. |
| `target` | `list[AssistEvent] \| None` | `None` | Players "I" assisted, if tracked. |
| `source` | `list[AssistEvent] \| None` | `None` | Players who assisted "me", if tracked. |

### ConferenceId {#ConferenceId}

`ConferenceId(name: 'str') -> None`

CBB conference identifier (`ConferenceId`, ``models/ConferenceId

.scala`, `AnyVal`). **Scope addition** -- the first model
consumed by `mbb_ncaa_team_parsers.py` (`TeamIdParser.get_team_triples`
/ `build_lineup_cli_array` / `build_available_team_list``). Appended
here (not inserted among the 5a-reviewed classes above) to keep this an
additive-only change, matching `RosterEntry`'s precedent.

**`ConferenceId.is_high_major` (the companion object's other member) is NOT ported.** It has no call site
anywhere in `TeamIdParser`/`TeamScheduleParser` (verified: the only
other `ConferenceId` construction sites in the upstream tree are
`kenpom/TeamParser.scala` and `BuildIngestPipeline.scala`, neither of
which is in this port's scope, and neither calls `is_high_major`
either) -- nothing in the ported parsers would exercise it. Noted here rather than
silently dropped, matching this module's precedent for other
unreferenced companion-object members (see the module docstring's
`Year.until` / `Game.Score.by_winner` notes).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `name` | `str` |  | The unique name of the conference. |

### CutdownShotEvent {#CutdownShotEvent}

`CutdownShotEvent(loc: 'ShotLocation | None', geo: 'ShotGeo | None', dist: 'float | None', pts: 'int', value: 'int', is_ast: 'bool | None', is_trans: 'bool | None', is_orb: 'bool | None') -> None`

A narrowed `ShotEvent`, keeping only the fields needed once a

shot has been matched to a player/lineup event (`CutdownShotEvent`). **Scope addition** --
ported for shape fidelity even though **it is dead code in the ENTIRE
upstream tree**: grepping shows it appears only in its own definition
(`ShotEvent.scala`) and as the never-populated `shot_info:
Option[CutdownShotEvent]` field on `PlayerEvent.scala` -- it is never
constructed anywhere. (`PlayByPlayUtils.shot_value` is an UNRELATED
`event_str -> int` point-value classifier that merely shares a similar
name -- the enrichment pass does NOT produce this type either.) Appended here (not
inserted among the 5a-reviewed classes above) to keep this an
additive-only change, matching `RosterEntry`/`ConferenceId`'s
precedent.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `loc` | `ShotLocation \| None` |  | The shot's court location, in feet, if known. |
| `geo` | `ShotGeo \| None` |  | The shot's synthetic lat/lon, if known. |
| `dist` | `float \| None` |  | The shot's distance from the basket, in feet, if known. |
| `pts` | `int` |  | The point value if made (`2`/`3`), else `0`. |
| `value` | `int` |  | The shot's attempt value (`2`/`3`), regardless of make/miss. |
| `is_ast` | `bool \| None` |  | Whether the shot was assisted, if known. |
| `is_trans` | `bool \| None` |  | Whether the shot was in transition, if known. |
| `is_orb` | `bool \| None` |  | Whether the shot followed an offensive rebound, if known. |

### Direction {#Direction}

`Direction(*values)`

Which team is in possession (`RawGameEvent.Direction`).

### FieldGoalStats {#FieldGoalStats}

`FieldGoalStats(attempts: 'ShotClockStats' = <factory>, made: 'ShotClockStats' = <factory>, ast: 'ShotClockStats | None' = None) -> None`

Field-goal counting stats (`LineupEventStats.FieldGoalStats`).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `attempts` | `ShotClockStats` | `<factory>` | Shot attempts, successful or not. |
| `made` | `ShotClockStats` | `<factory>` | Successful shot attempts. |
| `ast` | `ShotClockStats \| None` | `None` | Successful shot attempts that were assisted, if tracked. |

### LeagueConstants {#LeagueConstants}

`LeagueConstants(hfa: 'float', margin_sd: 'float', em_scale: 'float', avg_tempo: 'float', game_length: 'float', avg_efficiency: 'float', quad_thresholds: 'dict[str, dict[str, int]]', bubble_adj_em: 'float', in_game_wp_artifact: 'str', home_edge: 'float | None' = None) -> None`

Per-league fitted constants for the prediction & tournament stack.

Algorithms in the stack are league-agnostic; every men's/women's-specific
number lives here so a WBB caller is a by-reference shim plus this table
(the same pattern `wbb_rapm` / `wbb_ratings` already use).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `hfa` | `float` |  | Home-court advantage in points (fitted on the 2024 backtest). |
| `margin_sd` | `float` |  | Std. dev. of the game-margin residual (fitted on the 2024 backtest; the Brier-minimizing sigma agrees to within 0.04). |
| `em_scale` | `float` |  | Slope applied to the AdjEM difference when predicting a game margin. AdjEM is per-100-possessions, so a game margin scales by ~tempo/100 (~0.67); the fitted value is lower still because the as-of AdjEM estimate is noisy and the optimal predictive slope is attenuated (regression dilution). Fitted jointly with `hfa`. |
| `avg_tempo` | `float` |  | Mean possessions per 40 minutes of the 2024 season. The predictions use the season's own average (`~sportsdataverse._common.ratings.season_pace`); this stands in when no league's worth of ratings is given. |
| `game_length` | `float` |  | Mean minutes played over 40, overtime included (2015-2024): what takes expected possessions per 40 minutes to a real game's total. |
| `avg_efficiency` | `float` |  | League baseline points per 100 possessions. |
| `quad_thresholds` | `dict[str, dict[str, int]]` |  | NET-style quadrant opponent-rank upper bounds, keyed by venue (`home` / `neutral` / `away`) then `q1` / `q2` / `q3` (Quad 4 is any opponent ranked worse than `q3`). |
| `bubble_adj_em` | `float` |  | AdjEM of a bubble-quality team on THIS engine's scale (mean of engine ranks 40-50 on the fit season) -- the WAB baseline. |
| `in_game_wp_artifact` | `str` |  | Filename of the bundled in-game-WP coefficients under `sportsdataverse/mbb/models` (fitted + committed in Phase 3). |
| `home_edge` | `float \| None` | `None` | Home-court advantage in points per 100 possessions, for the code that adjusts per-100 efficiencies (`rating_edge`). `None` uses `hfa` there, which is in points a game and so about a third too small; correcting it alone predicted slightly worse, so it is unset (`tools/models/college_home_edge/RESULT.md`). |

### LineupEvent {#LineupEvent}

`LineupEvent(date: 'datetime', location_type: 'LocationType', start_min: 'float', end_min: 'float', duration_mins: 'float', score_info: 'ScoreInfo', team: 'TeamSeasonId', opponent: 'TeamSeasonId', lineup_id: 'LineupId', players: 'list[PlayerCodeId]', players_in: 'list[PlayerCodeId]', players_out: 'list[PlayerCodeId]', raw_game_events: 'list[RawGameEvent]', team_stats: 'LineupEventStats', opponent_stats: 'LineupEventStats', player_count_error: 'int | None' = None) -> None`

A portion of a game during which a given lineup was on the floor

(`LineupEvent`).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `date` | `datetime` |  | The date of the game. |
| `location_type` | `LocationType` |  | Home/away/neutral (etc.) for this game. |
| `start_min` | `float` |  | The point in the game at which the lineup entered. |
| `end_min` | `float` |  | The point in the game at which the lineup changed. |
| `duration_mins` | `float` |  | The duration of the lineup. |
| `score_info` | `ScoreInfo` |  | The score differential context for this event. |
| `team` | `TeamSeasonId` |  | The team under analysis. |
| `opponent` | `TeamSeasonId` |  | The opposing team. |
| `lineup_id` | `LineupId` |  | A string that defines the set of players on the floor. |
| `players` | `list[PlayerCodeId]` |  | Mapping from player code to full identity, for this lineup. |
| `players_in` | `list[PlayerCodeId]` |  | Players who subbed in for this event. |
| `players_out` | `list[PlayerCodeId]` |  | Players who subbed out for this event. |
| `raw_game_events` | `list[RawGameEvent]` |  | The raw NCAA event strings for both teams. |
| `team_stats` | `LineupEventStats` |  | Numerical stats extracted for the lineup (team side). |
| `opponent_stats` | `LineupEventStats` |  | Numerical stats extracted for the lineup (opponent side). |
| `player_count_error` | `int \| None` | `None` | If the lineup is "impossible", the number of players actually seen (for analysis purposes). |

### LineupEventStats {#LineupEventStats}

`LineupEventStats(num_events: 'int' = 0, num_possessions: 'int' = 0, fg: 'FieldGoalStats' = <factory>, fg_rim: 'FieldGoalStats' = <factory>, fg_mid: 'FieldGoalStats' = <factory>, fg_2p: 'FieldGoalStats' = <factory>, fg_3p: 'FieldGoalStats' = <factory>, ft: 'FieldGoalStats' = <factory>, orb: 'ShotClockStats | None' = None, drb: 'ShotClockStats | None' = None, to: 'ShotClockStats' = <factory>, stl: 'ShotClockStats | None' = None, blk: 'ShotClockStats | None' = None, assist: 'ShotClockStats | None' = None, ast_rim: 'AssistInfo | None' = None, ast_mid: 'AssistInfo | None' = None, ast_3p: 'AssistInfo | None' = None, foul: 'ShotClockStats | None' = None, player_shot_info: 'PlayerShotInfo | None' = None, pts: 'int' = 0, plus_minus: 'int' = 0) -> None`

A lineup event's full counting-stat tree (`LineupEventStats`).

Only `num_events`/`num_possessions`/`pts`/`plus_minus` are
exercised by the possession builder -- see the module docstring's scope note.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `num_events` | `int` | `0` | Number of raw events folded into this lineup event. |
| `num_possessions` | `int` | `0` | Number of possessions attributed to this lineup event. |
| `fg` | `FieldGoalStats` | `<factory>` | Overall field-goal stats. |
| `fg_rim` | `FieldGoalStats` | `<factory>` | Rim field-goal stats. |
| `fg_mid` | `FieldGoalStats` | `<factory>` | Mid-range field-goal stats. |
| `fg_2p` | `FieldGoalStats` | `<factory>` | 2pt field-goal stats. |
| `fg_3p` | `FieldGoalStats` | `<factory>` | 3pt field-goal stats. |
| `ft` | `FieldGoalStats` | `<factory>` | Free-throw stats. |
| `orb` | `ShotClockStats \| None` | `None` | Offensive-rebound stats, if tracked. |
| `drb` | `ShotClockStats \| None` | `None` | Defensive-rebound stats, if tracked. |
| `to` | `ShotClockStats` | `<factory>` | Turnover stats. |
| `stl` | `ShotClockStats \| None` | `None` | Steal stats, if tracked. |
| `blk` | `ShotClockStats \| None` | `None` | Block stats, if tracked. |
| `assist` | `ShotClockStats \| None` | `None` | Assist stats, if tracked. |
| `ast_rim` | `AssistInfo \| None` | `None` | Rim-shot assist info, if tracked. |
| `ast_mid` | `AssistInfo \| None` | `None` | Mid-range-shot assist info, if tracked. |
| `ast_3p` | `AssistInfo \| None` | `None` | 3pt-shot assist info, if tracked. |
| `foul` | `ShotClockStats \| None` | `None` | Foul stats, if tracked. |
| `player_shot_info` | `PlayerShotInfo \| None` | `None` | Per-player shot-quality info, if tracked. |
| `pts` | `int` | `0` | Points scored. |
| `plus_minus` | `int` | `0` | Point differential while this lineup was on the floor. |

**Methods**

#### LineupEventStats.empty

`LineupEventStats.empty() -> 'LineupEventStats'`

A fresh all-defaults `LineupEventStats`.

### LineupId {#LineupId}

`LineupId(value: 'str') -> None`

The set of players on the floor, as an opaque id string

(`LineupEvent.LineupId`, `AnyVal`).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `value` | `str` |  | The opaque lineup identifier. |

### LocationType {#LocationType}

`LocationType(*values)`

Game location (`Game.LocationType`).

### PlayerCodeId {#PlayerCodeId}

`PlayerCodeId(code: 'str', id: 'PlayerId', ncaa_id: 'str | None' = None) -> None`

A player's within-team-season code paired with their full identity

(`LineupEvent.PlayerCodeId`).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `code` | `str` |  | The player code, unique within the team/season only. |
| `id` | `PlayerId` |  | The player's globally-unique identity. |
| `ncaa_id` | `str \| None` | `None` | The player's NCAA-issued id, if known. |

### PlayerEvent {#PlayerEvent}

`PlayerEvent(player: 'PlayerCodeId', player_stats: 'LineupEventStats', date: 'datetime', location_type: 'LocationType', start_min: 'float', end_min: 'float', duration_mins: 'float', score_info: 'ScoreInfo', team: 'TeamSeasonId', opponent: 'TeamSeasonId', lineup_id: 'LineupId', players: 'list[PlayerCodeId]', players_in: 'list[PlayerCodeId]', players_out: 'list[PlayerCodeId]', raw_game_events: 'list[RawGameEvent]', team_stats: 'LineupEventStats', opponent_stats: 'LineupEventStats', player_count_error: 'int | None' = None) -> None`

A lineup event's stats, narrowed to one player (`PlayerEvent`). **Scope addition**

-- deferred by 5a since only `~sportsdataverse.mbb
.mbb_ncaa_lineup_enrich.create_player_events` (5c.4) returns it. Appended
here (not inserted among the 5a-reviewed classes above) to keep this an
additive-only change.

Same field shape as `LineupEvent` with two fields prepended
(`player`, `player_stats`) -- the Scala builds this via a
`shapeless.LabelledGeneric` HList splice of `PlayerEvent`'s own
`player`/`player_stats` onto every field of a `LineupEvent`
instance; this port has no generic-programming machinery, so
`~sportsdataverse.mbb.mbb_ncaa_lineup_enrich.create_player_events`
constructs the dataclass directly instead.

**`SingleEventMeta` / `event_meta` / `game_id` are NOT ported.**
`PlayerEvent.scala`'s companion object nests a `SingleEventMeta` case
class, but the two fields that would carry it (`event_meta`,
`game_id`) are commented out in the Scala source itself -- never part of the live case class, and
`create_player_events` never constructs a `SingleEventMeta`. Nothing
to defer; there is no live field to port.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `player` | `PlayerCodeId` |  | The player this narrowed event describes. |
| `player_stats` | `LineupEventStats` |  | The player's own numerical stats for this lineup event. |
| `date` | `datetime` |  | The date of the game. |
| `location_type` | `LocationType` |  | Home/away/neutral (etc.) for this game. |
| `start_min` | `float` |  | The point in the game at which the lineup entered. |
| `end_min` | `float` |  | The point in the game at which the lineup changed. |
| `duration_mins` | `float` |  | The duration of the lineup. |
| `score_info` | `ScoreInfo` |  | The score differential context for this event. |
| `team` | `TeamSeasonId` |  | The team under analysis. |
| `opponent` | `TeamSeasonId` |  | The opposing team. |
| `lineup_id` | `LineupId` |  | A string that defines the set of players on the floor. |
| `players` | `list[PlayerCodeId]` |  | Mapping from player code to full identity, for this lineup. |
| `players_in` | `list[PlayerCodeId]` |  | Players who subbed in for this event. |
| `players_out` | `list[PlayerCodeId]` |  | Players who subbed out for this event. |
| `raw_game_events` | `list[RawGameEvent]` |  | The raw NCAA event strings for both teams. |
| `team_stats` | `LineupEventStats` |  | Numerical stats extracted for the lineup (team side). |
| `opponent_stats` | `LineupEventStats` |  | Numerical stats extracted for the lineup (opponent side). |
| `player_count_error` | `int \| None` | `None` | If the lineup is "impossible", the number of players actually seen (for analysis purposes). |

### PlayerShotInfo {#PlayerShotInfo}

`PlayerShotInfo(unknown_3pm: 'tuple[int, int, int, int, int] | None' = None, early_3pa: 'tuple[int, int, int, int, int] | None' = None, unast_3pm: 'tuple[int, int, int, int, int] | None' = None, ast_3pm: 'tuple[int, int, int, int, int] | None' = None) -> None`

Per-player shot-quality info, keyed by lineup slot

(`LineupEventStats.PlayerShotInfo`).
Each tuple is a fixed-arity 5-slot (one per lineup spot), mirroring the
Scala `PlayerTuple[Int] = Tuple5[Int, Int, Int, Int, Int]` alias.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `unknown_3pm` | `tuple[int, int, int, int, int] \| None` | `None` | 3pt makes of unknown assist status, per slot. |
| `early_3pa` | `tuple[int, int, int, int, int] \| None` | `None` | Early-shot-clock 3pt attempts, per slot. |
| `unast_3pm` | `tuple[int, int, int, int, int] \| None` | `None` | Unassisted 3pt makes, per slot. |
| `ast_3pm` | `tuple[int, int, int, int, int] \| None` | `None` | Assisted 3pt makes, per slot. |

### PlayerValueConstants {#PlayerValueConstants}

`PlayerValueConstants(pace_baseline: 'float', bubble_recruit_rank: 'int', bundle_prefix: 'str') -> None`

Per-league constants for the player-value spine.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pace_baseline` | `float` |  | League baseline possessions per game (per-100 scaling). |
| `bubble_recruit_rank` | `int` |  | National recruit rank of a "bubble" high-major rotation player (recruiting-model reference point). |
| `bundle_prefix` | `str` |  | Artifact filename prefix under `mbb/models` (`"mbb"` / `"wbb"`). |

### PossCalcFragment {#PossCalcFragment}

`PossCalcFragment(shots_made_or_missed: 'int' = 0, liveball_orbs: 'int' = 0, actual_deadball_orbs: 'int' = 0, ft_events: 'int' = 0, ignored_and_ones: 'int' = 0, bad_fouls: 'int' = 0, offsetting_bad_fouls: 'int' = 0, turnovers: 'int' = 0) -> None`

Running stats needed to calculate possessions for one lineup event,

one direction at a time (`PossessionUtils.PossCalcFragment`).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `shots_made_or_missed` | `int` | `0` | Count of shot attempts (made or missed). |
| `liveball_orbs` | `int` | `0` | Count of live-ball offensive rebounds. |
| `actual_deadball_orbs` | `int` | `0` | Count of dead-ball offensive rebounds. |
| `ft_events` | `int` | `0` | Count of free-throw *sets* (capped-at-1 flag per set). |
| `ignored_and_ones` | `int` | `0` | Count of and-one free throws ignored for possession purposes (capped-at-1 flag). |
| `bad_fouls` | `int` | `0` | Count of technical/flagrant fouls counted against the defending side (capped-at-1 flag). |
| `offsetting_bad_fouls` | `int` | `0` | Count of technical/flagrant fouls that offset (net zero) rather than counting against either side (capped-at-1 flag). |
| `turnovers` | `int` | `0` | Count of turnovers. |

### PossessionEvent {#PossessionEvent}

`PossessionEvent(dir: 'Direction') -> None`

Decomposes `RawGameEvent`\ s into attacking/defending sides

(`RawGameEvent.PossessionEvent`).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `dir` | `Direction` |  | Which team (`Direction.TEAM` / `Direction.OPPONENT`) is currently in possession. |

**Methods**

#### PossessionEvent.attacking_team

`PossessionEvent.attacking_team(ev: 'RawGameEvent') -> 'str | None'`

The event string for the team in possession, or `None`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `ev` | `RawGameEvent` |  | The raw game event to inspect. |

**Returns**

`ev.team` if `dir` is `Direction.TEAM`, `ev.opponent` if `Direction.OPPONENT`, else `None`.

#### PossessionEvent.defending_team

`PossessionEvent.defending_team(ev: 'RawGameEvent') -> 'str | None'`

The event string for the team NOT in possession, or `None`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `ev` | `RawGameEvent` |  | The raw game event to inspect. |

**Returns**

`ev.team` if `dir` is `Direction.OPPONENT`, `ev.opponent` if `Direction.TEAM`, else `None`.

### PreseasonPrior {#PreseasonPrior}

`PreseasonPrior(regression: ForwardRef('float'), new_team_quantile: ForwardRef('float'), weight: ForwardRef('float'), rating_sd: ForwardRef('float'), target: ForwardRef('str') = 'league')`

The college preseason prior and the season sim's rating noise, per league.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `regression` | `ForwardRef('float')` |  | Multiplies a team's prior-season final AdjO / AdjD deviation from its `target` (1 carries it over in full, 0 starts everyone on the target). |
| `new_team_quantile` | `ForwardRef('float')` |  | A program new to Division I starts at this quantile of last season's Division I AdjEM. |
| `weight` | `ForwardRef('float')` |  | The prior's weight in pseudo-games: a team with `g` games so far is rated `g / (g + weight)` on this season and the rest on the prior. |
| `rating_sd` | `ForwardRef('float')` |  | The season sim draws one AdjEM shift per team per simulated season, `N(0, rating_sd ** 2 / (g + weight))`. |
| `target` | `ForwardRef('str')` | `'league'` | What `regression` shrinks toward: `"league"` (the league average) or `"conference"` (the team's conference average last season, when that conference had at least `~sportsdataverse._common.team_strength.CONFERENCE_MIN_TEAMS` rated Division I teams; otherwise, and for the independents, the league average). |

### RapmConfig {#RapmConfig}

`RapmConfig(...)`

Port of `RapmConfig` (`RapmUtils.ts:175-179`).

### RapmPlayerContext {#RapmPlayerContext}

`RapmPlayerContext(...)`

Port of `RapmPlayerContext` (`RapmUtils.ts:147-173`).

See the module docstring for why `filtered_lineups` is a Python
callable rather than a materialized dict.

### RapmPreProcDiagnostics {#RapmPreProcDiagnostics}

`RapmPreProcDiagnostics(...)`

Port of `RapmPreProcDiagnostics` (`RapmUtils.ts:187-194`) -- the

multi-collinearity diagnostic `calc_collinearity_diag` returns.

### RapmPriorInfo {#RapmPriorInfo}

`RapmPriorInfo(...)`

Port of `RapmPriorInfo` (`RapmUtils.ts:124-133`).

### RapmProcessingInputs {#RapmProcessingInputs}

`RapmProcessingInputs(...)`

Port of `RapmProcessingInputs` (`RapmUtils.ts:196-203`).

See the module docstring for why `soln_matrix` and
`sd_rapm` are plain nested `list`s rather than `NDArray`s, and why
`sd_rapm` exists at all (a Python-only addition beyond upstream's own
return shape).

### RawGameEvent {#RawGameEvent}

`RawGameEvent(min: 'float', team: 'str | None' = None, opponent: 'str | None' = None) -> None`

A single NCAA play-by-play event line (`LineupEvent.RawGameEvent`).

Exactly one of `team` / `opponent` is populated per event -- the raw
string is the literal `"date,time,event"` line from the NCAA website.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `min` | `float` |  | The game-clock minute (fractional) this event occurred at. |
| `team` | `str \| None` | `None` | The raw event string, if this event belongs to the team under analysis. |
| `opponent` | `str \| None` | `None` | The raw event string, if this event belongs to the opponent. |

**Methods**

#### RawGameEvent.for_opponent

`RawGameEvent.for_opponent(s: 'str', min: 'float') -> 'RawGameEvent'`

Build an opponent-side event (Scala ``RawGameEvent.opponent(s,

min)` -- renamed per the "Scala
idiom decisions" module note to avoid colliding with the
`opponent`` field).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `s` | `str` |  |  |
| `min` | `float` |  |  |

#### RawGameEvent.for_team

`RawGameEvent.for_team(s: 'str', min: 'float') -> 'RawGameEvent'`

Build a team-side event (Scala `RawGameEvent.team(s, min)` -- renamed per the "Scala idiom

decisions" module note to avoid colliding with the `team` field).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `s` | `str` |  |  |
| `min` | `float` |  |  |

### RosterEntry {#RosterEntry}

`RosterEntry(player_code_id: 'PlayerCodeId', number: 'str', pos: 'str', height: 'str', height_in: 'int | None', year_class: 'str', gp: 'int', origin: 'str | None', role: 'str | None') -> None`

An entry in an NCAA team roster (`RosterEntry`, ``models/ncaa

/RosterEntry.scala`). **Scope addition** -- the first
model consumed by the HTML-parser layer (`mbb_ncaa_roster_parser.py``).
Appended here (not inserted among the 5a-reviewed classes above) to keep
this an additive-only change, matching `PlayerEvent`'s precedent.

The trailing `role` field (present in the Scala case class shape but
never populated by `RosterParser.parse_roster` -- every construction
site there, both the real-player and `__coach__` branches, passes the
literal `None` for it) is presumably set by a later phase's box-score
parser (`BoxscoreParser`, out of this task's scope); it is carried
here for shape fidelity even though the only producer never
populates it.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `player_code_id` | `PlayerCodeId` |  | The player's code + full identity (the roster-row equivalent of a box-score/PbP player reference). |
| `number` | `str` |  | The jersey number, as printed (may be non-numeric text). |
| `pos` | `str` |  | The listed position. |
| `height` | `str` |  | The listed height, in `"FT-IN"` text form (e.g. `"6-3"`). |
| `height_in` | `int \| None` |  | `height` parsed to total inches, if it matched `height_regex`. |
| `year_class` | `str` |  | The listed academic year (`"Fr"`/`"So"`/`"Jr"`/ `"Sr"`/etc.). |
| `gp` | `int` |  | Games played. |
| `origin` | `str \| None` |  | The player's hometown/prior-school text, if the source table has that column (v1 rosters only). |
| `role` | `str \| None` |  | Reserved for a later phase; always `None` from `parse_roster` (see above). |

### Score {#Score}

`Score(scored: 'int', allowed: 'int') -> None`

Points scored / allowed (`Game.Score`).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `scored` | `int` |  | Points scored by the team under analysis. |
| `allowed` | `int` |  | Points scored by the opponent. |

### ScoreInfo {#ScoreInfo}

`ScoreInfo(start: 'Score', end: 'Score', start_diff: 'int', end_diff: 'int') -> None`

Score context at the start/end of a lineup event

(`LineupEvent.ScoreInfo`).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `start` | `Score` |  | Score at the start of the event. |
| `end` | `Score` |  | Score at the end of the event. |
| `start_diff` | `int` |  | Score differential (team - opponent) at the start. |
| `end_diff` | `int` |  | Score differential (team - opponent) at the end. |

**Methods**

#### ScoreInfo.empty

`ScoreInfo.empty() -> 'ScoreInfo'`

A fresh zeroed `ScoreInfo` (`ScoreInfo.empty`).

### ShotClockStats {#ShotClockStats}

`ShotClockStats(total: 'int' = 0, early: 'int | None' = None, mid: 'int | None' = None, late: 'int | None' = None, orb: 'int | None' = None) -> None`

Counting stats broken down by shot-clock segment

(`LineupEventStats.ShotClockStats`).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `total` | `int` | `0` | Count across the entire shot clock. |
| `early` | `int \| None` | `None` | Count in the first 10s, if tracked. |
| `mid` | `int \| None` | `None` | Count in the middle 10s, if tracked. |
| `late` | `int \| None` | `None` | Count in the last 10s, if tracked. |
| `orb` | `int \| None` | `None` | Count in the first 10s following an offensive rebound, if tracked (else folded into `mid`/`late` as normal). |

### ShotEvent {#ShotEvent}

`ShotEvent(player: 'PlayerCodeId | None', date: 'datetime', location_type: 'LocationType', team: 'TeamSeasonId', opponent: 'TeamSeasonId', is_off: 'bool', lineup_id: 'LineupId | None', players: 'list[PlayerCodeId]', score: 'Score', min: 'float', loc: 'ShotLocation', geo: 'ShotGeo', dist: 'float', pts: 'int', value: 'int', ast_by: 'PlayerCodeId | None', is_ast: 'bool | None', is_trans: 'bool | None', raw_event: 'str | None') -> None`

Info about one shot taken during a game, all distances in feet

(`ShotEvent`). **Scope addition** -- the model produced by
`~sportsdataverse.mbb.mbb_ncaa_shot_parser.create_shot_event_data`.

**Fields `mbb_ncaa_shot_parser.create_shot_event_data` (this task)
actually populates:** `player` (best-effort -- tidy-resolved + coded
for the team under analysis, name-coded only for the opponent),
`date`/`location_type`/`team`/`opponent` (copied from the
box-score lineup), `is_off`, `score` (re-oriented for home/away/
neutral perspective), `min` (ascending game-clock time, after
`phase1_shot_event_enrichment`), `loc`/`dist` (transformed court
coordinates + Euclidean distance from the basket, after the
self-correcting flip pass), `geo` (synthetic lat/lon), `raw_event`
(the SVG `<title>` text, for debugging).

**Fields left as placeholders for the later enrichment pass
(`PlayByPlayUtils`/`ShotEnrichmentUtils`):** `lineup_id` (always
`None` here -- "discard if bad lineup" per the Scala comment, filled in
once the shot is matched against an actual on-floor lineup), `players`
(always `[]` here -- filled in from the matched lineup), `pts`
(**not the real point value** -- this task only sets it to `1`/`0`
for made/missed, matching the Scala's own `// (enrich in final phase)`
comment; the real 2pt/3pt value comes from `PlayByPlayUtils.shot_value`), `value` (always `0` here, same "final phase" note),
`ast_by`/`is_ast`/`is_trans` (always `None` here -- assist/
transition attribution needs the play-by-play cross-reference that the
enrichment pass builds).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `player` | `PlayerCodeId \| None` |  | The shooting player's code + identity, if resolved (`None` is never actually produced by this task's parser, but the type allows for it per the Scala `Option`). |
| `date` | `datetime` |  | The date of the game. |
| `location_type` | `LocationType` |  | Home/away/neutral (etc.) for this game. |
| `team` | `TeamSeasonId` |  | The team under analysis. |
| `opponent` | `TeamSeasonId` |  | The opposing team. |
| `is_off` | `bool` |  | Whether the team under analysis is the one shooting. |
| `lineup_id` | `LineupId \| None` |  | The on-floor lineup id, if/when matched (see above). |
| `players` | `list[PlayerCodeId]` |  | The on-floor lineup's players, if/when matched (see above). |
| `score` | `Score` |  | The score at the time of the shot, team-oriented. |
| `min` | `float` |  | The ascending game-clock time (minutes) of the shot. |
| `loc` | `ShotLocation` |  | The shot's transformed court location, in feet. |
| `geo` | `ShotGeo` |  | The shot's synthetic lat/lon. |
| `dist` | `float` |  | The shot's distance from the basket, in feet. |
| `pts` | `int` |  | Made(`1`)/missed(`0`) flag from this task -- NOT the real point value (see above). |
| `value` | `int` |  | Always `0` from this task (see above). |
| `ast_by` | `PlayerCodeId \| None` |  | The assisting player, if/when matched (see above). |
| `is_ast` | `bool \| None` |  | Whether the shot was assisted, if/when matched (see above). |
| `is_trans` | `bool \| None` |  | Whether the shot was in transition, if/when matched (see above). |
| `raw_event` | `str \| None` |  | The raw SVG `<title>` text this shot was parsed from, for debugging (discarded before writing to disk upstream). |

### ShotGeo {#ShotGeo}

`ShotGeo(lat: 'float', lon: 'float') -> None`

A shot's synthetic lat/lon, for geo-aware visualization tooling

(`ShotEvent.ShotGeo`). **Scope
addition** -- flattened per `ShotLocation`'s note.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `lat` | `float` |  | Synthetic latitude (feet-to-meters converted, offset from an arbitrary base point -- not a real-world location). |
| `lon` | `float` |  | Synthetic longitude, same convention as `lat`. |

### ShotLocation {#ShotLocation}

`ShotLocation(x: 'float', y: 'float') -> None`

A shot's court-relative coordinates, in feet (`ShotEvent.ShotLocation`). **Scope addition** --

flattened out of the Scala `ShotEvent` companion object per this
module's established nested-object-flattening precedent (see the module
docstring's "Scala idiom decisions": `ScoreInfo`/`PlayerCodeId` were
already flattened out of `LineupEvent`'s companion the same way).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `x` | `float` |  | Feet from the basket; positive is to the right of the basket (facing the goal), negative is to the left. |
| `y` | `float` |  | Feet from the basket along the baseline-perpendicular axis. |

### TeamId {#TeamId}

`TeamId(name: 'str') -> None`

CBB team identifier (`TeamId`, `TeamId.scala`, `AnyVal`).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `name` | `str` |  | The unique team name. |

### TeamSeasonId {#TeamSeasonId}

`TeamSeasonId(team: 'TeamId', year: 'Year') -> None`

A team's season identifier (`TeamSeasonId`, `TeamSeasonId.scala`).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `team` | `TeamId` |  | The team playing the season. |
| `year` | `Year` |  | The year the season ends. |

### Year {#Year}

`Year(value: 'int') -> None`

CBB season, named by the year it ends (`Year`, `Year.scala`).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `value` | `int` |  | The ending year of the season. |

### adjust_efficiency {#adjust_efficiency}

`adjust_efficiency(game_eff: 'pl.DataFrame', *, league: 'str' = 'mens', max_iter: 'int' = 100, tol: 'float' = 0.0001, prior: 'pl.DataFrame | None' = None, prior_weight: 'float' = 0.0) -> 'pl.DataFrame'`

Iterative opponent-adjusted efficiency -> AdjO / AdjD / AdjEM per team-season.

Iterative fixed point: initialize `adj_o = raw_o` / `adj_d = raw_d`,
then repeatedly recompute each team's rating from its games with the
opponent's *current* adjusted rating and a home-court adjustment removed,
until the largest change is below `tol`. Ratings are computed independently
per season (a team's opponent pool is within-season).

The per-game offensive update is
`off_eff - (adj_d_opp - avg) - loc_o` where `loc_o` is `+hfa/2` at
home, `-hfa/2` away, `0` neutral (defense is symmetric with the opposite
sign); `avg` is the league mean efficiency and `hfa` is the league's
`~sportsdataverse.mbb.mbb_prediction_constants.LeagueConstants.rating_edge`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `game_eff` | `DataFrame` |  | Output of `raw_game_efficiency`. |
| `league` | `str` | `'mens'` | `"mens"` / `"womens"` -- selects the HFA constant. |
| `max_iter` | `int` | `100` | Maximum fixed-point iterations. |
| `tol` | `float` | `0.0001` | Convergence tolerance on the largest rating change. |
| `prior` | `DataFrame \| None` | `None` | Optional preseason prior in `PRIOR_SCHEMA` (`preseason_prior`): each listed team is shrunk toward its prior as if it had played `prior_weight` extra games at that rating. A listed team with no game yet comes back at its prior (`games` 0, raw rates null), and a season in `prior` with no game at all is rated from the prior alone. |
| `prior_weight` | `float` | `0.0` | Pseudo-games of prior per team (0 turns the prior off). |

**Returns**

One row per (season, team_id): `season, team_id, adj_o, adj_d, adj_em, raw_o, raw_d, games`. Empty input (and no prior) returns that schema with zero rows.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season year. |
| `team_id` | String | Unique team identifier. |
| `adj_o` | Float64 | Adj o. |
| `adj_d` | Float64 | Adj d. |
| `adj_em` | Float64 | Adj em. |
| `raw_o` | Float64 | Raw o. |
| `raw_d` | Float64 | Raw d. |
| `games` | Int64 | Games played. |

**Example**

```python
from sportsdataverse.mbb.mbb_team_ratings import adjust_efficiency, raw_game_efficiency
ratings = adjust_efficiency(raw_game_efficiency(sched, box))
```

### adjust_off_rating_stats {#adjust_off_rating_stats}

`adjust_off_rating_stats(pts_correction_factor: 'float', poss_correction_factor: 'float', mutable_o_rtg: 'ORtgDiagnostics', maybe_raw_o_rtg: 'float | None') -> 'tuple[float, float] | None'`

Apply a missing-possession correction factor to an `ORtgDiagnostics` dict in place.

Faithful port of `RatingUtils.adjustOffRatingStats` (`RatingUtils.ts:993-1033`).
Genuinely public upstream (called from `LineupTableUtils.ts` after a
lineup-level pts/poss reconciliation), so this port is public too.
Recomputes the productivity fields via `build_productivity`
(reused, not re-derived).

**Landmine 4** (see module docstring): the `o_adj = avgEff / defSos or
1` recomputation here is unguarded against `defSos == 0` -- same
reachability analysis as landmine 3 (only reachable if the diagnostics
dict's original `build_o_rtg` call used `avg_efficiency == 0`).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pts_correction_factor` | `float` |  | Points correction factor (e.g. team pts / sum of player pts, capped to `[0.95, 1.05]` by callers). |
| `poss_correction_factor` | `float` |  | Possession correction factor, same shape. |
| `mutable_o_rtg` | `ORtgDiagnostics` |  | The `ORtgDiagnostics` dict to mutate in place (`oRtg`, `Usage`, `adjORtg`, `adjORtgPlus`, `Usage_Bonus`, `SoS_Bonus`, `adjPtsFactor`, `adjPossFactor`, and (conditionally) `Raw_Usage` are all updated). |
| `maybe_raw_o_rtg` | `float \| None` |  | The un-overridden raw `oRtg` value (`rawORtg`'s `.value`, or `None` when no override was in play), used to compute the raw-side return. |

**Returns**

`(new_raw_o_rtg, raw_adj_o_rtg_plus)` when both `mutable_o_rtg["Raw_Usage"]` and `maybe_raw_o_rtg` are not `None`; otherwise `None` (.isNil` semantics -- an explicit `0` does NOT count as nil).

**Example**

```python
from sportsdataverse.mbb.mbb_ratings import build_o_rtg, adjust_off_rating_stats

_, _, raw_o_rtg, _, o_diags = build_o_rtg(player, {}, {}, 100.0, True, False)
maybe_raw = raw_o_rtg["value"] if raw_o_rtg else None
adjust_off_rating_stats(1.1, 0.9, o_diags, maybe_raw)
print(o_diags["oRtg"], o_diags["adjORtgPlus"])
```

### adjust_tempo {#adjust_tempo}

`adjust_tempo(game_eff: 'pl.DataFrame', *, league: 'str' = 'mens', max_iter: 'int' = 100, tol: 'float' = 0.0001) -> 'pl.DataFrame'`

Opponent-adjusted tempo (possessions per 40 minutes, overtime scaled out) per team-season.

Each game's possessions are scaled to 40 minutes (`poss * 40 / (40 + 5 * ot_periods)`), then go
through the same fixed point as `adjust_efficiency` under the additive model
`poss = tempo_i + tempo_j - avg`: a team's tempo is recovered by removing its opponents' current
adjusted tempo. `avg` is the season's own mean over the games given, so the games-weighted mean of the
result is that mean.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `game_eff` | `DataFrame` |  | Output of `raw_game_efficiency`. Without `ot_periods` every game counts as 40 minutes. |
| `league` | `str` | `'mens'` | `"mens"` / `"womens"`. Both play 40 minutes, so it changes nothing today. |
| `max_iter` | `int` | `100` | Maximum fixed-point iterations. |
| `tol` | `float` | `0.0001` | Convergence tolerance on the largest tempo change. |

**Returns**

One row per (season, team_id): `season, team_id, adj_tempo`. Empty input returns that schema with zero rows.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season year. |
| `team_id` | String | Unique team identifier. |
| `adj_tempo` | Float64 | Opponent-adjusted tempo in possessions per 40 minutes for the team-season (overtime scaled out). It is solved iteratively from each game's possessions per 40 minutes, minus the opponent's adjusted tempo, plus the season's mean. |

**Example**

```python
from sportsdataverse.mbb.mbb_team_ratings import adjust_tempo, raw_game_efficiency
tempo = adjust_tempo(raw_game_efficiency(sched, box))
```

### adjusted_breakdowns {#adjusted_breakdowns}

`adjusted_breakdowns(schedule: 'pl.DataFrame', team_box: 'pl.DataFrame', *, league: 'str' = 'mens', metrics: 'Sequence[str] | None' = None, min_games: 'int' = 10) -> 'pl.DataFrame'`

Season opponent-adjusted team rates from a schedule and a team box, shrunk toward the league mean.

Each rate is on the percent scale and is adjusted by the same fixed point as the team ratings, with the
season's own home edge in that rate; see the module docstring for the two stages and for how the published
rates and their shrinkage were chosen. In-sample and descriptive: the fit uses every game given.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `schedule` | `DataFrame` |  | The ESPN schedule release (`~sportsdataverse.mbb.load_mbb_schedule`), one or more seasons. |
| `team_box` | `DataFrame` |  | The ESPN team box release (`~sportsdataverse.mbb.load_mbb_team_boxscore`), same seasons. |
| `league` | `str` | `'mens'` | `"mens"` / `"womens"`. Selects the published rates and their shrinkage. |
| `metrics` | `Sequence[str] \| None` | `None` | Rates to return, in that order: `"efg"` (effective field-goal percentage), `"orb"` (offensive rebound percentage), `"three_share"` (three-point share of field-goal attempts). Default: every one. Each name covers the sides published for that league. |
| `min_games` | `int` | `10` | Leave out teams with fewer rated games than this, and the games against them. The shrinkage was fitted at the default of 10. |

**Returns**

One row per (season, team) rated, sorted by both: `season`, `team_id`, then for each published rate and side (`off` = the team's own, `def` = what it allowed) `<rate>_<side>_raw`, `_adj`, `_shrunk` (the display value), `_n` (games) and `_rank` (on `_shrunk` within the season; `off` highest first, `def` lowest first). Men: `efg` both sides, `orb` and `three_share` allowed. Women: `efg` and `orb` both sides, `three_share` allowed. No rows when no team reaches `min_games`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, named by the year it ends (2025 = 2024-25). |
| `team_id` | String | ESPN team id (text). |
| `efg_off_raw` | Float64 | Mean effective field-goal percentage per game, in percent, before any adjustment. |
| `efg_off_adj` | Float64 | Opponent-adjusted effective field-goal percentage, in percent: the mean of its games, each less how far the opponent's level is from the season average and less the effect of playing at home or away. |
| `efg_off_shrunk` | Float64 | The display value: efg_off_adj pulled toward the season's mean team by games / (games + k), k frozen. |
| `efg_off_n` | Int64 | Rated games behind the efg_off columns. |
| `efg_off_rank` | Int64 | Rank on efg_off_shrunk within the season, highest first. |
| `efg_def_raw` | Float64 | Mean effective field-goal percentage allowed per game, in percent, before any adjustment. |
| `efg_def_adj` | Float64 | Opponent-adjusted effective field-goal percentage allowed, in percent: the mean of its games, each less how far the opponent's level is from the season average and less the effect of playing at home or away. |
| `efg_def_shrunk` | Float64 | The display value: efg_def_adj pulled toward the season's mean team by games / (games + k), k frozen. |
| `efg_def_n` | Int64 | Rated games behind the efg_def columns. |
| `efg_def_rank` | Int64 | Rank on efg_def_shrunk within the season, lowest first. |
| `orb_def_raw` | Float64 | Mean offensive rebound percentage allowed per game, in percent, before any adjustment. |
| `orb_def_adj` | Float64 | Opponent-adjusted offensive rebound percentage allowed, in percent: the mean of its games, each less how far the opponent's level is from the season average and less the effect of playing at home or away. |
| `orb_def_shrunk` | Float64 | The display value: orb_def_adj pulled toward the season's mean team by games / (games + k), k frozen. |
| `orb_def_n` | Int64 | Rated games behind the orb_def columns. |
| `orb_def_rank` | Int64 | Rank on orb_def_shrunk within the season, lowest first. |
| `three_share_def_raw` | Float64 | Mean three-point share of the field-goal attempts allowed per game, in percent, before any adjustment. |
| `three_share_def_adj` | Float64 | Opponent-adjusted three-point share of the field-goal attempts allowed, in percent: the mean of its games, each less how far the opponent's level is from the season average and less the effect of playing at home or away. |
| `three_share_def_shrunk` | Float64 | The display value: three_share_def_adj pulled toward the season's mean team by games / (games + k), k frozen. |
| `three_share_def_n` | Int64 | Rated games behind the three_share_def columns. |
| `three_share_def_rank` | Int64 | Rank on three_share_def_shrunk within the season, lowest first. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `league` is unknown or a name in `metrics` is not published for it. |
| `InsufficientInputError` | When the box carries no turnovers for a season (ESPN's women's box before 2009), as in `~sportsdataverse.mbb.mbb_team_ratings.raw_game_efficiency`. |

**Example**

```python
from sportsdataverse.mbb import adjusted_breakdowns, load_mbb_schedule, load_mbb_team_boxscore
bd = adjusted_breakdowns(load_mbb_schedule([2025]), load_mbb_team_boxscore([2025]))
bd.sort("efg_off_rank").select("team_id", "efg_off_raw", "efg_off_adj", "efg_off_shrunk").head()
```

### adjustment_ledger {#adjustment_ledger}

`adjustment_ledger(game_eff: 'pl.DataFrame', *, league: 'str' = 'mens', tol: 'float' = 1e-12, max_iter: 'int' = 20000, loo: 'bool' = True) -> 'pl.DataFrame'`

Per (game, team): the game's term in the team's season AdjO / AdjD / AdjEM.

Each season is solved on its own with
`~sportsdataverse.mbb.mbb_team_ratings.adjust_efficiency` (no prior) at
`tol`; the per-game terms are then read at that fixed point (see the module
docstring for the formulas), so per team `sum(contribution_em) == adj_em`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `game_eff` | `DataFrame` |  | Output of `~sportsdataverse.mbb.mbb_team_ratings.raw_game_efficiency`. |
| `league` | `str` | `'mens'` | `"mens"` / `"womens"` -- selects the home-court constant. |
| `tol` | `float` | `1e-12` | Convergence tolerance of the season solve (the sums hold to about this). |
| `max_iter` | `int` | `20000` | Iteration cap of the season solve. |
| `loo` | `bool` | `True` | Fill `loo_influence` (one rank-one update per game; about 4 s for a full men's season). `False` leaves it null. |

**Returns**

One row per (season, game_id, team_id) in `LEDGER_SCHEMA`. `home_term` is the home edge on the net (`+hfa` home, `-hfa` away, 0 neutral), split `+-hfa/2` between the offense and defense terms. `weight` is `1 / games`. `loo_influence` is null for a team whose only game it is. Where removing a game would leave two teams that only played each other, their influence is read from the pinned solution (`laplacian_adj_em`), which a fixed-point rerun cannot reach. Empty input returns the schema with zero rows.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, named by the year it ends (2025 = 2024-25). |
| `game_id` | String | ESPN game id (text). |
| `date` | Date | Calendar day the game was played (the schedule frame's game_date), the key an as-of cutoff compares against. |
| `team_id` | String | ESPN team id (text) of the team this row describes. |
| `opp_team_id` | String | ESPN team id (text) of its opponent. |
| `is_home` | Boolean | True when the team is the home side. |
| `neutral_site` | Boolean | True for a neutral-site game (no home edge). |
| `poss` | Float64 | Possessions in the game (box estimate averaged over both teams). |
| `off_eff` | Float64 | Points scored per 100 possessions in the game. |
| `def_eff` | Float64 | Points allowed per 100 possessions in the game. |
| `league_avg` | Float64 | The season's mean off_eff over every game row: the solver's baseline. |
| `home_term` | Float64 | Home edge on the net rating for this row: +hfa at home, -hfa away, 0 neutral (split +-hfa/2 between the offense and defense terms). |
| `opp_adj_o` | Float64 | The opponent's season adjusted offensive efficiency (adj_o) at the fixed point. |
| `opp_adj_d` | Float64 | The opponent's season adjusted defensive efficiency (adj_d) at the fixed point. |
| `opp_adj_em` | Float64 | The opponent's season adjusted efficiency margin (adj_em). |
| `game_adj_o` | Float64 | The game's offensive term: off_eff - (opp_adj_d - league_avg) - home_term / 2. The team's adj_o is the mean of these over its games. |
| `game_adj_d` | Float64 | The game's defensive term: def_eff - (opp_adj_o - league_avg) + home_term / 2. The team's adj_d is the mean over its games. |
| `game_adj_em` | Float64 | game_adj_o - game_adj_d = (off_eff - def_eff) + opp_adj_em - home_term: the game's term in the season adj_em. |
| `games` | Int64 | The team's games in the season (the solver's count). |
| `weight` | Float64 | The game's weight in the team's season rating: 1 / games. |
| `contribution_o` | Float64 | game_adj_o * weight: per team these sum to adj_o (to 1e-6). |
| `contribution_d` | Float64 | game_adj_d * weight: per team these sum to adj_d (to 1e-6). |
| `contribution_em` | Float64 | game_adj_em * weight: per team these sum to adj_em (to 1e-6). |
| `adj_o` | Float64 | The team's season adjusted offensive efficiency (no preseason prior), solved to 1e-12; mbb_team_ratings stops at 1e-4, so it can differ by about 4e-4. |
| `adj_d` | Float64 | The team's season adjusted defensive efficiency (no preseason prior), on the same basis as adj_o (lower is better). |
| `adj_em` | Float64 | adj_o - adj_d: the team's season adjusted efficiency margin. |
| `loo_influence` | Float64 | How far the team's adj_em would move without this game: adj_em minus the adj_em of a rerun without it (exact, from the graph-Laplacian form). Null for a team whose only game it is. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | A game is not two mirrored rows (see `_check_two_sided`), two teams played only each other, or a season's contributions miss its AdjO / AdjD / AdjEM by 1e-6 or more (the solve did not settle). |

**Example**

```python
from sportsdataverse.mbb.mbb_adjustment_ledger import adjustment_ledger
from sportsdataverse.mbb.mbb_team_ratings import raw_game_efficiency
ledger = adjustment_ledger(raw_game_efficiency(sched, box))
```

### aggregate_player_seasons {#aggregate_player_seasons}

`aggregate_player_seasons(seasons: 'list[int]', *, league: 'str' = 'mens') -> 'pl.DataFrame'`

Canonical per-player-season counting frame from the boxscore release.

Sums the per-game player boxscores into one row per (player_id, season,
team_id) with the counting columns `player_per100_features` expects.
Only rows with minutes are counted, and a row with minutes but no athlete
(one per league in 2014) is dropped rather than kept as a null player_id.
Shot-location splits come from the shots release: free throws are
excluded, layup/dunk/tip = rim, and jump shots split three vs mid by the
value of the shot. A miss has no `score_value` through 2013, so there
the play type says what it was worth
(`~sportsdataverse._common.espn_college_shots.college_shot_value`).
For seasons without shots data (men's 2004 and 2005), three-point attempts
come from the box and all remaining attempts fold into `fga_mid`.

The women's box lists the five starters only from 2004 to 2013 (ESPN's own
feed), so those seasons have no bench players and every `starter_share`
describes the starters' games alone. ESPN recorded no minutes in them either
(null or 0 on every row), and only rows with minutes are counted: the women's
seasons before 2014 return no rows at all.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `seasons` | `list[int]` |  | Seasons to aggregate. |
| `league` | `str` | `'mens'` | `"mens"` or `"womens"`. |

**Returns**

One row per (player_id, season, team_id): `player_id:Utf8, season, team_id:Utf8, player, position, minutes, games, starter_share` (the share of his box rows marked starter) + the counting columns + `fga_rim, fga_mid, fga_three`. Empty input returns zero rows.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season year. |
| `team_id` | String | Unique team identifier. |
| `player` | String | Player name. |
| `position` | String | Listed roster position (G, F, C, etc.). |
| `minutes` | Float64 | Minutes played, formatted MM:SS (V3 PT-duration parsed) or decimal minutes (V2). |
| `field_goals_made` | Float64 | Field goals made (2-pt + 3-pt). |
| `field_goals_attempted` | Float64 | Field goal attempts (2-pt + 3-pt). |
| `three_point_field_goals_made` | Float64 | Three-point field goals made. |
| `three_point_field_goals_attempted` | Float64 | Three-point field goal attempts. |
| `free_throws_made` | Float64 | Free throws made. |
| `free_throws_attempted` | Float64 | Free throw attempts. |
| `offensive_rebounds` | Float64 | Offensive rebounds. |
| `defensive_rebounds` | Float64 | Defensive rebounds. |
| `assists` | Float64 | Total assists. |
| `steals` | Float64 | Total steals. |
| `blocks` | Float64 | Total blocks. |
| `turnovers` | Float64 | Total turnovers. |
| `points` | Float64 | Points scored. |
| `player_id` | String | Unique player identifier. |
| `fga_rim` | Float64 | Rim field-goal attempts (layups, dunks, tips), the player's whole-season count from the shots release, so a player with rows for two teams carries the same count on each; 0 in seasons without shots data. |
| `fga_mid` | Float64 | Mid-range field-goal attempts (non-rim twos), the player's whole-season count from the shots release, so a player with rows for two teams carries the same count on each; in seasons without shots data, the row's box two-point attempts. |
| `fga_three` | Float64 | Three-point field-goal attempts, the player's whole-season count from the shots release, so a player with rows for two teams carries the same count on each; in seasons without shots data, the row's box three-point attempts. |
| `games` | Int64 | Games played. |
| `starter_share` | Float64 | Share of the player's positive-minute box-score rows for the team-season, among those with a known starter flag, that mark them a starter (0-1); null when the box release has no starter column. |

**Example**

```python
from sportsdataverse.mbb.mbb_player_value_constants import (
    aggregate_player_seasons, player_per100_features,
)
feats = player_per100_features(aggregate_player_seasons([2025]))
```

### apply_weak_priors {#apply_weak_priors}

`apply_weak_priors(field: 'str', player_poss_pcts: 'list[float]', prior_info: 'RapmPriorInfo', debug_mode: 'bool' = False) -> 'Callable[[float, list[float]], list[float]]'`

Build a closure that nudges ridge-regressed RAPM back towards its weak prior.

Faithful port of `RapmUtils.applyWeakPriors` (`RapmUtils.ts:921-995`).
Ridge regression depresses estimates towards `0`; this "fills" the
team-total error (see `pick_ridge_regression`'s
`[IMPORTANT-EQUATION-01]` team-total reconciliation) back in using each
player's weak (KenPom-derived) prior as the fallback signal, capped so no
more than half the team-total error gets attributed via this path
(`max_multiplier = -0.5`) -- an alternate flat-translation path
(`use_alt_rating`) kicks in for `off_adj_ppp`/`def_adj_ppp` fields
when the capped path can't fully explain the error.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `field` | `str` |  | The prior key to read off each `prior_info["players_weak"]` entry, e.g. `"off_adj_ppp"`. |
| `player_poss_pcts` | `list[float]` |  | Per-player possession-share weights (index-aligned with `prior_info["players_weak"]`), e.g. `pick_ridge_regression`'s own `pct_by_player[off_or_def]`. |
| `prior_info` | `RapmPriorInfo` |  | A `RapmPriorInfo` (only `["players_weak"]` is read). |
| `debug_mode` | `bool` | `False` | Kept for TS signature parity -- upstream gates a `console.log` behind this flag (`RapmUtils.ts:979-984`), which this port deliberately does not reproduce: every production call site pins it `False` (`offDefDebugMode.off`/`.def` are hardcoded `False` constants inside `pickRidgeRegression`), so it is dead in every current caller and would only ever emit console noise, not test-observable behavior. |

**Returns**

A closure `(error, base_results) -> adjusted_results` -- call it with the team-total efficiency error and the pre-adjustment RAPM vector to get the weak-prior-nudged result.

**Example**

```python
from sportsdataverse.mbb.mbb_rapm import apply_weak_priors

nudge = apply_weak_priors("off_adj_ppp", pct_by_player, ctx["prior_info"])
adjusted = nudge(adj_eff_err_pre_prior, results_pre_prior)
```

### as_of_ratings_split {#as_of_ratings_split}

`as_of_ratings_split(results: 'pl.DataFrame', cutoff_date: 'datetime.date') -> 'pl.DataFrame'`

Filter a results frame to games strictly before a cutoff date (leakage boundary).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `results` | `DataFrame` |  | A `polars.DataFrame` with a `date` column. |
| `cutoff_date` | `date` |  | Games on or after this date are excluded. |

**Returns**

A `polars.DataFrame` containing only rows with `date < cutoff_date`.

| col_name | type | description |
|---|---|---|
| `id` | Int64 | Id. |
| `uid` | String | ESPN UID string. |
| `attendance` | Float64 | Reported attendance. |
| `time_valid` | Boolean | Time valid. |
| `neutral_site` | Boolean | Neutral site. |
| `conference_competition` | Boolean | Conference competition. |
| `play_by_play_available` | Boolean | True when play-by-play data is available for the game. |
| `recent` | Boolean | Recent. |
| `start_date` | String | Start date (YYYY-MM-DD). |
| `notes_type` | String | Notes type. |
| `notes_headline` | String | Notes headline. |
| `broadcast_market` | String | Broadcast market label (e.g. 'national', 'home'). |
| `broadcast_name` | String | Broadcast name. |
| `type_id` | Int64 | Type identifier (numeric). |
| `type_abbreviation` | String | Type abbreviation. |
| `venue_id` | Int64 | Unique venue identifier. |
| `venue_full_name` | String | Venue full name. |
| `venue_address_city` | String | Venue address city. |
| `venue_address_state` | String | Venue address state / region. |
| `venue_indoor` | Boolean | TRUE if the venue is indoors. |
| `status_clock` | Float64 | Status clock. |
| `status_display_clock` | String | Status display clock. |
| `status_period` | Float64 | Status period. |
| `status_type_id` | Int64 | Unique identifier for status type. |
| `status_type_name` | String | Status type name. |
| `status_type_state` | String | Status type state. |
| `status_type_completed` | Boolean | Status type completed. |
| `status_type_description` | String | Status type description. |
| `status_type_detail` | String | Status type detail. |
| `status_type_short_detail` | String | Status type short detail. |
| `format_regulation_periods` | Float64 | Format regulation periods. |
| `home_team_id` | Int64 | Unique identifier for the home team. |
| `home_uid` | String | Home team's uid. |
| `home_location` | String | Home team's location. |
| `home_name` | String | Home name. |
| `home_abbreviation` | String | Home team's abbreviation. |
| `home_display_name` | String | Home display name. |
| `home_short_display_name` | String | Home short display name. |
| `home_color` | String | Color code (hex) for home. |
| `home_alternate_color` | String | Color code (hex) for home alternate. |
| `home_is_active` | Boolean | Home team's is active. |
| `home_venue_id` | Int64 | Unique identifier for home venue. |
| `home_logo` | String | Home team logo URL. |
| `home_conference_id` | Int64 | Unique identifier for home conference. |
| `home_score` | Int64 | Home team score at the time of the play. |
| `home_winner` | Boolean | Home team's winner. |
| `home_current_rank` | Float64 | Home team's current ranking, where 1 is the best and 99 is the placeholder for an unranked team. |
| `home_linescores` | String | Home team's points in each period, stored as text listing the period number, value and display value. |
| `home_records` | String | Home team's win-loss records, stored as text listing each record's name, type and summary, including the overall record. |
| `away_team_id` | Int64 | Unique identifier for the away team. |
| `away_uid` | String | Away team's uid. |
| `away_location` | String | Away team's location. |
| `away_name` | String | Away name. |
| `away_abbreviation` | String | Away team's abbreviation. |
| `away_display_name` | String | Away display name. |
| `away_short_display_name` | String | Away short display name. |
| `away_color` | String | Color code (hex) for away. |
| `away_alternate_color` | String | Color code (hex) for away alternate. |
| `away_is_active` | Boolean | Away team's is active. |
| `away_venue_id` | Int64 | Unique identifier for away venue. |
| `away_logo` | String | Away team logo URL. |
| `away_conference_id` | Int64 | Unique identifier for away conference. |
| `away_score` | Int64 | Away team score at the time of the play. |
| `away_winner` | Boolean | Away team's winner. |
| `away_current_rank` | Float64 | Away team's current ranking, where 1 is the best and 99 is the placeholder for an unranked team. |
| `away_linescores` | String | Away team's points in each period, stored as text listing the period number, value and display value. |
| `away_records` | String | Away team's win-loss records, stored as text listing each record's name, type and summary, including the overall record. |
| `game_id` | Int64 | Unique game identifier. |
| `season` | Int64 | Season year. |
| `season_type` | Int64 | Season type (1=pre-season, 2=regular season, 3=postseason, 4=off-season for ESPN; or string label for WNBA Stats). |
| `status_type_alt_detail` | String | Status type alt detail. |
| `tournament_id` | Int64 | ESPN tournament identifier. |
| `groups_id` | Int64 | Unique identifier for groups. |
| `groups_name` | String | Groups name. |
| `groups_short_name` | String | Groups short name. |
| `groups_is_conference` | Boolean | Groups is conference. |
| `game_json` | Boolean | True when a JSON data file is available for the game. |
| `game_json_url` | String | URL of the game's JSON file in the sportsdataverse `hoopR-mbb-raw` repository on GitHub. |
| `game_date_time` | Datetime | Game start date/time (ISO 8601). |
| `date` | Date | Date in YYYY-MM-DD format. |
| `PBP` | Boolean | True when play-by-play is available for the game. |
| `team_box` | Boolean | Team box. |
| `player_box` | Boolean | Player box. |

**Example**

```python
import datetime as dt
from sportsdataverse._common.metrics import as_of_ratings_split
as_of_ratings_split(results, dt.date(2023, 9, 8))
```

### as_of_season_split {#as_of_season_split}

`as_of_season_split(df: 'pl.DataFrame', target_season: 'int') -> 'pl.DataFrame'`

Rows strictly before `target_season` -- the leakage boundary.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `df` | `DataFrame` |  | Frame with an integer `season` column. |
| `target_season` | `int` |  | The season being predicted; its rows (and later) drop. |

**Returns**

The subset with `season < target_season`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season year. |
| `team_id` | String | Unique team identifier. |
| `player` | String | Player name. |
| `position` | String | Listed roster position (G, F, C, etc.). |
| `minutes` | Float64 | Minutes played, formatted MM:SS (V3 PT-duration parsed) or decimal minutes (V2). |
| `field_goals_made` | Float64 | Field goals made (2-pt + 3-pt). |
| `field_goals_attempted` | Float64 | Field goal attempts (2-pt + 3-pt). |
| `three_point_field_goals_made` | Float64 | Three-point field goals made. |
| `three_point_field_goals_attempted` | Float64 | Three-point field goal attempts. |
| `free_throws_made` | Float64 | Free throws made. |
| `free_throws_attempted` | Float64 | Free throw attempts. |
| `offensive_rebounds` | Float64 | Offensive rebounds. |
| `defensive_rebounds` | Float64 | Defensive rebounds. |
| `assists` | Float64 | Total assists. |
| `steals` | Float64 | Total steals. |
| `blocks` | Float64 | Total blocks. |
| `turnovers` | Float64 | Total turnovers. |
| `points` | Float64 | Points scored. |
| `player_id` | String | Unique player identifier. |
| `fga_rim` | Float64 | Field goal attempts at the rim, counted from shot data; 0 for every player in seasons without shot data. |
| `fga_mid` | Float64 | Mid-range field goal attempts (two-pointers away from the rim); in seasons without shot data, all two-point attempts. |
| `fga_three` | Float64 | Three-point field goal attempts, counted from shot data or taken from the box score in seasons without shot data. |

**Example**

```python
from sportsdataverse.mbb.mbb_player_value_constants import as_of_season_split
prior = as_of_season_split(df, 2026)
```

### bootstrap_ari {#bootstrap_ari}

`bootstrap_ari(fit_fn: 'Callable[[np.ndarray], tuple[np.ndarray, np.ndarray]]', X: 'np.ndarray', n_boot: 'int' = 20, seed: 'int' = 0) -> 'float'`

Cluster stability: mean ARI between the full fit and bootstrap refits.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `fit_fn` | `Callable[[ndarray], tuple[ndarray, ndarray]]` |  | `X -> (centers, labels)` (e.g. a seeded `kmeans_fit` partial). |
| `X` | `ndarray` |  | Feature matrix. |
| `n_boot` | `int` | `20` | Bootstrap resamples. |
| `seed` | `int` | `0` | RNG seed. |

**Returns**

Mean adjusted Rand index of the resample fits' assignments (of the FULL sample, via nearest refit center) vs the full-fit labels.

**Example**

```python
from functools import partial
score = bootstrap_ari(lambda Z: kmeans_fit(Z, 8, seed=0), Z, n_boot=20, seed=0)
```

### brier_score {#brier_score}

`brier_score(y_true: 'np.ndarray', p_pred: 'np.ndarray') -> 'float'`

Mean squared error between predicted probabilities and binary outcomes.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `y_true` | `ndarray` |  | Array of binary outcomes (0/1). |
| `p_pred` | `ndarray` |  | Array of predicted probabilities in [0, 1]. |

**Returns**

The Brier score (0.0 is a perfect forecast).

**Example**

```python
import numpy as np
from sportsdataverse._common.metrics import brier_score
brier_score(np.array([1, 0]), np.array([0.9, 0.1]))
```

### build_d_rtg {#build_d_rtg}

`build_d_rtg(stat_set: 'LineupStatSet | None', avg_efficiency: 'float', calc_diags: 'bool', override_adjusted: 'bool') -> 'tuple[dict[str, float] | None, dict[str, float] | None, dict[str, float] | None, dict[str, float] | None, DRtgDiagnostics | None]'`

Individual defensive rating (Dean-Oliver DRtg) + diagnostics.

Faithful port of `RatingUtils.buildDRtg` (`RatingUtils.ts:1252-1485`).
Mirrors `build_o_rtg`'s structure (`stat_get` closure,
`calc_diags`/`override_adjusted` flag pair, recursive
un-overridden raw-value pass) over the simpler
`(stat_set, avg_efficiency, calc_diags, override_adjusted)` 4-arg
signature (no roster/extra-team-stat args, confirmed against the TS).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `stat_set` | `LineupStatSet \| None` |  | The player's stat dict. `None` returns an all-`None` 5-tuple (`RatingUtils.ts:1264-1265`'s `if (!statSet)` -- null/undefined only). Unlike `build_o_rtg`, an **empty dict computes cleanly** -- every division in `buildDRtg` is guard-ternary'd (see the module docstring's "Contrast" note), so `{}` does not raise `ZeroDivisionError`. |
| `avg_efficiency` | `float` |  | League/context average efficiency (`100` in every vendored jest call). |
| `calc_diags` | `bool` |  | When `True`, populate the 5th tuple slot (`DRtgDiagnostics`); otherwise it is `None`. |
| `override_adjusted` | `bool` |  | When `True`, apply `_build_def_overrides` to the raw opponent-FGM/points fields before computing, and additionally recurse once (with `calc_diags=False, override_adjusted=False`) to compute the un-overridden "raw" values for the 3rd/4th tuple slots. |

**Returns**

A 5-tuple `(d_rtg, adj_d_rtg, raw_d_rtg, raw_adj_d_rtg, d_rtg_diags)`: - `d_rtg`: `{"value": DRtg}` when `Opponent_Possessions_Box > 0`, else `None`. - `adj_d_rtg`: `{"value": Adj_DRtgPlus}` under the same guard. - `raw_d_rtg` / `raw_adj_d_rtg`: the un-overridden values from the recursive call when `override_adjusted=True`; `None` otherwise (unlike `build_o_rtg`, there is no internal-usage special case here -- the TS destructures only the first 2 slots of the recursive 5-tuple). - `d_rtg_diags`: the full `DRtgDiagnostics` dict (`None` unless `calc_diags=True`).

**Example**

```python
from sportsdataverse.mbb.mbb_ratings import build_d_rtg

d_rtg, adj_d_rtg, _, _, diags = build_d_rtg(player, 100.0, True, False)
print(d_rtg["value"], diags["dRtg"])

# Override-adjusted (manual 3P-defense-% override applied)

d_rtg2, adj_d_rtg2, raw_d_rtg2, raw_adj_d_rtg2, _ = build_d_rtg(
    player, 100.0, False, True,
)
```
