---
title: "NBA — additional Python functions — Analytics: players_on–zone_value"
sidebar_label: "Analytics: players_on–zone_value"
sidebar_position: 29
description: "NBA — additional Python functions — Analytics: players_on–zone_value — function reference in sdv-py, the SportsDataverse Python package."
---
# NBA — additional Python functions — Analytics: players_on–zone_value

### players_on_court_from_quarter_boxscores {#players_on_court_from_quarter_boxscores}

`players_on_court_from_quarter_boxscores(enhanced_pbp: 'pl.DataFrame', period_boxscores: 'Dict[int, dict]', raw_box: 'Optional[dict]' = None, *, home_team_id: 'int', away_team_id: 'int') -> 'pl.DataFrame'`

Reconstruct the 5-on-5 on-court lineup, seeding each period exactly where possible.

A structural sibling of `players_on_court_from_pbp` — same
`LINEUPS_SCHEMA` output, same sub-batching walk / ffill-bfill / ascending
sort tail — whose only difference is *how each period is seeded*: when
that period's range-boxscore (`_period_box_oncourt`) narrows to
exactly 5 on-court candidates for a team, the period is seeded EXACTLY
from it; otherwise it falls back to the same gamerotation-free
first-appearance inference `players_on_court_from_pbp` uses
(`_period_starters`, carrying the prior period's ending lineup as
the silent-starter fallback). See `_period_box_oncourt` for the
narrowing recipe (empirically re-derived against pbpstats'
`StartOfPeriod._get_starters_from_boxscore_request` — see that
function's docstring for the concrete evidence behind its zero-sentinel
polarity).

Substitution name resolution merges up to three sources via
`_merge_name_maps`: `_name_map_from_period_boxes` (the union
of every period's range-box roster), `_name_map_from_pbp_actors`
(every row's own actor identity — covers bench players who never touch a
period boundary but do record at least one action), and — when the
caller supplies it — `_boxscore_name_map` over the full-game
`raw_box` payload, the SAME full-roster source
`players_on_court_from_pbp` uses. That third source is what fixes
the one residual name-resolution gap the first two cannot cover: a
player who is subbed in and then records **zero** further pbp actions for
the rest of the game (so never appears in `_name_map_from_pbp_actors`)
and never happens to be on court at an exact period-opening tick (so
never appears in `_name_map_from_period_boxes`) is still present in the
full-game boxscore roster — which lists every player on both teams
regardless of playing time — and therefore still resolvable. Passing
`raw_box` is optional (`None` preserves the pre-existing two-source
behavior) but strongly recommended: without it this producer's per-game
agreement with the gamerotation oracle can regress well below
`players_on_court_from_pbp`'s own floor on a fixture with a
late, stat-less bench appearance (see
`tests/nba/test_nba_lineups.py::test_quarter_box_agreement_floors`).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `enhanced_pbp` | `DataFrame` |  | Output of `~sportsdataverse.nba.nba_enhanced_pbp.enhanced_pbp_from_payload`. Must carry `game_id`, `action_number`, `order_index`, `period`, `team_id`, `person_id`, `player_name`, `player_name_i`, `description`, `is_substitution`. |
| `period_boxscores` | `Dict[int, dict]` |  | `{period: raw_boxscoretraditionalv3_range_payload}` — one entry per period, captured at that period's `_period_start_range` window. A missing period key falls back to pbp seeding for that period only (never raises). |
| `raw_box` | `Optional[dict]` | `None` | Optional raw full-game `boxscoretraditionalv3` payload (the same one `players_on_court_from_pbp` and `boxscore_home_away` consume) — supplies the full-roster name map described above. `None` (default) falls back to resolving names from `period_boxscores` + pbp actors only. |
| `home_team_id` | `int` |  | Home team id (from `boxscore_home_away`). |
| `away_team_id` | `int` |  | Away team id (from `boxscore_home_away`). |

**Returns**

`polars.DataFrame` conforming to `LINEUPS_SCHEMA`. Empty `enhanced_pbp` returns a zero-row frame (never raises).

| col_name | type | description |
|---|---|---|
| `game_id` | String | Unique game identifier. |
| `action_number` | Int64 | Sequential action number within a game (V3 PBP). |
| `period` | Int64 | Period of the game (1-4 quarters; 5+ for OT). |
| `home_player_1` | Int64 | NBA Stats player id of the home team's first on-court player, with the ids sorted ascending; null when none is known. |
| `home_player_2` | Int64 | NBA Stats player id of the home team's second on-court player, with the ids sorted ascending; null when fewer than two are known. |
| `home_player_3` | Int64 | NBA Stats player id of the home team's third on-court player, with the ids sorted ascending; null when fewer than three are known. |
| `home_player_4` | Int64 | NBA Stats player id of the home team's fourth on-court player, with the ids sorted ascending; null when fewer than four are known. |
| `home_player_5` | Int64 | NBA Stats player id of the home team's fifth on-court player, with the ids sorted ascending; null when fewer than five are known. |
| `away_player_1` | Int64 | NBA Stats player id of the away team's first on-court player, with the ids sorted ascending; null when none is known. |
| `away_player_2` | Int64 | NBA Stats player id of the away team's second on-court player, with the ids sorted ascending; null when fewer than two are known. |
| `away_player_3` | Int64 | NBA Stats player id of the away team's third on-court player, with the ids sorted ascending; null when fewer than three are known. |
| `away_player_4` | Int64 | NBA Stats player id of the away team's fourth on-court player, with the ids sorted ascending; null when fewer than four are known. |
| `away_player_5` | Int64 | NBA Stats player id of the away team's fifth on-court player, with the ids sorted ascending; null when fewer than five are known. |

**Example**

```python
import json, pathlib
from sportsdataverse.nba.nba_enhanced_pbp import enhanced_pbp_from_payload
from sportsdataverse.nba.nba_lineups import (
    boxscore_home_away, players_on_court_from_quarter_boxscores,
)
box = json.loads(pathlib.Path("boxscoretraditionalv3.json").read_text())
pbp = json.loads(pathlib.Path("playbyplayv3.json").read_text())
periods = json.loads(pathlib.Path("boxv3_periods.json").read_text())
period_boxscores = {int(k): v for k, v in periods.items()}
enh = enhanced_pbp_from_payload(pbp)
home, away = boxscore_home_away(box)
oc = players_on_court_from_quarter_boxscores(
    enh, period_boxscores, box, home_team_id=home, away_team_id=away
)
print(oc.shape)
```

### players_on_court_from_rotation {#players_on_court_from_rotation}

`players_on_court_from_rotation(enhanced_pbp: 'pl.DataFrame', rotation: 'dict[str, list[dict]]', *, home_team_id: 'int', away_team_id: 'int', league_id: 'Optional[str]' = None) -> 'pl.DataFrame'`

Reconstruct the 5-on-5 on-court lineup via the rotation (gamerotation) algorithm.

Pure function — no network calls.  Port of hoopR's `.players_on_court_v3()`
(R/nba_stats_pbp.R lines 857-1041).

The rotation dict may use either `"HomeTeam"`/`"AwayTeam"` or
`"homeTeam"`/`"awayTeam"` as keys — both are accepted.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `enhanced_pbp` | `DataFrame` |  | Output of `~sportsdataverse.nba.nba_enhanced_pbp.enhanced_pbp_from_payload`. Must contain `game_id`, `action_number`, `period`, `seconds_remaining`, `is_substitution`, and `team_id`. A substitution that shares its clock with other rows takes effect in event order: the `order_index` column when the frame carries a complete, unique integer one (`enhanced_pbp_from_payload` always does), otherwise the row order, so a frame without it must be in event order. |
| `rotation` | `dict[str, list[dict]]` |  | Parsed rotation dict, typically from `parse_rotation_resultsets`. Each team's list contains stint dicts with numeric `PERSON_ID`, `IN_TIME_REAL`, `OUT_TIME_REAL`. |
| `home_team_id` | `int` |  | Integer team ID of the home team. |
| `away_team_id` | `int` |  | Integer team ID of the away team. |
| `league_id` | `Optional[str]` | `None` | `"00"` NBA, `"10"` WNBA, `"15"` Summer League, `"20"` G League. Sets the period lengths the rotation clock runs on; when `None` the league is read off the game id. |

**Returns**

`polars.DataFrame` conforming to `LINEUPS_SCHEMA` with one row per action in *enhanced_pbp* (same row count, same ordering). Never raises — an empty or malformed rotation (stints that do not sum to five players' game time, or carry negative / inverted clocks) logs a warning and returns a zero-row frame, so callers fall back to another lineup source.

| col_name | type | description |
|---|---|---|
| `game_id` | String | Unique game identifier. |
| `action_number` | Int64 | Sequential action number within a game (V3 PBP). |
| `period` | Int64 | Period of the game (1-4 quarters; 5+ for OT). |
| `home_player_1` | Int64 | NBA Stats player id of the home team's first on-court player, with the ids sorted ascending; null when none is known. |
| `home_player_2` | Int64 | NBA Stats player id of the home team's second on-court player, with the ids sorted ascending; null when fewer than two are known. |
| `home_player_3` | Int64 | NBA Stats player id of the home team's third on-court player, with the ids sorted ascending; null when fewer than three are known. |
| `home_player_4` | Int64 | NBA Stats player id of the home team's fourth on-court player, with the ids sorted ascending; null when fewer than four are known. |
| `home_player_5` | Int64 | NBA Stats player id of the home team's fifth on-court player, with the ids sorted ascending; null when fewer than five are known. |
| `away_player_1` | Int64 | NBA Stats player id of the away team's first on-court player, with the ids sorted ascending; null when none is known. |
| `away_player_2` | Int64 | NBA Stats player id of the away team's second on-court player, with the ids sorted ascending; null when fewer than two are known. |
| `away_player_3` | Int64 | NBA Stats player id of the away team's third on-court player, with the ids sorted ascending; null when fewer than three are known. |
| `away_player_4` | Int64 | NBA Stats player id of the away team's fourth on-court player, with the ids sorted ascending; null when fewer than four are known. |
| `away_player_5` | Int64 | NBA Stats player id of the away team's fifth on-court player, with the ids sorted ascending; null when fewer than five are known. |

**Example**

```python
import json, pathlib
import polars as pl
from sportsdataverse.nba.nba_enhanced_pbp import enhanced_pbp_from_payload
from sportsdataverse.nba.nba_lineups import (
    boxscore_home_away, parse_rotation_resultsets,
    players_on_court_from_rotation,
)
box = json.loads(pathlib.Path("boxscoretraditionalv3.json").read_text())
pbp = json.loads(pathlib.Path("playbyplayv3.json").read_text())
rot = json.loads(pathlib.Path("gamerotation.json").read_text())
enh = enhanced_pbp_from_payload(pbp)
home, away = boxscore_home_away(box)
rotation = parse_rotation_resultsets(rot)
df = players_on_court_from_rotation(
    enh, rotation, home_team_id=home, away_team_id=away
)
print(df.shape)
```

### prob_over {#prob_over}

`prob_over(exp_value: 'float', line: 'float', stat: 'str', *, league_id: 'str' = '00', recent_value: 'float | None' = None, recent_weight: 'float | None' = None) -> 'float'`

Probability a stat finishes strictly above `line`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `exp_value` | `float` |  | Projected mean of the stat. |
| `line` | `float` |  | The prop line. |
| `stat` | `str` |  | A `prop_distribution` stat (`"pts"` ... `"ftm"`). |
| `league_id` | `str` | `'00'` | `"00"` NBA / `"10"` WNBA / `"20"` G-League (passed to `prop_distribution`). |
| `recent_value` | `float \| None` | `None` | The recent-window mean, for the mixture (see `prop_distribution`). |
| `recent_weight` | `float \| None` | `None` | The mixture weight; `None` or `0` prices the single distribution. |

**Returns**

`P(stat > line)` in `[0, 1]`.

**Example**

```python
from sportsdataverse.nba.nba_player_props import prob_over
prob_over(24.0, 22.5, "pts")

# Priced as the recent-window mixture (the ``nba_player_props`` columns)

prob_over(24.0, 22.5, "pts", recent_value=28.0, recent_weight=0.4)
```

### project_box {#project_box}

`project_box(logs: 'pl.DataFrame', prior_logs: 'pl.DataFrame', injury_report: 'pl.DataFrame', prior_injury_report: 'pl.DataFrame', *, season: 'int', schedule: 'pl.DataFrame | None' = None, as_of: 'dt.date | None' = None) -> 'pl.DataFrame'`

Project the box line of every player and game from frames already in hand.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `logs` | `DataFrame` |  | The season's player game logs (`~sportsdataverse.nba.nba_loaders.load_nba_stats_player_game_logs`). |
| `prior_logs` | `DataFrame` |  | Last season's. |
| `injury_report` | `DataFrame` |  | The season's official injury reports (`~sportsdataverse.nba.nba_loaders.load_nba_stats_injury_report`). The last one before each tip-off counts; a game in no report has no rows. |
| `prior_injury_report` | `DataFrame` |  | Last season's (it decides which games last season's league rates use). |
| `season` | `int` |  | The season, named by the year it ends. |
| `schedule` | `DataFrame \| None` | `None` | The season's schedule (`~sportsdataverse.nba.nba_loaders.load_nba_stats_schedules`), to add unplayed games. Only a game that is both teams' next one is projected. |
| `as_of` | `date \| None` | `None` | The first day of unplayed games to project. Needed with `schedule`. |

**Returns**

`PROJECTED_BOX_SCHEMA`, one row per player and game. `play_prob` is the chance of playing; `proj_*` are what to expect if the player plays, null for a player listed Out. `proj_team_pts` is the team's sum of `play_prob * proj_pts`. `report_datetime` is the report used (US Eastern) and `report_submitted` is false while the team's own report was still missing from it. `tip_off` is the start time printed on that report (US Eastern). `injury_status` is null for a player not on the report. `avg_*` and `last5_min` are the player's averages before the game.

| col_name | type | description |
|---|---|---|
| `season` | Int32 | Season, named by the year it ends (2027 is 2026-27). |
| `game_id` | String | stats.nba.com game id (10 digits). |
| `game_date` | Date | Game date (US Eastern). |
| `team_id` | Int64 | stats.nba.com id of the player's team: the team of their latest game, so a traded player stays with the old team until the first game for the new one. |
| `opponent_team_id` | Int64 | stats.nba.com id of the opponent. |
| `is_home` | Boolean | Whether the player's team is at home. |
| `tip_off` | Datetime | Start time printed on the injury report used (US Eastern). |
| `player_id` | Int64 | stats.nba.com player id. |
| `player_name` | String | Player name, from the latest game log. |
| `report_datetime` | Datetime | When the injury report used was issued (US Eastern): the last one before tip-off, or the latest so far for a game not yet played. |
| `report_submitted` | Boolean | False while the player's team had not submitted its own report for the game; a player listed Out for the team's last game then gets a fixed chance of playing. |
| `injury_status` | String | Status on the injury report: Available, Probable, Questionable, Doubtful or Out. Null for a player not listed. |
| `play_prob` | Float64 | Chance of playing, 0 to 1 (0 for a player listed Out), from the player's recent games played, listed status, rest and place in the rotation. |
| `proj_min` | Float64 | Projected minutes if the player plays; a team's play_prob x proj_min adds up to 240, or falls short when it has too few known players. Null for a player listed Out. |
| `proj_pts` | Float64 | Projected points if the player plays, scaled part of the way (square root) to the team projection. Null for a player listed Out. |
| `proj_reb` | Float64 | Projected rebounds if the player plays. Null for a player listed Out. |
| `proj_ast` | Float64 | Projected assists if the player plays. Null for a player listed Out. |
| `proj_fg3m` | Float64 | Projected threes made if the player plays. Null for a player listed Out. |
| `proj_stl` | Float64 | Projected steals if the player plays. Null for a player listed Out. |
| `proj_tov` | Float64 | Projected turnovers if the player plays. Null for a player listed Out. |
| `proj_team_pts` | Float64 | The team's projected points: the sum of play_prob x proj_pts over its players. |
| `games` | Int32 | Games played this season before this one. |
| `avg_min` | Float64 | Minutes per game played this season before this one. |
| `last5_min` | Float64 | Minutes per game over the player's last five games played. |
| `avg_pts` | Float64 | Points per game played this season before this one. |
| `avg_reb` | Float64 | Rebounds per game played this season before this one. |
| `avg_ast` | Float64 | Assists per game played this season before this one. |
| `avg_fg3m` | Float64 | Threes made per game played this season before this one. |
| `avg_stl` | Float64 | Steals per game played this season before this one. |
| `avg_tov` | Float64 | Turnovers per game played this season before this one. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `schedule` is given without `as_of`. |

**Example**

```python
import datetime as dt
from sportsdataverse.nba import load_nba_stats_injury_report, load_nba_stats_player_game_logs
from sportsdataverse.nba.nba_projected_box import project_box

# these loaders name a season by its first year: 2026 is 2026-27
logs, last = (load_nba_stats_player_game_logs([y]) for y in (2026, 2025))
report, last_report = (load_nba_stats_injury_report([y]) for y in (2026, 2025))
project_box(logs, last, report, last_report, season=2027).head()
```

### project_player_line {#project_player_line}

`project_player_line(rate_row: 'dict[str, Any]', exp_minutes: 'float', pace_factor: 'float' = 1.0) -> 'dict[str, float]'`

Project a player's expected counting line from per-minute rates.

`exp_stat = rate_per_min * exp_minutes * pace_factor` -- counting stats
scale with both projected minutes and pace.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `rate_row` | `dict[str, Any]` |  | One row of `player_rates` (as a dict). |
| `exp_minutes` | `float` |  | Projected minutes for the game. |
| `pace_factor` | `float` | `1.0` | Pace multiplier (`exp_poss / avg_pace`); `1.0` for a league-average-pace matchup. |

**Returns**

`{"exp_<stat>": value}` for each `<stat>_per_min` in `rate_row` that is not null: `exp_pts, exp_reb, exp_ast, exp_fg3m`, plus `exp_stl` ... `exp_ftm` from a `player_rates` row whose input carried those stats.

**Example**

```python
from sportsdataverse.nba.nba_player_props import player_rates, project_player_line
r = player_rates(box_logs).row(0, named=True)
line = project_player_line(r, exp_minutes=32.0, pace_factor=1.02)
```

### prop_distribution {#prop_distribution}

`prop_distribution(exp_value: 'float', stat: 'str', *, league_id: 'str' = '00', recent_value: 'float | None' = None, recent_weight: 'float | None' = None) -> 'tuple[str, dict[str, Any]]'`

Distribution family + parameters for a projected stat mean.

Points -> Normal `(mu, sd)` with `sd = a + b*sqrt(mu)`; counts
(reb/ast/fg3m, and stl/blk/tov/fgm/ftm where the league has their fit) ->
Negative-Binomial `(r, p)` matching mean `mu` and variance
`dispersion*mu` (Poisson if dispersion <= 1). With a positive
`recent_weight` it is the two-component mixture
`(1 - w) F(exp_value) + w F(recent_value)` of `nba_player_props`; its
points components use the mixture's own SD law (`recent_mixture` in
`~sportsdataverse.nba.nba_prediction_constants.LEAGUE_CONSTANTS`).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `exp_value` | `float` |  | Projected mean of the stat (`stat_<stat>_exp`). |
| `stat` | `str` |  | One of `"pts"`, `"reb"`, `"ast"`, `"fg3m"`, `"stl"`, `"blk"`, `"tov"`, `"fgm"`, `"ftm"`. |
| `league_id` | `str` | `'00'` | `"00"` NBA / `"10"` WNBA / `"20"` G-League; selects that league's fitted SD law and dispersion. |
| `recent_value` | `float \| None` | `None` | The recent-window mean (`stat_<stat>_recent_exp`). |
| `recent_weight` | `float \| None` | `None` | The mixture weight (`recent_weight`); `None` or `0` gives the single distribution. |

**Returns**

`(family, params)` where family is `"normal"`, `"nbinom"` or `"poisson"`; or `"mixture"` with params `{"weights": [1 - w, w], "components": [(family, params), (family, params)]}`.

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | `stat` is one of stl/blk/tov/fgm/ftm and the league has no fitted dispersion for it (only the NBA has one); or `recent_weight` is positive and the league has no fitted mixture or `recent_value` is missing. |

**Example**

```python
from sportsdataverse.nba.nba_player_props import prop_distribution
fam, par = prop_distribution(24.0, "pts")

# A player whose last 10 games run hotter than his season

fam, par = prop_distribution(24.0, "pts", recent_value=28.0, recent_weight=0.4)
```

### ratings_as_of {#ratings_as_of}

`ratings_as_of(model: 'AnyModel', possessions: 'pl.DataFrame', asof: 'datetime.date') -> 'RatingsFit'`

Fit `model` on every possession dated on or before `asof` and return ratings.

This is the through-date primitive: possessions with `game_date > asof`
are excluded from the fit entirely (never merely down-weighted), which is
what makes the panel built from repeated calls to this function leakage-free
by construction — see `tests/nba/test_nba_ratings_panel.py::test_ratings_as_of_is_leakage_free_append_invariant`.
NOTE: the leakage property is proven by the append-invariance test TOGETHER
with the panel's per-date-parity test — neither alone covers
cross-checkpoint-window leaks; do not prune one without the other.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `model` | `AnyModel` |  | A harness model conforming to `nba_model_validation.AnyModel` (a `RapmModel`, `RatingsModel`, or `PriorModel`). |
| `possessions` | `DataFrame` |  | A possession+lineup frame that MUST carry a `game_date` (`pl.Date`) column (as emitted by `compile_nba_season`). |
| `asof` | `date` |  | The through-date checkpoint (inclusive: `game_date <= asof`). A pregame consumer of a game on day D passes `D - 1 day`; the pregame surfaces (`nba_player_props`, `nba_team_ratings`) take a strict `as_of_date` instead. |

**Returns**

`RatingsFit` with per-player offense/defense ratings (per-100-possession scale, same sign convention as `nba_rapm`: positive `d_ratings` means good defense). Empty dicts when no possessions fall on or before `asof` or when `possessions` is empty.

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `possessions` (non-empty) does not carry a `game_date` column — this is a caller-contract violation, not a normal empty case, so it raises rather than silently returning empty ratings. |

**Example**

```python
import datetime
from sportsdataverse.nba.nba_model_validation import RidgeRapmModel
from sportsdataverse.nba.nba_ratings_panel import ratings_as_of

rf = ratings_as_of(RidgeRapmModel(), season_poss, datetime.date(2023, 12, 1))
print(rf.o_ratings[201939])   # per-100 offensive rating through Dec 1
```

### rotowire_injuries {#rotowire_injuries}

`rotowire_injuries(*, proxy: 'Any' = None, return_as_pandas: 'bool' = False) -> 'Union[pl.DataFrame, pd.DataFrame]'`

The current NBA injury report from RotoWire.

One row per injured player: team, position, the injury, the designation
(Out / Doubtful / Questionable / GTD / Day-To-Day) and a link to the player's
RotoWire page. This is the live replacement for the defunct RotoWorld feed.

The rendered grid at `/basketball/news.php?view=injuries` builds itself
client-side, so this reads the JSON table endpoint the grid calls
(`/basketball/tables/injury-report.php?team=ALL&pos=ALL`) rather than
scraping the page. The projected return date is subscriber-gated and comes
back as `"Subscribers Only"`; it is returned as null for non-subscribers.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `proxy` | `Any` | `None` | Proxy configuration forwarded to `~sportsdataverse.dl_utils.download` (`requests` `proxies=` shape). |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per injured player with `player_id`, `player`, `first_name`, `last_name`, `team`, `position`, `injury`, `status`, `return_date` and `url`. An unreachable endpoint or a non-list body yields a zero-row frame with that schema.

| col_name | type | description |
|---|---|---|
| `player_id` | String | Unique player identifier. |
| `player` | String | Player name. |
| `first_name` | String | Player's first name. |
| `last_name` | String | Player's last name. |
| `team` | String | Team-side label or team identifier. |
| `position` | String | Listed roster position (G, F, C, etc.). |
| `injury` | String | Injury (body part / description). |
| `status` | String | Status label. |
| `return_date` | String | Projected return date as RotoWire shows it; null for non-subscribers (the endpoint sends "Subscribers Only") and when the cell is blank. |
| `url` | String | RotoWire player page URL. |

**Raises**

| Exception | Description |
|---|---|
| `UserWarning` | Emitted (not raised) when the endpoint cannot be fetched or does not answer with a JSON array; the call still returns an empty frame. |

**Example**

```python
import polars as pl
from sportsdataverse.nba import rotowire_injuries

injuries = rotowire_injuries()
print(injuries.shape)

# As pandas

injuries_pd = rotowire_injuries(return_as_pandas=True)

# Pipeline next step (who is ruled out)

injuries.filter(pl.col("status") == "Out").select("player", "team", "injury")
```

### score_shot_xpoints {#score_shot_xpoints}

`score_shot_xpoints(shots: 'pl.DataFrame', league_avgs: 'pl.DataFrame', *, league_id: 'str' = '00', model: "Literal['zone', 'location'] | None" = None, return_as_pandas: 'bool' = False) -> "'Union[pl.DataFrame, pd.DataFrame]'"`

Score each shot with its make chance and expected points.

`base_fg_pct` is the make chance: `model="location"` (NBA default) is `add_shot_make_prob`
on `loc_x` / `loc_y` / `action_type` / `shot_type` for twos, the zone value for threes and
unlocated shots (a `(0, 0)` rim two through 2009-10 is scored from 2 ft, see
`add_shot_make_prob`); `model="zone"` (WNBA / G League default, no booster) is the `LeagueAverages`
zone-triple FG% (unmatched: the `shot_zone_range` mean). Adds `shot_value` (3 for `3PT` else
2), `xpoints = base_fg_pct * shot_value`, `actual_points = shot_made_flag * shot_value`.

Walk-forward (`tools/models/nba_shot_value/shot_make_nba_holdout.json`) its log loss is 3% to 4%
under the zone table's every season since 2018-19, nearly all at the rim; its level misses by over
a point on 2018-19, 2020-21 and 2022-23 (owner-accepted).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `shots` | `DataFrame` |  | Per-shot `Shot_Chart_Detail` frame (needs `shot_type`, the three zone keys and `shot_made_flag`; the location model also reads `loc_x`, `loc_y` and `action_type`). |
| `league_avgs` | `DataFrame` |  | The `LeagueAverages` frame (see `xpoints_baseline`). |
| `league_id` | `str` | `'00'` | `"00"` NBA, `"10"` WNBA, `"20"` G-League (the booster to load). |
| `model` | `Literal['zone', 'location'] \| None` | `None` | `"location"`, `"zone"` or `None` (location where a booster ships). |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

The input `shots` plus `shot_value:Int64, base_fg_pct:Float64, xpoints:Float64, actual_points:Float64`. Empty input returns the augmented schema with zero rows.

No returns table is published for this function: no capture: its input is stats.nba.com shot-chart detail (shot zones and types), which answers HTTP 403 to the datacenter IP the docs are built on and is not in the raw store.

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | A zone join key's dtype differs between the frames, `model` is unknown, or `model="location"` lacks a booster for `league_id` or a location column. |

**Example**

```python
import polars as pl
from sportsdataverse.nba.nba_shot_value import score_shot_xpoints
scored = score_shot_xpoints(shots, league_avgs)
located = score_shot_xpoints(shots, league_avgs, model="location")

# Pipeline next step (one line)

scored.group_by("player_id").agg(pl.col("xpoints").sum())
```

### shooter_talent {#shooter_talent}

`shooter_talent(scored_shots: 'pl.DataFrame', *, league_id: 'str' = '00', min_attempts: 'int' = 50, return_as_pandas: 'bool' = False) -> "'Union[pl.DataFrame, pd.DataFrame]'"`

Regressed shooter true-talent: make%-above-expected, shrunk to the mean.

Aggregates `score_shot_xpoints` output per shooter and regresses the
raw over-expected rate toward zero by `n/(n+k)` (`k =
get_shrinkage_k(league_id)`, fitted split-half). **As-of leakage
boundary:** to score a shooter's talent for shots after date *D*, pass
only that shooter's shots before *D* -- this function does not enforce the
cut itself.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `scored_shots` | `DataFrame` |  | `score_shot_xpoints` output (needs `player_id`, `shot_made_flag`, `base_fg_pct`, `xpoints`, `actual_points`). |
| `league_id` | `str` | `'00'` | `"00"` NBA, `"10"` WNBA, `"20"` G-League. |
| `min_attempts` | `int` | `50` | Drop shooters with fewer attempts (unstable estimate). |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per `player_id`: `player_id:Int64, n_att:Int64, actual_makes:Int64, exp_makes:Float64, points_above_expected:Float64, raw_above_pct:Float64, talent_pct:Float64`. Empty input returns the zero-row schema.

No returns table is published for this function: no capture: its input is stats.nba.com shot-chart detail (shot zones and types), which answers HTTP 403 to the datacenter IP the docs are built on and is not in the raw store.

**Example**

```python
from sportsdataverse.nba.nba_shot_value import score_shot_xpoints, shooter_talent
talent = shooter_talent(score_shot_xpoints(shots, league_avgs))

# Pipeline next step (one line)

talent.sort("talent_pct", descending=True).head(15)
```

### shot_selection_quality {#shot_selection_quality}

`shot_selection_quality(scored_shots: 'pl.DataFrame', *, min_attempts: 'int' = 50, return_as_pandas: 'bool' = False) -> "'Union[pl.DataFrame, pd.DataFrame]'"`

Player shot-selection quality: mean expected value vs the league mean.

`xev_per_shot` is a player's mean `xpoints` (the value of the LOOKS
they take, independent of makes); `selection_quality` is that minus the
league-wide mean `xpoints` over the same frame -- a rim-and-three diet
scores positive, a mid-range diet negative.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `scored_shots` | `DataFrame` |  | `score_shot_xpoints` output (needs `player_id`, `xpoints`). |
| `min_attempts` | `int` | `50` | Drop players with fewer attempts. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per `player_id`: `player_id:Int64, n_att:Int64, xev_per_shot:Float64, league_xev_per_shot:Float64, selection_quality:Float64`. Empty input returns the zero-row schema.

No returns table is published for this function: no capture: its input is stats.nba.com shot-chart detail (shot zones and types), which answers HTTP 403 to the datacenter IP the docs are built on and is not in the raw store.

**Example**

```python
from sportsdataverse.nba.nba_shot_value import score_shot_xpoints, shot_selection_quality
sel = shot_selection_quality(score_shot_xpoints(shots, league_avgs))

# Pipeline next step (one line)

sel.sort("selection_quality", descending=True).head(15)
```

### shrink_clutch {#shrink_clutch}

`shrink_clutch(delta: 'pl.DataFrame', *, league_id: 'str' = '00') -> 'pl.DataFrame'`

Empirical-Bayes / James-Stein shrinkage of `clutch_delta` toward zero.

Per-team sampling variance is `σ²_i = scale / clutch_poss` (small samples
shrink harder); the between-team signal variance `τ²` is the observed
variance of `clutch_delta` net of mean sampling variance; the shrink
factor `k_i = τ² / (τ² + σ²_i)` and `clutch_skill_shrunk = k_i · delta_i`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `delta` | `DataFrame` |  | Output of `clutch_delta` (needs `clutch_delta` + `clutch_poss`). |
| `league_id` | `str` | `'00'` | `"00"`/`"10"`/`"20"` (accepted for parity; the scale is currently league-shared). |

**Returns**

`delta` with an added `clutch_skill_shrunk` column. Empty input returns the input schema plus that column.

No returns table is published for this function: no capture: its clutch frame is built from stats.nba.com leaguedashteamclutch, which answers HTTP 403 to the datacenter IP the docs are built on.

**Example**

```python
from sportsdataverse.nba.nba_clutch import clutch_delta, shrink_clutch
skill = shrink_clutch(clutch_delta(clutch_frame, baseline_frame))
```

### spotrac_team_cap {#spotrac_team_cap}

`spotrac_team_cap(season: 'Optional[int]' = None, *, proxy: 'Any' = None, return_as_pandas: 'bool' = False) -> 'Union[pl.DataFrame, pd.DataFrame]'`

Team salary-cap allocations from Spotrac.

One row per team: cap allocations, cap space, active-player count and average
roster age for a season. No API key required.

The page carries a `<noscript>` fallback that looks like a JS challenge but
is not -- the cap table is in the static HTML. The team cell duplicates the
abbreviation (`"ORL ORL"`), so only the first token is kept, and every
`$`-formatted column is parsed to `Float64`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `season` | `Optional[int]` | `None` | Season in 4-digit ENDING-year form (`2024` = the 2023-24 season). Defaults to `~sportsdataverse.nba.nba_schedule.most_recent_nba_season`. |
| `proxy` | `Any` | `None` | Proxy configuration forwarded to `~sportsdataverse.dl_utils.download` (`requests` `proxies=` shape). |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per team. Columns follow Spotrac's table -- `rank`, `team`, `record`, `players_active`, `avg_age_team`, `total_cap_allocations`, `cap_space_all` -- plus `season`. An unreachable or table-less page yields a zero-row frame with that schema.

| col_name | type | description |
|---|---|---|
| `rank` | Int64 | Rank. |
| `team` | String | Team-side label or team identifier. |
| `record` | String | Overall win-loss record. |
| `players_active` | Int64 | Number of active players. |
| `avg_age_team` | Float64 | Average roster age. |
| `total_cap_allocations` | Float64 | Total cap allocations (USD). |
| `cap_space_all` | Float64 | Cap space / over-the-cap amount (USD). |
| `season` | Int64 | Season year. |

**Raises**

| Exception | Description |
|---|---|
| `UserWarning` | Emitted (not raised) when the page cannot be fetched or carries no table; the call still returns an empty frame. |

**Example**

```python
from sportsdataverse.nba import spotrac_team_cap

cap = spotrac_team_cap(season=2024)
print(cap.shape)

# As pandas

cap_pd = spotrac_team_cap(season=2024, return_as_pandas=True)

# Pipeline next step (most cap space)

cap.sort("cap_space_all", descending=True).head()
```

### starters_on_court_counts {#starters_on_court_counts}

`starters_on_court_counts(possessions: 'pl.DataFrame', starters: 'dict[int, list[int]]') -> 'dict[int, int]'`

Count, per possession, how many **starters** are on the floor across BOTH teams.

This supplies the second half of CTG's garbage-time rule — "there have to be
**two or fewer starters on the floor combined between the two teams**" — which
`flag_garbage_time` cannot evaluate on its own (the possession frame does
not carry who is on the floor).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `possessions` | `DataFrame` |  | Possession frame with the ten on-court columns `off_player_1..5` **and** `def_player_1..5` (from `~sportsdataverse.nba.nba_possessions.attach_possession_lineups`). |
| `starters` | `dict[int, list[int]]` |  | `{team_id: [player_id, ...]}` — e.g. from `~sportsdataverse.nba.nba_lineups._starters_from_boxscore_v3`. Player ids are matched across both teams' starting fives, so the offense/defense split of the lineup columns does not matter. |

**Returns**

`{possession_number: starters_on_floor}`, each value in `0..10`. An **empty** *starters* map yields all-zero counts, which would make CTG's `<= 2` clause vacuously true and flag every margin-qualifying possession. The counts are reported honestly rather than guessed — do not pass an empty map and then read the result as CTG-exact.

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | When the `off_player_*` / `def_player_*` columns are absent. |

**Example**

```python
counts = starters_on_court_counts(poss, _starters_from_boxscore_v3(box))
print(max(counts.values()))  # 10 at the opening tip
```

### team_pace_projection {#team_pace_projection}

`team_pace_projection(home_team_id: 'str', away_team_id: 'str', ratings: 'pl.DataFrame', *, league_id: 'str' = '00') -> 'float'`

Expected possessions for a matchup (Phase-3 `expected_possessions`).

A team with no row in `ratings` (no game before the cut yet: opening night,
or an expansion team's first game) or with a null or non-finite `adj_pace`
is given the season's average pace, so the projection stays finite. That average, which also divides the
matchup, is `~sportsdataverse._common.ratings.season_pace` of `ratings`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `home_team_id` | `str` |  | Home team id (matched against `ratings['team_id']`). |
| `away_team_id` | `str` |  | Away team id. |
| `ratings` | `DataFrame` |  | One row per team with `team_id, adj_pace` and `games`, the whole league (without `games`, or with fewer than five teams, the league constant is the average). |
| `league_id` | `str` | `'00'` | `"00"`/`"10"`/`"20"`. |

**Returns**

Expected possessions for the game in regulation.

**Example**

```python
from sportsdataverse.nba.nba_player_props import team_pace_projection
poss = team_pace_projection("1", "2", ratings)
```

### team_play_context {#team_play_context}

`team_play_context(possessions: 'pl.DataFrame', *, league_non_transition_ppp: 'Optional[float]' = None, apply_ctg_filters: 'bool' = True, return_as_pandas: 'bool' = False) -> 'Union[pl.DataFrame, pd.DataFrame]'`

Roll possessions up into CTG's team Play-Context table.

Reproduces the offensive half of CTG's `/stats/league/context` page.

Columns: `poss`, `points`, `pts_per_100`, `transition_poss`,
`transition_points`, `transition_freq`, `transition_pts_per_100`
(CTG's "Eff"), `non_transition_pts_per_100`, `transition_pts_added_per_100`
(CTG's "Pts+/Poss"), plus `halfcourt_*` twins and per-source transition
frequencies (`freq_off_steal` / `freq_off_live_rebound`).

**Pts+/Poss** is the subtle one. CTG: "CTG takes a team's points per
possession that starts with transition, and subtracts out **what an average
team does** in a possession that did not start with transition. ... We take the

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `possessions` | `DataFrame` |  | Frame from `add_play_context`. |
| `league_non_transition_ppp` | `Optional[float]` | `None` | League-average points per 100 possessions on non-transition-start possessions. Computed from the frame when omitted. |
| `apply_ctg_filters` | `bool` | `True` | Drop garbage-time, heave and non-counting possessions first (CTG's default view). Set `False` for the unfiltered totals. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per `offense_team_id`. Empty input returns a zero-row frame.

| col_name | type | description |
|---|---|---|
| `offense_team_id` | Int64 | Unique identifier for offense team. |
| `poss` | Int64 | Poss. |
| `points` | Int64 | Points scored. |
| `transition_poss` | Int64 | Number of the team's offensive possessions flagged as starting in transition (is_transition_ctg), after the default garbage-time, heave and non-counting filters unless those are turned off. |
| `transition_points` | Int64 | Points the team scored on its transition-start offensive possessions. |
| `halfcourt_poss` | Int64 | Number of the team's offensive possessions that did not start in transition. |
| `pts_per_100` | Float64 | Offensive efficiency: points per 100 possessions across all the team's possessions (100 × points / poss); null when poss is 0. |
| `transition_freq` | Float64 | Share of the team's possessions that started in transition, as a 0–1 fraction (transition_poss / poss); null when poss is 0. |
| `transition_pts_per_100` | Float64 | Points per 100 transition-start possessions (Cleaning the Glass's transition "Eff"); null when the team had no transition possessions. |
| `non_transition_pts_per_100` | Float64 | Points per 100 possessions that did not start in transition (100 × non-transition points / halfcourt_poss); null when there were none. |
| `freq_off_steal` | Float64 | Share of all the team's possessions that were transition possessions sourced from a steal, as a 0–1 fraction of poss; null when poss is 0. |
| `freq_off_live_rebound` | Float64 | Share of all the team's possessions that were transition possessions sourced from a live-ball rebound, as a 0–1 fraction of poss; null when poss is 0. |
| `transition_pts_added_per_100` | Float64 | Cleaning the Glass-style "Pts+/Poss": (transition_pts_per_100 minus the league-average non-transition points per 100) × transition_freq. The baseline is supplied or computed from the input frame, so it is only league-meaningful on a season-wide frame. |
| `halfcourt_pts_per_100` | Float64 | Points per 100 non-transition (halfcourt) possessions; identical to non_transition_pts_per_100 and null when there were no such possessions. |

**Example**

```python
ctx = team_play_context(add_play_context(pbp))
print(ctx.select("offense_team_id", "transition_freq", "transition_pts_added_per_100"))

# Season-comparable Pts+/Poss

ctx = team_play_context(season_poss, league_non_transition_ppp=104.8)
```

### two_for_one_summary {#two_for_one_summary}

`two_for_one_summary(flagged: 'pl.DataFrame', *, by: 'tuple[str, ...]' = ('offense_team_id',), exclude_garbage: 'bool' = True, late_margin_max: 'int' = 10, n_boot: 'int' = 1000, ci: 'float' = 0.9, seed: 'int' = 0) -> 'pl.DataFrame'`

How often teams go 2-for-1, how often it pays the extra possession, and clock-matched net points.

Descriptive, not causal: whether a team goes depends on score, lineup, opponent and
timeouts, so `net_diff` is not "the value of going 2-for-1".

Kept: possessions with a `two_for_one` value, minus garbage time when
`exclude_garbage` (needs `is_garbage_time` from `add_possession_flags`), and in
period 4 and overtime only when `|margin_at_change| <= late_margin_max` (late-game
fouling is not a 2-for-1 choice).

Per `by` group: `games`, `n_went` / `n_held` / `n_other`, `go_rate` (went over
went plus held, null with neither), `extra_rate_*` (share with `extra_possession`),
`extra_rate_1s_*` (the sensitivity that counts the ball back only with 1.0 s or more on
its change clock), mean `sequence_net` per choice (`net_*`), and `net_diff`: went
minus held, taken within 1-second `change_clock` bins (`(b - 1, b]`, the window's shape)
and averaged with each bin weighted by its went plus held count, so the time each choice
starts with does not drive it. `net_diff_lo` / `net_diff_hi` are the `ci` interval of
a bootstrap that resamples whole games (never rows) within the group; a replicate whose draw
leaves no bin holding both choices is dropped, so the interval is conditional on the
comparison existing. `"other"` stays out of the comparison, so `net_went` holds no possession
that lost the ball before a shot, while `net_held` has those that lost it late. How much that
moves `net_diff` depends on which early ends were tries to go, which a row cannot show. The pooled
2015-16 to 2025-26 value is 0.52 (WNBA 0.56); with early turnovers and foul trips both as went it is
0.42 (0.44), with turnovers as went and trips as held -0.01 (-0.06), and the other way round 0.90
(0.95): scenarios, not bounds (`tools/models/nba_two_for_one_early_ends.py`).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `flagged` | `DataFrame` |  | `add_two_for_one_flags` output with every possession of each game (the 1-second sensitivity reads the later possessions). Possessions carry no season column: to group by season, add one and pass it in `by`. |
| `by` | `tuple[str, ...]` | `('offense_team_id',)` | Group columns; `()` for one league row. Default `("offense_team_id",)`. |
| `exclude_garbage` | `bool` | `True` | Drop `is_garbage_time` possessions. Default True. |
| `late_margin_max` | `int` | `10` | Period 4 and overtime keep `\|margin_at_change\|` up to this. Default 10. |
| `n_boot` | `int` | `1000` | Bootstrap replicates, at least 1. Default 1000. |
| `ci` | `float` | `0.9` | Interval coverage, strictly between 0 and 1. Default 0.90. |
| `seed` | `int` | `0` | Bootstrap seed. Default 0. |

**Returns**

One row per group: the `by` columns then `TWO_FOR_ONE_SUMMARY_SCHEMA`, sorted by `by`. `net_diff` is null with no bin holding both choices. Zero rows when no possession is kept, whatever `by` is.

| col_name | type | description |
|---|---|---|
| `offense_team_id` | Int64 | NBA Stats team id of the offense (the default by group). |
| `games` | Int64 | Games with at least one kept 2-for-1-window possession for the group. |
| `n_went` | Int64 | Kept window possessions that went 2-for-1. |
| `n_held` | Int64 | Kept window possessions that held. |
| `n_other` | Int64 | Kept window possessions that were neither (an early turnover or foul trip, or an end between 24 and the floor). |
| `go_rate` | Float64 | n_went over n_went plus n_held; null when the group has neither. |
| `extra_rate_went` | Float64 | Share of went possessions whose offense got the ball back after the opponent's possession. |
| `extra_rate_held` | Float64 | Share of held possessions whose offense got the ball back after the opponent's possession. |
| `extra_rate_1s_went` | Float64 | As extra_rate_went, counting the ball back only with 1.0 s or more on its change clock. |
| `extra_rate_1s_held` | Float64 | As extra_rate_held, counting the ball back only with 1.0 s or more on its change clock. |
| `net_went` | Float64 | Mean sequence_net (the offense's rest-of-period points minus the defense's) of went possessions. |
| `net_held` | Float64 | Mean sequence_net of held possessions. |
| `net_other` | Float64 | Mean sequence_net of other possessions (a sensitivity; not in the comparison). |
| `net_diff` | Float64 | Went minus held sequence_net within 1-second change_clock bins ((b - 1, b]), averaged with each bin weighted by its went plus held count. Early turnovers and foul trips are other, so not in it. Descriptive, not the value of going 2-for-1. |
| `net_diff_lo` | Float64 | Lower end of net_diff's interval (90% by default) from a bootstrap that resamples whole games. |
| `net_diff_hi` | Float64 | Upper end of net_diff's interval (90% by default) from a bootstrap that resamples whole games. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If a needed column is missing, `n_boot` is below 1, or `ci` is not strictly between 0 and 1. |

**Example**

```python
from sportsdataverse.nba.nba_possession_flags import two_for_one_summary
# poss: add_possession_flags then add_two_for_one_flags, plus a season column
print(two_for_one_summary(poss, by=("season",)))

# Per team

two_for_one_summary(poss).sort("go_rate", descending=True).head()
```

### xpoints_baseline {#xpoints_baseline}

`xpoints_baseline(league_avgs: 'pl.DataFrame') -> 'pl.DataFrame'`

League-average FG% baseline table keyed by the three shot-zone columns.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `league_avgs` | `DataFrame` |  | The `LeagueAverages` result set from `nba_stats_shotchartdetail` (`ShotChartLineupLeagueAverage` from `nba_stats_shotchartlineupdetail`, same columns: `shot_zone_basic` / `shot_zone_area` / `shot_zone_range` / `fga` / `fgm` / `fg_pct`). |

**Returns**

One row per `(shot_zone_basic, shot_zone_area, shot_zone_range)`: `... base_fg_pct:Float64, is_three:Boolean` (`is_three` = the basic zone names a three). Empty input returns the zero-row schema.

| col_name | type | description |
|---|---|---|
| `shot_zone_basic` | String | Shot zone (e.g. 'Restricted Area', 'Mid-Range', 'Above the Break 3'). |
| `shot_zone_area` | String | Shot zone area ('Left Side', 'Right Side', 'Center'). |
| `shot_zone_range` | String | Shot zone range ('Less Than 8 ft.', '8-16 ft.', '16-24 ft.', etc.). |
| `base_fg_pct` | Float64 | League-average field goal percentage for the shot zone, taken from `fg_pct` in the provider's league averages. |
| `is_three` | Boolean | Whether the zone counts as a three-point zone, true when the basic zone name contains "3" (e.g., "Above the Break 3", "Left Corner 3"). |

**Example**

```python
from sportsdataverse.nba import nba_stats
from sportsdataverse.nba.nba_shot_value import xpoints_baseline
base = xpoints_baseline(league_avgs)
```

### zone_value_map {#zone_value_map}

`zone_value_map(scored_shots: 'pl.DataFrame', *, return_as_pandas: 'bool' = False) -> "'Union[pl.DataFrame, pd.DataFrame]'"`

Per-player per-zone value map: points and expected points per shot.

Collapses `shot_zone_basic` to a canonical zone via `ZONE_COLLAPSE`
(the two corner-3 zones merge) and aggregates realized vs expected points
per shot in each zone.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `scored_shots` | `DataFrame` |  | `score_shot_xpoints` output (needs `player_id`, `shot_zone_basic`, `shot_made_flag`, `actual_points`, `xpoints`). |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per `(player_id, zone)`: `player_id:Int64, zone:Utf8, att:Int64, makes:Int64, pts:Float64, pps:Float64, xpps:Float64, pps_above_expected:Float64` (`pps` = points per shot, `xpps` = expected). Empty input returns the zero-row schema.

No returns table is published for this function: no capture: its input is stats.nba.com shot-chart detail (shot zones and types), which answers HTTP 403 to the datacenter IP the docs are built on and is not in the raw store.

**Example**

```python
import polars as pl
from sportsdataverse.nba.nba_shot_value import score_shot_xpoints, zone_value_map
zmap = zone_value_map(score_shot_xpoints(shots, league_avgs))

# Pipeline next step (one line)

zmap.filter(pl.col("zone") == "corner_3").sort("pps_above_expected", descending=True)
```
