---
title: "NBA — additional Python functions — Analytics: nba_draft–nba_l2m"
sidebar_label: "Analytics: nba_draft–nba_l2m"
sidebar_position: 22
description: "NBA — additional Python functions — Analytics: nba_draft–nba_l2m — function reference in sdv-py, the SportsDataverse Python package."
---
# NBA — additional Python functions — Analytics: nba_draft–nba_l2m

### nba_draft_lottery_odds {#nba_draft_lottery_odds}

`nba_draft_lottery_odds(*, league_id: 'str' = '00', chances: 'Sequence[float] | None' = None, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Exact draft-lottery odds by pre-lottery slot: the chance each slot gets each pick.

NBA: the 2019 odds, 14 slots, four picks drawn. WNBA: two picks drawn, with the published
chances for the number of lottery teams. Every ordered draw is enumerated (24,024 for the
NBA), so the odds are exact, not simulated.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `league_id` | `str` | `'00'` | `"00"` NBA or `"10"` WNBA. |
| `chances` | `Sequence[float] \| None` | `None` | Chances per slot, worst record first. Default: `NBA_LOTTERY_CHANCES` (NBA) or the five-team `WNBA_LOTTERY_CHANCES` table (WNBA, the 2026 lottery; pass `WNBA_LOTTERY_CHANCES[7]` for the seven-team 2027 lottery). |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars. |

**Returns**

One row per `(lottery_slot, pick)`: `lottery_slot` (1 = the worst record), `chances` (the slot's chances), `pick` and `probability`.

| col_name | type | description |
|---|---|---|
| `lottery_slot` | Int64 | Pre-lottery slot, 1 = the worst record. |
| `chances` | Float64 | The slot's chances in 1,000 (NBA 2019 table; WNBA published table or the caller's). |
| `pick` | Int64 | Draft pick number. |
| `probability` | Float64 | Exact probability that the slot gets the pick, from enumerating every ordered draw. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `league_id` is not `"00"` or `"10"`, or `chances` has a non-positive or non-finite entry or fewer entries than picks drawn. |

**Example**

```python
import polars as pl
from sportsdataverse.nba.nba_season_rules import nba_draft_lottery_odds
odds = nba_draft_lottery_odds()
odds.filter(pl.col("lottery_slot") == 1)

# A WNBA lottery with its own chances

nba_draft_lottery_odds(league_id="10", chances=[442, 276, 178, 104])
```

### nba_epv_lineup_games {#nba_epv_lineup_games}

`nba_epv_lineup_games(seasons: 'int | list[int]', *, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Per five-man unit and game: the EPV added with the unit on the floor.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `seasons` | `int \| list[int]` |  | A season or list of seasons, named by the year it ends (`2026` is 2025-26), from the booster's first training season (2022) on. |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars. |

**Returns**

`epv_lineup_games` of the seasons' plays (preseason excluded), on-court from the `nba_stats_game_lineups` release: one row per `(season, game_id, team_id, lineup_id)` with `off_epv`, `def_epv`, `net_epv` and `plays`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, named by the year it ends (the WNBA season is its calendar year). |
| `game_id` | String | stats.nba.com game id (e.g. 0022500101). |
| `team_id` | Int64 | stats.nba.com team id. |
| `lineup_id` | String | The five player ids, sorted and joined with '-'. |
| `off_epv` | Float64 | EPV added by the unit's team with the ball while the unit was on. |
| `def_epv` | Float64 | EPV added by the opponent with the ball while the unit was on. |
| `net_epv` | Float64 | off_epv - def_epv. |
| `plays` | Int64 | Play-by-play events with the unit on the floor. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If a season is before the first one served. |

**Example**

```python
from sportsdataverse.nba.nba_epv import nba_epv_lineup_games
units = nba_epv_lineup_games(2026)
units.filter(game_id="0022500101")
```

### nba_epv_player_games {#nba_epv_player_games}

`nba_epv_player_games(seasons: 'int | list[int]', *, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Per player and game: EPV added on the player's own actions and on-court EPV +/-.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `seasons` | `int \| list[int]` |  | A season or list of seasons, named by the year it ends (`2026` is 2025-26), from the booster's first training season (2022) on. |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars. |

**Returns**

`epv_player_games` of the seasons' plays (preseason excluded), on-court from the `nba_stats_game_lineups` release: one row per `(season, game_id, team_id, player_id)` with `epv_own`, `own_actions`, `off_epv_on`, `def_epv_on` and `epv_on`. Ids are the stats.nba.com ids (Int64; `game_id` a String).

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, named by the year it ends (the WNBA season is its calendar year). |
| `game_id` | String | stats.nba.com game id (e.g. 0022500101). |
| `team_id` | Int64 | stats.nba.com team id. |
| `player_id` | Int64 | stats.nba.com player (person) id. |
| `epv_own` | Float64 | EPV credited to the player's own events: as the offensive actor the play's epv_added, as a defensive actor its negative, a steal or block the negative of the turnover or miss it ended. |
| `own_actions` | Int64 | How many of the player's own events were credited. |
| `off_epv_on` | Float64 | EPV added by the player's team with the ball while the player was on the floor. |
| `def_epv_on` | Float64 | EPV added by the opponent with the ball while the player was on the floor. |
| `epv_on` | Float64 | On-court EPV +/-: off_epv_on - def_epv_on. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If a season is before the first one served. |

**Example**

```python
from sportsdataverse.nba.nba_epv import nba_epv_player_games
box = nba_epv_player_games(2026)
box.filter(game_id="0022500101")
```

### nba_epv_plays {#nba_epv_plays}

`nba_epv_plays(seasons: 'int | list[int]', *, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

EPV and EPV added on every play-by-play event inside a possession.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `seasons` | `int \| list[int]` |  | A season or list of seasons, named by the year it ends (`2026` is 2025-26), from the booster's first training season (2022) on. |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars. |

**Returns**

One row per event, in game order: `season`, `game_id`, `possession_number`, `step` (the event's place in the possession), `order_index`, `action_number`, the offense, defense and home team ids, the event's `team_id` / `person_id` / `event_type` / `sub_type` / `description`, the possession's starting ten, the state (`EPV_FEATURES`), `points`, `remaining_points`, `is_last`, `next_in_period`, `epv`, `epv_start`, `epv_before`, `epv_after` and `epv_added`. Every game but the preseason (`game_id` `001...`) is scored.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, named by the year it ends (the WNBA season is its calendar year). |
| `game_id` | String | stats.nba.com game id (e.g. 0022500101). |
| `possession_number` | Int64 | The possession's number in the game (the possessions release's). |
| `step` | Int64 | The event's place in its possession, from 1. |
| `order_index` | Int64 | The event's order in the game's play-by-play. |
| `action_number` | Int64 | stats.nba.com action number of the event (the game lineups release's key). |
| `offense_team_id` | Int64 | Team id of the offense (the team with the ball). |
| `defense_team_id` | Int64 | Team id of the defense. |
| `home_team_id` | Int64 | Team id of the home team. |
| `team_id` | Int64 | Team id on the event: the team of the player who made it, or the team on a team event (a team rebound or timeout, which the feed files under person_id). |
| `person_id` | Int64 | Player id on the event; the team id, or 0, on team events. |
| `event_type` | String | The release's event type (made_shot, missed_shot, rebound, foul, free_throw, turnover, ...). |
| `sub_type` | String | The release's event sub type (the foul or free-throw kind, the shot type, ...). |
| `description` | String | The play-by-play text of the event. |
| `off_player_1` | Int64 | stats.nba.com player id of offensive player 1 of 5 when the possession started. |
| `off_player_2` | Int64 | stats.nba.com player id of offensive player 2 of 5 when the possession started. |
| `off_player_3` | Int64 | stats.nba.com player id of offensive player 3 of 5 when the possession started. |
| `off_player_4` | Int64 | stats.nba.com player id of offensive player 4 of 5 when the possession started. |
| `off_player_5` | Int64 | stats.nba.com player id of offensive player 5 of 5 when the possession started. |
| `def_player_1` | Int64 | stats.nba.com player id of defensive player 1 of 5 when the possession started. |
| `def_player_2` | Int64 | stats.nba.com player id of defensive player 2 of 5 when the possession started. |
| `def_player_3` | Int64 | stats.nba.com player id of defensive player 3 of 5 when the possession started. |
| `def_player_4` | Int64 | stats.nba.com player id of defensive player 4 of 5 when the possession started. |
| `def_player_5` | Int64 | stats.nba.com player id of defensive player 5 of 5 when the possession started. |
| `start_type` | Int64 | State: how the possession started, 0 dead ball, 1 timeout, 2 made shot, 3 missed shot, 4 live-ball turnover. |
| `period` | Int64 | State: the period, overtimes folded to 5. |
| `seconds_remaining` | Float64 | State: seconds left in the period after the event. |
| `start_margin` | Float64 | State: the offense's lead when the possession started (before its first event). |
| `transition` | Int64 | State: 0 half court, 1 transition window open (live start, no shot or dead ball yet, within 8 s), 2 a transition possession after its first shot. |
| `last_event` | Int64 | State: the event just processed, coded by its index in nba_epv.LAST_EVENTS (11 the start). |
| `ft_pending` | Int64 | State: free throws still to come in the trip. |
| `shot_zone` | Int64 | State: zone of the possession's latest shot, 0 none, 1 rim, 2 short, 3 mid two, 4 three. |
| `points` | Int64 | The offense's points on the event. |
| `remaining_points` | Int64 | The offense's points after the event to the end of the possession (the model's label). |
| `is_last` | Boolean | Whether the event is its possession's last. |
| `next_in_period` | Boolean | Whether another possession follows in the same period. |
| `epv` | Float64 | Expected points for the offense to the end of the possession, after the event. |
| `epv_start` | Float64 | EPV at the possession's start. |
| `epv_before` | Float64 | EPV before the event (the previous event's, or the start's). |
| `epv_after` | Float64 | EPV after the event; when it ends the possession, minus the opponent's next start over an average start (0 at a period's end). |
| `epv_added` | Float64 | EPV added: points + epv_after - epv_before, the offense's (the defense's is its negative). |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If a season is before the first one served. |

**Example**

```python
from sportsdataverse.nba.nba_epv import nba_epv_plays
plays = nba_epv_plays(2026)
plays.filter(game_id="0022500101").sort("epv_added", descending=True).head(5)
```

### nba_epv_team_games {#nba_epv_team_games}

`nba_epv_team_games(seasons: 'int | list[int]', *, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Per team and game: EPV added on offense and allowed on defense.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `seasons` | `int \| list[int]` |  | A season or list of seasons, named by the year it ends (`2026` is 2025-26), from the booster's first training season (2022) on. |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars. |

**Returns**

`epv_team_games` of the seasons' plays (preseason excluded): one row per `(season, game_id, team_id)` with `opp_team_id`, `off_epv`, `def_epv`, `net_epv`, `poss`, `opp_poss`, `off_epv_per_poss` and `def_epv_per_poss`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, named by the year it ends (the WNBA season is its calendar year). |
| `game_id` | String | stats.nba.com game id (e.g. 0022500101). |
| `team_id` | Int64 | stats.nba.com team id. |
| `opp_team_id` | Int64 | The opponent's team id. |
| `off_epv` | Float64 | The team's EPV added with the ball over the game. |
| `poss` | Int64 | The team's possessions with at least one event. |
| `def_epv` | Float64 | The opponent's EPV added with the ball over the game. |
| `opp_poss` | Int64 | The opponent's possessions with at least one event. |
| `net_epv` | Float64 | off_epv - def_epv. |
| `off_epv_per_poss` | Float64 | off_epv per possession. |
| `def_epv_per_poss` | Float64 | def_epv per possession. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If a season is before the first one served. |

**Example**

```python
import polars as pl
from sportsdataverse.nba.nba_epv import nba_epv_team_games
teams = nba_epv_team_games(2026)
teams.group_by("team_id").agg(pl.col("off_epv_per_poss").mean()).sort("off_epv_per_poss")
```

### nba_foul_drawing {#nba_foul_drawing}

`nba_foul_drawing(season: 'str', *, league_id: 'str' = '00', base: 'Optional[pl.DataFrame]' = None, advanced: 'Optional[pl.DataFrame]' = None, player_mix: 'Optional[pl.DataFrame]' = None, return_as_pandas: 'bool' = False) -> 'Union[pl.DataFrame, pd.DataFrame]'`

Expected FTA + residual foul-drawing skill from Synergy play-type mix.

`lg_ft_rate_t` = poss-weighted league mean of `ft_freq` for play type
`t` (`Σ_players(ft_freq_t·poss_t) / Σ_players(poss_t)`).
`expected_fta = scale · Σ_t poss_t · lg_ft_rate_t`;
`foul_draw_skill = 100·(fta − expected_fta)/poss`.

`ft_freq` (Synergy's `ft_poss_pct`) counts FT-drawing *trips*, not
individual free-throw attempts (a shooting foul is typically a 2-shot
trip) -- `scale = Σ actual fta / Σ raw trip-based estimate` is derived
from the fetched season itself (never hard-coded) so the trip-to-attempt
conversion self-normalizes and `Σ expected_fta ≡ Σ fta` holds exactly.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `season` | `str` |  | Season string, e.g. `"2023-24"`. |
| `league_id` | `str` | `'00'` | `"00"` NBA (default), `"10"` WNBA, `"20"` G-League. |
| `base` | `Optional[DataFrame]` | `None` | Injected `nba_stats_leaguedashplayerstats` (`Base` measure) frame: `player_id`, `fta`, `poss` (bypasses the live fetch). |
| `advanced` | `Optional[DataFrame]` | `None` | Injected `Advanced`-measure frame with `player_id`, `pfd` (personal fouls drawn); optional -- `pfd` is `null` when omitted (`fta` is the always-present proxy). |
| `player_mix` | `Optional[DataFrame]` | `None` | Injected Synergy player-level offensive mix: `player_id`, `play_type`, `poss`, `ft_freq`. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per player: `player_id` (Int64), `poss`/`fta`/ `expected_fta`/`foul_draw_skill` (Float64), `pfd` (Float64, null when *advanced* has no data for that player or is omitted). Zero-row frame with this schema when the inputs are empty (sparse-coverage leagues never raise).

No returns table is published for this function: no capture: it reads stats.nba.com, which answers HTTP 403 to the datacenter IP the docs are built on; the function works from a residential IP.

**Example**

```python
from sportsdataverse.nba import nba_foul_drawing
f = nba_foul_drawing("2023-24")
print(f.sort("foul_draw_skill", descending=True).head(10))

# Injected offline (oracle / test) path

f = nba_foul_drawing("2023-24", base=base_df, player_mix=mix_df)

# Pipeline next step

f.filter(pl.col("poss") >= 200).sort("foul_draw_skill", descending=True)
```

### nba_game_flow {#nba_game_flow}

`nba_game_flow(seasons: 'int | list[int]', *, league_id: 'str' = '00', season_type: 'str' = 'regular-season', return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Game flow per team and game: runs, droughts, kills, lead changes, time leading and game control.

The definitions are in `sportsdataverse._common.game_flow`. Over the 1,315 games of the
2025-26 NBA season (every season type), `lead_changes` equals the official cdn.nba.com box
score's in every game and `times_tied` and `largest_lead` in all but one; over the 310 games
of the 2025 WNBA season all three equal cdn.wnba.com's in every game.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `seasons` | `int \| list[int]` |  | A season or list of seasons, named by the year it ends (`2026` is 2025-26). The WNBA season is its calendar year. |
| `league_id` | `str` | `'00'` | `"00"` NBA or `"10"` WNBA. |
| `season_type` | `str` | `'regular-season'` | `"regular-season"` (default), `"preseason"`, `"playoffs"` or `"play-in"`, matched to the schedule's `season_type`. |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars. |

**Returns**

One row per `(season, game_id, team_id)`: `opp_team_id`, `is_home`, `pts` / `opp_pts` and `won`; `game_seconds`; `lead_sec` / `trail_sec` / `tied_sec` and `lead_pct`; `lead_changes` and `times_tied` (game totals); `largest_lead`, `largest_deficit` and `comeback`; `max_run`, `runs_10` and `opp_runs_10` (unanswered-point runs); `longest_drought_sec`; `avg_margin` and `avg_wp` (game control); `def_poss`, `stops`, `kills` and `double_kills`. Ids are the stats.nba.com ids (Int64; `game_id` a String). Empty input returns that schema with zero rows.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, named by the year it ends (the WNBA season is its calendar year). |
| `game_id` | String | stats.nba.com game id (e.g. 0022500101). |
| `team_id` | Int64 | stats.nba.com team id. |
| `opp_team_id` | Int64 | The opponent's team id. |
| `is_home` | Boolean | True for the home side. |
| `pts` | Int64 | The team's final points: its running score after the last play. |
| `opp_pts` | Int64 | The opponent's final points. |
| `won` | Boolean | True when pts > opp_pts. |
| `game_seconds` | Float64 | Game length in seconds: regulation plus the overtimes played. |
| `lead_sec` | Float64 | Game-clock seconds with the team ahead; the score after a play holds until the next play. |
| `trail_sec` | Float64 | Game-clock seconds with the team behind. |
| `tied_sec` | Float64 | Game-clock seconds with the score level, the clock before the first play included. |
| `lead_pct` | Float64 | lead_sec / game_seconds. |
| `lead_changes` | Int64 | How often the leader flipped (a tie is not a lead, and the first lead is not a change); the same on both rows of a game. |
| `times_tied` | Int64 | How often the score became level, the 0-0 start not counted; the same on both rows of a game. |
| `largest_lead` | Int64 | The team's biggest lead in points (0 if never ahead). |
| `largest_deficit` | Int64 | The team's biggest deficit in points (0 if never behind). |
| `comeback` | Int64 | largest_deficit for a game the team won, else 0. |
| `max_run` | Int64 | The most points the team scored in a row with the opponent scoring none (an n-0 run); a score correction comes off the run of the side it lowers. 0 if the team never scored. |
| `runs_10` | Int64 | The team's runs of 10 or more unanswered points. |
| `opp_runs_10` | Int64 | The opponent's runs of 10 or more unanswered points (a non-D1 opponent's included). |
| `longest_drought_sec` | Float64 | The longest stretch of game clock between two of the team's scores, counted from the tip to its first score and from its last score to the end. |
| `avg_margin` | Float64 | Game control: the team's score margin averaged over the game clock. |
| `avg_wp` | Float64 | Game control: the team's in-game win probability averaged over the game clock (the league's in-game model with a home-court-only prior, 0.5 at a neutral site). |
| `def_poss` | Int64 | The team's defensive possessions (every row of the possessions release); null for a game with no published possessions. |
| `stops` | Int64 | Defensive possessions on which the opponent scored no points. |
| `kills` | Int64 | Kills: each run of n straight stops adds n // 3 (a kill is three straight stops; a run of stops goes on across period breaks). |
| `double_kills` | Int64 | Double kills: each run of n straight stops adds n // 6 (six straight stops are two kills and one double kill). |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `league_id` is not `"00"` or `"10"`, or `season_type` is not one of the four above. |

**Example**

```python
from sportsdataverse.nba.nba_game_flow import nba_game_flow
flow = nba_game_flow(2026)
flow.sort("comeback", descending=True).head()
```

### nba_game_lineups_used {#nba_game_lineups_used}

`nba_game_lineups_used(seasons: 'int | list[int]', *, league_id: 'str' = '00', return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

The lineups used: per five-man unit and game, minutes, possessions, +/- and ratings.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `seasons` | `int \| list[int]` |  | A season or list of seasons, named by the year it ends (`2026` is 2025-26). The WNBA season is its calendar year. |
| `league_id` | `str` | `'00'` | `"00"` NBA or `"10"` WNBA. |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars. |

**Returns**

One row per `(season, game_id, team_id, lineup_id)`: `lineup_id` (the five player ids sorted and joined with `-`), `player_1..5`, and the same totals and ratings as `nba_game_player_impact`, sorted by minutes within each team and game. Empty input returns that schema with zero rows.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, named by the year it ends (the WNBA season is its calendar year). |
| `game_id` | String | stats.nba.com game id (e.g. 0022500101). |
| `team_id` | Int64 | stats.nba.com team id. |
| `opp_team_id` | Int64 | The opponent's team id. |
| `lineup_id` | String | The five player ids of the unit, sorted and joined with '-'. |
| `player_1` | Int64 | Player 1 of the unit, in lineup_id order. |
| `player_2` | Int64 | Player 2 of the unit, in lineup_id order. |
| `player_3` | Int64 | Player 3 of the unit, in lineup_id order. |
| `player_4` | Int64 | Player 4 of the unit, in lineup_id order. |
| `player_5` | Int64 | Player 5 of the unit, in lineup_id order. |
| `minutes` | Float64 | Game-clock minutes on the floor (seconds / 60). |
| `seconds` | Float64 | Game-clock seconds on the floor: the clock that ran into each action, credited to the lineup at that action. |
| `poss` | Int64 | Offensive possessions on the floor (a possession counts for the five on the floor when it starts). |
| `opp_poss` | Int64 | Defensive possessions on the floor. |
| `pts` | Int64 | The team's points while on the floor, each scoring action credited to the lineup at that action (a free throw to the lineup at the last foul, the official scorer's rule). |
| `opp_pts` | Int64 | The opponent's points while on the floor, credited as pts is. |
| `plus_minus` | Int64 | On-court +/-: pts - opp_pts. |
| `off_rtg` | Float64 | On-court offensive rating: pts per 100 poss; null with no offensive possessions. |
| `def_rtg` | Float64 | On-court defensive rating: opp_pts per 100 opp_poss; null with no defensive possessions. |
| `net_rtg` | Float64 | On-court net rating: off_rtg - def_rtg; null when either is null. |
| `off_rtg_n` | Int64 | Sample size of off_rtg: poss. |
| `def_rtg_n` | Int64 | Sample size of def_rtg: opp_poss. |
| `net_rtg_n` | Int64 | Sample size of net_rtg: poss + opp_poss. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `league_id` is not `"00"` or `"10"`. |

**Example**

```python
from sportsdataverse.nba.nba_game_impact import nba_game_lineups_used
units = nba_game_lineups_used(2026)
units.filter(game_id="0022500101").group_by("team_id").head(5)
```

### nba_game_on_off {#nba_game_on_off}

`nba_game_on_off(seasons: 'int | list[int]', *, league_id: 'str' = '00', return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

In-game on/off: per player and game, the team with him on the floor and the rest of its game.

The definitions are in `sportsdataverse._common.game_stints`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `seasons` | `int \| list[int]` |  | A season or list of seasons, named by the year it ends (`2026` is 2025-26). The WNBA season is its calendar year. |
| `league_id` | `str` | `'00'` | `"00"` NBA or `"10"` WNBA. |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars. |

**Returns**

One row per `(season, game_id, team_id, player_id)`: `opp_team_id`, for each side (`_on`, `_off`) `minutes`, `poss`, `opp_poss`, `pts`, `opp_pts`, `plus_minus`, `off_rtg`, `def_rtg` and `net_rtg`; `<rating>_diff` (on minus off) and every rating's `_n`. Empty input returns that schema with zero rows.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, named by the year it ends (the WNBA season is its calendar year). |
| `game_id` | String | stats.nba.com game id (e.g. 0022500101). |
| `team_id` | Int64 | stats.nba.com team id. |
| `opp_team_id` | Int64 | The opponent's team id. |
| `player_id` | Int64 | stats.nba.com player (person) id. |
| `minutes_on` | Float64 | Game-clock minutes of the team's game with the player on the floor. |
| `poss_on` | Int64 | The team's offensive possessions with the player on the floor (a possession belongs to the five on the floor when it starts). |
| `opp_poss_on` | Int64 | The team's defensive possessions with the player on the floor. |
| `pts_on` | Int64 | The team's points with the player on the floor, each scoring action credited to the lineup at that action (a free throw to the lineup at the last foul). |
| `opp_pts_on` | Int64 | The opponent's points with the player on the floor, credited as pts_on is. |
| `plus_minus_on` | Int64 | pts_on - opp_pts_on. |
| `off_rtg_on` | Float64 | Offensive rating with the player on the floor: pts_on per 100 poss_on; null with no possessions. |
| `def_rtg_on` | Float64 | Defensive rating with the player on the floor: opp_pts_on per 100 opp_poss_on; null with no possessions. |
| `net_rtg_on` | Float64 | Net rating with the player on the floor: off_rtg_on - def_rtg_on; null when either is null. |
| `minutes_off` | Float64 | Game-clock minutes of the team's game with the player off the floor (the rest of the team's game). |
| `poss_off` | Int64 | The team's offensive possessions with the player off the floor (the rest of the team's game) (a possession belongs to the five on the floor when it starts). |
| `opp_poss_off` | Int64 | The team's defensive possessions with the player off the floor (the rest of the team's game). |
| `pts_off` | Int64 | The team's points with the player off the floor (the rest of the team's game), each scoring action credited to the lineup at that action (a free throw to the lineup at the last foul). |
| `opp_pts_off` | Int64 | The opponent's points with the player off the floor (the rest of the team's game), credited as pts_off is. |
| `plus_minus_off` | Int64 | pts_off - opp_pts_off. |
| `off_rtg_off` | Float64 | Offensive rating with the player off the floor (the rest of the team's game): pts_off per 100 poss_off; null with no possessions. |
| `def_rtg_off` | Float64 | Defensive rating with the player off the floor (the rest of the team's game): opp_pts_off per 100 opp_poss_off; null with no possessions. |
| `net_rtg_off` | Float64 | Net rating with the player off the floor (the rest of the team's game): off_rtg_off - def_rtg_off; null when either is null. |
| `off_rtg_diff` | Float64 | On-off offensive rating: off_rtg_on - off_rtg_off; null when either is null. |
| `def_rtg_diff` | Float64 | On-off defensive rating: def_rtg_on - def_rtg_off; null when either is null. |
| `net_rtg_diff` | Float64 | On-off net rating: net_rtg_on - net_rtg_off; null when either is null. |
| `off_rtg_on_n` | Int64 | Sample size of off_rtg_on: poss_on. |
| `def_rtg_on_n` | Int64 | Sample size of def_rtg_on: opp_poss_on. |
| `net_rtg_on_n` | Int64 | Sample size of net_rtg_on: poss_on + opp_poss_on. |
| `off_rtg_off_n` | Int64 | Sample size of off_rtg_off: poss_off. |
| `def_rtg_off_n` | Int64 | Sample size of def_rtg_off: opp_poss_off. |
| `net_rtg_off_n` | Int64 | Sample size of net_rtg_off: poss_off + opp_poss_off. |
| `off_rtg_diff_n` | Int64 | Sample size of off_rtg_diff: the smaller of off_rtg_on_n and off_rtg_off_n. |
| `def_rtg_diff_n` | Int64 | Sample size of def_rtg_diff: the smaller of def_rtg_on_n and def_rtg_off_n. |
| `net_rtg_diff_n` | Int64 | Sample size of net_rtg_diff: the smaller of net_rtg_on_n and net_rtg_off_n. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `league_id` is not `"00"` or `"10"`. |

**Example**

```python
from sportsdataverse.nba.nba_game_stints import nba_game_on_off
nba_game_on_off(2026).filter(game_id="0022500101")
```

### nba_game_player_box_splits {#nba_game_player_box_splits}

`nba_game_player_box_splits(seasons: 'int | list[int]', *, league_id: 'str' = '00', return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Player box by game, period and garbage time: minutes and counts from the play-by-play.

The definitions are in `sportsdataverse._common.game_stints`
(`~sportsdataverse._common.game_stints.game_player_box_splits`).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `seasons` | `int \| list[int]` |  | A season or list of seasons, named by the year it ends (`2026` is 2025-26). The WNBA season is its calendar year. |
| `league_id` | `str` | `'00'` | `"00"` NBA or `"10"` WNBA. |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars. |

**Returns**

Per `(season, game_id, team_id, player_id)`: the `family="all"` row (the game), one `family="period"` row per period played (`split` `p1` .. `p4`, `p5` on for the overtimes; `period`; `on_floor_at_end`) and the two `family="garbage"` rows (`garbage_time`, `not_garbage_time`: the box with garbage time out is the latter). Each has `seconds` / `minutes` on the floor and `points`, `fgm` / `fga`, `fg3m` / `fg3a`, `ftm` / `fta`, `oreb` / `dreb` / `reb`, `ast`, `stl`, `blk`, `tov` and `pf`. Empty input returns that schema with zero rows.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, named by the year it ends (the WNBA season is its calendar year). |
| `game_id` | String | stats.nba.com game id (e.g. 0022500101). |
| `team_id` | Int64 | stats.nba.com team id. |
| `player_id` | Int64 | stats.nba.com player (person) id. |
| `family` | String | Split family: all (the game), period (one row per period they played) or garbage (garbage time in and out). |
| `split` | String | The split: all; p1, p2, ... for a period (periods past regulation are the overtimes); garbage_time or not_garbage_time (their box with garbage time removed). |
| `period` | Int64 | The period of a period row; null on the other families. |
| `seconds` | Float64 | Game-clock seconds they were on the floor in the split (an action's clock goes to the lineup at it). |
| `minutes` | Float64 | Game-clock minutes on the floor in the split (seconds / 60). |
| `points` | Int64 | Points the player scored: 2 or 3 per made field goal and 1 per made free throw. |
| `fgm` | Int64 | Field goals made. |
| `fga` | Int64 | Field goals attempted. |
| `fg3m` | Int64 | Three-pointers made. |
| `fg3a` | Int64 | Three-pointers attempted. |
| `ftm` | Int64 | Free throws made. |
| `fta` | Int64 | Free throws attempted. |
| `oreb` | Int64 | Offensive rebounds (a team rebound is no player's). |
| `dreb` | Int64 | Defensive rebounds (a team rebound is no player's). |
| `reb` | Int64 | Total rebounds: oreb + dreb. |
| `ast` | Int64 | Assists: made field goals the play-by-play credits them as the passer on. |
| `stl` | Int64 | Steals they are credited with. |
| `blk` | Int64 | Shots they blocked. |
| `tov` | Int64 | Turnovers (a team turnover is no player's). |
| `pf` | Int64 | Personal fouls (technicals are not counted). |
| `on_floor_at_end` | Boolean | On a period row, whether they were in their side's lineup at the period's last action; null on the other families. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `league_id` is not `"00"` or `"10"`. |

**Example**

```python
from sportsdataverse.nba.nba_game_stints import nba_game_player_box_splits
splits = nba_game_player_box_splits(2026)
splits.filter(family="garbage", split="not_garbage_time").head()
```

### nba_game_player_impact {#nba_game_player_impact}

`nba_game_player_impact(seasons: 'int | list[int]', *, league_id: 'str' = '00', return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

The game impact box: per player and game, minutes, on-court possessions, +/- and ratings.

The on-court +/- is the official box score's: on the 2025-26 NBA season it equals
stats.nba.com's `plus_minus_points` on 91% of player-games, the rest being on-court lineup
errors in the source. The definitions are in `sportsdataverse._common.game_impact`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `seasons` | `int \| list[int]` |  | A season or list of seasons, named by the year it ends (`2026` is 2025-26). The WNBA season is its calendar year. |
| `league_id` | `str` | `'00'` | `"00"` NBA or `"10"` WNBA. |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars. |

**Returns**

One row per `(season, game_id, team_id, player_id)`: `opp_team_id`, `minutes` and `seconds` on the floor, `poss` / `opp_poss` (offensive / defensive possessions on the floor), `pts` / `opp_pts` (points scored / allowed while on), `plus_minus`, `off_rtg` / `def_rtg` / `net_rtg` (per 100 possessions) and their `_n` sample sizes. Ids are the stats.nba.com ids (Int64; `game_id` a String). Every game of every season type is included. Empty input returns that schema with zero rows.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, named by the year it ends (the WNBA season is its calendar year). |
| `game_id` | String | stats.nba.com game id (e.g. 0022500101). |
| `team_id` | Int64 | stats.nba.com team id. |
| `opp_team_id` | Int64 | The opponent's team id. |
| `player_id` | Int64 | stats.nba.com player (person) id. |
| `minutes` | Float64 | Game-clock minutes on the floor (seconds / 60). |
| `seconds` | Float64 | Game-clock seconds on the floor: the clock that ran into each action, credited to the lineup at that action. |
| `poss` | Int64 | Offensive possessions on the floor (a possession counts for the five on the floor when it starts). |
| `opp_poss` | Int64 | Defensive possessions on the floor. |
| `pts` | Int64 | The team's points while on the floor, each scoring action credited to the lineup at that action (a free throw to the lineup at the last foul, the official scorer's rule). |
| `opp_pts` | Int64 | The opponent's points while on the floor, credited as pts is. |
| `plus_minus` | Int64 | On-court +/-: pts - opp_pts. |
| `off_rtg` | Float64 | On-court offensive rating: pts per 100 poss; null with no offensive possessions. |
| `def_rtg` | Float64 | On-court defensive rating: opp_pts per 100 opp_poss; null with no defensive possessions. |
| `net_rtg` | Float64 | On-court net rating: off_rtg - def_rtg; null when either is null. |
| `off_rtg_n` | Int64 | Sample size of off_rtg: poss. |
| `def_rtg_n` | Int64 | Sample size of def_rtg: opp_poss. |
| `net_rtg_n` | Int64 | Sample size of net_rtg: poss + opp_poss. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `league_id` is not `"00"` or `"10"`. |

**Example**

```python
from sportsdataverse.nba.nba_game_impact import nba_game_player_impact
box = nba_game_player_impact(2026)
box.filter(game_id="0022500101")
```

### nba_game_stints {#nba_game_stints}

`nba_game_stints(seasons: 'int | list[int]', *, league_id: 'str' = '00', return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Game stints: per player and game, every stretch on the floor with its clock, points and possessions.

The definitions are in `sportsdataverse._common.game_stints`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `seasons` | `int \| list[int]` |  | A season or list of seasons, named by the year it ends (`2026` is 2025-26). The WNBA season is its calendar year. |
| `league_id` | `str` | `'00'` | `"00"` NBA or `"10"` WNBA. |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars. |

**Returns**

One row per `(season, game_id, team_id, player_id, stint_number)`: `opp_team_id`, `stint_number` (1 = his first in the game), `period`, `clock_in` / `clock_out` (the period clock, seconds left, when the stint began and ended), `seconds` / `minutes` on the floor, `poss` / `opp_poss` (offensive / defensive possessions started), `pts` / `opp_pts` (team points scored / allowed), `plus_minus` and the player's own box in the stint (`nba_box_events`): `points`, `fgm` / `fga`, `fg3m` / `fg3a`, `ftm` / `fta`, `oreb` / `dreb` / `reb`, `ast`, `stl`, `blk`, `tov` and `pf`. Ids are the stats.nba.com ids (Int64; `game_id` a String). Empty input returns that schema with zero rows.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, named by the year it ends (the WNBA season is its calendar year). |
| `game_id` | String | stats.nba.com game id (e.g. 0022500101). |
| `team_id` | Int64 | stats.nba.com team id. |
| `opp_team_id` | Int64 | The opponent's team id. |
| `player_id` | Int64 | stats.nba.com player (person) id. |
| `stint_number` | Int64 | The stint's place among the player's stints in the game, from 1 in game order. A stint is a run of consecutive actions of one period with them on the floor. |
| `period` | Int64 | Period of the stint (a stint never spans a period end). |
| `clock_in` | Float64 | Period clock (seconds left) when the stint began: the clock at the action before their first. |
| `clock_out` | Float64 | Period clock (seconds left) when the stint ended: the clock at their last action. |
| `seconds` | Float64 | Game-clock seconds of the stint: the clock that ran into each of its actions. |
| `minutes` | Float64 | Game-clock minutes of the stint (seconds / 60). |
| `poss` | Int64 | Offensive possessions that started during the stint (each counted on the lineup at the action that starts it). |
| `opp_poss` | Int64 | Defensive possessions that started during the stint, counted as poss is. |
| `pts` | Int64 | The team's points during the stint, each scoring action credited to the lineup at that action (a free throw to the lineup at the last foul). |
| `opp_pts` | Int64 | The opponent's points during the stint, credited as pts is. |
| `plus_minus` | Int64 | The stint's +/-: pts - opp_pts. |
| `points` | Int64 | Points the player scored: 2 or 3 per made field goal and 1 per made free throw, their own, on the stint's actions. |
| `fgm` | Int64 | Field goals made, their own, on the stint's actions. |
| `fga` | Int64 | Field goals attempted, their own, on the stint's actions. |
| `fg3m` | Int64 | Three-pointers made, their own, on the stint's actions. |
| `fg3a` | Int64 | Three-pointers attempted, their own, on the stint's actions. |
| `ftm` | Int64 | Free throws made, their own, on the stint's actions. |
| `fta` | Int64 | Free throws attempted, their own, on the stint's actions. |
| `oreb` | Int64 | Offensive rebounds (a team rebound is no player's), their own, on the stint's actions. |
| `dreb` | Int64 | Defensive rebounds (a team rebound is no player's), their own, on the stint's actions. |
| `reb` | Int64 | Total rebounds in the stint: oreb + dreb. |
| `ast` | Int64 | Assists: made field goals the play-by-play credits them as the passer on, their own, on the stint's actions. |
| `stl` | Int64 | Steals, their own, on the stint's actions. |
| `blk` | Int64 | Blocked shots, their own, on the stint's actions. |
| `tov` | Int64 | Turnovers (a team turnover is no player's), their own, on the stint's actions. |
| `pf` | Int64 | Personal fouls (technicals are not counted), their own, on the stint's actions. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `league_id` is not `"00"` or `"10"`. |

**Example**

```python
from sportsdataverse.nba.nba_game_stints import nba_game_stints
stints = nba_game_stints(2026)
stints.filter(game_id="0022500101")
```

### nba_game_story {#nba_game_story}

`nba_game_story(pbp: 'pl.DataFrame', team_box: 'pl.DataFrame', player_box: 'pl.DataFrame', *, league: 'str' = 'nba', regulation_periods: 'int | None' = None, return_as_pandas: 'bool' = False) -> 'dict[str, pl.DataFrame] | dict[str, pd.DataFrame]'`

How the winner won it, for one or many basketball games: edges in points, the moment, periods, runs, performers.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | Plays in the hoopR / wehoop pbp schema (`load_<lg>_pbp` or `game_page_frames(...)["pbp"]`), one or many games. With `wp_delta` (the game page's scored plays) it is used as given; without, each game is scored with `~sportsdataverse.nba.nba_game_page.score_win_prob` (a `neutral_site` column is honored; otherwise home court counts). Plays are read in the corrected play order, `order_index`, in a game where every row has a distinct one, else by `game_play_number`. |
| `team_box` | `DataFrame` |  | The games' team box rows (`load_<lg>_team_boxscore`); a game needs both rows for edges. |
| `player_box` | `DataFrame` |  | The games' player box rows (`load_<lg>_player_boxscore`). |
| `league` | `str` | `'nba'` | `"nba"`, `"wnba"`, `"mbb"` or `"wbb"`. |
| `regulation_periods` | `int \| None` | `None` | The games' regulation periods (2 or 4), e.g. `game_page_frames(...)["regulation_periods"]` for a live game; default the league's rule for each game's season (`~sportsdataverse.nba.nba_game_page.game_regulation_periods`). Unscored plays are scored on it too. |
| `return_as_pandas` | `bool` | `False` | Return pandas frames instead of polars. |

**Returns**

`{"summary", "edges", "moment", "periods", "runs", "performers"}`, the frames of `~sportsdataverse._common.game_story.GAME_STORY_SCHEMAS`. Edges are the four accounting parts (`shooting`, `turnovers`, `rebounding`, `free_throws`, which add up to the margin), the box's point splits and `second_chance_points` (counted from the plays), ranked by `points_worth`. Periods are quarters (`Q1`) or halves (`H1`), then `OT`, `OT2`. Rows of any frame without a `game_id` are dropped with a `UserWarning`.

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
| `edge` | String | Edge name. Accounting: shooting, turnovers, rebounding, free_throws (the four-factor parts priced at the game's own pooled rates, adding up to the margin exactly). Splits: three_pt_points, points_off_turnovers, fast_break_points, points_in_paint (box points), second_chance_points (counted from the plays: points after an offensive rebound on the same possession). |
| `kind` | String | accounting for edges that split the game between them (their points_worth add up to the margin, exactly or nearly; see the function's docstring), split for overlapping cuts. |
| `unit` | String | Always points: the scoring unit the edges are priced in. |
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
| `period_label` | String | Q1-Q4 for quarters or H1-H2 for halves, then OT, OT2, ... |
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
| `metric` | String | Always points: the box score points the performer is chosen by. |
| `value` | Float64 | The player's points (ties go to assists plus rebounds). |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `league` is not one of the four. |
| `polars.exceptions.ColumnNotFoundError` | If a frame lacks a column named above (`pbp`'s `id`, `game_play_number`, `period_number`, `clock_display_value`, `team_id`, `text`, `home_score`, `away_score`; the boxes' ids, counts and `team_home_away`). A `pbp` without `wp_delta` is scored by `~sportsdataverse.nba.nba_game_page.score_win_prob`, so it also needs that function's columns (`home_team_spread`, `game_spread_available`, `start_game_seconds_remaining`, the period clock, `home_team_id`). Plays without `type_text`, `shooting_play` or `scoring_play` do not raise: they only drop `second_chance_points`, as does a pbp that carries `wp_delta` but no period clock (`start_quarter_seconds_remaining`). |

**Example**

```python
import polars as pl
from sportsdataverse.nba import load_nba_pbp, load_nba_player_boxscore, load_nba_team_boxscore
from sportsdataverse.nba.nba_game_story import nba_game_story
gid = 401705718
pbp = load_nba_pbp([2025]).filter(pl.col("game_id") == gid)
tb = load_nba_team_boxscore([2025]).filter(pl.col("game_id") == gid)
pb = load_nba_player_boxscore([2025]).filter(pl.col("game_id") == gid)
story = nba_game_story(pbp, tb, pb)
story["edges"].head(3)

# A men's college game

from sportsdataverse.mbb import load_mbb_pbp, load_mbb_player_boxscore, load_mbb_team_boxscore
gid = 401830342
frames = [f([2026]).filter(pl.col("game_id") == gid) for f in (load_mbb_pbp, load_mbb_team_boxscore, load_mbb_player_boxscore)]
nba_game_story(*frames, league="mbb")["periods"]  # H1, H2 and the overtimes

# A live game, from the game page's frames

from sportsdataverse.nba.nba_game_page import game_page_frames
fr = game_page_frames(final, league="nba")  # final: espn_nba_pbp(game_id, return_parsed=False)
nba_game_story(fr["pbp"], fr["team_box"], fr["player_box"], regulation_periods=fr["regulation_periods"])
```

### nba_game_units {#nba_game_units}

`nba_game_units(seasons: 'int | list[int]', *, league_id: 'str' = '00', return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

In-game units: per 1- to 5-man set of teammates and game, minutes, ratings, four factors and shot zones.

The definitions are in `sportsdataverse._common.game_stints`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `seasons` | `int \| list[int]` |  | A season or list of seasons, named by the year it ends (`2026` is 2025-26). The WNBA season is its calendar year. |
| `league_id` | `str` | `'00'` | `"00"` NBA or `"10"` WNBA. |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars. |

**Returns**

One row per `(season, game_id, team_id, n_players, lineup_id)`: `opp_team_id`, `n_players` (1 to 5), `lineup_id` (the player ids sorted and joined with `-`), `player_1..5`, `minutes` / `seconds`, `poss` / `opp_poss`, `pts` / `opp_pts`, `plus_minus`, `off_rtg` / `def_rtg` / `net_rtg` (per 100 possessions), the four factors for (`efg_pct`, `tov_pct`, `orb_pct`, `ft_rate`) and against (`opp_*`), the shot zones for and against (`rim_rate`, `mid_rate`, `fg3_rate` shares of field-goal attempts, `rim_pct`, `mid_pct`, `fg3_pct` make rates, `opp_*`) as fractions, and every rate's `<m>_n`. Empty input returns that schema with zero rows.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, named by the year it ends (the WNBA season is its calendar year). |
| `game_id` | String | stats.nba.com game id (e.g. 0022500101). |
| `team_id` | Int64 | stats.nba.com team id. |
| `opp_team_id` | Int64 | The opponent's team id. |
| `n_players` | Int64 | Unit size: 1 to 5 players. |
| `lineup_id` | String | The unit's player ids, sorted and joined with '-'. |
| `player_1` | Int64 | Player 1 of the unit, in lineup_id order; null past n_players. |
| `player_2` | Int64 | Player 2 of the unit, in lineup_id order; null past n_players. |
| `player_3` | Int64 | Player 3 of the unit, in lineup_id order; null past n_players. |
| `player_4` | Int64 | Player 4 of the unit, in lineup_id order; null past n_players. |
| `player_5` | Int64 | Player 5 of the unit, in lineup_id order; null past n_players. |
| `minutes` | Float64 | Game-clock minutes the unit's players were all on the floor together (seconds / 60). |
| `seconds` | Float64 | Game-clock seconds the unit's players were all on the floor together. |
| `poss` | Int64 | Offensive possessions with the unit on the floor (a possession counts for the five on the floor when it starts). |
| `opp_poss` | Int64 | Defensive possessions with the unit on the floor, counted as poss is. |
| `pts` | Int64 | The team's points with the unit on the floor, each scoring action credited to the lineup at that action (a free throw to the lineup at the last foul). |
| `opp_pts` | Int64 | The opponent's points with the unit on the floor, credited as pts is. |
| `plus_minus` | Int64 | The unit's +/- in the game: pts - opp_pts. |
| `off_rtg` | Float64 | Offensive rating: pts per 100 poss. Null with a zero denominator. |
| `def_rtg` | Float64 | Defensive rating: opp_pts per 100 opp_poss. Null with a zero denominator. |
| `net_rtg` | Float64 | Net rating: off_rtg - def_rtg; null when either is null. |
| `efg_pct` | Float64 | Effective field-goal percentage, (FGM + 0.5 * 3PM) / FGA, as a fraction. Null with a zero denominator. |
| `tov_pct` | Float64 | Turnovers per offensive possession, as a fraction. Null with a zero denominator. |
| `orb_pct` | Float64 | Offensive-rebound rate: own offensive rebounds over own offensive rebounds plus the opponent's defensive rebounds. Null with a zero denominator. |
| `ft_rate` | Float64 | Free-throw rate: FTA / FGA. Null with a zero denominator. |
| `opp_efg_pct` | Float64 | The opponent's effective field-goal percentage with the unit on the floor. Null with a zero denominator. |
| `opp_tov_pct` | Float64 | The opponent's turnovers per defensive possession, as a fraction. Null with a zero denominator. |
| `opp_orb_pct` | Float64 | The opponent's offensive-rebound rate with the unit on the floor. Null with a zero denominator. |
| `opp_ft_rate` | Float64 | The opponent's free-throw rate: FTA / FGA. Null with a zero denominator. |
| `rim_rate` | Float64 | Share of the unit's field-goal attempts at the rim (a two under 4 feet). Null with a zero denominator. |
| `mid_rate` | Float64 | Share of the unit's field-goal attempts that are other twos (mid-range). Null with a zero denominator. |
| `fg3_rate` | Float64 | Share of the unit's field-goal attempts that are threes. Null with a zero denominator. |
| `rim_pct` | Float64 | Field-goal percentage at the rim, as a fraction. Null with a zero denominator. |
| `mid_pct` | Float64 | Mid-range field-goal percentage, as a fraction. Null with a zero denominator. |
| `fg3_pct` | Float64 | Three-point percentage, as a fraction. Null with a zero denominator. |
| `opp_rim_rate` | Float64 | Share of the opponent's field-goal attempts at the rim with the unit on the floor. Null with a zero denominator. |
| `opp_mid_rate` | Float64 | Share of the opponent's field-goal attempts that are mid-range twos. Null with a zero denominator. |
| `opp_fg3_rate` | Float64 | Share of the opponent's field-goal attempts that are threes. Null with a zero denominator. |
| `opp_rim_pct` | Float64 | The opponent's field-goal percentage at the rim. Null with a zero denominator. |
| `opp_mid_pct` | Float64 | The opponent's mid-range field-goal percentage with the unit on the floor. Null with a zero denominator. |
| `opp_fg3_pct` | Float64 | The opponent's three-point percentage with the unit on the floor. Null with a zero denominator. |
| `off_rtg_n` | Int64 | Sample size of off_rtg: poss. |
| `def_rtg_n` | Int64 | Sample size of def_rtg: opp_poss. |
| `net_rtg_n` | Int64 | Sample size of net_rtg: poss + opp_poss. |
| `efg_pct_n` | Int64 | Sample size of efg_pct: the unit's field-goal attempts. |
| `tov_pct_n` | Int64 | Sample size of tov_pct: poss. |
| `orb_pct_n` | Int64 | Sample size of orb_pct: the unit's offensive-rebound chances. |
| `ft_rate_n` | Int64 | Sample size of ft_rate: the unit's field-goal attempts. |
| `opp_efg_pct_n` | Int64 | Sample size of opp_efg_pct: the opponent's field-goal attempts. |
| `opp_tov_pct_n` | Int64 | Sample size of opp_tov_pct: opp_poss. |
| `opp_orb_pct_n` | Int64 | Sample size of opp_orb_pct: the opponent's offensive-rebound chances. |
| `opp_ft_rate_n` | Int64 | Sample size of opp_ft_rate: the opponent's field-goal attempts. |
| `rim_rate_n` | Int64 | Sample size of rim_rate: the unit's field-goal attempts. |
| `mid_rate_n` | Int64 | Sample size of mid_rate: the unit's field-goal attempts. |
| `fg3_rate_n` | Int64 | Sample size of fg3_rate: the unit's field-goal attempts. |
| `rim_pct_n` | Int64 | Sample size of rim_pct: the unit's rim attempts. |
| `mid_pct_n` | Int64 | Sample size of mid_pct: the unit's mid-range attempts. |
| `fg3_pct_n` | Int64 | Sample size of fg3_pct: the unit's three-point attempts. |
| `opp_rim_rate_n` | Int64 | Sample size of opp_rim_rate: the opponent's field-goal attempts. |
| `opp_mid_rate_n` | Int64 | Sample size of opp_mid_rate: the opponent's field-goal attempts. |
| `opp_fg3_rate_n` | Int64 | Sample size of opp_fg3_rate: the opponent's field-goal attempts. |
| `opp_rim_pct_n` | Int64 | Sample size of opp_rim_pct: the opponent's rim attempts. |
| `opp_mid_pct_n` | Int64 | Sample size of opp_mid_pct: the opponent's mid-range attempts. |
| `opp_fg3_pct_n` | Int64 | Sample size of opp_fg3_pct: the opponent's three-point attempts. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `league_id` is not `"00"` or `"10"`, or the possessions carry a null shot, free-throw, rebound or turnover count. |

**Example**

```python
from sportsdataverse.nba.nba_game_stints import nba_game_units
units = nba_game_units(2026)
units.filter(game_id="0022500101", n_players=2).head()
```

### nba_impact_rows {#nba_impact_rows}

`nba_impact_rows(pbp: 'pl.DataFrame', game_lineups: 'pl.DataFrame', possessions: 'pl.DataFrame', schedule: 'pl.DataFrame', *, league_id: 'str' = '00') -> 'pl.DataFrame'`

Map the stats.nba.com releases onto the game-impact row frame.

One row per play-by-play action (its clock and points, on the lineup at that action; a free
throw on the lineup at its own foul (the latest, or the one logged after it at the same clock reading; not an earlier period's once clock has run)) and one per possession (its lineup and which side had
the ball). Games not in `schedule` are dropped, and so are the possessions of a game with
no play-by-play actions and those whose offense is neither team. A period the feed only starts or
ends, and a row filed under period 0, is left out: nobody played it.

The rows are checked with `nba_lineup_totals_check`; a team-game whose five-man units
do not add up to its final score, possessions and game length is named in a
`~sportsdataverse.errors.LineupTotalsWarning` (a warning, not an error, so that one
bad game does not stop a season build).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | `load_nba_stats_pbp` / `load_wnba_stats_pbp` rows (`game_id`, `order_index`, `action_number`, `period`, `seconds_remaining`, `event_type`, `team_id`, `shot_value`, `score_home`, `score_away`, `is_free_throw`, `is_foul`, `season`). |
| `game_lineups` | `DataFrame` |  | `load_nba_stats_game_lineups` / `load_wnba_stats_game_lineups` rows. |
| `possessions` | `DataFrame` |  | `load_nba_stats_possessions` / `load_wnba_stats_possessions` rows. |
| `schedule` | `DataFrame` |  | `load_nba_stats_schedules` / `load_wnba_stats_schedules` rows (`game_id`, `home_team_id`, `away_team_id`, and `home_pts` / `away_pts` when present, for the check), every season type. |
| `league_id` | `str` | `'00'` | `"00"` NBA (12-minute quarters) or `"10"` WNBA (10-minute quarters). |

**Returns**

Rows in `sportsdataverse._common.game_impact.impact_row_schema` with Int64 player ids.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season of the action or possession. |
| `game_id` | String | stats.nba.com game id. |
| `home_team_id` | Int64 | stats.nba.com team id of the home team, from the schedule. |
| `away_team_id` | Int64 | stats.nba.com team id of the away team, from the schedule. |
| `home_1` | Int64 | Home player 1 on the floor (on a free throw, the player on the floor at the last foul). |
| `home_2` | Int64 | Home player 2 on the floor (on a free throw, the player on the floor at the last foul). |
| `home_3` | Int64 | Home player 3 on the floor (on a free throw, the player on the floor at the last foul). |
| `home_4` | Int64 | Home player 4 on the floor (on a free throw, the player on the floor at the last foul). |
| `home_5` | Int64 | Home player 5 on the floor (on a free throw, the player on the floor at the last foul). |
| `away_1` | Int64 | Away player 1 on the floor (on a free throw, the player on the floor at the last foul). |
| `away_2` | Int64 | Away player 2 on the floor (on a free throw, the player on the floor at the last foul). |
| `away_3` | Int64 | Away player 3 on the floor (on a free throw, the player on the floor at the last foul). |
| `away_4` | Int64 | Away player 4 on the floor (on a free throw, the player on the floor at the last foul). |
| `away_5` | Int64 | Away player 5 on the floor (on a free throw, the player on the floor at the last foul). |
| `seconds` | Float64 | Game clock that ran into this action (0 on a possession row). |
| `home_pts` | Int64 | Points the home team scored on this action (0 on a possession row). |
| `away_pts` | Int64 | Points the away team scored on this action (0 on a possession row). |
| `home_poss` | Int64 | 1 on a possession row where the home team has the ball, else 0. |
| `away_poss` | Int64 | 1 on a possession row where the away team has the ball, else 0. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `league_id` is not `"00"` or `"10"`. |

**Example**

```python
from sportsdataverse.nba import nba_loaders as L
from sportsdataverse.nba.nba_game_impact import nba_impact_rows
rows = nba_impact_rows(L.load_nba_stats_pbp(2025), L.load_nba_stats_game_lineups(2025),
                       L.load_nba_stats_possessions(2025), L.load_nba_stats_schedules(2025))
```

### nba_l2m {#nba_l2m}

`nba_l2m(game_id: 'str | int', *, raw: 'bool' = False, return_as_pandas: 'bool' = False, proxy: 'dict | None' = None) -> 'dict[str, Any]'`

Fetch and parse an NBA Last Two Minute report from official.nba.com.

Retrieves the L2M report for a given game and returns parsed tables of calls,
game metadata, and error statistics. The game_id is zero-padded to 10 digits
(e.g., 42500405 becomes "0042500405"). A report is published for any game that
is within 3 points (5 points before the 2017-18 season) at any point during the
last two minutes of the fourth quarter or overtime -- not only playoff games.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `game_id` | `str \| int` |  | NBA game ID (can be int or str). Automatically zero-padded to 10 digits. |
| `raw` | `bool` | `False` | If True, return the raw JSON payload (dict) instead of parsed DataFrames. |
| `return_as_pandas` | `bool` | `False` | If True, return pandas DataFrames instead of polars. |
| `proxy` | `dict \| None` | `None` | Optional proxy dict passed through to the HTTP layer. |

**Returns**

If `raw=True`, the raw JSON dict. Otherwise, a dict with keys `"calls"`, `"game"`, `"stats"` mapping to DataFrames as documented in `parse_nba_l2m`.

| col_name | type | description |
|---|---|---|
| `calls.game_id` | String | 10-digit NBA game id (zero-padded), the join key back to the L2M game and stats tables. |
| `calls.period` | Int64 | Period number extracted from period_name's digits: 4 for the fourth quarter, 5+ for overtime periods (Q5 = OT1 through Q8 = OT4). |
| `calls.period_name` | String | Raw NBA.com period label for the graded play, e.g. Q4 for the fourth quarter or Q5 for the first overtime. |
| `calls.pc_time` | String | Raw game clock string from the L2M report before normalization, in MM:SS or MM:SS.t tenths-of-a-second format. |
| `calls.seconds_remaining` | Float64 | Seconds remaining in the period at the graded play, parsed out of pc_time. |
| `calls.call_type` | String | Raw "Call: Type" label from the report, e.g. "Foul: Shooting" or "Turnover:  24 Second Violation"; whitespace (including doubled spaces) is NOT cleaned here -- the cleaned, upper-cased parts are call and type. |
| `calls.call` | String | Upper-cased category before the colon in call_type, e.g. FOUL, TURNOVER, or STOPPAGE. |
| `calls.type` | String | Upper-cased detail after the colon in call_type, e.g. SHOOTING or 24 SECOND VIOLATION. |
| `calls.committing` | String | Player, team nickname, or coach responsible for the graded action. |
| `calls.disadvantaged` | String | Player or team nickname disadvantaged by the graded action, blank when not applicable. |
| `calls.decision` | String | Normalized grading decision: CC (correct call), CNC (correct non-call), IC (incorrect call), or INC (incorrect non-call); null when the report marks the play undetectable at game speed. |
| `calls.decision_raw` | String | Raw grading code from the report before normalization, including the rare NCC/NCI aliases folded into decision. |
| `calls.comment` | String | Grader's free-text explanation of the ruling, sometimes naming a player as "Last (TEAM)". |
| `calls.difficulty` | String | Grader's difficulty rating for the play, e.g. Observable, Difficult, Blatant/Hard, or Undetectable. |
| `calls.video_event_id` | String | L2M video event id from the report (source field VideolLink, sic); not a stats.nba.com play-by-play EVENTNUM, so it cannot be joined to pbp data. |
| `calls.pos_id` | Int64 | Possession id assigned by the report, rising monotonically across the game; rows sharing pos_start/pos_end belong to the same possession. |
| `calls.pos_start` | String | Game clock at the start of the possession containing this graded play. |
| `calls.pos_end` | String | Game clock at the end of the possession containing this graded play. |
| `calls.pos_team_id` | Int64 | 10-digit NBA team id of the team in possession during the graded play. |
| `game.game_id` | String | 10-digit NBA game id (zero-padded), the join key to the calls and stats tables. |
| `game.game_date` | Date | Game date parsed from the report's local tip-off timestamp (no timezone offset is applied). |
| `game.season_type` | String | Season type inferred from the third digit of game_id: preseason, regular, all-star, playoffs, play-in, or nba-cup-final. |
| `game.home_team_id` | Int64 | 10-digit NBA team id (1610612xxx) of the home team. |
| `game.away_team_id` | Int64 | 10-digit NBA team id (1610612xxx) of the away team. |
| `game.home_team_abbr` | String | Three-letter abbreviation of the home team. |
| `game.away_team_abbr` | String | Three-letter abbreviation of the away team. |
| `game.home_team_name` | String | Home team nickname as published in the report, e.g. Thunder rather than Oklahoma City Thunder. |
| `game.away_team_name` | String | Away team nickname as published in the report. |
| `game.home_score` | Int64 | Home team's final score for the game. |
| `game.away_score` | Int64 | Away team's final score for the game. |
| `game.l2m_comments` | String | Report-level note from the league, e.g. a technical-issue disclaimer about missing video; null for almost every game. |
| `stats.game_id` | String | 10-digit NBA game id (zero-padded), the join key to the calls and game tables. |
| `stats.stat_name` | String | Name of the report-level error-rate statistic: Calls, Errors in Favor, or Possessions in Favor. |
| `stats.home` | Int64 | Value of stat_name attributed to the home team. |
| `stats.away` | Int64 | Value of stat_name attributed to the away team. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | `game_id` is not one non-negative integer id -- a bool, a negative or fractional number, a string that is not all digits, or more than 10 digits (checked before any request). |
| `NoDataError` | The game has no L2M report (a 404, or S3's `AccessDenied` 403). Only games within 3 points (5 before 2017-18) at some point in the last two minutes of the fourth quarter or overtime get one, so most games have none; a game that just ended may not be graded yet. |
| `AssetFetchError` | The fetch failed (a transport error, a rate limit, an Akamai WAF block, or a 5xx that outlived the retry budget), or the 200 body is not a JSON object whose `game` is exactly one row, or its `l2m`/`stats` table is not a list of records (empty is fine) -- an error envelope or a changed schema, checked with `raw=True` too. |

**Example**

```python
from sportsdataverse.nba.nba_officiating import nba_l2m
result = nba_l2m("0042500405")
calls = result["calls"]
print(f"Game had {calls.height} tracked plays in the L2M window")

# Parse as pandas instead

result = nba_l2m("0042500405", return_as_pandas=True)
calls_pd = result["calls"]

# Access raw JSON

payload = nba_l2m("0042500405", raw=True)
print(payload["game"])
```
