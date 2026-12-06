---
title: "Men's college basketball — additional Python functions — stats.ncaa.org: ncaa_pbp–select_matching"
sidebar_label: "stats.ncaa.org: ncaa_pbp–select_matching"
sidebar_position: 6
description: "Men's college basketball — additional Python functions — stats.ncaa.org: ncaa_pbp–select_matching — function reference in sdv-py, the SportsDataverse Python package."
---
# Men's college basketball — additional Python functions — stats.ncaa.org: ncaa_pbp–select_matching

### ncaa_pbp_shot_locations {#ncaa_pbp_shot_locations}

`ncaa_pbp_shot_locations(pbp: 'pl.DataFrame', shots: 'pl.DataFrame', *, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Add the shot chart's location to each field goal of the stats.ncaa.org play-by-play release.

Each two- or three-point attempt (`shot_value` 2/3, `made` / `missed`) is paired with one shot of
the `ncaa_{mbb,wbb}_shots` release, in two passes:

1. **time**: the same contest, period, seconds left (the pbp's period `clock`), result and point value,
   the n-th such attempt with the n-th such shot. A pair whose two shooter ids disagree is dropped.
2. **sequence**, for what pass 1 left: the same contest, shooter, result and point value, in game order.
   It is the only pass for the seasons whose shots carry no timing (2019-2026 as released).

Of the field goals in contests the chart covers: 2027 (timed) pairs 99.9% for both leagues (99.8% by time);
2019-2026, by sequence alone, 91.8-95.5%. Where both passes could pair a 2027 field goal they pick the same
shot 99.8-99.9% of the time. Under a minute the chart keeps tenths of a second and the pbp clock whole
seconds, so the time key is the chart's floor. Free throws, non-shots and unpaired field goals get nulls.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | `load_ncaa_mbb_pbp` / `load_ncaa_wbb_pbp` rows: whole contests, in the release's row order (game order). A contest missing some of its field goals shifts the n-th pairing onto the wrong attempts. |
| `shots` | `DataFrame` |  | `load_ncaa_mbb_shots` / `load_ncaa_wbb_shots` rows: every charted shot of the same contests, since a missing one shifts the n-th pairing too. Timed shots are put in game order by period and seconds left; untimed ones (2019-2026) have nothing to sort by and are taken in the order given, which in the release is game order. |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars. |

**Returns**

`pbp` in its own row order with `shot_x` / `shot_y` (feet, the chart's frame, from the basket), `shot_distance` (feet, the NBA release's name), `shot_zone` and `shot_match` (`time` or `sequence`) appended. A column of the same name is replaced, so the function can run twice.

| col_name | type | description |
|---|---|---|
| `game_date` | String | Game date as stats.ncaa.org prints it (MM/DD/YYYY). |
| `home` | String | Home team name as stats.ncaa.org prints it. |
| `away` | String | Away team name as stats.ncaa.org prints it. |
| `period` | Int64 | Period of the game: halves (1-2) in men's games, quarters (1-4) in women's since 2016; overtimes follow. |
| `clock` | String | Clock remaining in the period, MM:SS. |
| `game_time` | String | Game time elapsed at the event, MM:SS (past 40:00 in overtime). |
| `game_seconds` | Int64 | Game seconds elapsed at the event, counted across periods (5-minute overtimes). |
| `home_score` | Int64 | Home team score after the event. |
| `away_score` | Int64 | Away team score after the event. |
| `event_team` | String | Team name of the event's player or team (home or away). |
| `event_description` | String | Play text as stats.ncaa.org prints it; the newer pages carry tags such as fastbreak or 2ndchance. |
| `player_1` | String | Name of the primary player credited on the event (shooter, fouler, rebounder, etc.), as scraped from stats.ncaa.org. |
| `player_2` | String | Name of the secondary player on the event (e.g., the assister or the player subbed for), when present. |
| `event_type` | String | Event type parsed from the play text (Two Point Jumper, Draw Foul, Commits Foul, Enters Game, ...); empty on the few shots the parse leaves untyped. |
| `event_result` | String | Outcome of the event, e.g. made or missed for shot attempts. |
| `shot_value` | Int64 | Point value of a field goal (2 or 3); null for other events and for an untyped shot. |
| `event_length` | Int64 | Seconds elapsed between this event and the previous event in the game. |
| `poss_num` | Int64 | Sequential possession number within the game that the event belongs to. |
| `poss_team` | String | Name of the team in possession when the event occurred. |
| `poss_length` | Int64 | Duration of the enclosing possession in seconds. |
| `is_transition` | Boolean | Flag marking events that occurred in transition, within the opening seconds of the possession. |
| `home_1` | String | Name of the home team's on-floor player in lineup slot 1 for the event, from the substitution walk-forward. |
| `home_2` | String | Name of the home team's on-floor player in lineup slot 2 for the event, from the substitution walk-forward. |
| `home_3` | String | Name of the home team's on-floor player in lineup slot 3 for the event, from the substitution walk-forward. |
| `home_4` | String | Name of the home team's on-floor player in lineup slot 4 for the event, from the substitution walk-forward. |
| `home_5` | String | Name of the home team's on-floor player in lineup slot 5 for the event, from the substitution walk-forward. |
| `away_1` | String | Name of the away team's on-floor player in lineup slot 1 for the event, from the substitution walk-forward. |
| `away_2` | String | Name of the away team's on-floor player in lineup slot 2 for the event, from the substitution walk-forward. |
| `away_3` | String | Name of the away team's on-floor player in lineup slot 3 for the event, from the substitution walk-forward. |
| `away_4` | String | Name of the away team's on-floor player in lineup slot 4 for the event, from the substitution walk-forward. |
| `away_5` | String | Name of the away team's on-floor player in lineup slot 5 for the event, from the substitution walk-forward. |
| `status` | String | Parse status of the contest (bigballR's): CLEAN, SUB_MISTAKE when the substitutions do not pair up, NO_PLAYER when the page has no usable player names or substitutions (no lineups). |
| `is_garbage_time` | Boolean | Flag marking events in garbage time under the score-margin and clock rule of the pbp builder. |
| `sub_deviate` | Int64 | Per-game count of substitution-tracking deviations found while walking lineups forward; nonzero flags imperfect substitution data. |
| `contest_id` | String | stats.ncaa.org contest identifier. |
| `home_ncaa_team_id` | String | stats.ncaa.org team identifier for the home team. |
| `home_espn_team_id` | Int32 | ESPN team identifier of the home team, via the NCAA-to-ESPN crosswalk; null for a non-Division I team. |
| `away_ncaa_team_id` | String | stats.ncaa.org team identifier for the away team. |
| `away_espn_team_id` | Int32 | ESPN team identifier of the away team, via the NCAA-to-ESPN crosswalk; null for a non-Division I team. |
| `event_team_ncaa_team_id` | String | stats.ncaa.org team identifier of the team credited with the event. |
| `event_team_espn_team_id` | Int32 | ESPN team identifier of the team credited with the event, via the NCAA-to-ESPN crosswalk. |
| `poss_team_ncaa_team_id` | String | stats.ncaa.org team identifier of the team in possession. |
| `poss_team_espn_team_id` | Int32 | ESPN team identifier of the team in possession, via the NCAA-to-ESPN crosswalk. |
| `player_1_id` | String | stats.ncaa.org player identifier for player_1, resolved through the roster name matcher. |
| `player_1_clean_name` | String | Normalized (diacritics- and punctuation-cleaned) name for player_1. |
| `player_2_id` | String | stats.ncaa.org player identifier for player_2, resolved through the roster name matcher. |
| `player_2_clean_name` | String | Normalized (diacritics- and punctuation-cleaned) name for player_2. |
| `home_1_player_id` | String | stats.ncaa.org player identifier for the home slot-1 on-floor player. |
| `home_1_clean_name` | String | Normalized (diacritics- and punctuation-cleaned) name of the home slot-1 on-floor player. |
| `home_2_player_id` | String | stats.ncaa.org player identifier for the home slot-2 on-floor player. |
| `home_2_clean_name` | String | Normalized (diacritics- and punctuation-cleaned) name of the home slot-2 on-floor player. |
| `home_3_player_id` | String | stats.ncaa.org player identifier for the home slot-3 on-floor player. |
| `home_3_clean_name` | String | Normalized (diacritics- and punctuation-cleaned) name of the home slot-3 on-floor player. |
| `home_4_player_id` | String | stats.ncaa.org player identifier for the home slot-4 on-floor player. |
| `home_4_clean_name` | String | Normalized (diacritics- and punctuation-cleaned) name of the home slot-4 on-floor player. |
| `home_5_player_id` | String | stats.ncaa.org player identifier for the home slot-5 on-floor player. |
| `home_5_clean_name` | String | Normalized (diacritics- and punctuation-cleaned) name of the home slot-5 on-floor player. |
| `away_1_player_id` | String | stats.ncaa.org player identifier for the away slot-1 on-floor player. |
| `away_1_clean_name` | String | Normalized (diacritics- and punctuation-cleaned) name of the away slot-1 on-floor player. |
| `away_2_player_id` | String | stats.ncaa.org player identifier for the away slot-2 on-floor player. |
| `away_2_clean_name` | String | Normalized (diacritics- and punctuation-cleaned) name of the away slot-2 on-floor player. |
| `away_3_player_id` | String | stats.ncaa.org player identifier for the away slot-3 on-floor player. |
| `away_3_clean_name` | String | Normalized (diacritics- and punctuation-cleaned) name of the away slot-3 on-floor player. |
| `away_4_player_id` | String | stats.ncaa.org player identifier for the away slot-4 on-floor player. |
| `away_4_clean_name` | String | Normalized (diacritics- and punctuation-cleaned) name of the away slot-4 on-floor player. |
| `away_5_player_id` | String | stats.ncaa.org player identifier for the away slot-5 on-floor player. |
| `away_5_clean_name` | String | Normalized (diacritics- and punctuation-cleaned) name of the away slot-5 on-floor player. |
| `espn_game_id` | Int32 | ESPN game identifier of the contest, via the crosswalk; null when unmatched. |
| `is_fastbreak` | Boolean | Flag marking the shot as a fast-break attempt, from the stats.ncaa.org play text. |
| `is_from_turnover` | Boolean | Flag marking an attempt generated off an opponent turnover. |
| `is_paint` | Boolean | Flag marking the shot as attempted in the paint. |
| `is_second_chance` | Boolean | Flag marking a second-chance attempt following an offensive rebound. |
| `assist_player` | String | Name of the player credited with the assist on a made shot, when present. |
| `ft_number` | Int64 | Which free throw of the trip this attempt is (1 of 2, 2 of 2, etc.). |
| `ft_attempts` | Int64 | Total free throws in the trip this attempt belongs to. |
| `foul_class` | String | Parsed category of the foul event (e.g. personal, offensive). |
| `is_shooting_foul` | Boolean | Flag marking the foul as a shooting foul. |
| `is_looseball_foul` | Boolean | Flag marking the foul as a loose-ball foul. |
| `is_one_and_one` | Boolean | Flag marking a bonus one-and-one free-throw trip. |
| `is_flagrant` | Boolean | Flag marking the foul as flagrant. |
| `foul_tech_class` | String | Parsed technical-foul class for technical foul events, when present. |
| `possession_start_type` | String | How the row's possession began: period_start, or the last hand-over before its first row (after_made_fg, after_made_ft, after_live_ball_turnover, after_dead_ball_turnover, after_jump_ball, or after_def_rebound for a miss whose rebound won the ball; a technical or flagrant free throw hands nothing over, unless the other team's shooting or bonus foul shares its clock, since stats.ncaa.org labels by clock); after_other_dead_ball when none came since the previous possession began. Null on a row in no possession, and on every row of an unsplit 2009-10 page. |
| `is_ato` | Boolean | True on every row of a possession that begins after a team timeout (not an official one) called between the hand-over and the possession's first field-goal attempt, free throw or turnover. Null on every row of an unsplit 2009-10 page. |
| `seconds_into_possession` | Float64 | Period-clock seconds since the possession began: since the hand-over (the period's start for period_start, from 20:00 for a half, 10:00 for a quarter, 5:00 for an overtime; the rebound when the possession's first row is a rebound that won a miss). stats.ncaa.org keeps the winning rebound on the old possession, so after a miss this counts from the miss. Null on every row of an unsplit 2009-10 page. |
| `is_putback` | Boolean | True on an unassisted field-goal attempt whose previous attempt, rebound, free throw or timeout is a live offensive rebound in the same possession at most 3 seconds earlier (a dead ball since means an inbound came first). Null on every row of an unsplit 2009-10 page. |
| `is_and_one` | Boolean | True on a made field goal with a foul by the other team at its clock whose team shoots the next free throw alone (1 of 1, regular) within 5 seconds; False when that free throw is a technical or flagrant; null where it names no n of m (a V1 text page). Null on every row of an unsplit 2009-10 page. |
| `ft_trip_id` | Int32 | The free-throw trip, numbered 1, 2, ... in the game by its first row, on free-throw rows: one team's free throws each within 5 seconds of the last (the clock can run between them), the j-th 1 of m, 2 of m, ... of one kind and length making that trip j. Null off free throws. Null on every row of an unsplit 2009-10 page. |
| `ft_trip_kind` | String | The trip's kind: technical or flagrant (the free throw says so), and_one, away_from_play, shooting (the other team's foul at that clock is a shooting foul) or bonus (a classed non-shooting foul); null when the foul's class is unknown. Null on every row of an unsplit 2009-10 page. |
| `is_end_period_heave` | Boolean | Never True on stats.ncaa.org rows: the flag needs a shot typed a heave or a shot distance (ESPN), and stats.ncaa.org names no heave shot type and carries no distance. False on other attempts and off field goals; null on an attempt in the last 4 seconds with no shot type (a V1 text page). Null on every row of an unsplit 2009-10 page. |
| `is_clutch` | Boolean | True in the last 5:00 of regulation's last period (the second half, or the fourth quarter for women's quarters) or of an overtime, with the score within 5 points before the play. Null on every row of an unsplit 2009-10 page. |
| `team_fouls_period` | Int64 | On a foul row, the fouling team's team fouls in the half so far, this one included (the quarter in a women's quarters game; an overtime continues the second half's or fourth quarter's count). Every foul counts but a technical that is not a player's (Class A and contact dead-ball technicals count). Null on other rows and on every row of an unsplit 2009-10 page. |
| `is_foul_to_give` | Boolean | True on a non-shooting defensive foul (personal, take, loose ball, blocking, clear path, inbound) that leaves the fouling team short of the bonus, with 30 seconds (a shot clock) or less left in the period. Null on every row of an unsplit 2009-10 page. |
| `is_intentional_foul` | Boolean | True on a non-shooting defensive foul by the trailing team, down 1 to 10 points before the play, in the last 60 seconds of regulation's last period or of an overtime (the foul to stop the clock; the officials' intentional foul is foul_class 'intentional'). Null on every row of an unsplit 2009-10 page. |
| `ft_awarded` | Int64 | Number of free throws awarded by the foul. |
| `turnover_type` | String | Turnover kind from the play text, as the page spells it (badpass, lostball, travel, ...); null otherwise. |
| `is_team_turnover` | Boolean | Flag marking a turnover charged to the team rather than an individual player. |
| `timeout_type` | String | Timeout kind from the play text (short or full on the LiveStats pages); null otherwise. |
| `challenge_outcome` | String | Outcome of a coach's challenge or video-review event, when present. |
| `season` | Int64 | Season, the year in which it ends. |
| `points_in_paint` | Int64 | 1 when the play text marks the shot in the paint (the token is_paint reads), else 0; parsed from the LiveStats tokens in event_description (mbb_ncaa_qualifiers). Absent from the seasons the release built before 2026-11-30; null on an old-format (V1) row and on a 2027 contest built before then. |
| `from_turnover` | Int64 | 1 when the play text marks the shot off a turnover (the token is_from_turnover reads), else 0; parsed from the LiveStats tokens in event_description (mbb_ncaa_qualifiers). Absent from the seasons the release built before 2026-11-30; null on an old-format (V1) row and on a 2027 contest built before then. |
| `second_chance` | Int64 | 1 when the play text marks the shot a second chance (the token is_second_chance reads), else 0; parsed from the LiveStats tokens in event_description (mbb_ncaa_qualifiers). Absent from the seasons the release built before 2026-11-30; null on an old-format (V1) row and on a 2027 contest built before then. |
| `fast_break` | Int64 | 1 when the play text marks the shot a fast break (the token is_fastbreak reads), else 0; parsed from the LiveStats tokens in event_description (mbb_ncaa_qualifiers). Absent from the seasons the release built before 2026-11-30; null on an old-format (V1) row and on a 2027 contest built before then. |
| `in_penalty` | String | On a foul row, 1 when the fouling team's team_fouls_period has reached the bonus (the 7th team foul of a half, the one-and-one; the 5th of a quarter), else 0; null on other rows and on every row of an unsplit 2009-10 page. stats.ncaa.org prints no penalty token, so this is counted, not read; an Int8 like the NBA / WNBA CDN qualifier. |
| `foul_subtype` | String | Foul kind (personal, offensive, technical, admin, coach, bench); parsed from the LiveStats tokens in event_description (mbb_ncaa_qualifiers). Absent from the seasons the release built before 2026-11-30; null on an old-format (V1) row and on a 2027 contest built before then. |
| `foul_descriptor` | String | Foul detail (shooting, classa, flagrant1, oneandone, ...); parsed from the LiveStats tokens in event_description (mbb_ncaa_qualifiers). Absent from the seasons the release built before 2026-11-30; null on an old-format (V1) row and on a 2027 contest built before then. |
| `turnover_subtype` | String | Turnover kind, the same value as turnover_type where both are set (badpass, lostball, offensive, outofbounds, ...); parsed from the LiveStats tokens in event_description (mbb_ncaa_qualifiers). Absent from the seasons the release built before 2026-11-30; null on an old-format (V1) row and on a 2027 contest built before then. |
| `free_throws_awarded` | Int64 | Free throws the foul awards (the count ft_awarded reads); parsed from the LiveStats tokens in event_description (mbb_ncaa_qualifiers). Absent from the seasons the release built before 2026-11-30; null on an old-format (V1) row and on a 2027 contest built before then. |
| `shot_x` | Float64 | Shot location across the court, in feet from the basket, in the shot chart's frame (`shot_x` of the `ncaa_{mbb,wbb}_shots` release); null on a non-field-goal row and on a field goal not paired with a charted shot. |
| `shot_y` | Float64 | Shot location along the court, in feet from the basket, in the shot chart's frame (`shot_y` of the shots release); null where `shot_x` is. |
| `shot_distance` | Float64 | Shot distance in feet (the shots release's `dist_ft`, under the NBA release's name); null where `shot_x` is. |
| `shot_zone` | String | Shot zone from the shots release, a distance band: `rim`, `paint`, `mid`, `corner3` or `abovebreak3` (`paint` is a distance, not the painted lane); null where `shot_x` is. |
| `shot_match` | String | How the field goal was paired with its charted shot: `time` (contest, period, whole seconds left, result and point value, shooter ids not disagreeing) or `sequence` (contest, shooter, result and point value, in the order the shots are given: game order in the release, the only order untimed shots have); null when unpaired or not a field goal. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If a column the function reads is missing from either frame. |

**Example**

```python
import polars as pl
from sportsdataverse.mbb import load_ncaa_mbb_pbp, load_ncaa_mbb_shots, ncaa_pbp_shot_locations
pbp = ncaa_pbp_shot_locations(load_ncaa_mbb_pbp(2027), load_ncaa_mbb_shots(2027))
pbp.filter(pl.col("shot_match").is_not_null()).select("event_description", "shot_distance")
```

### ncaa_possessions_canonical {#ncaa_possessions_canonical}

`ncaa_possessions_canonical(possessions: 'pl.DataFrame', pbp: 'pl.DataFrame', *, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Add the NBA possessions release's columns to `ncaa_{mbb,wbb}_possessions` rows.

The NBA release (`nba_stats_possessions`) carries each possession's offense and defense, its order range and
clock, its box and Boolean flags; the NCAA one has the possession team by name, Int64 0/1 flags and no box.
This gives the NCAA rows the NBA names, from the possessions release and its play-by-play.

* `game_id` (`contest_id`), `possession_number` (`poss_num`) and `number_in_period`;
* the team ids as Int64 ESPN ids (null for a non-Division I team, which has none) and `is_home_offense`;
* the five players of each side by role, `off_player_{1..5}_id` / `def_player_{1..5}_id` (String
  stats.ncaa.org ids, as in `{home,away}_{n}_player_id`);
* from the play-by-play: `start_order_index` / `end_order_index` (`ncaa_pbp_canonical`'s
  `order_index`), `start_seconds_remaining` / `end_seconds_remaining`, the offense's and defense's
  score before the possession, and the offense's box, `fg2a`..`ftm`, `oreb`, `dreb` and `tov`;
* `points`, the offense's own points (`2 * fg2m + 3 * fg3m + ftm`). The release's `pts` also counts
  the few defense points its play-by-play files under the possession: they agree on 99.9% of 2026
  possessions;
* `is_second_chance`, the possession has an offensive rebound (`oreb > 0`). The NBA release's own flag also
  requires the rebound to extend the possession, so it is False on a few NBA possessions with `oreb > 0`.
  A team rebound the shooting team takes after its own missed shot is logged `Deadball Rebound`; it counts
  in `oreb` (looking past a block, a foul, a steal, a substitution or a timeout in between), except at the
  period's buzzer, where it is a placeholder. One after a missed free throw does not count: the NCAA logs most
  of those as dead. The defense's team rebound after the offense's missed field goal counts in `dreb` the same
  way;
* `duration_seconds` (`last_event_time`) and `seconds_to_first_shot` (`first_shot_time`, null with no
  field-goal attempt), Float64, both from the change of possession. `start_seconds_remaining` is the clock at the
  possession's first play-by-play row, which can be later, so the two clocks do not give the duration;
* `is_transition`, `is_garbage_time` and `is_assisted` as Booleans (the release's `is_assisted`
  counts the assisted shots, 0 to 2).

The NCAA rules stay the NCAA's: `is_transition` is a first event within 10 seconds (8 for the NBA), and a
possession ends at the next clock reading after the ball changes hands. A defensive rebound the play-by-play
files under the rebounder's own (next) possession counts in the `dreb` of the possession before, when that one
is the other team's, in the same period, numbered just before, with a miss and no defensive rebound of its own;
an offensive rebound filed under the wrong side's possession counts nowhere, which costs some possessions their
`is_second_chance`; a field goal with no `shot_value` (247 in 2020) is outside the box and `points`; and a
score the play-by-play corrects downward (2012) carries into the start scores.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `possessions` | `DataFrame` |  | `load_ncaa_mbb_possessions` / `load_ncaa_wbb_possessions` rows. |
| `pbp` | `DataFrame` |  | `load_ncaa_mbb_pbp` / `load_ncaa_wbb_pbp` rows of the same contests and build, whole contests in the release's row order. |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars. |

**Returns**

`possessions` in its own row order with the canonical columns appended; a column of the same name is replaced. A possession with no play-by-play rows has null order, clock, score and box columns.

| col_name | type | description |
|---|---|---|
| `game_date` | String | Game date as stats.ncaa.org prints it (MM/DD/YYYY). |
| `home` | String | Home team's name as the stats.ncaa.org play-by-play page lists it. |
| `away` | String | Away team's name as the stats.ncaa.org play-by-play page lists it. |
| `period` | Int64 | Period number from the stats.ncaa.org page: 1-2 for halves (3+ = overtime), or 1-4 for quarters (5+ = overtime) on a quarters page (women's games from 2015-16). |
| `poss_num` | Int64 | Sequential possession number within the game. |
| `poss_team` | String | Name of the team in possession. |
| `home_1` | String | Name of the home team's on-floor player in lineup slot 1 for the possession, from the substitution walk-forward. |
| `home_2` | String | Name of the home team's on-floor player in lineup slot 2 for the possession, from the substitution walk-forward. |
| `home_3` | String | Name of the home team's on-floor player in lineup slot 3 for the possession, from the substitution walk-forward. |
| `home_4` | String | Name of the home team's on-floor player in lineup slot 4 for the possession, from the substitution walk-forward. |
| `home_5` | String | Name of the home team's on-floor player in lineup slot 5 for the possession, from the substitution walk-forward. |
| `away_1` | String | Name of the away team's on-floor player in lineup slot 1 for the possession, from the substitution walk-forward. |
| `away_2` | String | Name of the away team's on-floor player in lineup slot 2 for the possession, from the substitution walk-forward. |
| `away_3` | String | Name of the away team's on-floor player in lineup slot 3 for the possession, from the substitution walk-forward. |
| `away_4` | String | Name of the away team's on-floor player in lineup slot 4 for the possession, from the substitution walk-forward. |
| `away_5` | String | Name of the away team's on-floor player in lineup slot 5 for the possession, from the substitution walk-forward. |
| `home_score` | Int64 | Home team's score on the possession's first event row (the page's running score after that event). |
| `away_score` | Int64 | Away team's score on the possession's first event row (the page's running score after that event). |
| `pts` | Int64 | Points scored on the possession, summing shot_value (3, 2, or 1 for a free throw) over its made shots. |
| `start_event_type` | String | Event type of the play immediately before the possession's first event (what started it, e.g. a defensive rebound or a made basket), not the possession's own first event. |
| `first_shot_time` | Int64 | Seconds into the possession (poss_length) at its first field-goal attempt; null when the possession had no shot. |
| `first_shot_type` | String | stats.ncaa.org event name of the possession's first field-goal attempt ("Layup", "Three Point Jumper", "Two Point Jumper", "Hook", "Dunk", "Tip In"); null when the possession had no shot. |
| `last_event_time` | Int64 | Seconds into the possession (poss_length) at its final event. |
| `last_event_type` | String | Event type that ended the possession (e.g., a made shot, turnover, or defensive rebound). |
| `contest_id` | String | stats.ncaa.org contest identifier. |
| `home_ncaa_team_id` | String | stats.ncaa.org team identifier for the home team. |
| `home_espn_team_id` | String | ESPN team identifier of the home team, via the NCAA-to-ESPN crosswalk; null for a non-Division I team. |
| `away_ncaa_team_id` | String | stats.ncaa.org team identifier for the away team. |
| `away_espn_team_id` | String | ESPN team identifier of the away team, via the NCAA-to-ESPN crosswalk; null for a non-Division I team. |
| `poss_team_ncaa_team_id` | String | stats.ncaa.org team identifier of the team in possession. |
| `poss_team_espn_team_id` | String | ESPN team identifier of the team in possession, via the NCAA-to-ESPN crosswalk. |
| `home_1_player_id` | String | stats.ncaa.org player identifier for the home slot-1 on-floor player. |
| `home_1_clean_name` | String | Normalized (diacritics- and punctuation-cleaned) name of the home slot-1 on-floor player. |
| `home_2_player_id` | String | stats.ncaa.org player identifier for the home slot-2 on-floor player. |
| `home_2_clean_name` | String | Normalized (diacritics- and punctuation-cleaned) name of the home slot-2 on-floor player. |
| `home_3_player_id` | String | stats.ncaa.org player identifier for the home slot-3 on-floor player. |
| `home_3_clean_name` | String | Normalized (diacritics- and punctuation-cleaned) name of the home slot-3 on-floor player. |
| `home_4_player_id` | String | stats.ncaa.org player identifier for the home slot-4 on-floor player. |
| `home_4_clean_name` | String | Normalized (diacritics- and punctuation-cleaned) name of the home slot-4 on-floor player. |
| `home_5_player_id` | String | stats.ncaa.org player identifier for the home slot-5 on-floor player. |
| `home_5_clean_name` | String | Normalized (diacritics- and punctuation-cleaned) name of the home slot-5 on-floor player. |
| `away_1_player_id` | String | stats.ncaa.org player identifier for the away slot-1 on-floor player. |
| `away_1_clean_name` | String | Normalized (diacritics- and punctuation-cleaned) name of the away slot-1 on-floor player. |
| `away_2_player_id` | String | stats.ncaa.org player identifier for the away slot-2 on-floor player. |
| `away_2_clean_name` | String | Normalized (diacritics- and punctuation-cleaned) name of the away slot-2 on-floor player. |
| `away_3_player_id` | String | stats.ncaa.org player identifier for the away slot-3 on-floor player. |
| `away_3_clean_name` | String | Normalized (diacritics- and punctuation-cleaned) name of the away slot-3 on-floor player. |
| `away_4_player_id` | String | stats.ncaa.org player identifier for the away slot-4 on-floor player. |
| `away_4_clean_name` | String | Normalized (diacritics- and punctuation-cleaned) name of the away slot-4 on-floor player. |
| `away_5_player_id` | String | stats.ncaa.org player identifier for the away slot-5 on-floor player. |
| `away_5_clean_name` | String | Normalized (diacritics- and punctuation-cleaned) name of the away slot-5 on-floor player. |
| `espn_game_id` | String | ESPN game identifier of the contest, via the crosswalk; null when unmatched. |
| `season` | Int64 | Season, the year in which it ends. |
| `game_id` | String | The contest id (`contest_id`), under the NBA name. |
| `possession_number` | Int64 | The possession's number in the contest (`poss_num`), under the NBA name. |
| `number_in_period` | Int64 | The possession's place in its period, 1 for the first. |
| `home_team_id` | Int64 | The home team's ESPN id, Int64; null for a non-Division I team, which has none. |
| `away_team_id` | Int64 | The away team's ESPN id, Int64; null for a non-Division I team, which has none. |
| `offense_team_id` | Int64 | The ESPN id of the team with the ball (`poss_team`), Int64; null for a non-Division I team. |
| `defense_team_id` | Int64 | The ESPN id of the team without the ball, Int64; null for a non-Division I team. |
| `is_home_offense` | Boolean | True when the home team has the ball (`poss_team` is `home`). |
| `off_player_1_id` | String | The offense's on-floor player 1 of 5, a stats.ncaa.org player id (String, as in `{home,away}_1_player_id`); null where the release has none. |
| `off_player_2_id` | String | The offense's on-floor player 2 of 5, a stats.ncaa.org player id (String, as in `{home,away}_2_player_id`); null where the release has none. |
| `off_player_3_id` | String | The offense's on-floor player 3 of 5, a stats.ncaa.org player id (String, as in `{home,away}_3_player_id`); null where the release has none. |
| `off_player_4_id` | String | The offense's on-floor player 4 of 5, a stats.ncaa.org player id (String, as in `{home,away}_4_player_id`); null where the release has none. |
| `off_player_5_id` | String | The offense's on-floor player 5 of 5, a stats.ncaa.org player id (String, as in `{home,away}_5_player_id`); null where the release has none. |
| `def_player_1_id` | String | The defense's on-floor player 1 of 5, a stats.ncaa.org player id (String, as in `{home,away}_1_player_id`); null where the release has none. |
| `def_player_2_id` | String | The defense's on-floor player 2 of 5, a stats.ncaa.org player id (String, as in `{home,away}_2_player_id`); null where the release has none. |
| `def_player_3_id` | String | The defense's on-floor player 3 of 5, a stats.ncaa.org player id (String, as in `{home,away}_3_player_id`); null where the release has none. |
| `def_player_4_id` | String | The defense's on-floor player 4 of 5, a stats.ncaa.org player id (String, as in `{home,away}_4_player_id`); null where the release has none. |
| `def_player_5_id` | String | The defense's on-floor player 5 of 5, a stats.ncaa.org player id (String, as in `{home,away}_5_player_id`); null where the release has none. |
| `start_order_index` | Int64 | `order_index` (`ncaa_pbp_canonical`) of the possession's first play-by-play row. |
| `end_order_index` | Int64 | `order_index` (`ncaa_pbp_canonical`) of the possession's last play-by-play row. |
| `start_seconds_remaining` | Float64 | Seconds left in the period at the possession's first play-by-play row (which can come after the change of possession: use `duration_seconds` for the length). |
| `end_seconds_remaining` | Float64 | Seconds left in the period at the possession's last play-by-play row. |
| `duration_seconds` | Float64 | The possession's length in seconds from the change of possession (the release's `last_event_time`), Float64. |
| `seconds_to_first_shot` | Float64 | Seconds from the possession's start to its first field-goal attempt (`first_shot_time`), Float64; null with no field-goal attempt. |
| `start_score_off` | Int64 | The offense's score before the possession's first row. |
| `start_score_def` | Int64 | The defense's score before the possession's first row. |
| `points` | Int64 | The offense's own points in the possession: `2 * fg2m + 3 * fg3m + ftm`. The release's `pts` also counts the few defense points its play-by-play files under the possession. |
| `fg2a` | Int64 | The offense's two-point attempts in the possession. |
| `fg2m` | Int64 | The offense's made two-pointers in the possession. |
| `fg3a` | Int64 | The offense's three-point attempts in the possession. |
| `fg3m` | Int64 | The offense's made three-pointers in the possession. |
| `fta` | Int64 | The offense's free-throw attempts in the possession. |
| `ftm` | Int64 | The offense's made free throws in the possession. |
| `oreb` | Int64 | The offense's offensive rebounds in the possession. A team rebound the shooting team takes after its own missed shot (logged Deadball Rebound) counts, looking past a block, foul, steal, substitution or timeout in between; not one at the period's buzzer or after a free throw. |
| `dreb` | Int64 | The defense's defensive rebounds in the possession, with its team rebounds (`Deadball Rebound`) after the offense's missed field goal, as the offense's own count in `oreb`; a defensive rebound the play-by-play files under the rebounder's own next possession counts here when this possession is the other team's, just before it in the same period, with a miss and no defensive rebound of its own. |
| `tov` | Int64 | The offense's turnovers in the possession. |
| `is_second_chance` | Boolean | True when the possession has an offensive rebound (`oreb > 0`). The NBA possessions release's own flag also requires the rebound to extend the possession. An offensive rebound the play-by-play files under the other team's possession is missed (about 2,000 2026 possessions). |
| `is_transition` | Boolean | The release's transition flag as a Boolean: the possession's first event comes within 10 seconds of the previous one, after a possession that ended on a terminal event (8 seconds and a field-goal attempt for the NBA). |
| `is_garbage_time` | Boolean | The release's garbage-time flag as a Boolean. |
| `is_assisted` | Boolean | True when an assisted shot falls in the possession (the release counts them, 0 to 2). |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If a column either function reads is missing, or the two `contest_id` dtypes differ. |

**Example**

```python
import polars as pl
from sportsdataverse.mbb import load_ncaa_mbb_pbp, load_ncaa_mbb_possessions, ncaa_possessions_canonical
poss = ncaa_possessions_canonical(load_ncaa_mbb_possessions(2026), load_ncaa_mbb_pbp(2026))
poss.group_by("offense_team_id").agg(pl.col("points").sum() / pl.len())
```

### normalize_player_key {#normalize_player_key}

`normalize_player_key(expr: 'pl.Expr') -> 'pl.Expr'`

Normalize a player name-code so possessions and rosters agree.

Three normalizations, each fixing an observed divergence between the two
sources:

* **Trailing dots** -- `possessions` writes `ANTONIA.BATES.` where
  `team_rosters` writes `ANTONIA.BATES`. Interior dots are the
  `FIRST.LAST` separator and are load-bearing, so only trailing ones go.
* **Diacritics** -- `ANAELLE.DUTAT` on the floor vs `ANAËLLE.DUTAT` on
  the roster. NFKD-decompose and drop combining marks.
* **Case** -- belt and braces; both sources are upper today.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `expr` | `Expr` |  | A `Utf8` expression holding the raw name-code. |

**Returns**

The normalized key expression.

**Example**

```python
import polars as pl
from sportsdataverse.mbb import normalize_player_key

pl.DataFrame({"code": ["anaëlle.dutat."]}).select(normalize_player_key(pl.col("code")))
# ANAELLE.DUTAT
```

### observed_pairs {#observed_pairs}

`observed_pairs(possessions: 'pl.DataFrame') -> 'pl.DataFrame'`

Distinct `(team, player)` pairs across the ten on-floor slots.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `possessions` | `DataFrame` |  | Published `ncaa_{lg}_possessions` frame. |

**Returns**

Unique `team`/`player` frame, the input `expand_xwalk_aliases` expects.

| col_name | type | description |
|---|---|---|
| `team` | String | Team-side label or team identifier. |
| `player` | String | Player name. |

**Example**

```python
::

from sportsdataverse.mbb.mbb_ncaa_rapm_input import observed_pairs

pairs = observed_pairs(possessions)
```

### phase1_shot_event_enrichment {#phase1_shot_event_enrichment}

`phase1_shot_event_enrichment(sorted_very_raw_events: 'list[tuple[int, ShotEvent]]', second_half_override: 'Optional[set[int]]' = None) -> 'list[ShotEvent]'`

The court-geometry enrichment pass: ascending time, coordinate

transform + geo synthesis, and the self-correcting side-flip re-run
(`ShotEventParser.phase1_shot_event_enrichment`).

For each shot: compute the ascending game time, decide (from
`is_team_shooting_left_to_start` + which half the period falls in)
whether the shot's side needs flipping, run `transform_shot_location`
to get both the believed-correct and alternative (mirrored) locations,
keep whichever is closer to the basket (a >1.2x distance advantage for
the "alternative" wins, or ANY shot taken with <0.1 min left on the
clock always keeps the original -- a half-court heave near the buzzer
is plausible, so the tie-break favors trusting the raw geometry there),
then synthesize a lat/lon.

After all shots are processed, if any period had >=6 shots AND more than
75% of them came back implausibly long-distance (>50ft), the whole pass
re-runs ONCE with those periods' orientation flipped (the self-correcting
part) -- `second_half_override` is `None` on the initial call and a
non-`None` set on the one allowed retry, preventing infinite recursion.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `sorted_very_raw_events` | `list[tuple[int, ShotEvent]]` |  | The chronologically-sorted (period, shot) pairs from `parse_shot_html`, pre-geometry-transform. |
| `second_half_override` | `Optional[set[int]]` | `None` | The set of periods whose `second_half_switch` orientation should be inverted (the self-correction re-run's input); `None` on the first call. |

**Returns**

The fully court-geometry-enriched shots, in the same order as `sorted_very_raw_events`.

**Example**

```python
from sportsdataverse.mbb.mbb_ncaa_shot_parser import phase1_shot_event_enrichment
shots = phase1_shot_event_enrichment([(1, very_raw_shot)])
```

### playwright_transport {#playwright_transport}

`playwright_transport(*, headless_new: 'bool' = True, challenge_wait_ms: 'int' = 8000, nav_timeout_ms: 'int' = 45000, user_agent: 'Optional[str]' = None, solve_attempts: 'int' = 3, relaunch_backoff: 'float' = 2.0) -> "'_PlaywrightTransport'"`

Build the **suggested** stats.ncaa.org game-detail scraping transport.

Drives a real Chromium via Playwright in Chrome's new-headless mode
(`--headless=new`) to clear the Akamai `bm-verify` challenge that
`curl_cffi` cannot, then serves raw server HTML for the 5a-5e parsers.
Playwright is a **lazy optional import** (not a hard dependency); a clear
`ImportError` fires on first use if it is missing.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `headless_new` | `bool` | `True` | Use `--headless=new` (real-GPU render, no window) -- the default and the proven-working mode. `False` runs old headless (`headless_shell`), which Akamai flags -- avoid. |
| `challenge_wait_ms` | `int` | `8000` | Milliseconds to let the bm-verify sensor run after the first navigation. |
| `nav_timeout_ms` | `int` | `45000` | Per-navigation timeout. |
| `user_agent` | `Optional[str]` | `None` | Override the Chrome UA string. |
| `solve_attempts` | `int` | `3` |  |
| `relaunch_backoff` | `float` | `2.0` |  |

**Returns**

A stateful, callable `FetchTransport` reusing one browser for the session. Close it when done (it is a context manager, has `close()`, and registers an `atexit` safety net).

**Example**

```python
from sportsdataverse.mbb.mbb_ncaa_fetch import NcaaFetcher
with NcaaFetcher.with_browser() as fetcher:
    pbp = fetcher.fetch_game_pbp("1613299")               # raw PBP HTML
    box = fetcher.fetch_game_individual_stats("1613299")  # raw box HTML
# -> feed to get_box_lineup / create_lineup_data (mbb_ncaa_*_parser)
```

### possession_deciles {#possession_deciles}

`possession_deciles(players: 'pl.DataFrame', *, n_bins: 'int' = 10) -> 'pl.DataFrame'`

Equal-count possession bins: median of every SE column, mean of every coverage flag.

One table serves both SE validations: on `solve_rapm_league`
output the median posterior SE must fall with playing time (Spearman
strongly negative; the top deciles flatten at a collinearity floor --
heavy-minute starters share the floor with the same four teammates); on
`split_half_se_check` output the sampling coverage should sit
near 0.95 in every bin. Uses `poss` when present, else
`off_poss + def_poss`. Bins are rank-based (always `n_bins`
equal-count bins), so heavy ties at low possessions cannot collapse a
decile.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `players` | `DataFrame` |  | Output of `solve_rapm_league` or the `per_player` frame of `split_half_se_check`. |
| `n_bins` | `int` | `10` | Number of equal-count bins (10 = deciles). |

**Returns**

One row per bin, sorted: `decile` (0 = fewest possessions), `n`, `poss_min`, `poss_max`, `median_<se col>` ... and `coverage_<c>[_sampling]` ... (only for the columns present).

| col_name | type | description |
|---|---|---|
| `decile` | Int64 | Possession-exposure bin, 0 = the players with the fewest possessions. |
| `n` | Int64 | Number of players in the bin. |
| `poss_min` | Int64 | Fewest possessions of any player in the bin. |
| `poss_max` | Int64 | Most possessions of any player in the bin. |
| `median_orapm_se` | Float64 | Median orapm_se of the players in the bin. |
| `median_drapm_se` | Float64 | Median drapm_se of the players in the bin. |
| `median_rapm_net_se` | Float64 | Median rapm_net_se of the players in the bin. |
| `median_orapm_se_sampling` | Float64 | Median orapm_se_sampling of the players in the bin. |
| `median_drapm_se_sampling` | Float64 | Median drapm_se_sampling of the players in the bin. |
| `median_rapm_net_se_sampling` | Float64 | Median rapm_net_se_sampling of the players in the bin. |
| `coverage_orapm` | Float64 | Share of the bin's players whose split-half orapm difference falls within 2 posterior SEs (\|z\| <= 2); present only on split_half_se_check per_player input, should sit near 0.95. |
| `coverage_orapm_sampling` | Float64 | Share of the bin's players whose split-half orapm difference falls within 2 sampling SEs (\|z\| <= 2); present only on split_half_se_check per_player input, should sit near 0.95. |
| `coverage_drapm` | Float64 | Share of the bin's players whose split-half drapm difference falls within 2 posterior SEs (\|z\| <= 2); present only on split_half_se_check per_player input, should sit near 0.95. |
| `coverage_drapm_sampling` | Float64 | Share of the bin's players whose split-half drapm difference falls within 2 sampling SEs (\|z\| <= 2); present only on split_half_se_check per_player input, should sit near 0.95. |
| `coverage_rapm_net` | Float64 | Share of the bin's players whose split-half rapm_net difference falls within 2 posterior SEs (\|z\| <= 2); present only on split_half_se_check per_player input, should sit near 0.95. |
| `coverage_rapm_net_sampling` | Float64 | Share of the bin's players whose split-half rapm_net difference falls within 2 sampling SEs (\|z\| <= 2); present only on split_half_se_check per_player input, should sit near 0.95. |

**Example**

```python
d = possession_deciles(players)
assert d["median_rapm_net_se"][0] > d["median_rapm_net_se"][-1]
```

### remove_diacritics {#remove_diacritics}

`remove_diacritics(fragment: 'str') -> 'str'`

Strip diacritical marks, e.g. `"Juhász"` -> `"Juhasz"`

(NFD normalization then removal of the
combining-diacritical-marks block).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `fragment` | `str` |  | Any string (a full player name or a name fragment). |

**Returns**

The string with combining marks removed.

**Example**

```python
from sportsdataverse.mbb.mbb_ncaa_stints import remove_diacritics
print(remove_diacritics("Dorka Juhász"))  # "Dorka Juhasz"
```

### remove_html_encoding {#remove_html_encoding}

`remove_html_encoding(html_str: 'str') -> 'str'`

Undo a handful of literal HTML entity escapes (``ExtractorUtils

.remove_html_encoding`). **Scope
addition** -- the first consumer is
`mbb_ncaa_shot_parser.parse_shot_html` (the `player` name / shooting
team name extracted from an SVG shot's `<title>` text).

In practice bs4/lxml already decode standard HTML entities (`&#39;`,
`&quot;`, `&amp;``) while parsing text nodes, so this is usually a
no-op by the time it runs on already-parsed text -- ported anyway for
exact behavioral parity with any double-escaped input the upstream
Scala guards against (JSoup has the same auto-decoding behavior, so the
Scala original is equally a defensive no-op in the common case).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `html_str` | `str` |  | Any string, typically already-parsed element text. |

**Returns**

`html_str` with `&#39;`/`&quot;`/`&amp;` replaced by their literal characters, only if `"&"` appears at all (short-circuit matching the Scala's `if (html_str.indexOf("&") >= 0)` guard).

**Example**

```python
from sportsdataverse.mbb.mbb_ncaa_stints import remove_html_encoding
remove_html_encoding("De&#39;Shayne")  # "De'Shayne"
remove_html_encoding("Plain Name")  # "Plain Name" (unchanged)
```

### reorder_and_reverse {#reorder_and_reverse}

`reorder_and_reverse(reversed_partial_events: 'Iterable[PlayByPlayEvent]') -> 'list[PlayByPlayEvent]'`

Orders same-minute play-by-play events so subs never enclose the plays

they logically precede/follow.

Groups consecutive events sharing the same `min` into a block (the
input arrives in descending/reverse-chronological order, so blocks are
discovered and internally accumulated in reverse too), then -- for any
block containing a sub -- reorders it via `inner_sort`: events
referencing a subbed-OUT player (or scoring no higher than the sub) land
in a pre-sub group, the subs themselves come next (in ascending-score
order), and events referencing a subbed-IN player (or scoring higher
than the sub) land in a trailing post-sub group. Free-throw attempts
sharing the sub's inferred "direction" (team vs. opponent, inferred from
the nearest preceding shot/FT/foul) are pulled into the pre-sub group
unless the shooter is one of the players being subbed in. Blocks with no
sub are returned unchanged apart from the initial score-based sort.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `reversed_partial_events` | `Iterable[PlayByPlayEvent]` |  | Events for one lineup event, in reverse-chronological (descending-time) order -- the natural order encountered walking play-by-play text bottom-up. |

**Returns**

The same events, forward-chronological (ascending time), with each same-minute block internally reordered so no sub encloses a play it logically shouldn't.

**Example**

```python
from sportsdataverse.mbb.mbb_ncaa_models import Score
from sportsdataverse.mbb.mbb_ncaa_stints import (
    OtherTeamEvent,
    SubInEvent,
    reorder_and_reverse,
)
events = [
    SubInEvent(0.4, Score(0, 0), "player1"),
    OtherTeamEvent(0.4, Score(0, 0), "rebound"),
]
reorder_and_reverse(events)
# [OtherTeamEvent(...), SubInEvent(...)]
```

### reset_config {#reset_config}

`reset_config() -> 'NcaaFetchConfig'`

Reset the active config to its env-var-derived defaults.

**Returns**

The live singleton, now holding the env-var-derived defaults again.

**Example**

```python
from sportsdataverse.mbb.mbb_ncaa_fetch import update_config, reset_config
update_config(timeout=5)
reset_config()
```

### resolve_possessions {#resolve_possessions}

`resolve_possessions(possessions: 'pl.DataFrame', xwalk: 'pl.DataFrame', *, non_di: "Literal['drop', 'pool']" = 'drop') -> 'pl.DataFrame'`

Attach a `player_id` to each of the ten on-floor slots.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `possessions` | `DataFrame` |  | Published `ncaa_{lg}_possessions` frame, carrying `home`/`away` and `home_1..5`/`away_1..5`. |
| `xwalk` | `DataFrame` |  | Output of `build_player_xwalk`. |
| `non_di` | `Literal['drop', 'pool']` | `'drop'` | How to treat possessions involving a team with no roster. `"drop"` (default, conservative) discards them; `"pool"` rewrites the team to `NON_DI_TEAM` so the D-I side keeps its minutes. |

**Returns**

`possessions` plus ten `{slot}_id` columns. `TEAM` slots and unresolved players carry a null id -- an explicit "not a rated player" that the design-matrix build must skip, never impute.

| col_name | type | description |
|---|---|---|
| `game_date` | String | Game date (YYYY-MM-DD). |
| `home` | String | Home. |
| `away` | String | Away record. |
| `period` | Int64 | Period of the game (1-4 quarters; 5+ for OT). |
| `poss_num` | Int64 | Sequential possession number within the game. |
| `poss_team` | String | Name of the team in possession. |
| `home_1` | String | Name of the home team's on-floor player in lineup slot 1 for the possession, from the substitution walk-forward. |
| `home_2` | String | Name of the home team's on-floor player in lineup slot 2 for the possession, from the substitution walk-forward. |
| `home_3` | String | Name of the home team's on-floor player in lineup slot 3 for the possession, from the substitution walk-forward. |
| `home_4` | String | Name of the home team's on-floor player in lineup slot 4 for the possession, from the substitution walk-forward. |
| `home_5` | String | Name of the home team's on-floor player in lineup slot 5 for the possession, from the substitution walk-forward. |
| `away_1` | String | Name of the away team's on-floor player in lineup slot 1 for the possession, from the substitution walk-forward. |
| `away_2` | String | Name of the away team's on-floor player in lineup slot 2 for the possession, from the substitution walk-forward. |
| `away_3` | String | Name of the away team's on-floor player in lineup slot 3 for the possession, from the substitution walk-forward. |
| `away_4` | String | Name of the away team's on-floor player in lineup slot 4 for the possession, from the substitution walk-forward. |
| `away_5` | String | Name of the away team's on-floor player in lineup slot 5 for the possession, from the substitution walk-forward. |
| `home_score` | Int64 | Home team score at the time of the play. |
| `away_score` | Int64 | Away team score at the time of the play. |
| `pts` | Int64 | Points scored. |
| `is_assisted` | Int64 | Count of the possession's events that carry an assisting second player (0, 1, rarely 2) -- a count, not a flag, kept from the R source for parity. |
| `is_transition` | Int64 | 1 for transition possessions, else 0. |
| `is_garbage_time` | Int64 | 1 for possessions in garbage time under the score-margin and clock rule, else 0. |
| `start_event_type` | String | Event type of the play immediately before the possession's first event (what started it, e.g. a defensive rebound or a made basket), not the possession's own first event. |
| `first_shot_time` | Int64 | Seconds into the possession (poss_length) at its first field-goal attempt; null when the possession had no shot. |
| `first_shot_type` | String | stats.ncaa.org event name of the possession's first field-goal attempt ("Layup", "Three Point Jumper", "Two Point Jumper", "Hook", "Dunk", "Tip In"); null when the possession had no shot. |
| `last_event_time` | Int64 | Seconds into the possession (poss_length) at its final event. |
| `last_event_type` | String | Event type that ended the possession (e.g., a made shot, turnover, or defensive rebound). |
| `contest_id` | String | stats.ncaa.org contest (game) identifier. |
| `home_ncaa_team_id` | String | stats.ncaa.org team identifier for the home team. |
| `home_espn_team_id` | String | ESPN home team id (NA for bart-only rows). |
| `away_ncaa_team_id` | String | stats.ncaa.org team identifier for the away team. |
| `away_espn_team_id` | String | ESPN away team id (NA for bart-only rows). |
| `poss_team_ncaa_team_id` | String | stats.ncaa.org team identifier of the team in possession. |
| `poss_team_espn_team_id` | String | ESPN team identifier of the team in possession, via the NCAA-to-ESPN crosswalk. |
| `home_1_player_id` | String | stats.ncaa.org player identifier for the home slot-1 on-floor player. |
| `home_1_clean_name` | String | Normalized (diacritics- and punctuation-cleaned) name of the home slot-1 on-floor player. |
| `home_2_player_id` | String | stats.ncaa.org player identifier for the home slot-2 on-floor player. |
| `home_2_clean_name` | String | Normalized (diacritics- and punctuation-cleaned) name of the home slot-2 on-floor player. |
| `home_3_player_id` | String | stats.ncaa.org player identifier for the home slot-3 on-floor player. |
| `home_3_clean_name` | String | Normalized (diacritics- and punctuation-cleaned) name of the home slot-3 on-floor player. |
| `home_4_player_id` | String | stats.ncaa.org player identifier for the home slot-4 on-floor player. |
| `home_4_clean_name` | String | Normalized (diacritics- and punctuation-cleaned) name of the home slot-4 on-floor player. |
| `home_5_player_id` | String | stats.ncaa.org player identifier for the home slot-5 on-floor player. |
| `home_5_clean_name` | String | Normalized (diacritics- and punctuation-cleaned) name of the home slot-5 on-floor player. |
| `away_1_player_id` | String | stats.ncaa.org player identifier for the away slot-1 on-floor player. |
| `away_1_clean_name` | String | Normalized (diacritics- and punctuation-cleaned) name of the away slot-1 on-floor player. |
| `away_2_player_id` | String | stats.ncaa.org player identifier for the away slot-2 on-floor player. |
| `away_2_clean_name` | String | Normalized (diacritics- and punctuation-cleaned) name of the away slot-2 on-floor player. |
| `away_3_player_id` | String | stats.ncaa.org player identifier for the away slot-3 on-floor player. |
| `away_3_clean_name` | String | Normalized (diacritics- and punctuation-cleaned) name of the away slot-3 on-floor player. |
| `away_4_player_id` | String | stats.ncaa.org player identifier for the away slot-4 on-floor player. |
| `away_4_clean_name` | String | Normalized (diacritics- and punctuation-cleaned) name of the away slot-4 on-floor player. |
| `away_5_player_id` | String | stats.ncaa.org player identifier for the away slot-5 on-floor player. |
| `away_5_clean_name` | String | Normalized (diacritics- and punctuation-cleaned) name of the away slot-5 on-floor player. |
| `espn_game_id` | String | ESPN game id (NA for bart-only rows). |
| `season` | Int64 | Season year. |
| `home_1_id` | String | Resolved player_id of the home slot-1 player; null for a TEAM slot or an unresolved name. |
| `home_2_id` | String | Resolved player_id of the home slot-2 player; null for a TEAM slot or an unresolved name. |
| `home_3_id` | String | Resolved player_id of the home slot-3 player; null for a TEAM slot or an unresolved name. |
| `home_4_id` | String | Resolved player_id of the home slot-4 player; null for a TEAM slot or an unresolved name. |
| `home_5_id` | String | Resolved player_id of the home slot-5 player; null for a TEAM slot or an unresolved name. |
| `away_1_id` | String | Resolved player_id of the away slot-1 player; null for a TEAM slot or an unresolved name. |
| `away_2_id` | String | Resolved player_id of the away slot-2 player; null for a TEAM slot or an unresolved name. |
| `away_3_id` | String | Resolved player_id of the away slot-3 player; null for a TEAM slot or an unresolved name. |
| `away_4_id` | String | Resolved player_id of the away slot-4 player; null for a TEAM slot or an unresolved name. |
| `away_5_id` | String | Resolved player_id of the away slot-5 player; null for a TEAM slot or an unresolved name. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | `non_di` is not `"drop"` or `"pool"`. |

### right_kind_of_shot {#right_kind_of_shot}

`right_kind_of_shot(shot: 'ShotEvent', pbp_event: 'MiscGameEvent', strict: 'bool') -> 'bool'`

Whether `pbp_event`'s shot type is compatible with `shot`'s

distance and make/miss (`ShotEnrichmentUtils.right_kind_of_shot`).

The distance-in-the-data is approximate, so exact 2-vs-3 discrimination is
impossible; this only rules out the *obvious* mismatches (a clearly-short
shot matched to a 3, or vice versa) and always requires make/miss
agreement.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `shot` | `ShotEvent` |  | The shot being enriched (`pts`/`dist` read). |
| `pbp_event` | `MiscGameEvent` |  | The candidate play-by-play event. |
| `strict` | `bool` |  | If `True`, also apply the distance gate; if `False`, only the make/miss agreement is required. |

**Returns**

`True` if the event could plausibly be this shot.

**Example**

```python
from sportsdataverse.mbb.mbb_ncaa_pbp_glue import right_kind_of_shot
right_kind_of_shot(shot, pbp_event, strict=True)
```

### run_iterative_adjustment_with_hca {#run_iterative_adjustment_with_hca}

`run_iterative_adjustment_with_hca(teams: 'Sequence[TeamDetail]', team_by_name: 'dict[str, TeamDetail]', fields: 'Sequence[str]', league_averages: 'LeagueAverages', poss_splits: 'dict[str, PossessionSplits]', *, max_iterations: 'int' = 100, tolerance: 'float' = 1e-06) -> 'IterationResult'`

Iterative SoS + HCA fixed-point solver (`runIterativeAdjustmentWithHCA`, `ts:306-527`).

Each iteration (Jacobi -- all teams read the *previous* iteration's
adjustments, then commit together):

1. Per team/field, adjust every game
   `adj_game = raw_game * (league / (opp_adj +/- hca))` and take the
   weighted mean; a field with no valid games keeps its current value.
2. Re-estimate per-field HCA from home/away possession-imbalance residuals
   `hca = sum((raw - pred) * |imbalance|) / sum(|imbalance|)` over teams
   with `|imbalance| >= IMBALANCE_MIN`.

Stops when the max per-team/field change drops below `tolerance` or after
`max_iterations` sweeps (the HCA re-estimate still runs on the final
sweep). The cross-guard on the per-game branch, the asymmetric residual
prediction, and the cross-named opponent strengths are all preserved -- see
the module docstring's landmine list.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `teams` | `Sequence[TeamDetail]` |  | The teams to solve over. |
| `team_by_name` | `dict[str, TeamDetail]` |  | `{team_name: team_detail}` for opponent lookup. |
| `fields` | `Sequence[str]` |  | The stat fields to solve. |
| `league_averages` | `LeagueAverages` |  | Output of `compute_league_averages_from_per_game`. |
| `poss_splits` | `dict[str, PossessionSplits]` |  | `{team_name:` `PossessionSplits` `}`. |
| `max_iterations` | `int` | `100` | Iteration cap (default `MAX_ITERATIONS`; pin to `1` to inspect a single sweep). |
| `tolerance` | `float` | `1e-06` | Convergence tolerance (default `TOLERANCE`). |

**Returns**

An `IterationResult` (`adj_values`, `hca_per_field`).

**Example**

```python
from sportsdataverse.mbb.mbb_ncaa_strength import (
    STRENGTH_ADJUSTED_FIELDS,
    compute_league_averages_from_per_game,
    compute_possession_splits,
    run_iterative_adjustment_with_hca,
)

by_name = {t["team_name"]: t for t in teams}
league = compute_league_averages_from_per_game(teams)
splits = {t["team_name"]: compute_possession_splits(t) for t in teams}
result = run_iterative_adjustment_with_hca(
    teams, by_name, STRENGTH_ADJUSTED_FIELDS, league, splits,
)
print(result.hca_per_field["3p"]["hca_off"])
```

### same_school {#same_school}

`same_school(a: 'str', b: 'str') -> 'bool'`

Whether two team-name spellings denote the same school.

Exact match, or both names inside one `team_name_equivalents` class.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `a` | `str` |  | One team-name spelling. |
| `b` | `str` |  | The other team-name spelling. |

**Returns**

`True` if the two names refer to the same school.

**Example**

```python
from sportsdataverse.mbb.mbb_ncaa_data_quality import same_school
same_school("New Orleans", "LSU New Orleans")  # True
same_school("Miami (FL)", "Miami (OH)")        # False
```

### season_slice {#season_slice}

`season_slice(players: 'pl.DataFrame', stints: 'pl.DataFrame') -> 'pl.DataFrame'`

Cut a POOLED fit's players back to ONE season's participants and exposure.

A fit pooled over seasons `t-2 .. t` rates everyone who played in any of
them, and its `off_poss` / `def_poss` are three-season sums. A per-season
published asset must be neither: this inner-joins the players to the
exposure of `stints` (the TARGET season alone), which in one step drops
everyone who did not play that season and restores the season's own
possession counts. Every other column -- coefficients and standard errors,
which are properties of the pooled fit -- is carried through untouched.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `players` | `DataFrame` |  | First element of a `solve_rapm_league` return. |
| `stints` | `DataFrame` |  | The TARGET season's stints only (`aggregate_stints` output), NOT the pooled design. |

**Returns**

`players` restricted to the season's participants, with `off_poss` / `def_poss` recomputed from `stints`.

| col_name | type | description |
|---|---|---|
| `player_id` | String | Unique player identifier. |
| `orapm` | Float64 | Offensive regularized adjusted plus-minus: points contributed per 100 possessions on offense, adjusted for the other 9 players on the floor. |
| `drapm` | Float64 | Defensive regularized adjusted plus-minus: points prevented per 100 possessions on defense (higher is better defense), adjusted for the other 9 players on the floor. |
| `rapm_net` | Float64 | Net RAPM (orapm plus drapm): overall point contribution per 100 possessions. Verified against live data: rapm_net == orapm + drapm exactly. |
| `off_poss` | Int64 | Offensive possessions the player was on court for; the regression weight behind orapm. |
| `def_poss` | Int64 | Defensive possessions the player was on court for; the regression weight behind drapm. |
| `orapm_se` | Float64 | Posterior standard error of orapm (per 100 possessions) from the ridge fit. |
| `drapm_se` | Float64 | Posterior standard error of drapm (per 100 possessions) from the ridge fit. |
| `rapm_net_se` | Float64 | Posterior standard error of rapm_net (per 100 possessions) from the ridge fit. |
| `orapm_se_sampling` | Float64 | Frequentist (sandwich) standard error of the shrunk orapm estimate -- its refit-to-refit repeatability, not an interval for the true effect (see orapm_se); near 0 for a player the ridge holds at zero. |
| `drapm_se_sampling` | Float64 | Frequentist (sandwich) standard error of the shrunk drapm estimate -- its refit-to-refit repeatability, not an interval for the true effect (see drapm_se); near 0 for a player the ridge holds at zero. |
| `rapm_net_se_sampling` | Float64 | Frequentist (sandwich) standard error of the shrunk rapm_net estimate -- its refit-to-refit repeatability, not an interval for the true effect (see rapm_net_se); near 0 for a player the ridge holds at zero. |

**Example**

```python
pooled = stack_seasons({2023: s23, 2024: s24}, 2024, 0.5)
players, info = solve_rapm_league(pooled)
season_2024 = season_slice(players, s24)
```

### select_contains {#select_contains}

`select_contains(root: 'Tag', selector: 'str', text: 'str') -> 'list[Tag]'`

JSoup `root.select(sel + ":contains(text)")`: candidates whose full

text (own + every descendant's) case-insensitively CONTAINS `text` as
a plain substring -- **not** a regex (see the module
docstring's "Critical divergence" note).

JSoup's `:contains()` is documented case-insensitive substring
containment; soupsieve's `:-soup-contains()` (the non-deprecated
spelling of its `:contains()`) is case-SENSITIVE, with no
case-insensitive variant of its own. Reproducing JSoup's actual
semantics therefore needs this helper rather than `:-soup-contains()`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `root` | `Tag` |  | The element to search within. |
| `selector` | `str` |  | A plain (soupsieve-legal) CSS selector for the structural part of the match (everything before `:contains`). |
| `text` | `str` |  | The plain substring each candidate's collapsed text must case-insensitively contain. |

**Returns**

Every `selector` match whose `jsoup_text` case-insensitively contains `text`, in document order.

**Example**

```python
from sportsdataverse.mbb.mbb_ncaa_html import parse_html, select_contains
soup = parse_html("<td>game date:</td><td>Location:</td>")
select_contains(soup, "td", "Game Date:")  # [<td>game date:</td>]
```

### select_matching {#select_matching}

`select_matching(root: 'Tag', selector: 'str', regex: 'str') -> 'list[Tag]'`

JSoup `root.select(sel + ":matches(regex)")`: candidates whose full

text (own + every descendant's) matches `regex`.

Soupsieve has no `:matches()` pseudo-class equivalent, so this runs the
plain structural `selector` first, then filters by `re.search`
over each candidate's `jsoup_text` (own text plus descendants',
matching JSoup's `:matches()` semantics -- as opposed to
`select_matching_own`'s own-text-only `:matchesOwn()`).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `root` | `Tag` |  | The element to search within. |
| `selector` | `str` |  | A plain (soupsieve-legal) CSS selector. |
| `regex` | `str` |  | The pattern each candidate's collapsed text must `re.search`-match. |

**Returns**

Every `selector` match whose `jsoup_text` contains a `regex` match, in document order.

**Example**

```python
from sportsdataverse.mbb.mbb_ncaa_html import parse_html, select_matching
soup = parse_html("<div><p>Home Team</p><p>Away Team</p></div>")
select_matching(soup, "p", r"^Home")  # [<p>Home Team</p>]
```

### select_matching_own {#select_matching_own}

`select_matching_own(root: 'Tag', selector: 'str', regex: 'str') -> 'list[Tag]'`

JSoup `root.select(sel + ":matchesOwn(regex)")`: candidates whose

OWN text only (excluding descendant elements' text) matches `regex`.

JSoup's `Element.ownText()` walks only the element's direct
`TextNode` children, not text nested inside child elements -- the
same distinction bs4 draws between a tag's direct
`bs4.NavigableString` children and its full `.get_text()`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `root` | `Tag` |  | The element to search within. |
| `selector` | `str` |  | A plain (soupsieve-legal) CSS selector. |
| `regex` | `str` |  | The pattern each candidate's own (whitespace-collapsed) text must `re.search`-match. |

**Returns**

Every `selector` match whose own text contains a `regex` match, in document order.

**Example**

```python
from sportsdataverse.mbb.mbb_ncaa_html import parse_html, select_matching_own
soup = parse_html('<div class="card-header">Coach <b>Info</b></div>')
select_matching_own(soup, "div.card-header", r"^Coach")
# [<div class="card-header">Coach <b>Info</b></div>]
```
