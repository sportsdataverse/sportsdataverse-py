---
title: "College football — additional Python functions — stats.ncaa.org"
sidebar_label: "stats.ncaa.org"
sidebar_position: 4
description: "College football — additional Python functions — stats.ncaa.org — function reference in sdv-py, the SportsDataverse Python package."
---
# College football — additional Python functions — stats.ncaa.org

### add_ep_wp {#add_ep_wp}

`add_ep_wp(df: "Union[pl.DataFrame, 'pd.DataFrame']", *, completed: 'bool | None' = None, return_as_pandas: 'bool' = False) -> "Union[pl.DataFrame, 'pd.DataFrame']"`

Add expected points and win probability to the NCAA cfbfastR play frame.

Scores `~sportsdataverse.cfb.cfb_ncaa_cfbfastr.to_cfbfastr` output with the
bundled CFB `ep_model` and the spread-free `wp_naive` booster (stats.ncaa.org has no
betting line), unchanged, through the same overtime correction the ESPN processor
applies (`~sportsdataverse.cfb.cfb_wp_overtime.adjust_wp`). A play's end state is
the next live play's start state in the same game; scoring plays, tries, kickoffs, the
end of a half and the end of the game follow the ESPN processor's rules (module
docstring). Rows keep their order; several games may be passed at once.

**Timeouts.** stats.ncaa.org publishes no timeouts-remaining, so they are counted from the
"Timeout <team>" rows the way the ESPN processor counts ESPN's: 3 per team per half and 1
per overtime window (`~sportsdataverse.cfb.model_vars.OT_SHARED_TIMEOUT_FROM`), an
adjacent repeat of the same row counted once, never below 0. The team comes from
`timeout_team` when the frame has it, else from `play_text`; a row naming neither
team ("Timeout Other") is not charged.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `df` | `pl.DataFrame \| pd.DataFrame` |  | `to_cfbfastr` output for one or more games, in game order. Needs `game_id`, `season`, `period`, `clock.minutes`, `clock.seconds`, `pos_team`, `def_pos_team`, `home`, `down`, `distance`, `yards_to_goal`, `pos_team_score`, `def_pos_team_score` (both after the play), `play_type` and `kickoff_play`; `ot_synthesized`, `game_completed`, `timeout_team` and `play_text` are read when present. |
| `completed` | `bool \| None` | `None` | Whether every game in `df` is over. `None` (the default) decides per game: over when `game_completed` is set (see `to_cfbfastr`), or, with the score not tied, the last printed clock reads 0:00 in the fourth quarter or later and no touchdown waits on its try. A game still in overtime, or owed an untimed down at 0:00, can read over: pass `False` while it is live. A completed game's last play settles on the final score; in a game in progress an unresolved transition (no later live play yet) leaves `ep_after` / `wp_after` (and EPA / WPA) null, though a scoring play keeps its points and an overtime try its overtime value, and the latest clock stays where it stood. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

`df` with these columns added (named as the cfbfastR / ESPN-path release names them; the WP columns are the ESPN processor's `*_naive` quantities). A row with no usable state (no offense, or no down / distance / yards to goal) carries the play before it with EPA and WPA 0; an empty frame returns with the columns added and zero rows.

| col_name | type | description |
|---|---|---|
| `ep_before` | Float64 | Expected points of the offense at the snap (kickoff from the touchback spot; try 0.92). An overtime snap outside a two-point shootout takes the overtime drive model's P(touchdown) x 7 + P(field goal) x 3 at its down, distance and yards to goal (4.67 at 1st and 10 from the 25), as the ESPN path does. |
| `ep_after` | Float64 | Expected points of the same offense after the play: the next live snap's EP (negated on a change of possession), the points on a scoring play or try, 0 at the end of a half and after an overtime possession that does not score; null on an unresolved transition (no later live play yet in a game not over), so a made field goal still carries 3. |
| `EPA` | Float64 | ep_after - ep_before; 0 on a timeout, period marker or other dead ball; null where ep_after is. |
| `wp_before` | Float64 | Offense win probability at the snap from wp_naive (no spread); timeouts counted from the page's "Timeout <team>" rows, starting at 3 per team per half and 1 per overtime window, each named timeout charging its team once (an adjacent repeat counts once, never below 0); a try holds the expected board at the ensuing kickoff. |
| `wp_after` | Float64 | Offense win probability after the play (the next live snap's WP from this offense's view); 1 or 0 (0.5 on a tie) once the game is over and no live play follows; an overtime try in a game not over carries the overtime rules' value; null on any other unresolved transition (no later live play yet in a game not over). |
| `wpa` | Float64 | wp_after - wp_before; 0 on a timeout, period marker or other dead ball; null where wp_after is. |
| `def_wp_before` | Float64 | Defense win probability at the snap (1 - wp_before). |
| `def_wp_after` | Float64 | Defense win probability after the play (1 - wp_after). |
| `home_wp_before` | Float64 | Home team win probability at the snap. |
| `away_wp_before` | Float64 | Away team win probability at the snap. |
| `home_wp_after` | Float64 | Home team win probability after the play. |
| `away_wp_after` | Float64 | Away team win probability after the play. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | When a required column is missing; every missing one is named. |

**Example**

```python
from sportsdataverse.cfb import add_ep_wp, parse_cfb_ncaa_pbp, to_cfbfastr
pbp = parse_cfb_ncaa_pbp(open("play_by_play_5362431.html").read(), contest_id=5362431)
plays = add_ep_wp(to_cfbfastr(pbp, season=2024))
print(plays.select("play_type", "ep_before", "EPA", "wp_before", "wpa").head())

# Offense EPA per play

import polars as pl
plays.group_by("pos_team").agg(pl.col("EPA").mean())
```

### cfb_ncaa_player_defense {#cfb_ncaa_player_defense}

`cfb_ncaa_player_defense(pbp: 'pl.DataFrame', *, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Tackles for loss, sacks, hurries, breakups, forced fumbles and recoveries per player, from the play text.

One row per player credited with at least one of them in a game. The credits follow the official
scoring, and match the official team totals of 180 games from 2014 to 2019 in 92 to 99 percent of
team-games, by statistic. Where they differ, the text usually names nobody or the box was corrected later.

* A tackle for loss is a rush, completion or sack that lost yards. Two tacklers get an assisted one each,
  worth half in `tfl` and `tfl_yards`. Sacks are shared the same way.
* The sacker is credited with the fumble when the text of a sack names nobody else, as the official box does.
* A recovery counts only when the ball changed hands. On kickoffs, punts and returns the credits go by the
  team that had the ball at the fumble, so kick coverage and turnover returns are included.
* Plays wiped out by a penalty count for nothing. Credits the text gives to nobody by name, to "TEAM" or
  to the school ("(New Haven)") are on a `TEAM` row.

Tackles are not counted: the text and the official box differ by a tackle or two in most games.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | Play frame of one or more games, from `~sportsdataverse.cfb.cfb_ncaa_pbp.parse_cfb_ncaa_pbp` with its `contest_id` given. |
| `return_as_pandas` | `bool` | `False` | Return a `pandas.DataFrame` instead of `polars`. |

**Returns**

One row per game, team and credited player, in order of the first credit. Names are as the page prints them. A game whose drives do not name two teams has no rows. |col_name |types | |:-----------------|:-------| |contest_id |str | |team |str | |player |str | |solo_tfl |int | |assist_tfl |int | |tfl |float | |tfl_yards |float | |sacks |float | |sack_yards |float | |qb_hurries |int | |pass_breakups |int | |forced_fumbles |int | |fumble_recoveries |int |

| col_name | type | description |
|---|---|---|
| `contest_id` | String | stats.ncaa.org contest id, as text. |
| `team` | String | Team the player was defending for, as the page's drive titles name it. |
| `player` | String | Defender's name as the page prints it. TEAM holds the credits the text gives to nobody by name. |
| `solo_tfl` | Int64 | Tackles for loss the player made alone. |
| `assist_tfl` | Int64 | Tackles for loss the player shared with one teammate. |
| `tfl` | Float64 | Tackles for loss, with a shared one counted as half. Sacks that lost yards are included. |
| `tfl_yards` | Float64 | Yards lost on the player's tackles for loss, halved when shared. |
| `sacks` | Float64 | Sacks, with a shared one counted as half. |
| `sack_yards` | Float64 | Yards lost on the player's sacks, halved when shared. |
| `qb_hurries` | Int64 | Quarterback hurries the play text credits to the player. |
| `pass_breakups` | Int64 | Passes the player broke up. |
| `forced_fumbles` | Int64 | Fumbles the play text credits to the player, or lost on a sack that names only the sacker. |
| `fumble_recoveries` | Int64 | Opponent fumbles the player recovered. A team falling on its own fumble does not count. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | `pbp` lacks a column the credits are read from, as release files built by an older version do. |

**Example**

```python
from sportsdataverse.cfb import cfb_ncaa_player_defense, parse_cfb_ncaa_pbp
pbp = parse_cfb_ncaa_pbp(open("contest_5362535.html").read(), contest_id=5362535)
cfb_ncaa_player_defense(pbp).sort("tfl", descending=True)

# Team totals

cfb_ncaa_player_defense(pbp).group_by("team").sum()
```
