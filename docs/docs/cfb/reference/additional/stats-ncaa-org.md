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
| `completed` | `bool \| None` | `None` | Whether every game in `df` is over. `None` (the default) decides per game: over when `game_completed` is set (see `to_cfbfastr`), or, with the score not tied, the last printed clock reads 0:00 in the fourth quarter or later and no touchdown waits on its try. A game still in overtime, or owed an untimed down at 0:00, can read over: pass `False` while it is live. A completed game's last play settles on the final score; a game in progress leaves its latest play's `ep_after` / `wp_after` (and EPA / WPA) null, since what it led to is not on the page yet, and its latest clock where it stood. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

`df` with these columns added (named as the cfbfastR / ESPN-path release names them; the WP columns are the ESPN processor's `*_naive` quantities). A row with no usable state (no offense, or no down / distance / yards to goal) carries the play before it with EPA and WPA 0; an empty frame returns with the columns added and zero rows. | col_name | type | description | |---|---|---| | ep_before | Float64 | Expected points of the offense at the snap (kickoff: from the touchback spot; try: 0.92). | | ep_after | Float64 | Expected points of the same offense after the play: the next live play's EP (negated on a change of possession), the points scored on a scoring play or try, 0 at the end of a half and after an overtime possession that does not score. | | EPA | Float64 | `ep_after - ep_before`; 0 on a timeout, period marker or other dead ball. | | wp_before | Float64 | Offense win probability at the snap (`wp_naive`, timeouts counted from the page; a try: the expected board at the ensuing kickoff, or the overtime rules' value in overtime). | | wp_after | Float64 | Offense win probability after the play (next live play's WP from this offense's view; 1, 0 or 0.5 for a tie on a completed game's last play). | | wpa | Float64 | `wp_after - wp_before`; 0 on a dead ball. | | def_wp_before | Float64 | `1 - wp_before`. | | def_wp_after | Float64 | `1 - wp_after`. | | home_wp_before | Float64 | Home team win probability at the snap. | | away_wp_before | Float64 | Away team win probability at the snap. | | home_wp_after | Float64 | Home team win probability after the play. | | away_wp_after | Float64 | Away team win probability after the play. |

| col_name | type | description |
|---|---|---|
| `ep_before` | Float64 | Expected points of the offense at the snap (kickoff from the touchback spot; try 0.92). |
| `ep_after` | Float64 | Expected points of the same offense after the play: the next live snap's EP (negated on a change of possession), the points on a scoring play or try, 0 at the end of a half and after an overtime possession that does not score; null on a game in progress's latest play. |
| `EPA` | Float64 | ep_after - ep_before; 0 on a timeout, period marker or other dead ball. |
| `wp_before` | Float64 | Offense win probability at the snap from wp_naive (no spread); timeouts counted from the page's "Timeout <team>" rows, starting at 3 per team per half and 1 per overtime window, each named timeout charging its team once (an adjacent repeat counts once, never below 0); a try holds the expected board at the ensuing kickoff. |
| `wp_after` | Float64 | Offense win probability after the play (the next live snap's WP from this offense's view); on a completed game's last play 1 or 0, or 0.5 on a tie; null on a game in progress's latest play. |
| `wpa` | Float64 | wp_after - wp_before; 0 on a timeout, period marker or other dead ball. |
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
