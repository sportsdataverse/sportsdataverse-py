---
title: "Men's college basketball — additional Python functions — Models and calculators: transfer_cohort–win_prob"
sidebar_label: "Models and calculators: transfer_cohort–win_prob"
sidebar_position: 17
description: "Men's college basketball — additional Python functions — Models and calculators: transfer_cohort–win_prob — function reference in sdv-py, the SportsDataverse Python package."
---
# Men's college basketball — additional Python functions — Models and calculators: transfer_cohort–win_prob

### transfer_cohort {#transfer_cohort}

`transfer_cohort(rosters: 'pl.DataFrame', *, max_gap: 'int' = 0) -> 'pl.DataFrame'`

One row per transfer: same `player_id`, different `team_id` in

consecutive seasons.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `rosters` | `DataFrame` |  | Frame with `player_id`, `team_id`, `season` (extra columns ignored; one row per player-season-team). |
| `max_gap` | `int` | `0` | Seasons a player may be missing between the two teams. `0` (default) needs consecutive seasons; `1` also finds a transfer who sat out a year. The earlier team is always his latest season in the window, never one before it. |

**Returns**

`player_id: Utf8, from_team_id:Utf8, to_team_id:Utf8, from_season:Int64, to_season:Int64` -- a player transferring twice appears twice.

| col_name | type | description |
|---|---|---|
| `player_id` | String | Unique player identifier. |
| `from_team_id` | String | Unique identifier for from team. |
| `to_team_id` | String | Unique identifier for to team. |
| `from_season` | Int64 | Season the player was on the origin team (from_team_id), as an integer season label taken from the input roster frame. |
| `to_season` | Int64 | Season the player appeared on the destination team (to_team_id); always exactly one more than from_season. |

**Example**

```python
from sportsdataverse.mbb import mbb_box_bpm, transfer_cohort
bpm = mbb_box_bpm([2025, 2026]).filter(pl.col("min") >= 150)
moves = transfer_cohort(bpm.select("player_id", "team_id", "season"))
```

### win_prob_from_margin {#win_prob_from_margin}

`win_prob_from_margin(exp_margin: 'float', *, league: 'str' = 'mens') -> 'float'`

Home win probability from an expected margin (normal-CDF closed form).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `exp_margin` | `float` |  | Expected home-minus-away margin in points. |
| `league` | `str` | `'mens'` | `"mens"` or `"womens"` (selects the fitted margin sigma). |

**Returns**

Probability the home team wins, in `(0, 1)`.

**Example**

```python
from sportsdataverse.mbb.mbb_game_predict import win_prob_from_margin
win_prob_from_margin(5.0)
```
