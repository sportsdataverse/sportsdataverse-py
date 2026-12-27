---
title: "NFL — additional Python functions — Analytics: team_game–win_prob"
sidebar_label: "Analytics: team_game–win_prob"
sidebar_position: 32
description: "NFL — additional Python functions — Analytics: team_game–win_prob — function reference in sdv-py, the SportsDataverse Python package."
---
# NFL — additional Python functions — Analytics: team_game–win_prob

### team_game_pace {#team_game_pace}

`team_game_pace(pbp: 'pl.DataFrame') -> 'pl.DataFrame'`

Per team-game pace + pass-rate-over-expected.

`sec_per_play` is the per-drive elapsed `game_seconds_remaining`
divided by drive plays, averaged over the team's offensive drives
(kneels / spikes / no_plays excluded).  Neutral = `wp` in [0.2, 0.8]
and `half_seconds_remaining` > 120.  `proe` is the mean `pass_oe`
over dropbacks.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | nflverse-format pbp with `game_id` / `season` / `week` / `posteam` / `drive` / `play_type` / `qb_dropback` / `pass_oe` / `game_seconds_remaining` / `wp` / `half_seconds_remaining`. |

**Returns**

One row per `(game_id, season, week, posteam)` with `off_plays`, `sec_per_play`, `neutral_plays`, `neutral_sec_per_play`, `proe`. Empty input yields a zero-row frame with this schema.

| col_name | type | description |
|---|---|---|
| `game_id` | String | nflverse game identifier (Utf8 join key). |
| `season` | Int64 | Season of the game. |
| `week` | Int64 | Week of the game. |
| `posteam` | String | Offense team abbreviation. |
| `off_plays` | Int64 | Offensive plays in the game (kneels, spikes and no_plays excluded). |
| `sec_per_play` | Float64 | Mean over the team's drives of elapsed game clock divided by drive plays. |
| `neutral_plays` | Int64 | Offensive plays in neutral situations (wp in [0.2, 0.8], over 2 minutes left in the half). |
| `neutral_sec_per_play` | Float64 | sec_per_play computed on neutral-situation plays only. |
| `proe` | Float64 | Mean pass_oe over the team's dropbacks in the game (percentage points). |
| `dropbacks` | Int64 | Dropbacks with a non-null pass_oe (the proe denominator). |

**Example**

```python
from sportsdataverse.nfl import load_nfl_pbp
from sportsdataverse.nfl.nfl_gamescript import team_game_pace
pace = team_game_pace(load_nfl_pbp([2023]))
print(pace.sort("sec_per_play").head())
```

### win_prob_from_margin {#win_prob_from_margin}

`win_prob_from_margin(exp_margin: 'float', *, era: 'str' = 'modern') -> 'float'`

Home win probability from an expected margin (Gaussian margin model).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `exp_margin` | `float` |  | Expected home margin in points. |
| `era` | `str` | `'modern'` | Constants era key (supplies `margin_sd`). |

**Returns**

`Phi(exp_margin / margin_sd)` in `[0, 1]`.

**Example**

```python
from sportsdataverse.nfl.nfl_market import win_prob_from_margin
win_prob_from_margin(3.0)
```
