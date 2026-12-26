---
title: "Soccer (all) — additional Python functions — Analytics"
sidebar_label: "Analytics"
sidebar_position: 4
description: "Soccer (all) — additional Python functions — Analytics — function reference in sdv-py, the SportsDataverse Python package."
---
# Soccer (all) — additional Python functions — Analytics

### soccer_game_story {#soccer_game_story}

`soccer_game_story(summaries: 'dict | list[dict]', *, return_as_pandas: 'bool' = False) -> 'dict[str, pl.DataFrame] | dict[str, pd.DataFrame]'`

How the winner won it, for one or many soccer matches: edges in goals, the moment, halves, runs, performers.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `summaries` | `dict \| list[dict]` |  | One raw ESPN match summary or a list of them (`espn_soccer_summary(league, event_id, return_parsed=False)`), any league. |
| `return_as_pandas` | `bool` | `False` | Return pandas frames instead of polars. |

**Returns**

`{"summary", "edges", "moment", "periods", "runs", "performers"}`, the frames of `~sportsdataverse._common.game_story.GAME_STORY_SCHEMAS`: the goals by kind (adding up to the margin exactly) and shots on target, in goals and ranked; the winner's go-ahead-for-good goal (`rule` `deciding_score`); `H1`, `H2`, `ET1`, `ET2`; each side's largest unanswered run of goals; the goals-plus-assists leader. A summary without both teams' final score is skipped; one without a game id is skipped with a `UserWarning`.

`summary`:

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | The match's ESPN event id. |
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
| `game_id` | Int64 | The match's ESPN event id. |
| `winner_team_id` | Int64 | Winning team's id (null on a tie, where the edges read from the home side's view). |
| `loser_team_id` | Int64 | Losing team's id (null on a tie). |
| `edge` | String | Edge name. Accounting: open_play_goals, set_piece_goals (direct free kicks and goals following a corner or set piece), penalty_goals, own_goals_for; together the margin exactly. Split: shots_on_target, priced at the match's goals per shot on target. |
| `kind` | String | accounting for edges that split the game between them (their points_worth add up to the margin, exactly or nearly; see the function's docstring), split for overlapping cuts. |
| `unit` | String | Always goals: the scoring unit the edges are priced in. |
| `winner_value` | Float64 | Winner's value for the edge in the edge's own unit: points for a points edge, a rate for a rate edge. |
| `loser_value` | Float64 | Loser's value for the edge, in the same unit as winner_value. |
| `points_worth` | Float64 | The winner's edge in the sport's scoring unit: the winner's points from the edge less the loser's. Positive favors the winner. |
| `rank` | Int64 | Rank of the edge within the game by points_worth, 1 = largest; equal worths keep the edge list's order. |

`moment`:

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | The match's ESPN event id. |
| `play_id` | Int64 | ESPN key-event id of the deciding goal (null for a shootout's closing row). |
| `order` | Int64 | The play's position in the game's play order. |
| `period` | Int64 | Period of the play. |
| `clock` | String | Game clock of the play as the source shows it. |
| `team_id` | Int64 | Team of the play: the event's team (hockey), the batting team (baseball), the scoring team (soccer). |
| `text` | String | Play description as the source writes it. |
| `wpa` | Float64 | Home win probability after the play less before it. |
| `winner_wpa` | Float64 | The same change from the winner's side (null on a tie). |
| `home_score` | Int64 | Home score after the play. |
| `away_score` | Int64 | Away score after the play. |
| `rule` | String | Always deciding_score: no in-game win-probability model ships for this league, so the moment is the winner's go-ahead-for-good score. |

`periods`:

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | The match's ESPN event id. |
| `period` | Int64 | Period number, from 1; overtimes follow regulation. |
| `period_label` | String | H1, H2, then ET1, ET2 for extra time (a penalty shootout is not a period). |
| `is_overtime` | Boolean | True for a period after regulation. |
| `home_pts` | Int64 | Home points in the period: its last running score less the previous period's. |
| `away_pts` | Int64 | Away points in the period. |
| `home_cum` | Int64 | Home running score at the end of the period. |
| `away_cum` | Int64 | Away running score at the end of the period. |

`runs`:

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | The match's ESPN event id. |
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
| `game_id` | Int64 | The match's ESPN event id. |
| `team_id` | Int64 | Team of the top performer. |
| `player_id` | Int64 | The side's top performer's player id. |
| `player_name` | String | Player's display name. |
| `metric` | String | Always goals_assists: goals plus assists, the metric the performer is chosen by. |
| `value` | Float64 | The player's goals plus assists from the goal events (ties go to goals). |

**Example**

```python
from sportsdataverse.soccer.soccer_espn_ext import espn_soccer_summary
from sportsdataverse.soccer.soccer_game_story import soccer_game_story
story = soccer_game_story(espn_soccer_summary("eng.1", event_id=704279, return_parsed=False))
story["edges"]

# A matchday

from sportsdataverse.soccer.soccer_espn_ext import espn_soccer_scoreboard
day = espn_soccer_scoreboard("eng.1", dates="20250525", return_parsed=False)
ids = [e["id"] for e in day["events"]]
soccer_game_story([espn_soccer_summary("eng.1", event_id=i, return_parsed=False) for i in ids])
```

### soccer_team_xg {#soccer_team_xg}

`soccer_team_xg(team_stats: 'pl.DataFrame', *, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Estimate each team's expected goals from its box score.

For leagues that publish no shot locations. Every shot counts 0.0991 goals and every penalty kick 0.7876, so the
number says how much a side shot, not how good its chances were. Shots on target are left out on purpose: counting
them more made the estimate worse in all three American leagues it was tested on. Own goals are never included.
Where a league has expected goals from shot locations (American Soccer Analysis for the American leagues), use
those: a match here is off by about 0.4 goals a team.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `team_stats` | `DataFrame` |  | The `team_stats` frame of `espn_soccer_summary`, one row per team. Several matches may be stacked when a `game_id` column tells them apart. |
| `return_as_pandas` | `bool` | `False` | Return pandas instead of polars. |

**Returns**

`team_stats` with `team_xg` added. It is null when the match has no box score, which ESPN sends as zeros for both teams, or when a count is missing.

| col_name | type | description |
|---|---|---|
| `team_id` | Int64 | ESPN identifier of the team the row belongs to. |
| `team_name` | String | Full display name of the team. |
| `team_abbreviation` | String | Short abbreviation of the team (e.g., "ARS"). |
| `home_away` | String | Whether the team was the home or away side, as "home" or "away". |
| `fouls_committed` | String | Total number of fouls committed by the team during the match. |
| `yellow_cards` | String | Total number of yellow cards received by the team during the match. |
| `red_cards` | String | Total number of red cards received by the team during the match. |
| `offsides` | String | Total number of offside calls against the team during the match. |
| `won_corners` | String | Total number of corner kicks earned by the team during the match. |
| `saves` | String | Total number of saves made by the team's goalkeepers during the match. |
| `possession_pct` | String | Percentage of total ball possession time held by the team during the match. |
| `total_shots` | String | Total number of shot attempts taken by the team during the match. |
| `shots_on_target` | String | Number of the team's shot attempts that were on target, requiring a save or resulting in a goal. |
| `shot_pct` | String | Percentage of the team's shot attempts that were on target during the match. |
| `penalty_kick_goals` | String | Number of goals scored by the team from penalty kicks during the match. |
| `penalty_kick_shots` | String | Number of penalty kick attempts taken by the team during the match. |
| `accurate_passes` | String | Number of passes completed successfully by the team during the match. |
| `total_passes` | String | Total number of passes attempted by the team during the match. |
| `pass_pct` | String | Percentage of passes attempted by the team that were completed successfully. |
| `accurate_crosses` | String | Number of crosses into the opponent's area completed successfully by the team. |
| `total_crosses` | String | Total number of crossing attempts made by the team during the match. |
| `cross_pct` | String | Percentage of the team's crossing attempts that were accurate during the match. |
| `total_long_balls` | String | Total number of long-ball passes attempted by the team during the match. |
| `accurate_long_balls` | String | Number of long-ball passes completed successfully by the team during the match. |
| `longball_pct` | String | Percentage of long-ball attempts by the team that were accurate during the match. |
| `blocked_shots` | String | Number of the team's own shots that the opponent blocked. |
| `effective_tackles` | String | Number of tackles by the team that successfully dispossessed the opposing player. |
| `total_tackles` | String | Total number of tackles attempted by the team during the match. |
| `tackle_pct` | String | Percentage of the team's tackle attempts that were effective in winning possession. |
| `interceptions` | String | Number of opponent passes the team intercepted during the match. |
| `effective_clearance` | String | Number of defensive clearances that successfully removed the ball from the danger area for the team. |
| `total_clearance` | String | Total number of defensive clearances made by the team during the match. |
| `team_xg` | Float64 | Team's expected goals estimated from its shots and penalties. Own goals are left out. Null when the match has no box score. |

**Example**

```python
from sportsdataverse.soccer import espn_soccer_summary, soccer_team_xg
stats = espn_soccer_summary("usa.usl.l1", 723387)["team_stats"]
print(soccer_team_xg(stats).select("team_name", "team_xg"))
```
