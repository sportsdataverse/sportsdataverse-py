---
title: NHL player projections
sidebar_label: NHL player projections
sidebar_position: 5
description: "How nhl_player_projection works, how it scored on seasons it did not see, and the plan for adding age to the rates."
---

# NHL player projections

`nhl_player_projection(season)` projects a regular season for every NHL skater who played in the last three. Rates and
ice time are weighted averages, the simplest forecast worth using. Games come from a small model that knows his age.
Adding age to the rates comes next; the plan is below.

## Step 1: the weighted average (shipped)

| Piece | How it is projected |
|---|---|
| Goals, assists, shots, hits, blocked shots per 60 minutes | Each of the last three seasons is read against the league rate of that season at the skater's position. The seasons are averaged by ice time, the latest counting most, and hours at the league rate are added. The result is put back on last season's league rate. |
| Ice time a game | The same average, weighted by games. |
| Games | The share of the schedule he plays, from a logistic fit on his shares of the last two seasons, his share of last season's final 30 days, his ice time a game against his position's, whether he played last season, and his age. A skater who left the league counts as 0, so the number includes the chance that he does not play. |

Season totals are the rate times ice time a game times games. The inputs are the `nhl_skater_boxscores` release files and birth dates from the league's bios report.
A rookie has no row, and goalies are not projected.

The weights are in `RATE_WEIGHTS`, `TOI_WEIGHTS` and `GAMES_COEFFICIENTS`.
`tools/fit_nhl_player_projection.py` picked them on 2012-13 to 2021-22 and scores them on 2022-23 to 2025-26.

### The rule

A stat ships only when, for forwards and for defensemen, its squared error on the four held-out seasons is smaller than
that of all three simple alternatives: the rate of his latest season, the plain rate of his three seasons, and the
league's rate. Each gap has to be more than two standard errors, with one cluster per player.

### The result

Squared error of the rate per 60 minutes, weighted by ice time, on 2022-23 to 2025-26 (2,143 forward and 1,140 defense
seasons). Lower is better, and every row passes the rule.

| Position | Stat | Projection | Latest season | Three seasons | League rate |
|---|---|---|---|---|---|
| Forwards | Goals | 0.0885 | 0.1802 | 0.1251 | 0.1521 |
| Forwards | Assists | 0.1302 | 0.2132 | 0.1682 | 0.2961 |
| Forwards | Shots on goal | 1.418 | 2.296 | 1.924 | 4.117 |
| Forwards | Hits | 3.353 | 4.188 | 3.825 | 17.02 |
| Forwards | Blocked shots | 0.360 | 0.596 | 0.477 | 0.820 |
| Defensemen | Goals | 0.0173 | 0.0365 | 0.0300 | 0.0254 |
| Defensemen | Assists | 0.0837 | 0.1292 | 0.1027 | 0.1759 |
| Defensemen | Shots on goal | 0.700 | 1.184 | 0.926 | 1.874 |
| Defensemen | Hits | 1.534 | 1.949 | 1.821 | 6.406 |
| Defensemen | Blocked shots | 0.808 | 1.429 | 1.292 | 1.653 |

Totals over 82 games, counting everyone with a record, by typical miss (root mean squared error). The first version
took games from a linear fit on the last three shares; [the change](#a-better-games-projection) is below.

| Position | Total | Projection | First version | Repeating last season |
|---|---|---|---|---|
| Forwards | Games | 19.8 | 21.7 | 22.8 |
| Forwards | Points | 11.4 | 12.5 | 12.8 |
| Defensemen | Games | 19.5 | 21.2 | 22.4 |
| Defensemen | Points | 8.6 | 9.4 | 9.9 |

The held-out seasons were scored twice. In the first run the grid stopped at 5 hours of league average and the best
value for hits sat on that edge; forward hits then lost to the plain three-season rate. The grid was widened because
of the edge, and the table is the second run.

### Beside a public projection

[Scott Cullen](https://scottcullenhockey.substack.com), a hockey analyst, publishes a projection each September. His
posts invite readers to copy the spreadsheet and use the numbers, so `tools/compare_nhl_projection.py` can read it. Only
the scores are kept here, not his numbers. This is a comparison: nothing was fitted on it, and it covers seasons
the table above had already used.

Typical miss (root mean squared error) over 2023-24 to 2025-26, on the skaters both projected. He lists the 400 or so he
expects to score most. A gap within two standard errors is a tie.

| | Everyone both projected: ours | His | Better | Last season's 250 top scorers: ours | His | Better |
|---|---|---|---|---|---|---|
| Skater seasons | 1,154 | | | 737 | | |
| Points a game | 0.159 | 0.157 | tie | 0.167 | 0.166 | tie |
| Points | 15.3 | 15.8 | tie | 15.7 | 16.5 | ours |
| Goals | 7.2 | 7.5 | ours | 7.5 | 7.9 | ours |
| Assists | 10.3 | 10.7 | ours | 10.7 | 11.3 | ours |
| Games | 18.4 | 17.1 | his | 14.5 | 14.2 | tie |
| Shots on goal | 44.2 | 48.5 | ours | 42.6 | 48.5 | ours |
| Hits | 30.7 | 30.9 | tie | 28.7 | 29.8 | ours |
| Blocked shots | 20.5 | 20.2 | tie | 17.9 | 18.7 | tie |

On how well a skater produces when he plays, the two are level. He still knows more about who will play: an analyst in
September can know who is hurt, who has retired and who has a place in the lineup. His own choice of whom to list helps
him too, so the second group, which neither projection picked, is the fairer one. Both miss in opposite directions: ours
runs 2 points low over a season and his 5 high.

This is the second reading. In the first, with the linear games fit, ours missed by 20.8 games and 17.0 points, and his
total was the better one. That result is why the games projection was rebuilt, so the table shows what the change was
worth and is not a fresh test. The test is the one below, on seasons and by a rule fixed beforehand.

### A better games projection

The rule was written before any score on a season past 2021-22. The candidate gives the share of the schedule a skater plays from
the shares of his last two seasons, his share of the last 30 days of last season, his ice time a game against his
position's, whether he played last season, and his age in whole years. It was chosen on 2012-13 to 2021-22, each season
predicted from the other nine. It replaces the linear fit on the last three shares only when all three hold:

1. On 2026-27 up to December 22, which nothing here has used, its squared error on the share of games played is smaller
   by more than two standard errors, one cluster per player, and at neither position larger.
2. The same on 2022-23 to 2025-26, at each position on its own. Other choices have used those seasons; this one has not.
3. Points over 82 games miss by no more than before at either position, on 2022-23 to 2025-26.

**It passed all three** and has replaced the linear fit. Typical miss in games of 82, and the gap in squared error on
the share with its standard error:

| Seasons | Skaters | Skater seasons | Now | First version | Gap |
|---|---|---|---|---|---|
| 2026-27 up to December 22 | All | 1,196 | 20.1 | 21.5 | -0.0092 ± 0.0022 |
| 2026-27 up to December 22 | Forwards | 789 | 19.8 | 21.8 | -0.0126 ± 0.0029 |
| 2026-27 up to December 22 | Defensemen | 407 | 20.5 | 21.0 | -0.0026 ± 0.0031 |
| 2022-23 to 2025-26 | Forwards | 3,231 | 19.8 | 21.7 | -0.0113 ± 0.0013 |
| 2022-23 to 2025-26 | Defensemen | 1,700 | 19.5 | 21.2 | -0.0104 ± 0.0015 |

On defensemen this season the gain is within its error. Points over 82 games miss by less at both positions: 11.4
against 12.5 for forwards and 8.6 against 9.4 for defensemen. What drives it: a regular in the lineup who finished last
season in uniform keeps playing, and each extra year of age lowers the chance.

## Step 2: age (planned)

The rates do not know how old a player is, and it shows. On the tuning seasons, actual minus projected rate, in
percent of the league rate, by age on October 1:

| Age | Skater seasons | Did not play | Goals | Assists | Shots on goal |
|---|---|---|---|---|---|
| 18 to 21 | 687 | 10% | +6.0 ± 2.2 | +6.4 ± 1.9 | +2.7 ± 0.8 |
| 22 to 24 | 2,568 | 21% | +2.6 ± 1.4 | +1.4 ± 0.9 | +2.2 ± 0.5 |
| 25 to 27 | 3,095 | 35% | -2.3 ± 1.1 | +0.1 ± 0.9 | -0.6 ± 0.4 |
| 28 to 30 | 2,361 | 35% | -4.4 ± 1.3 | -3.2 ± 0.9 | -2.4 ± 0.5 |
| 31 to 33 | 1,551 | 43% | -10.3 ± 1.6 | -6.2 ± 1.3 | -4.6 ± 0.6 |
| 34 and up | 1,574 | 65% | -12.9 ± 1.7 | -9.2 ± 1.3 | -5.5 ± 0.7 |

The same table shows the trap. Two thirds of the skaters 34 and older did not play the next season, and they were not
a random two thirds: the ones who declined most are missing. A curve drawn through the players who stayed is too flat.

**Two numbers, not one.** They answer different questions and need different methods.

- *The projection's age term* is the expected rate of a skater **if he plays**, which is what the projection is scored
  on. It is fitted on the players who did play, with the chance of not playing kept in the games projection.
- *The aging curve*, what age does to a player, needs the seasons that were never played. They are filled in by
  multiple imputation: a model of a player's rate with a player effect and an age term, several draws for each missing
  season, one curve per draw, and the spread between draws counted in the error. This follows
  [Schuckers, Lopez and Macdonald](https://link.springer.com/article/10.1007/s10479-022-05127-y), who worked on NHL
  players.

**Data.** Birth dates come from the league's bios report (`nhl_stats_rest_skater_report(report="bios")`), which has one
for all 2,996 skaters since 2009-10. The release files have none, so they would need a small table of their own.

**Order of work.**

1. Add an age term per position and stat to the rates. Tune on 2012-13 to 2021-22. (Games have theirs already.)
2. Score it on seasons this page has not used. For the rates 2026-27 is the clean one: only its games have been read.
3. Fit the imputed curve, and check it by hiding seasons that were played and seeing whether the filled-in values
   match them.

**The rule for the age term.** It ships for a stat when its error is smaller than the weighted average's by more than two
standard errors at both positions together, and no age group in the table gets worse by more than two.

## Open questions

- **Publishing projections.** The function runs on a user's machine. A table on a site or a release file is a separate
  decision.
- **PWHL.** Three seasons are complete, so there is nothing to tune on and then test. The NHL's weights can be tried
  once a fourth season ends.
- **Ranges.** The projection is one number. A range needs the spread of the misses by how much record a player has.
