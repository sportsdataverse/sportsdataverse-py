---
title: Hockey league translation
sidebar_label: Hockey league translation
sidebar_position: 8
description: "What a point in one hockey league is worth in another: the method, the rule it had to pass and the result."
---

# Hockey league translation

A skater scores a point a game in the OHL. What should he score in the AHL next season? This page answers that for the
NHL and the leagues [chained to it](./hockey-player-crosswalk.md#what-the-leagues-share).

## The rule

Written before any factor was fitted. Fitted on moves into a league up to 2022-23; scored once on moves into a league in
2023-24, 2024-25 and 2025-26: skaters with 20 games or more in one league and 10 or more in another the season after.

The translated points a game, weighted by games in the new league, must have a smaller squared error than each of these,
by more than two standard errors with one cluster per player:

1. **The old rate, unchanged.**
2. **The newcomers' average:** what skaters of his position who came from another league scored there before.
3. **The league averages:** his old rate times the ratio of the two leagues' average rates.

And for no pair of leagues with 100 or more held-out moves may it be worse than any of the three by more than two
standard errors. The same is asked of goals and of assists; one that fails is not offered.

## The method

`hockey_league_translation(crosswalk, league, season)` reads last season's skaters from
[the crosswalk](./hockey-player-crosswalk.md) and gives each a goals and an assists rate in the new league. Points are
the two added up.

```text
expected = w × his rate × level(new) / level(old)  +  (1 − w) × usual(new, position) × source(old)
w        = games / (games + games_of_usual)
```

- **Level** says how easy it is to score in a league. One number a league and stat, so two leagues that share few
  players are compared through the leagues between them.
- **Usual** is what forwards and defensemen who came from another league scored there. **Source** raises or lowers it
  by the league a skater comes from: one sent down by an NHL team is a better newcomer than one called up from the ECHL.
- **w** grows with the games behind his rate. His own rate and the usual one count the same at 56 games for goals and
  44 for assists.

The numbers are least squares on 12,535 moves into a league from 2010-11 to 2022-23, weighted by games in the new
league, with a weak pull toward no difference. Three additions were tried on those seasons, each predicted from the
others, and left out: a growth term for each position changed nothing, scaling by the league averages first made it
worse, and a curve in place of a straight line on his rate gained a tenth of a percent.

## The result

**It passed.** 3,685 moves of 2,794 skaters in 2023-24 to 2025-26, scored once. Typical miss (root mean squared error)
a game, and the gap in squared error against each alternative with its standard error:

| Stat | Translated | Old rate, unchanged | Newcomers' average | League averages |
|---|---|---|---|---|
| Points | 0.254 | 0.523 (-0.209 ± 0.007) | 0.317 (-0.036 ± 0.002) | 0.494 (-0.179 ± 0.006) |
| Goals | 0.118 | 0.227 (-0.037 ± 0.002) | 0.140 (-0.006 ± 0.0005) | 0.215 (-0.032 ± 0.001) |
| Assists | 0.170 | 0.329 (-0.080 ± 0.003) | 0.205 (-0.013 ± 0.001) | 0.312 (-0.068 ± 0.002) |

None of the six pairs with 100 of those moves was worse than an alternative by more than two standard errors.

Points a game of the same moves, by pair:

| From | To | Moves | In the old league | Translated | What they scored | Miss | Newcomers' average misses by |
|---|---|---|---|---|---|---|---|
| AHL | NHL | 377 | 0.66 | 0.32 | 0.27 | 0.137 | 0.139 |
| NHL | AHL | 237 | 0.21 | 0.55 | 0.61 | 0.222 | 0.302 |
| ECHL | AHL | 176 | 0.63 | 0.31 | 0.25 | 0.143 | 0.215 |
| AHL | ECHL | 132 | 0.22 | 0.63 | 0.72 | 0.273 | 0.281 |
| GOJHL | OJHL | 128 | 0.59 | 0.49 | 0.52 | 0.237 | 0.289 |
| AJHL | BCHL | 114 | 0.64 | 0.58 | 0.55 | 0.239 | 0.274 |
| OHL | AHL | 99 | 1.10 | 0.42 | 0.39 | 0.183 | 0.204 |
| WHL | AHL | 79 | 1.19 | 0.38 | 0.41 | 0.211 | 0.231 |

**Two weak spots.** From the AHL to the NHL it is no better than the newcomers' average, and it runs high by 0.05 points
a game, 4 over a season. And moves between the NHL, AHL and ECHL lean the same way: skaters going up score a little
less than their number, skaters going down a little more. A term for the pair itself is the next thing to try, on seasons
after 2025-26, because these have now been read.

### What it means for one skater

A forward with 60 games at a point a game (0.4 goals, 0.6 assists), in points a game:

| From | In the NHL | In the AHL | Past moves to the NHL | Past moves to the AHL |
|---|---|---|---|---|
| AHL | 0.42 | | 1,853 | |
| OHL | 0.27 | 0.43 | 90 | 450 |
| QMJHL | 0.26 | 0.41 | 37 | 270 |
| WHL | 0.25 | 0.39 | 76 | 392 |
| ECHL | 0.22 | 0.41 | 3 | 882 |

**It answers "if he plays there".** The fit only saw skaters a club chose to move, so a skater no club would have moved
should do worse than his number. `past_moves` says how many skaters stand behind a pair. Where it is near 0, as from a
junior B league to the NHL, the number is a chain of comparisons and not a forecast.

It does not know a skater's age, new team or ice time. Goalies are not covered, nor is the PWHL, which shares no players
with the rest.

`tools/fit_hockey_league_translation.py` fits and scores it; the numbers are in
`sportsdataverse/hockeytech/models/hockey_league_translation.json`.
