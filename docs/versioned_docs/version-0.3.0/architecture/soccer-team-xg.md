---
title: Soccer team expected goals
sidebar_label: Soccer team expected goals
sidebar_position: 6
description: "Expected goals of a soccer team from its box score alone: the rule, the sources and the result."
---

# Soccer team expected goals from a box score

Most leagues give no shot locations, so a shot-by-shot expected goals model can't score them. ESPN's box score still
counts each team's shots, shots on target and penalties. This page asks how much expected goals that box score holds.

## The rule

Written on December 26, 2026, before any number was fitted or compared.

**The estimate.** A team's expected goals in a match are a sum of three products:

`on_target × shots on target + other × the other shots + penalty × penalty kicks`

Penalty kicks are taken out of the shots on target first, the missed ones too, because a keeper saves most of those.
Penalties of a shoot-out are not part of the match. Own goals are not expected goals. A match in which ESPN has
no shots for either team has no box score, and a match in which a team scored more goals than it had shots on target
has a broken one. Neither is used.

**Three ways to set the weights**, all on the 2022-23 and 2023-24 seasons of the Premier League, La Liga, the Bundesliga,
Serie A and Ligue 1, from goals alone. No expected goals of any provider are used in the fit.

1. *One value*: every shot is worth the same.
2. *Same match*: the two weights that best explain the goals of the same match (Poisson, identity link, no negative
   weight).
3. *Other matches*: the two weights that best explain a team's goals in its other matches of the season, from its shots
   in every other match by date to its goals in the rest, and the other way round (the same Poisson fit). The two are then scaled so that all matches together give
   the goals scored. A shot on target is partly luck, and luck does not carry over to other matches.

The penalty weight is the share of penalties scored in the same seasons.

**Choosing one.** The one with the smallest mean absolute error against the public expected goals of American Soccer
Analysis on Major League Soccer and the NWSL, 2024 season.

**The test**, once, on matches used in neither step:

| Data | Compared with |
|---|---|
| The five European leagues, 2024-25 | Goals |
| Major League Soccer, the NWSL and the USL Championship, 2025 | American Soccer Analysis, team expected goals |
| The five European leagues, 2015-16 | StatsBomb open data, the sum of the shots' expected goals |

The function ships only if all three hold:

1. On 2024-25, all expected goals together are within 3% of all goals scored, own goals aside.
2. In each of the three American leagues and in the 2015-16 season, the rank correlation with the public expected goals
   over all team matches is at least 0.70.
3. In each of those four, the mean absolute error against the public expected goals is smaller than that of the goals
   themselves, and, if the one-value estimate was not chosen, smaller than that of the one-value estimate. Each gap has
   to be more than two standard errors, with one cluster per match.

## The result

Fitted and tested on December 26, 2026, with the rule above unchanged. All three conditions hold, so
`soccer_team_xg()` ships with the *one value* weights:

| | Shot on target | Other shot | Penalty kick |
|---|---|---|---|
| One value (chosen) | 0.0991 | 0.0991 | 0.7876 |
| Same match | 0.2901 | 0.0003 | 0.7876 |
| Other matches | 0.2452 | 0.0235 | 0.7876 |

The fit used 6,716 team matches and 1,064 penalties. ESPN had no box score for 418 of the 7,148 team matches of those
two seasons, and 14 more had a broken one.

The errors are mean absolute errors in goals per team and match, against the public expected goals. The 2024 row made
the choice; the others are the test.

| Matches | Team matches | One value | Same match | Other matches | Goals |
|---|---|---|---|---|---|
| MLS and NWSL, 2024 (the choice) | 1,234 | **0.389** | 0.459 | 0.406 | 0.807 |
| Major League Soccer, 2025 | 1,068 | **0.404** | 0.461 | 0.413 | 0.853 |
| NWSL, 2025 | 378 | **0.350** | 0.453 | 0.399 | 0.766 |
| USL Championship, 2025 | 748 | **0.376** | 0.474 | 0.422 | 0.819 |
| Five European leagues, 2015-16 | 3,050 | 0.401 | 0.433 | **0.387** | 0.760 |

| Condition | Value | Needed |
|---|---|---|
| Expected over scored goals, Europe 2024-25 (3,438 team matches) | 0.973 | 0.97 to 1.03 |
| Rank correlation: MLS, NWSL, USL Championship, Europe 2015-16 | 0.783, 0.759, 0.767, 0.729 | 0.70 |
| Error minus that of goals, same order | -0.449, -0.416, -0.443, -0.359 | below 0 by two standard errors (0.012 to 0.033) |

## What to know before using it

- It is a count of shots, not a judgment of chances. A match is off by 0.35 to 0.40 goals a team on average, so use it
  over several matches, and use expected goals from shot locations wherever a league has them.
- The first condition was close: in 2024-25 the estimate added up to 2.7% less than the goals.
- The level differs by provider. The estimate adds up to 87% of American Soccer Analysis's total in Major League Soccer
  and 86% in the USL Championship, 102% in the NWSL, and 106% of StatsBomb's in 2015-16. Don't mix them in one table.
- Counting shots on target more was better only in the 2015-16 season. The choice was made before that was known, and it
  stays.
- StatsBomb's open 2015-16 data has only 34 Bundesliga matches, all of one club.

## Sources

Box scores: ESPN. Comparison: [American Soccer Analysis](https://www.americansocceranalysis.com) and
[StatsBomb open data](https://github.com/statsbomb/open-data). Neither was used to fit a weight, and none of their rows
are in this package. `tools/fit_soccer_team_xg.py` repeats the fit, the choice and the test. The fit alone also runs
offline in the test suite, on the ESPN counts saved in `tests/fixtures/soccer_team_xg`.
