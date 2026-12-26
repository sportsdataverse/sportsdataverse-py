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
