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
