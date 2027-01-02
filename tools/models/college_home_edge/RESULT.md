# The home edge in the college team ratings: result

January 1, 2027. Plan and rule: `PLAN.md`, written first. Numbers: the `.json` files beside this one, from `edge.py`. Inputs: the released
ESPN schedules and team boxes as they stood on January 1, 2027, before the possessions correction of January 2 and the rebuilds of men's
2014 and women's 2020 on January 5. Built at today's setting, ten seasons checked equal the published ratings exactly.

## Short answer

The units are wrong, as suspected, in the men's and the women's ratings. But correcting them **failed the rule in both leagues**:
predictions get slightly worse, not better. `home_edge` therefore stays unset and every rating stays as it is.

## The fault

| | ratings take out | measured, per 100 possessions | from conference games alone |
|---|---|---|---|
| Men | 2.93 | 4.70 | 4.64 |
| Women | 2.64 | 4.16 | 4.00 |

In points a game the measured edge is about 3.2 (men) and 2.9 (women), so `hfa` itself is close; it is used per 100 possessions, where it is
too small. Every one of the 15 seasons measured, 2021 included, has an edge above the number in use, for men and for women.

## The rule, on 2014 to 2022 without 2021

| Part | Men (43,958 games) | Women (42,569 games) |
|---|---|---|
| 1. Home-heavy teams fall short of their rating today (slope below 0) | no: +0.73 (0.47 to 0.98) | no: +0.26 (-0.05 to 0.58) |
| 2. The slope goes to 0 with the fix | no: +1.35 (1.10 to 1.60) | no: +0.91 (0.60 to 1.22) |
| 3. No harm: log loss change, upper bound at most +0.0005 | no: +0.00041 (0.00021 to 0.00061) | no: +0.00045 (0.00025 to 0.00065) |
| 4. Every existing gate passes | no: 1 of the gates fails | yes |

The slope is points of margin beyond the prediction per unit of (home games - road games) / games. The change is small: a game is predicted
about 0.01 points worse.

These are the second numbers. The first run strayed from the plan in two places, found in review: it weighted seasons by home games instead
of all games, and it took the rating's overall scale from the shipped constant, fitted on 2024, instead of from the seasons before. It gave
+0.00034 (0.00015 to 0.00053) for men and +0.00040 (0.00023 to 0.00057) for women, with the same slopes and the same verdict on every part. Both runs
take the home edge in a game's expected margin, its spread and its temperature from the shipped constants, the same for both versions.

Part 4 for men: last season's ratings carried forward correlate 0.838 with the season that followed, under the
floor of 0.84 (`test_mbb_preseason.py`). One other test fails because it pins exact ranks, not a floor. 234 of the 236 rating, projection
and bracket tests pass.

## Why (looked at after the result, so a description and not a test)

Teams with many home games are mostly strong programs hosting weaker ones in the fall, and they win those games by more than
their ratings say, with or without the preseason prior. Leaving part of the home edge in happens to raise exactly those teams, so one error
partly covers another. The harm is in non-conference games (log loss +0.0014 men, +0.0006 women). In conference games, where schedules are
nearly balanced, the fix changes nothing measurable for either league. There the women's ratings do show the fault (slope -1.33), and the fix
takes most of it away (-0.52, range includes 0); the men's do not show it (-0.11).

So the edge should not be corrected alone. A version that also handles lopsided fall games would be a new idea with its own plan, and
2023 to 2026 are used up for such ideas: the next unseen season is 2027.

## What the fix would do to the ratings

| | mean change in AdjEM | mean places moved | most places | teams leaving the top 25, per season |
|---|---|---|---|---|
| Men, 2005 to 2027 | 0.57 | 2.6 | 22 | 0 to 2 |
| Women, 2009 to 2026 | 0.34 | 1.5 | 15 | 0 to 1 |

- The biggest drops, 1.2 to 1.4 in most men's seasons, are big-conference teams; small-conference teams that play on the road in the fall go up by about 1. Men's 2026: St. John's
  -1.36 (stays 15th), Oklahoma State -1.31 (72nd to 79th), Tennessee State +0.95 (218th to 210th). Men's 2027 through December 31 moves most, since
  few road games are played yet: North Carolina -1.83 (55th to 58th), Utah -1.74 (200th to 216th).
- In favor of the fix: our NET estimate agrees slightly better with the real NET, 2025 men 0.9962 to 0.9969, women 0.99703 to 0.99708 (0.99352 to 0.99357 before 2027-01-02, when five team ids in the women's 2025 oracle file were corrected; the gain from the fix is the same).
- Ratings are linear in the edge, so using each season's own edge (3.8 to 5.5 for men) would move a team by at most half as much again.
- The prediction constants would need a refit with it. On 2024, men: `em_scale` 0.5763 to 0.5846, `hfa` 2.929 to 2.923, `margin_sd` 11.220 to 11.236, `bubble_adj_em`
  20.39 to 19.47. Women: 0.6231 to 0.6277, 2.643 to 2.610, 12.172 to 12.176, 27.47 to 26.88.

## If it is ever switched on

- Set `home_edge` in `LEAGUE_CONSTANTS` and refit the constants above. Player value, recruiting and transfer models were fitted on today's ratings.
- Not for women before the one-time `hfa` test of February 2, 2027 has run. It varies `hfa` in the engine, which `home_edge` would override.
- `rating_ideas.py` reads `hfa` in its own solver; give it `rating_edge` in the same change, after its frozen test in April 2027.
- The ledger follows the ratings, so both have to be republished together.

## Limits

- The line between two edges is exact only at the fixed point: the largest gap in a rating difference, over one season each, is 0.03 (men) and 0.05 (women).
- The range for the edge treats games as independent.
- The pro ratings use a points-a-game edge the same way. Pro teams play as many home as road games, so it matters far less there; not measured.
