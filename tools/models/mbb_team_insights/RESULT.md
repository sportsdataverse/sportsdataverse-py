# Most needed player, keys to victory and neutral-court results, men's college basketball: the result

Register row ACC-2026-0724, scored December 31, 2026. Rules in [PLAN.md](PLAN.md), settings in `frozen.json` (chosen on 2015 to 2022 without 2021), scores in
`result.json` (2023 to 2026, scored once; `study.py check` refuses to run again). Ranges are 95%.

| Part | Verdict | On the page |
| --- | --- | --- |
| Most needed player | Passes all four marks | Points a game the team is worse without the player |
| Keys to victory | Fails as the team's own | The list, with the usual Division I gap beside each number and the sample |
| Neutral-court results | Passes, and the crowd term passes | Record and margins with the home court taken out |

## 1. Most needed player

Loss per 100 possessions = **0.752 x minutes a game / 40 x (the player's rating - the teammates')**, the teammates weighted by their room left under 36 minutes. The
rating is the blended one as of the last cutoff before the game. Fitted on 10,263 absences in 8,335 games.

Scored on 7,254 absences in 5,782 games (15,865 games in all). Squared error of the margin, less that of:

| Forecast | Difference | Range |
| --- | --- | --- |
| nobody missing | -0.633 | -0.912 to -0.355 |
| raw on/off | -0.546 | -0.807 to -0.280 |
| minutes alone | -0.302 | -0.515 to -0.087 |
| points a game | -0.207 | -0.397 to -0.012 |

Better than `nobody` in all four seasons. Refitted on them, the multiplier is 0.998 of the one in use (0.781 to 1.218). The gain is small against a game's
own noise (128), so this says who a team would miss, not what the next score will be. `team`, the plain average of the teammates, is as good within noise.

`needed.py` writes a season's table. It starts from the model and not from the published ratings, which leave out players under 1,000 possessions; where
both have a rating for 2026 they agree to 0.000001. It lists players with half of their team's games, looser than the 80% that was tested.

## 2. Keys to victory

The five numbers that separate a team's wins from its losses early in a season do not tell its later wins from losses better than the five that hold for
everyone: log loss 0.5506 against 0.5557, difference -0.0051 (-0.0178 to 0.0073), 463 teams and 5,726 later games. How much a team's own gap differs from
the usual one does not repeat either (correlations -0.04 to 0.08). On average 3.5 of a team's five are everyone's: eFG%, opponents' eFG%, opponents' free
throw rate, free throw rate, opponents' turnover rate. So the page says that the lists look alike and shows the usual gap (`described.json`, 3,817 team
seasons, which decides nothing).

The study counts a free throw attempt as 0.44 of a possession in the turnover rate; the page counts 0.475, and so do the usual gaps. On the choosing
seasons both weights pick the same five numbers.

## 3. Neutral-court results

Home court is worth **4.51 points per 100 possessions** (4.34 to 4.68), about 3.1 points a game, teams and home edge solved together. Solved again on the
check seasons: 4.42 (4.19 to 4.64); by season 4.96, 4.25, 4.47 and 3.97. In 2021, mostly without crowds: 3.15 (2.62 to 3.69).

The ranges of the home edge come from heteroskedasticity-robust (HC0) standard errors, where the plan says a bootstrap over games. Sixty resamples of the
choosing seasons give 4.31 to 4.67, a little wider, and decide the same: 2.93 is outside. The marks on the check seasons use the edge itself, not its range.

- Against the 2.93 of the published adjustment: squared error -2.09 (-2.76 to -1.44) on 21,723 games, each left out in turn.
- Rematches with one game on each court, 5,162 pairs: the two margins differ by 587.6 squared as played and 518.5 on a neutral court (-69.1, -80.2 to -57.9).
- **Crowd:** 4.534 + 0.867 x (ln(attendance / 1,000) - 1.033). Better than one edge for all by 0.470 (0.114 to 0.836) and in all four seasons. So 3.6 before
  1,000 people and 6.0 before 15,000. Attendance as a share of the host's largest crowd fails (-0.209, -0.452 to 0.036) and is not used.

It describes attendance, it does not show that people in seats cause the edge: schools with big crowds can differ in other ways.

## Found on the way, not changed here

`mbb_prediction_constants.py` holds `hfa = 2.9281`, fitted in **points a game**. `mbb_adjustment_ledger.py` uses it in **points per 100 possessions**, where the
number is about 4.5. So the published adjusted ratings take out roughly a third too little home court, and teams with many home games come out slightly
high. The women's 2.6432 is used the same way and was not measured here. A fix changes published ratings, so it needs the owner's yes.

## To repeat

```
uv run python -m tools.models.mbb_team_insights.study asof --dir D
uv run python -m tools.models.mbb_team_insights.study describe --dir D
uv run python -m tools.models.mbb_team_insights.needed --dir D --seasons 2026 2027 --out FOLDER
```
