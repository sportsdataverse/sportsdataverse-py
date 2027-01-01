# A college player rating for every day of the season: where it stands

Register row ACC-2026-0426, January 1, 2027. The rules for the final test are in [PLAN.md](PLAN.md). Not published.

**It beats the published blended rating on the next four weeks' games in every season from 2013 to 2022, men and
women. That isn't the fair test yet:** 2013 to 2019 chose the settings and 2020 to 2022 were read several times. The
fair test is 2027 from January 2, and 2028.

## What it is

The remodeled blend (`tools/models/cbb_rating_remodel`) with two changes:

1. **Each box stat has its own memory.** An estimate carries over from game to game, season to season and school to
   school. Evidence fades with every day off, more over a summer, more again at a new school, each stat at its own pace. A new
   player starts where players of the same height, class and school strength start. Games are measured against the
   opponent for all stats but minutes, free throw and three-point percentage, and for men also midrange percentage.
2. **The roster moves the team rating.** A team starts from last season's rating and from the quality of the players it
   has now: their stats, past ratings, class and height, weighted by expected minutes. In the remodeled blend it starts
   from last season alone.

Every rating is a full rebuild from the games before that morning. A season of weekly ratings takes about 16 seconds.

## Results

Squared error per possession over the next 28 days, every seventh day; less is better. Ranges are 95%.

Against the published blended rating, 2020 to 2022 (`scores_mens.json`, `scores_womens.json`):

| Stints | Men | Each season | Women | Each season |
|---|---|---|---|---|
| All | -5.15 (-5.80 to -4.49) | -5.28, -6.56, -3.98 | -6.07 (-7.07 to -5.12) | -5.21, -8.81, -4.98 |
| With a transfer on the floor | -5.20 (-5.93 to -4.48) | -6.10, -5.85, -4.07 | -6.49 (-7.68 to -5.30) | -5.62, -8.67, -5.63 |
| With a freshman on the floor | -5.35 (-6.05 to -4.62) | -5.09, -6.77, -4.52 | -6.23 (-7.33 to -5.14) | -5.06, -9.31, -5.17 |
| First four weeks | -15.35 (-17.51 to -13.21) | -15.63, -21.28, -10.54 | -18.79 (-22.44 to -15.25) | -15.34, -33.54, -11.33 |

2013 to 2019, against the same recipe fitted on those seasons: men -3.77 (-4.12 to -3.43) and women -5.04 (-5.54 to
-4.59), better in 7 of 7 seasons each.

Against the remodeled blend with slopes fitted on the same dates: men -1.73 (-1.99 to -1.49) and women -2.58 (-2.91 to
-2.24) in 2013 to 2019, -2.18 (-2.62 to -1.71) and -2.58 (-3.20 to -1.99) in 2020 to 2022. Most of the gain is early in
the season. After eleven weeks it is -0.32 for men, and for women -0.22 with a range that includes zero.

A season's last ratings on the next season's games, against the blend's recipe: men -1.74 (-2.06 to -1.41) in 2014 to
2019 and -2.24 (-2.73 to -1.73) in 2020 to 2022; women -1.35 (-1.72 to -0.99) and -1.51 (-2.04 to -0.94).

## Limits

- Review found five small ways in which later games touched earlier ratings: opponent effects, heights, who would play
  again, who would join a team that hadn't played yet, and the stats of players with only seconds of defense so far.
  They are fixed and tested, and the settings were fitted again. Ratings made from files cut off at a morning now equal
  the ones made from the whole season (women 2021 and men 2022, four mornings each). One thing is left: about 1 in 350
  names in the lineups is matched to its roster player only once more games are in.
- Only the table above was scored again after the fixes; the other numbers on this page are from before, and so is the
  choice of the two penalties.
- About 20 versions were tried. An earlier one predicted well but was dropped, because its players added up to their
  team for only 60% to 78% of teams.
- Players add up to within a point of their team for at least 98% (men) and 95% (women) of teams in 2020 to 2022. The gate is 90%.
- In the scores of 2013 to 2019 each season uses the slopes of the other six, but last season's ratings and the
  memories were fitted with that season included. The same holds for every version they were compared with.
- The ranges draw games again for 2013 to 2019 and for the two paragraphs above, and whole conferences for 2020 to 2022.
