# The joint college rating: results

Development scores, January 2, 2027, on the corrected possessions. Switched off: nothing published reads this folder.

One model reads a season's box score, every lineup and each player's past at once (`model.py`), the college
counterpart of `sportsdataverse.nba.nba_joint_impact`. Class year stands where the professional model has age. A
transfer and a newcomer have steps of their own, and a newcomer starts from the team's and the conference's strength.
Men and women have settings of their own.

Squared error of each floor's margin per 100 possessions, new minus old, below zero is better, with a 95% range over
whole games (`cbb_rating_remodel/score.py`, unchanged). "Later" rates on games through February 1 and scores the rest
of the season; "next" rates a season and scores the next one. Seasons 2016 to 2020 and 2022, every setting fitted on
earlier seasons only (`scores_{mens,womens}.json`). Those seasons chose the other college ratings too, so this is
development and no fair test. 2009-10 is left out, 2023 to 2026 are used up and 2027 is sealed: `run.py` scores none
of them.

| Joint rating minus | Men, later | Men, next | Women, later | Women, next |
|---|---|---|---|---|
| the remodeled RAPM | -0.76 (-1.21 to -0.29), 6 of 6 | -1.89 (-2.14 to -1.63), 6 of 6 | -1.88 (-2.52 to -1.27), 6 of 6 | -2.05 (-2.42 to -1.68), 6 of 6 |
| the published blend | -0.45 (-1.13 to +0.17), 5 of 6 | -2.46 (-2.84 to -2.09), 6 of 6 | -0.02 (-0.78 to +0.75), 4 of 6 | -2.18 (-2.64 to -1.68), 6 of 6 |
| the remodeled blend | +0.48 (+0.00 to +0.95), 2 of 6 | -1.53 (-1.82 to -1.25), 6 of 6 | +1.19 (+0.54 to +1.86), 1 of 6 | -1.61 (-1.98 to -1.22), 6 of 6 |

The rule, written before any score, asked for a clear lead later in the season and no loss the next season. The joint
rating meets it against the remodeled RAPM in both leagues and against neither blend. **The remodeled blend stays
first within a season.** The joint rating is the better forecast of the next season in both leagues, in every season
scored. With each rating's own carry-over and newcomer levels, fitted on earlier seasons, its lead over the remodeled
blend the next season is -2.14 (-2.65 to -1.63) for men and -1.66 (-2.32 to -1.04) for women. With threes at the rate
known from earlier seasons the men's next-season lead is smaller, -0.68 (-0.92 to -0.46), and the gap later in the
season closes in both leagues (men +0.08, women +0.04, neither clear).

## What each step is worth

Each step was taken out once and the settings fitted again, walk forward. The version without the step minus the full
one, so above zero means the step helps. "Own" is the next season with the model's own newcomers.

| Step taken out | Men, later | Men, next | Men, own | Women, later | Women, next | Women, own |
|---|---|---|---|---|---|---|
| Class-year gains | +0.28 (+0.16 to +0.40) | +0.18 (+0.12 to +0.25) | -0.04 | +0.61 (+0.37 to +0.84) | -0.06 (-0.19 to +0.07) | -0.31 (-0.46 to -0.17) |
| Transfers | +0.01 (-0.05 to +0.08) | -0.04 (-0.07 to -0.01) | -0.05 | -0.11 (-0.17 to -0.04), 5 of 6 | -0.06 (-0.09 to -0.02) | -0.08 |
| Team and conference in a newcomer's start | +0.24 (+0.09 to +0.40) | +0.40 (+0.30 to +0.49) | +2.90 | +0.80 (+0.62 to +0.98) | +0.63 (+0.53 to +0.74) | +6.29 |
| The lasting miss of the box score | +0.02 (-0.04 to +0.07) | +0.03 (+0.00 to +0.05) | -0.03 | +0.03 (-0.09 to +0.15) | +0.05 (-0.01 to +0.11) | -0.02 |
| Lineups | +0.76 (+0.59 to +0.92) | +0.22 (+0.13 to +0.31) | +0.16 | +1.05 (+0.86 to +1.25) | +0.47 (+0.37 to +0.57) | +0.33 |
| Box score | +4.86 (+4.15 to +5.60) | +5.10 (+4.66 to +5.56) | +5.20 | +5.58 (+4.65 to +6.49) | +6.88 (+6.36 to +7.44) | +7.80 |

* The rule switches a step off where taking it out passes `score.passes`. That holds for the women's transfer step
  only, so `run.OFF` holds it out for women, and the women's scores above are without it. For men it does nothing
  either way and stays in.
* The lasting miss does nothing in either league. It stays in, as the rule says.
* What last season said of two teammates together was added by an amendment written after the men's first version was
  scored and before it was built: kept where the fitting loss through 2015 is lower, which it is in both leagues.
* The box score is read without a player's share of the team's minutes: that reading had the lower fitting loss
  through 2015 in both leagues (`run.READING`).

Nine versions a league were fitted: two readings, the teammates step, and six with a step out. The fits with a step
out started from the full model's settings, and the committed women's fit starts from the defaults with the transfer
step held out, so the women's scores in the first table differ from the step table's by up to 0.03.

## Checks

`tests/tools/test_cbb_joint_impact.py`, on real games of 2018 to 2020: February 1 ratings don't change when later
games are cut away; with no past, no miss and equal uncertainty the fit is the plain ridge; a rating's certainty from
one team at a time agrees with the exact one. On the men's whole 2014 season, ratings differ from the exact answer by
at most 2.1e-7 and the variances are 0.998 to 1.000 of the exact ones.

## What is not done

* No fair test yet. Adopting or publishing waits for one, and for a decision after it.

## The one look at 2027

`run.py final` scores the committed settings on the 2027 season, which no setting here has seen: the games after
February 1 from the ratings as of then, and all of the season's games from the ratings carried over from 2026. It is
the remodeled ratings' own test season and the same games, so it is run after their `final` and reported beside it.
It replaces nothing by itself.

* Frozen: `settings_mens.json`, `settings_womens.json`, `model.py`, `inputs.py` and `fit.py`, as committed on
  January 2, 2027. The step refuses when one of them is not what is committed or was changed after February 1, 2027,
  before April 7, 2027, without the remodeled ratings' result for that league, and when its result file exists.
* Decided before: a difference counts when its whole 95% range is below zero. The question is the season's start,
  where development had this model ahead of the remodeled blend (men -1.53, women -1.61). Later in the season
  development had the blend ahead, and that is what is expected again.
* One season is one sample. 2023 to 2026 are run through to reach 2027 and never scored.
* The step was checked on 2022 instead: with the settings fitted through 2019 it gives the 2022 numbers of
  `scores_mens.json` and `scores_womens.json` to 1e-9, against all three ratings and on both scores.
* How sure a rating is stays out of `rate`'s table: the ranges were never checked against what happened.
