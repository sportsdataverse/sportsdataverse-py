---
title: Soccer possession value and player rating
sidebar_label: Soccer possession value and rating
sidebar_position: 7
description: "What each action of a soccer match is worth, and a player rating from it: the data, the rule and the result."
---

# Soccer possession value and player rating

Two questions about event data, the record of every pass, dribble, tackle and shot of a match:

1. **Possession value.** After each action, how likely is each team to score soon?
2. **Player rating.** If a player is credited with the changes their actions make to those chances, does the sum say
   something about the player?

Both methods come from KU Leuven's [socceraction](https://github.com/ML-KULeuven/socceraction) (MIT): VAEP on SPADL
actions for the rating, and Atomic-VAEP on atomic SPADL for the possession value, where a pass and its reception are
two actions and a result is never known in advance.

## The data and its terms

| Data | Matches | Terms | Used for |
|---|---|---|---|
| [Wyscout open data](https://doi.org/10.6084/m9.figshare.c.4415000) (Pappalardo and others, 2019) | 1,941: the 2017-18 season of the Premier League, La Liga, the Bundesliga, Serie A and Ligue 1, the 2018 World Cup and Euro 2016 | [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/): any use, with credit | Fitting, choosing, testing |
| [StatsBomb open data](https://github.com/statsbomb/open-data) | 380: the Premier League, 2015-16 | Research with credit and logo. No commercial use of the data "or any analysis derived" from it, and no redistribution | One test, never a fit |

This package is under the MIT license, which allows commercial use, so no number fitted on StatsBomb data can ship in
it. That is why the fit uses Wyscout's data alone.

## The rule

Written on December 26, 2026, before any model was fitted or scored.

**Actions.** Wyscout events become SPADL actions with socceraction's own Wyscout rules, and atomic actions from those.
Penalty shoot-outs are left out.

**The two targets.** For every action, whether the player's team scores, and whether it concedes, within that action
and the nine after it in the same period. An own goal counts for the other team.

**The fit.** Gradient-boosted trees on socceraction's default features. Fitted on Spain, Italy and France (1,140
matches). Germany (306 matches) picks the depth, 3 or 5, and the number of trees (learning rate 0.1, at most 500, stop
after 25 without improvement), by log loss. Nothing else is tuned.

**Part 1, possession value** (atomic actions). Tested once on England, the 2018 World Cup and Euro 2016 (495 matches).
For scoring and for conceding, all of these have to hold:

1. The log loss is lower than that of a constant rate, and lower than that of the location alone (the rate of each cell
   of a 16 by 12 grid of squares over the pitch, from the same three fit leagues), each by more than two standard
   errors, with one cluster per match.
2. The calibration slope (a logistic regression of what happened on the log odds of the estimate) is between 0.9 and
   1.1, and all estimates together are within 10% of what happened.

**Part 2, player rating.** A player's rating is the value of all their actions per 90 minutes, from the SPADL model.
Goalkeepers get none: the data holds too little of what they do. Each of the five leagues is rated by a model fitted on
the other four, with the settings chosen above, so no match is rated by a model that saw it. Goals and assists leave
penalties out. All of these have to hold:

1. *It repeats.* Between a club's odd and even matches, for players with at least 600 minutes in each, the rank
   correlation of the rating, less the average of the player's league and position (defender, midfielder, forward), is
   at least 0.50. It is also higher than that of goals and assists per 90 minutes by more than two standard errors
   (bootstrap over clubs).
2. *It says something about later matches.* The season is cut in two at each club's middle match. The attacking part
   of the first-half rating predicts second-half goals and assists per 90 minutes with a smaller squared error than
   first-half goals and assists do, and than the position alone does, each by more than two standard errors, with one
   cluster per club. All three are straight lines with one intercept per position, fitted on the other four leagues.
   Players need 600 minutes in each half.
3. *The whole of it counts.* In matches where both clubs are in their second half, the gap between the first-half
   ratings of the two starting elevens predicts the goal difference with a smaller squared error than home advantage
   alone, by more than two standard errors, with one cluster per match. Ratings are first pulled toward the position's
   average, by 900 minutes' worth. How it compares with the clubs' first-half goal difference is reported, not
   required.

**Another provider.** Providers record different things: in the 2018 World Cup final StatsBomb has 653 dribbles and
Wyscout 85. Part 1 is therefore repeated on StatsBomb's 380 Premier League matches of 2015-16, for both models. If
it fails there, the models are for Wyscout data only, and the function has to say so.

**What follows.** If a part fails, its model does not ship, and this page says so. If it holds, the model still ships
only with the owner's approval. The code to fit and apply a model on one's own data ships either way, after it matches
socceraction's own output on real matches.

## The result

Fitted and tested on December 26, 2026, with the rule above unchanged.

**The possession value holds on Wyscout data. The player rating fails. Neither model works on another provider's data.**
No fitted model is in the package. `SoccerVAEP` fits one on your own matches in a few minutes, and
`soccer_player_rating()` adds it up.

### Possession value

Germany chose depth 5, with 240 trees for scoring and 105 for conceding. Then, on 495 matches and 1,113,922 atomic
actions:

| | Scoring | Conceding | Needed |
|---|---|---|---|
| Log loss: model | 0.03972 | 0.01032 | |
| Log loss: constant rate | 0.05498 | 0.01340 | |
| Log loss: location alone | 0.04327 | 0.01201 | |
| Model minus constant rate | -0.01526 ± 0.00043 | -0.00308 ± 0.00017 | below 0 by two standard errors |
| Model minus location alone | -0.00354 ± 0.00012 | -0.00169 ± 0.00011 | below 0 by two standard errors |
| Calibration slope | 1.012 | 0.995 | 0.9 to 1.1 |
| Estimated over what happened | 1.058 | 1.027 | 0.9 to 1.1 |

After ± is one standard error. The location is where the ball is after the action, which the rule did not spell out. It is
harder to beat than where the action starts (0.04420 and 0.01217). A location can't know that a goal was just scored,
and the model can, so the last comparison was also made without the goals themselves: the model is still better, by
0.00197 ± 0.00011 and 0.00153 ± 0.00010. The SPADL model, which the rating uses, passes the same test (slopes 1.006 and
1.023, totals 1.053 and 1.039).

### Player rating

| Condition | Rating | Compared with | Needed | Holds |
|---|---|---|---|---|
| It repeats, odd against even matches (1,217 players) | 0.307 | Goals and assists: 0.408 | At least 0.50, and higher by two standard errors (0.027) | No |
| Squared error on second-half goals and assists (988 players) | 0.0305 | Goals and assists: 0.0284. Position alone: 0.0355 | Below both by two standard errors (0.0009 and 0.0013) | No: worse than goals and assists |
| Squared error on goal difference (910 matches) | 2.840 | Home advantage: 3.333 | Below by two standard errors (0.081) | Yes |

The reported comparison: the clubs' own first-half goal difference does better than the ratings of the elevens (2.682,
a gap of 0.158 ± 0.054).

The list looks right at the top: Messi, Neymar, Salah, Coutinho and Bale lead among players with 1,500 minutes. That is
not enough. A few actions decide a player's sum: the value of a shot has a standard deviation of 0.29 goals, that of a
pass 0.015. So most of the rating is who scored, with more noise added than goals and assists have. Looked at
afterwards, and so not a test, the attacking part alone repeats at 0.41, no better than goals and assists.

### Another provider

On StatsBomb's 380 matches both models fail. Their estimates of scoring add up to 45% (atomic) and 44% (SPADL) more than
what happened, and those of conceding to 3.9 and 6.6 times as much. For scoring, the log loss still beats the location
alone, so the order of the actions is partly right and the level is wrong.

Two differences between the providers explain much of it, looked at afterwards. In Wyscout's actions a "bad touch" is always
an own goal, so the model learned that a bad touch means a goal against. StatsBomb writes one for every ball a player
fails to control: 10,824 of them, 38 own goals. Without them the estimates of conceding are still 2.1 and 2.3 times too
high. And StatsBomb records 57% more SPADL actions per match, nearly all of them dribbles, so ten actions are a shorter
stretch of play.

## What to know before using it

- Fit the model on the provider you will use it on, and keep some matches out to see whether it is calibrated there.
- Don't rank players by one season of ratings. Goals and assists repeat better and say more about the next months.
- The values of single actions are the sounder use: where on the pitch, and by what kind of action, a team gains and
  loses chances over many matches.
- One season of men's football was tested. Nothing here says how it does in women's football or over several seasons.

## Sources

Wyscout events: Pappalardo, L., Cintia, P., Rossi, A. and others, "A public data set of spatio-temporal match events in
soccer competitions", Scientific Data 6, 236 (2019), CC BY 4.0. Method: Decroos and others, "Actions Speak Louder than
Goals", KDD 2019, and socceraction (MIT). The ported code gives socceraction's own actions on all 144 matches compared
(183,676 actions), and its inputs, targets and values wherever the port does not differ on purpose; the module lists
where it does. `tools/fit_soccer_vaep.py` repeats the fit, the choice and the test; what the page says was looked at
afterwards is not in it.

One test uses data from StatsBomb:

[![StatsBomb](https://raw.githubusercontent.com/statsbomb/open-data/master/img/SB%20-%20Icon%20Lockup%20-%20Colour%20positive.png)](https://github.com/statsbomb/open-data)
