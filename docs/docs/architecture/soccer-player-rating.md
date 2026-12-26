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
