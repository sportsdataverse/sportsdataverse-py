---
title: MLB player value
sidebar_label: MLB player value
sidebar_position: 4
description: "Runs and wins above replacement for MLB players from released play-by-play, and the test it failed."
---

# MLB player value

`mlb_player_value` adds up what a player did at bat, on the bases, in the field and on the mound, in runs and in wins
above replacement. No other site's value number went into it, was a target for it or was used to check it.

**It failed the test we set for it.** The rule was written before the build: a club's returning players had to predict its
next season better than the club's own run difference does. They didn't, so there is no published table. The function is
there for the parts, which are useful one at a time.

## Use it

```python
from sportsdataverse import mlb

schedule = mlb.load_mlb_schedule([2022, 2023, 2024])   # two seasons before, for the park factors
parts = mlb.mlb_player_value_parts(
    mlb.load_mlb_pbp([2024]),
    mlb.load_mlb_runners([2024]),
    schedule,
    pitches=mlb.load_mlb_statcast([2024]),
    expected_era=mlb.load_mlb_xera([2024]),
    leverage=mlb.load_mlb_leverage_index([2024]),
)
value = mlb.mlb_player_value(parts, schedule, by_team=False)
print(value.select("player_id", "batting", "range", "framing", "runs_above_average").head(5))
```

The 2024 season took about 5 GB of memory when we ran it. The columns for wins above replacement are empty here, because
replacement level is read from three seasons of playing time. Pass the parts of the two seasons before as `earlier=` to
fill them.

## What it adds up

Every part is runs against the league average, so parts add up across a player, a club and the league.

- **Hitters:** batting, steals, extra bases taken, range, double plays, outfield arms, framing, throwing, blocking and
  position.
- **Pitchers:** runs prevented, and a share of the leverage a reliever entered in.

The constants come from seasons through 2023: 1988 on for turning runs into wins and for the parks, 2015 on for
positions and pitching.

## The test

Three rules. The second and third are scored on 2024 to 2026.

**1. It has to add up: passed.** Each part sums to zero across the league. Clubs' runs above average typically missed
their real run difference by 18.6 runs a season (root mean square, 2015 to 2026), under the limit of 25. With
only the seven parts the total keeps, they miss by 19.4. Pitching and fielding match a club's runs allowed by
construction, so this really tests the batting side.

**2. It has to predict: failed.** Take the players who stayed with their club, add up last season's value for that club,
and predict the club's wins. Then compare with a prediction from last season's run difference alone. Who stayed is read
from the season being predicted, late arrivals included, so the test uses something you wouldn't know in spring.

| Prediction | Typical miss, in wins |
|---|---|
| Last season's run difference | 8.77 |
| Returning players' value, all twelve parts | 8.99 |
| The same guess for every club | 11.56 |

That is 90 club seasons, which is few. We drew 90 of them at random again and again: the gap mostly ran from 0.11 wins
better to 0.52 wins worse (80% range), and the player value came out better about one time in five. So it may really be
a little better, but this test doesn't show it.

**3. Each part has to earn its place.** Take a part out of the total. If the prediction doesn't get worse, the part is
still returned as a column but left out of the total.

| Part taken out | Miss without it | Change | In the total |
|---|---|---|---|
| Pitching | 9.611 | +0.626 | yes |
| Batting | 9.575 | +0.589 | yes |
| Range | 9.191 | +0.206 | yes |
| Steals | 9.041 | +0.056 | yes |
| Framing | 9.036 | +0.050 | yes |
| Outfield arms | 9.016 | +0.030 | yes |
| Blocking | 8.987 | +0.001 | yes |
| Position | 8.985 | 0.000 | no |
| Throwing | 8.981 | -0.005 | no |
| Leverage | 8.978 | -0.007 | no |
| Extra bases taken | 8.960 | -0.026 | no |
| Double plays | 8.954 | -0.032 | no |

With only the seven parts that stay, the miss is 8.92 wins. That is still behind the run difference, and it flatters the
total, because the same seasons picked the parts.

## What to know before using it

- **Don't rank players by the total.** Pitching, batting and range do nearly all of the predicting.
- **The lower half of the table is close to chance.** With 90 club seasons, a change of a few hundredths of a win could
  go the other way next time. Blocking is in by 0.001.
- **2027 is the first clean test** of the total as it stands.
- **Relievers and other pitchers get little for playing time.** Replacement level for pitchers comes out close to
  average.
- **There is no fielding before 2015.** For those seasons the fielding columns are 0, meaning not measured, and the
  totals have names ending in `_no_fielding`. They don't belong in one list with later ones.
- **The 80% range on a player's wins** comes from how much that player's runs vary from game to game, assuming a bell
  curve. It doesn't cover the fitted constants or the fielding model.

## Where it comes from

MLB play-by-play and Statcast pitches from the SportsDataverse releases, and for fielding time before 2015, Retrosheet.
`tools/models/mlb_player_value/fit_and_score.py` fits the constants and scores the rule, and the results on this page
are in `pass_rule.json` beside it.

> The information used here was obtained free of charge from and is copyrighted by Retrosheet. Interested parties may
> contact Retrosheet at "www.retrosheet.org".
