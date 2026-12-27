---
title: Current player impact
sidebar_label: Current player impact
sidebar_position: 3
description: "A dated rating of every NBA and WNBA player, in points per 100 possessions, from everything known before that date."
---

# Current player impact

What should we expect of a player on this date? A season rating answers a different question, what the player did this
season, and in November it has almost nothing to go on. This rating is dated: it uses every game before the date and none
after it.

## Use it

The published files hold one row per player per week of a season:

```python
import polars as pl
from sportsdataverse.nba import load_nba_current_impact

ratings = load_nba_current_impact([2026])
latest = ratings.filter(pl.col("as_of") == ratings["as_of"].max())
print(latest.select("player_id", "o_current_impact", "d_current_impact", "current_impact").head(5))
```

`load_wnba_current_impact` has the WNBA's. `nba_current_impact` and `wnba_current_impact` compute the ratings from your
own possessions and box score guesses (`current_impact_prior` and `wnba_current_impact_prior` make those). A rating is
in points per 100 possessions, and a positive defensive rating is good defense.

**Never use a row dated after the decision you are testing.** The date is there for that. The files list players with a
game in the past 365 days, and the NBA's last date can fall a few days before the regular season ends. They start in 2007,
but the settings below were fitted on 2007 to 2013, so test an idea on 2014 and later.

## How it works

1. **A starting guess from the box score.** The player's box score lines over the past 365 days, turned into a rating
   by a model that learned from earlier seasons. On opening night that is last season.
2. **A correction from results.** How the team did with the player on the floor, given the nine others there. Every game
   moves the correction a little, and it carries over from season to season.

How far to trust each comes from four numbers per league, fitted on its 2007 to 2013 seasons: how much a new player can
differ from the box score guess, and how much a player can change with a new season, with a new team and from day to
day.

## How it did

Once a week from 2014 to 2026, each rating predicted the points of every possession in the next 28 days. The error is the
average squared miss per possession.

| Rating | NBA error | WNBA error |
|---|---|---|
| **Current impact** | 1.369589 | 1.314655 |
| Season-to-date rating, at its strongest | 1.369780 | 1.314925 |
| Box score guess alone | 1.370099 | 1.315367 |
| Season-to-date rating | 1.370142 | 1.315432 |

The season-to-date rating is the usual one: this season's possessions with this season's box scores as the starting
guess. *At its strongest* it gets the same 365-day guess, and its own setting was tuned on 2007 to 2013 too.

The gaps are small because one possession is mostly chance. In the NBA they show up every season, in the WNBA in most of
them. In units of 0.0001:

| Current impact is better than | NBA (95% range) | NBA seasons won | WNBA (95% range) | WNBA seasons won |
|---|---|---|---|---|
| Season-to-date rating | 5.5 (4.8 to 6.2) | 13 of 13 | 7.8 (6.2 to 9.5) | 13 of 13 |
| Season-to-date rating, at its strongest | 1.9 (1.5 to 2.3) | 13 of 13 | 2.7 (1.0 to 4.6) | 10 of 13 |
| Box score guess alone | 5.1 (4.2 to 5.9) | 13 of 13 | 7.1 (4.8 to 9.4) | 12 of 13 |

**It helps most early in a season.** Against the season-to-date rating:

| Days into the season | NBA | WNBA |
|---|---|---|
| 0 to 27 | 13.2 | 14.2 |
| 28 to 83 | 4.6 | 5.0 |
| 84 and later | 3.3 | 4.8 |

## What to know before using it

- **It is an average edge, not a verdict on one player.** Nothing here shows that the order of two close players is right.
- **We didn't save a score for "every player is average".** So this page can't say how much of the error any rating
  removes, only which rating removes more.
- **Zero is not quite the league average** in what `nba_current_impact` returns. Gaps between players on a date are fine.
  `center_current_impact` moves zero to the average.
- **The error bars are a floor.** The `_sd` columns, which `nba_current_impact` returns and the published NBA file leaves
  out, take the box score guess as exactly right, and it isn't.
- **Three of the four numbers do almost nothing.** Leaving out the change with a new season, a new team or a new day moves
  the NBA error by 0.03 of the units above or less, and the WNBA error by 0.34 or less.
- **The search for the four numbers stopped at its limit of 80 tries**, before it had settled.
- **Regular season only.** Playoff games are not used and were not predicted.

## Where it comes from

Possessions and lineups come from the leagues' own play-by-play, in the SportsDataverse releases.
`tools/fit_current_impact.py` fits and scores both leagues. The numbers on this page are in
`tests/fixtures/bb_current_impact/report.json` and `tests/fixtures/wnba_current_impact/report.json`.
