---
title: College player rating
sidebar_label: College player rating
sidebar_position: 8
description: "One rating for every men's and women's college player from the box score and on-court results together, and how it did."
---

# College player rating

How good is this player? The box score says what they did. On-court results say what happened while they were out there. This
rating uses both: it starts from the box score, then moves toward the results. It is in points per 100 possessions
against an average Division I player.

## Use it

```python
import polars as pl
from sportsdataverse.mbb import load_ncaa_mbb_blended_rating

ratings = load_ncaa_mbb_blended_rating(2026)
ratings.filter(pl.col("has_rating") == True).sort("rating", descending=True).select("player", "team", "rating").head(10)
```

`load_ncaa_wbb_blended_rating` has the women's. Both start with the 2013 season. A player needs 1,000 possessions for a
rating.

## How it works

- **The start:** the player's box score and minutes, how strong the team is, last season's rating, and whether they are new to
  college basketball.
- **The update:** every stretch with the same ten players on the floor. Results from last season count, but less.

## How it did

The rule was written before anything was fitted: rate players through January, then predict the margin of every later
stretch of play. The error is squared points per 100 possessions. Each row says how much lower the rating's error was than a
rival's, over the 2023 to 2026 seasons, with a 95% range from whole games.

| Rival | Men | Seasons won | Women | Seasons won |
|---|---|---|---|---|
| Box score alone | 1.47 (0.88 to 2.07) | 3 of 4 | 3.18 (2.34 to 3.98) | 4 of 4 |
| On-court results alone | 6.90 (5.55 to 8.22) | 4 of 4 | 11.09 (9.49 to 12.67) | 4 of 4 |
| Team ratings alone | 8.25 (6.92 to 9.57) | 4 of 4 | 18.67 (16.75 to 20.55) | 4 of 4 |
| Its own start, before the update | 0.10 (-0.01 to 0.21) | 1 of 4 | 0.15 (0.06 to 0.25) | 2 of 4 |

A season counts as won when its own 95% range is on the rating's side of zero. The men's test had 7,915 games and the
women's 7,601. These are small steps next to an error of about 2,799 for the men and 2,674 for the women, most of which is
the luck of a few possessions.

It also said the most about the next season. Its correlation with a player's on-court results a year later was 0.56 for the
men and 0.72 for the women, against 0.55 and 0.70 for the box score alone and 0.51 and 0.67 for this season's on-court
results.

## What to know before using it

- **The on-court part adds very little.** Most of the rating is its start. For the men, the update made no difference we
  could measure.
- **It is no better at the margin of a whole game.** Its typical miss is 9.17 points for the men, against 9.13 for the box
  score alone and 9.14 for team ratings alone. For the women it is 9.61 against 9.60 and 9.55.
- **The box-score rival doesn't use minutes, and the rating does.** So this is not a win over every possible box-score
  rating.
- **Only 2026 was fully unseen.** An earlier study had looked at a box-score rating on 2016 to 2025. In 2026 it beat the box
  score alone by 1.9 (men) and 3.2 (women).
- **Those seasons are used up.** A changed version needs new games to prove itself.
- **`low_80` and `high_80` are empty** in every published file so far. They are not error bars. They say where a rating should
  stand at the end of the season in progress, and only a file built between February 1 and the end of March fills them in.
- **It isn't `load_ncaa_mbb_rapm`,** which reads on-court results only. Don't rank the two together.

## Where it comes from

It is fitted on stats.ncaa.org play-by-play and box scores from the SportsDataverse releases by
`tools/models/cbb_blended_rating/run.py`. The numbers on this page are in
`tools/models/cbb_blended_rating/result_mens.json` and `tools/models/cbb_blended_rating/result_womens.json`.
