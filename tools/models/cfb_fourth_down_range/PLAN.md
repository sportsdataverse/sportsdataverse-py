# How sure is a college fourth-down recommendation? (ACC-2026-0201, item 3.1, follow-up)

Written December 26, 2026, before any score below was computed.

`get_4th_down_probs` names the option with the best win probability, however small the lead. Its win probability
comes from a model fitted on a limited number of games, and another set of games would have given a slightly different
model. This study asks if a range on the lead, made by refitting on resampled games, says honestly how far the lead
would move, and how many recommendations are clear of that noise.

One number was seen before this was written. A timing run fitted one model on half the games and scored 200 games of
2025: its lead differed from the shipped one by 0.012 on average (standard deviation), with the same go-or-kick choice
on 80% of plays. So 2025 is used below for choosing only, and the test is on 2024.

## Data

`espn_cfb_pbp/play_by_play_<season>`, as released on December 14, 2026 (sha256 in `result.json`). Models are fitted on 2014
to 2023, regulation plays only, tied games out. Fourth downs are scored in 300 random games of 2025 and 300 of 2024:
`start.down` of 4, regulation, no timeouts. No game result of 2024 or 2025 is used.

## The lead and its range

- **Lead:** win probability of going for it minus the better of the field goal and the punt.
- **What changes between models:** only the win probability model (with the point spread, today's settings and number
  of trees). Expected points, yards gained, field goals and punts stay as shipped. The range leaves their error out.
- **Range:** fit one model on all the games given, for the lead, and 15 more on games drawn with replacement, for its
  spread `s`. The 80% range is the lead plus or minus `1.345 x m x s` (Student's t, 14 degrees of freedom).

## The test

The truth is never seen, so the range is checked against a second model. Split the 2014 to 2023 games in two at
random. Half A gives the lead and `s`. Half B gives one model that shares no game with A. If `s` is right, the
two leads differ by a normal draw with a spread of `sqrt(2) x s`, so B's lead falls inside A's range widened by `sqrt(2)`
80% of the time.

- **Choose** (two splits, fourth downs of 2025): `m`, from 0.8 to 2.0 in steps of 0.1, whose pooled share inside is nearest
  80%.
- **Test, scored once** (three new splits, fourth downs of 2024), with that `m`.

A recommendation is **clear** when A's own 80% range leaves out zero.

## Rule, on the test, pooled over the three splits

The range passes if all three hold:

1. **It holds what it says:** B's lead is inside 75% to 85% of the time.
2. **It holds in the parts that matter:** the same share is 70% to 90% in each third of the plays by size of A's lead, and in the
   first three quarters and the fourth.
3. **Clear means clear:** where A's recommendation is clear, B makes the same go-or-kick choice at least 90% of the time.

Three splits share games, so the smallest and largest split are shown beside each share.

Also reported, for reading only: how often B agrees where the recommendation is not clear; the same shares with `m` of 1;
and, with models fitted on all of 2014 to 2023, the share of the 2024 recommendations that are clear, and by size
of the lead. That last share is the one to quote.

What a pass would not mean: a range from resampled games covers luck in the games, not a fault every such model shares.
