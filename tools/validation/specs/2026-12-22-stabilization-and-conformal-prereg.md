# Pre-registration: football and hockey stabilization, and conformal ranges on `cfb_ratings`

Register: ACC-2026-0201 (T1.1 and T1.2). Written 2026-12-22, before either tool was run on any season. Both
are studies: they publish nothing, change no released table and move no gate. Seen before writing: file schemas, row
counts, null counts, the published qualifying floors and the spread of `adj_net` by season. No reliability,
residual or coverage had been computed for any season.

## Study 1: how many plays until a rate is half signal

Basketball has this already (`tools/fit_rate_gates.py`, #1126). This is the same method on the football and NHL
rates, with that tool's own functions (`_halves`, `_half_rates`, `fit_m`, `gate`).

- **Data.** Game-level releases: `espn_{nfl,cfb}_adv_{passing,rushing,receiving,team}` and
  `nhl_{skater,goalie,team}_boxscores`. Regular season only. College is FBS teams only.
- **Entities.** A player-season with one team (the football game files carry a name and no id, so the key is
  team and name), or a team-season. A defense is its opponents' offensive rows. NHL forwards and defensemen are
  separate populations, because pooling positions inflates reliability.
- **Population.** Players: those over the published qualifying floor, since those are the rows we rank. Football
  floors are the published ones: 14 dropbacks, 6.25 carries, 1.875 targets per team game. The NHL box tables have no
  published floor, so I set 400 minutes for a skater and 500 shots against for a goalie. Teams: all.
- **Method.** Games in date order, odd against even, each half cut at the first `n` units; `r(n) = n / (n + M)`;
  `M` is the sample where a rate is half signal (r = 0.5). r = 0.7, the number in the agenda, is `2.33 M`.
  An `M` past twice the largest sample seen is "never settles in one season". 90% ranges for `M` resample
  entities (200 draws, seed 0).
- **Seasons.** NFL train 2010-2019, holdout 2020-2025. College train 2014-2020, holdout 2021-2025. NHL (end year)
  train 2011-2020, holdout 2021-2026. College receiving rates use 2025 alone as the holdout: the feed left the receiver
  off most incompletions in 2021-2024 and the published per-target rates are withheld there.
- **Fixed rules.** The minimum for a rate is `gate(M_train)`. On the holdout, reliability at that minimum is
  `g / (g + M_holdout)`: at least 0.40 is "holds", 1/3 to 0.40 is "weak", under 1/3 (or no finite `M`) is "fails".
  1/3 is the basketball line. A published floor "is enough" for a rate when the floor over a full season (17 NFL games,
  12 college games) reaches `M_holdout`.

The agenda also names Cronbach's alpha and KR-21. With two halves both reduce to the same reliability, so neither is
run separately.

## Study 2: split-conformal ranges on `cfb_ratings`

Two ranges, because "a range on a rating" can only be checked against something that is later observed.

- **A, the game.** Home margin predicted from the last snapshot before the game: `slope(bucket) * (adj_net_home -
  adj_net_away) + hfa * (not neutral)`, bucket = the games-played buckets of `PredictConfig.slope_by_games` on the
  team with fewer games. Regular season, FBS against FBS, both teams rated.
- **B, the season-end rating.** The published final `cfb_ratings.adj_net` against each `cfb_ratings_weekly` snapshot.
- **Calibration.** For test season Y: absolute residuals of seasons Y-3 to Y-1, separately by games-played bucket
  (A) or `through_week` (B), quantile at rank `ceil((n + 1)(1 - alpha))`. For A the slopes and home field are least
  squares on seasons 2014 to Y-4 only, so calibration is out of sample. Test seasons 2020-2025. The headline is 2024 and
  2025, which the shipped `CFB_CONSTANTS` never saw either.
- **Levels.** 80% and 90%.
- **Rule.** A range is "ready to propose" when, on 2024-2025, coverage is within 3 points of nominal pooled, within 5
  in each season and within 6 in each bucket (A) or in each of weeks 1-4, 5-8, 9-12 and 13+ (B), at both levels. Otherwise
  it is "not ready", the miss is reported, and the range is not widened to pass.
- **Comparisons, context only.** For A: the range the shipped constants imply (`margin_sd`, Gaussian). For A and B:
  the agenda's version, calibrated on the previous season's late weeks alone (week 9 on) and applied to the whole next
  season. I expect that one to miss early in the season, since early ratings are noisier.

Publishing `*_lower` / `*_upper` columns would be a separate release change that needs the owner's go.
