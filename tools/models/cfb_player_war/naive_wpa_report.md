<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [cfbWAR naive WPA soundness gate](#cfbwar-naive-wpa-soundness-gate)
  - [Data](#data)
  - [(a) Zero-sum within a play: passes](#a-zero-sum-within-a-play-passes)
  - [(b) Per-game sum = result − opening home WP: published fails, chained passes](#b-per-game-sum--result-%E2%88%92-opening-home-wp-published-fails-chained-passes)
  - [(c) Correlation with the spread `wpa` on scrimmage plays: sensible, no season looks off](#c-correlation-with-the-spread-wpa-on-scrimmage-plays-sensible-no-season-looks-off)
  - [The derivation cfbWAR must use](#the-derivation-cfbwar-must-use)
  - [Touchdowns whose score lags](#touchdowns-whose-score-lags)
  - [Not verified](#not-verified)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# cfbWAR naive WPA soundness gate

Owner decision 4 (spec `2026-12-13-cfbwar-design.md` §10) says cfbWAR uses naive (spread-free) WPA. It must
be shown sound before any model work. This report covers that check. Script:
`tools/models/cfb_player_war/check_naive_wpa.py`.

**Verdict: sound after two fixes.** The published `wpa_naive` passes the zero-sum check (a) and correlates
well with the spread `wpa` (c). It fails the per-game sum check (b): the median game misses by 0.04-0.05 and
the 90th percentile by 0.12-0.20. The published spread `wpa` fails (b) the same way. cfbWAR uses the
**chained** naive WPA defined below, which holds (b) by construction: it telescopes, so a game misses only
where a row's WPA is null (truncated feeds, overtime shootouts whose WP is unknown). Second fix: ESPN folds
the try into the touchdown row, so the chain charged the try to the scorer. cfbWAR values a touchdown before
its try (below) and puts the try on no player, so the shipped WPA misses (b) by exactly each game's tries
(`try_wpa`; `tests/cfb/test_cfb_player_war.py::test_chained_wpa_sums_to_result`).

## Data

- Release tag `espn_cfb_pbp`, asset `play_by_play_<season>.parquet`, downloaded 2026-12-13.
- Seasons: 2010, 2014, 2019, 2024, 2025 and 2026, all games in each file.
- For check (b), only games with `status_type_completed`.
- For check (c), only `scrimmage_play` rows.
- Every season has the full `_naive` family: `wp_before_naive`, `wp_after_naive`, `wpa_naive`, `def_*`,
  `home_*`, `away_*`, `lead_*` and `wp_touchback_naive`.
- How the naive columns are built: `_apply_wp_derivation(..., suffix="_naive")` in
  `sportsdataverse/cfb/cfb_pbp.py`. This is the same function that builds the spread `wpa`. Only the model
  differs: `wp_naive.ubj`, with 12 features and no spread.
- So `wpa_naive = wp_after_naive - wp_before_naive`, with both values in the start-possession team's view.

| season | rows | games | null `wpa_naive` rows |
|---|---:|---:|---:|
| 2010 | 141,705 | 788 | 0 |
| 2014 | 155,613 | 854 | 19 |
| 2019 | 156,983 | 890 | 3 |
| 2024 | 163,543 | 946 | 19 |
| 2025 | 166,352 | 956 | 0 |
| 2026 | 160,288 | 923 | 6 |

The null rows are overtime shootout two-point attempts. `_ot_shootout_state_wp` leaves their WP unknown on
purpose because ESPN's scores there are impossible. Example: 2024 game 401628439 has 12 such rows.

## (a) Zero-sum within a play: passes

This check ran on all six seasons, on every row with a non-null WPA, for both the naive and the spread
columns. The largest absolute deviation was 6e-8, which is float32 rounding. No row exceeded 1e-6 on any
identity:

- `wpa_naive = wp_after_naive - wp_before_naive`
- offense + defense = 0, where defense = `def_wp_after_naive - def_wp_before_naive`
- home + away = 0
- home = ±offense, with the sign set by whether `start.pos_team.id` is the home team
- `home_wp_before_naive + away_wp_before_naive = 1`

Timeout rows carry exactly 0 WPA.

In the chained derivation, defense = −offense and away = −home by construction.

## (b) Per-game sum = result − opening home WP: published fails, chained passes

The sum is taken over real (non-Timeout) rows. "Opening" is the first real row's `home_wp_before_naive`. A
Timeout row's board is the stale start of the play before it. In 2024 game 401645326 the game opens on a
Timeout row at 0.686, while the first snap is at 0.657. The result is 1 for a home win and 0 for a loss;
there were no ties.

Regular season, |error| quantiles. A game fails if its error is above 0.01.

| season | games | naive pub p50 / p90 / p99 / max | pub fails | spread pub p50 / p90 | naive chain fails |
|---|---:|---|---:|---|---:|
| 2010 | 751 | 0.036 / 0.142 / 0.384 / 1.040 | 614 | 0.032 / 0.153 | 9 |
| 2014 | 811 | 0.037 / 0.131 / 0.396 / 0.661 | 689 | 0.032 / 0.127 | 2 |
| 2019 | 847 | 0.036 / 0.118 / 0.321 / 0.587 | 713 | 0.026 / 0.111 | 0 |
| 2024 | 898 | 0.047 / 0.150 / 0.436 / 0.751 | 782 | 0.032 / 0.136 | 3 |
| 2025 | 911 | 0.049 / 0.178 / 0.437 / 0.815 | 772 | 0.033 / 0.147 | 0 |
| 2026 | 922 | 0.054 / 0.204 / 0.480 / 0.640 | 837 | 0.039 / 0.171 | 1 |

For the chained derivation, p50, p90 and p99 are 0.0000 in every season.

**Why the published WPA fails.** A game's error splits exactly into two parts:

- the end gap: the last `home_wp_after` minus the result;
- the chain gaps: the sum of `home_wp_after[i] - home_wp_before[i+1]`.

In seasons with no null rows, the residual of that split is 0.0. The chain gaps exceed 0.01 in every failing
game. The end gap exceeds 0.01 in only 0-2 games per season.

Overtime and truncated feeds are not the cause. Failing regular-season games by (OT, truncated):

| season | not OT, complete | not OT, truncated | OT, complete | OT, truncated |
|---|---:|---:|---:|---:|
| 2010 | 579 | 9 | 25 | 1 |
| 2014 | 662 | 0 | 25 | 2 |
| 2019 | 684 | 2 | 27 | 0 |
| 2024 | 746 | 2 | 33 | 1 |
| 2025 | 730 | 0 | 42 | 0 |
| 2026 | 803 | 1 | 33 | 0 |

Each row sums to the season's "pub fails" above.

The published `wp_after` equals the next real row's `wp_before` on 87-91% of rows. For example, in 2025
that holds on 138,451 of 156,153 real non-final rows. Where the two differ:

- Most gaps are on rows where possession is kept. Their mean |gap| is 0.0011-0.0020. On possession changes
  it is 0.00001-0.00025.
- The signed mean of the gap in the offense's view is within ±0.0004 in every season, for both possession groups.

So the gaps are noise with mean zero, not a bias. Over about 170 plays they add up like a random walk, which
is why the median game misses by about 0.04.

**The evidence by play type.** The tables are the offense-view gap of the chain to the published WPA
(`wp_after_naive - wp_before_naive`), over regular-season real rows except each game's last, before the
touchdown fix ("chain", `wpa + try_wpa`) and as shipped ("shipped", `wpa`; `_prepare`). Rows that are not
touchdowns are identical in both. Touchdowns by the defense (interception and fumble returns) show 0 before
the fix because the published `wp_after` on a possession change is already the kickoff board, try included;
the shipped gap there is the try taken back out.

**2024** (regular season; top 12 types by total |chain - pub|, plus every touchdown type):

| type | n | chain - pub mean | mean abs | shipped - pub mean | mean abs |
|---|---|---|---|---|---|
| Rush | 55,278 | -0.0002 | 0.0011 | -0.0002 | 0.0011 |
| Passing Touchdown | 2,782 | +0.0027 | 0.0173 | +0.0021 | 0.0179 |
| Rushing Touchdown | 2,903 | +0.0025 | 0.0148 | +0.0015 | 0.0155 |
| Pass Reception | 30,066 | -0.0002 | 0.0012 | -0.0002 | 0.0012 |
| Pass Incompletion | 19,709 | -0.0002 | 0.0011 | -0.0002 | 0.0011 |
| Penalty | 8,835 | +0.0002 | 0.0021 | +0.0002 | 0.0021 |
| Kickoff | 6,672 | -0.0000 | 0.0012 | -0.0000 | 0.0012 |
| Kickoff Return (Offense) | 3,037 | -0.0012 | 0.0015 | -0.0012 | 0.0015 |
| Field Goal Good | 2,044 | -0.0003 | 0.0018 | -0.0003 | 0.0018 |
| Sack | 3,048 | -0.0002 | 0.0010 | -0.0002 | 0.0010 |
| Fumble Recovery (Own) | 751 | -0.0005 | 0.0017 | -0.0005 | 0.0017 |
| Blocked Field Goal | 70 | -0.0022 | 0.0137 | -0.0022 | 0.0137 |
| Kickoff Return Touchdown | 36 | -0.0032 | 0.0181 | -0.0032 | 0.0181 |
| Fumble Recovery (Own) Touchdown | 1 | -0.0144 | 0.0144 | -0.0144 | 0.0144 |
| Blocked Punt Touchdown | 14 | +0.0000 | 0.0000 | +0.0000 | 0.0000 |
| Fumble Recovery (Opponent) Touchdown | 10 | +0.0000 | 0.0000 | +0.0016 | 0.0016 |
| Punt Return Touchdown | 37 | +0.0000 | 0.0000 | +0.0000 | 0.0000 |
| Fumble Return Touchdown | 58 | +0.0000 | 0.0000 | -0.0004 | 0.0036 |
| Interception Return Touchdown | 141 | +0.0000 | 0.0000 | +0.0006 | 0.0044 |
| Blocked Field Goal Touchdown | 4 | +0.0000 | 0.0000 | +0.0000 | 0.0000 |

**2025** (regular season; top 12 types by total |chain - pub|, plus every touchdown type):

| type | n | chain - pub mean | mean abs | shipped - pub mean | mean abs |
|---|---|---|---|---|---|
| Rush | 57,296 | +0.0000 | 0.0010 | +0.0000 | 0.0010 |
| Passing Touchdown | 2,711 | +0.0004 | 0.0172 | -0.0007 | 0.0187 |
| Rushing Touchdown | 2,943 | +0.0021 | 0.0147 | +0.0015 | 0.0158 |
| Pass Reception | 30,681 | -0.0001 | 0.0011 | -0.0001 | 0.0011 |
| Pass Incompletion | 19,615 | -0.0001 | 0.0008 | -0.0001 | 0.0008 |
| Kickoff | 8,172 | +0.0002 | 0.0015 | +0.0002 | 0.0015 |
| Penalty | 8,526 | +0.0001 | 0.0013 | +0.0001 | 0.0013 |
| Sack | 3,181 | +0.0000 | 0.0013 | +0.0000 | 0.0013 |
| Field Goal Good | 2,121 | +0.0000 | 0.0013 | +0.0000 | 0.0013 |
| Pass Completion | 412 | +0.0017 | 0.0035 | +0.0017 | 0.0035 |
| Fumble Recovery (Own) | 654 | -0.0005 | 0.0020 | -0.0005 | 0.0020 |
| Kickoff Return (Offense) | 1,535 | +0.0002 | 0.0008 | +0.0002 | 0.0008 |
| Kickoff Return Touchdown | 43 | -0.0053 | 0.0213 | -0.0053 | 0.0213 |
| Fumble Recovery (Own) Touchdown | 4 | -0.0030 | 0.0033 | -0.0051 | 0.0051 |
| Punt Team Fumble Recovery Touchdown | 1 | -0.0012 | 0.0012 | -0.0012 | 0.0012 |
| Blocked Punt Touchdown | 23 | +0.0000 | 0.0000 | +0.0000 | 0.0000 |
| Fumble Recovery (Opponent) Touchdown | 21 | +0.0000 | 0.0000 | -0.0003 | 0.0033 |
| Blocked Field Goal Touchdown | 2 | +0.0000 | 0.0000 | +0.0000 | 0.0000 |
| Fumble Return Touchdown | 43 | +0.0000 | 0.0000 | -0.0000 | 0.0013 |
| Punt Return Touchdown | 38 | +0.0000 | 0.0000 | +0.0000 | 0.0000 |
| Interception Return Touchdown | 134 | +0.0000 | 0.0000 | +0.0010 | 0.0068 |

**2026** (regular season; top 12 types by total |chain - pub|, plus every touchdown type):

| type | n | chain - pub mean | mean abs | shipped - pub mean | mean abs |
|---|---|---|---|---|---|
| Rush | 56,426 | +0.0003 | 0.0013 | +0.0003 | 0.0013 |
| Passing Touchdown | 2,716 | -0.0002 | 0.0169 | -0.0001 | 0.0191 |
| Rushing Touchdown | 2,836 | +0.0024 | 0.0141 | +0.0026 | 0.0159 |
| Pass Reception | 30,191 | +0.0002 | 0.0013 | +0.0002 | 0.0013 |
| Kickoff | 9,500 | +0.0012 | 0.0025 | +0.0012 | 0.0025 |
| Pass Incompletion | 19,202 | +0.0000 | 0.0010 | +0.0000 | 0.0010 |
| Penalty | 8,459 | +0.0003 | 0.0022 | +0.0003 | 0.0022 |
| Sack | 3,198 | -0.0002 | 0.0014 | -0.0002 | 0.0014 |
| Fumble Recovery (Own) | 670 | -0.0003 | 0.0033 | -0.0003 | 0.0033 |
| Field Goal Good | 2,070 | +0.0001 | 0.0005 | +0.0001 | 0.0005 |
| Kickoff Return Touchdown | 40 | -0.0116 | 0.0232 | -0.0116 | 0.0232 |
| Fumble Recovery (Opponent) | 796 | +0.0001 | 0.0010 | +0.0001 | 0.0010 |
| Fumble Recovery (Own) Touchdown | 5 | -0.0033 | 0.0085 | -0.0035 | 0.0083 |
| Punt Team Fumble Recovery Touchdown | 2 | -0.0024 | 0.0087 | -0.0024 | 0.0087 |
| Fumble Return Touchdown | 26 | -0.0006 | 0.0006 | -0.0126 | 0.0138 |
| Punt Return Touchdown | 50 | +0.0000 | 0.0000 | +0.0000 | 0.0000 |
| Blocked Punt Touchdown | 8 | +0.0000 | 0.0000 | +0.0000 | 0.0000 |
| Fumble Recovery (Opponent) Touchdown | 50 | +0.0000 | 0.0000 | -0.0047 | 0.0113 |
| Blocked Field Goal Touchdown | 2 | +0.0000 | 0.0000 | +0.0000 | 0.0000 |
| Interception Return Touchdown | 142 | +0.0000 | 0.0000 | +0.0036 | 0.0079 |
| Missed Field Goal Return Touchdown | 1 | +0.0000 | 0.0000 | +0.0000 | 0.0000 |
| Kickoff Team Fumble Recovery Touchdown | 1 | +0.0000 | 0.0000 | +0.0000 | 0.0000 |

**Touchdowns and the try.** A touchdown row's end score already includes the try (6 points if it failed, 7
or 8 if it was made); the next real row is the kickoff. The published `wp_after` on an offensive touchdown
is the naive model's raw end state on that post-try score with possession kept (`_apply_wp_derivation`,
`.otherwise(wa)`), neither the pre-try state nor the kickoff board. The chain (next row's `wp_before` minus
this row's) therefore valued touchdown and try together and charged a failed try to the scorer. In 2026
the chained WPA of 312 offensive touchdowns whose text names a missed, blocked or failed try averaged
0.0421, against 0.0683 for the other 5,267; the try's part (`try_wpa`) averaged -0.0347 and +0.0023. In 2024:
349 failed tries, `try_wpa` -0.0278; 5,359 others, +0.0030.

The fix (`_touchdown_wpa`) values each scrimmage touchdown at the state before its try. In regulation that
is the naive model on the kickoff state: the receiving team at its 25, 1st and 10, down the scorer's margin
plus 6.92 (6 plus the 0.92 expected try that `cfb_pbp` credits a touchdown), the touchdown's end clock. In
overtime it is `ot_touchdown_wp`, the try's expected value under that period's rules. The scorer is the side
the score moved 6-8 points for, else the type's side (a few rows' types disagree with the score). The
difference from the chained WPA is `try_wpa`, on no player. A made and a failed try after the same
touchdown now give the scorer the same WPA (`test_try_goes_on_no_player`; with the fix reverted it fails, as
does the per-game identity test).

Other folds checked (2026, regular season): 206 `Penalty` rows follow a touchdown before the kickoff (mean
WPA -0.0226). None is a model play, and the touchdown's chain stops at the penalty row, so the penalty's
WP change lands on no player. Made field goals (2,092) and safeties (42) have no try: the next row is the
kick, with the points already counted. No field goal row is a model play; 19 safeties are (sacks and rushes
in the end zone), and their chain runs to the free kick.

**Games that fail the chained check.** These failures are expected, and each is one of two kinds:

- **Truncated feeds.** The last row's end score is not the box score's final, so the last row's WPA is set
  to null. Failing games:
  - 2010: 302450005, 302540202, 302610328, 302680058, 302750235, 302890021, 303240005, 303242572 and
    303312390. These feeds stop early, in periods 2-4, or before the final score in OT.
  - 2014: 400547815 and 400547901. Both are OT games that end before the final score.
  - 2024: 401634301 (the feed stops in Q3 at 14-13; the final is 31-13) and 401643846 (the feed reads 36-30;
    the final is 33-35).

  Some truncated games still pass because the missing part was small. Truncated games per season, passing
  or not: 2010: 12, 2014: 2, 2019: 2, 2024: 4, 2025: 0, 2026: 1.
- **Overtime shootouts with unknown WP.** The deliberately null attempts drop out of the sum:
  - 2024: 401628439 (error −0.095).
  - 2026: 401858528 (error −0.630).

  These lists and the table above count regular-season games only (cfbWAR's scope); the 2024 bowl
  401677180 (truncated, with shootout attempts) also fails.

  Shootout games 401112489 (2019) and 401866418 (2026) pass.

## (c) Correlation with the spread `wpa` on scrimmage plays: sensible, no season looks off

| season | n | Pearson | Spearman | slope (naive on spread) | SD ratio | chained naive vs chained spread: Pearson / slope |
|---|---:|---:|---:|---:|---:|---|
| 2010 | 107,194 | 0.921 | 0.917 | 1.100 | 1.19 | 0.920 / 1.107 |
| 2014 | 121,343 | 0.904 | 0.912 | 1.130 | 1.25 | 0.903 / 1.145 |
| 2019 | 121,962 | 0.898 | 0.915 | 1.129 | 1.26 | 0.897 / 1.149 |
| 2024 | 123,178 | 0.904 | 0.899 | 1.103 | 1.22 | 0.904 / 1.115 |
| 2025 | 125,733 | 0.909 | 0.896 | 1.108 | 1.22 | 0.907 / 1.127 |
| 2026 | 120,146 | 0.909 | 0.898 | 1.115 | 1.23 | 0.906 / 1.131 |

The slope above 1 comes from the pregame line, which the naive model does not see. The ranges below cover
all six seasons, split by the size of the home line.

| home line | Pearson | slope | SD ratio |
|---|---|---|---|
| under 7 points | 0.957-0.959 | 1.06-1.07 | 1.11-1.12 |
| 7-14 | 0.917-0.929 | 1.10-1.14 | 1.20-1.23 |
| 14-21 | 0.82-0.85 | 1.20-1.30 | 1.43-1.54 |
| 21 or more | 0.69-0.74 | 1.32-1.54 | 1.84-2.16 |
| no line | 0.965-0.975 | 0.99-1.12 | 1.02-1.15 |

In mismatches, spread WP sits near 0 or 1, where plays barely move it. Naive WP sits nearer 0.5, so the same
play moves it more.

2010 has the highest overall correlation. It also has the most rows with no line (24,392), and on those rows
the two models nearly agree.

The chained naive WPA tracks the published `wpa_naive` closely on every season:

- Pearson 0.968-0.983;
- slope 0.974-0.994;
- mean absolute difference 0.0012-0.0019.

## The derivation cfbWAR must use

Compute it per game, in `game_play_number` order (ESPN's play sequence). It increases with row order in
every game of 2004, 2008, 2014, 2018, 2024 and 2026, so the result does not depend on how the rows arrive.
A game with no play numbers (three 2008 games and one 2014 game, none with a season type) keeps its row
order.

1. **Real rows** are every row except Timeout rows. A Timeout row gets WPA 0.
2. For each real row that is not the game's last real row:
   `home_wpa_naive = next real row's home_wp_before_naive - home_wp_before_naive`.
   If that next value is null (shootout attempts), use the published
   `home_wp_after_naive - home_wp_before_naive` instead.
3. For the game's last real row:
   - if its `end.homeScore` and `end.awayScore` equal `homeFinalScore` and `awayFinalScore`:
     `home_wpa_naive = result - home_wp_before_naive`, where result is 1 or 0;
   - otherwise the feed is truncated and the row's WPA is null.
4. Offense WPA = `home_wpa_naive` if `start.pos_team.id == homeTeamId`, else `-home_wpa_naive`.
   Defense WPA = −offense WPA.
5. A scrimmage touchdown's offense WPA is then replaced by its value before the try minus `wp_before_naive`
   (above); `try_wpa` keeps the difference, on no player. A scrimmage row without a touchdown type whose score
   moves 6-8 points gives its whole WPA to `try_wpa` and its own WPA is null (next section).

This is the convention sdv-py already ships for the NFL, which nflWAR consumes: `home_wpa = lead(home_wp) -
home_wp`, with the end-of-game row set to the final value. It lives in `sportsdataverse/nfl/ep_wp.py` and
follows nflfastR's `add_wp_variables`. The spread `wpa` built the same way also passes (b), so the two stay
defined alike.

A synthetic self-check runs at the start of the script. It covers telescoping past a stale Timeout row, the
offense sign, and nulling the last row of a truncated feed.

## Touchdowns whose score lags

ESPN's score does not always move on the touchdown row. Counts are for the 2026 regular season (5,968 typed
scrimmage touchdowns), from the shipped `_prepare`:

- **39 touchdowns (37 games) never move the score on their row or the next.** The chain sees no score, so
  their chained WPA is near 0. They keep their type-based value (the scorer is credited), and `try_wpa` takes
  the rest: -4.39 in total.
- **42 scrimmage rows without a touchdown type move the score 6-8 points.** 8 follow one of the 39 stale
  touchdowns (ESPN's score catching up), 4 read as touchdowns in their text (`touchdown`, a kick or a
  conversion), and 30 read as ordinary plays. Their chained WPA, 3.65 in total, carries a touchdown the play
  did not score (or, for the 4, did score but was not typed). It moves to `try_wpa` and their `wpa` is null,
  so they are left out of the models.

Rules compared on those rows:

| rule | stale touchdowns | the 42 untyped rows |
|---|---|---|
| type (round 2) | credited to the scorer | 42 credited with a touchdown's WPA: the catch-up rows double-count |
| score moved 6-8 | 39 scorers get ~0 | 38 non-scoring plays credited with a touchdown |
| type, untyped rows on no player (ships) | credited to the scorer | 4 real touchdowns uncredited |

The shipped rule removes the double count and leaves 4 touchdowns uncredited, the fewest misattributed rows
of the three. Kick and punt returns that move the score are not scrimmage plays and are not modeled either way.

Made-kick touchdowns (score moved 7) are valued at the state before the try, so their `try_wpa` is about 0.
2026 regular season, regulation: offense 5,118 rows, median |`try_wpa`| 1.7e-8, p95 0.015; defense 196 rows,
median 1.3e-8, p95 0.009 (`test_made_kick_touchdown_leaves_no_try` pins the 2026 weeks 1-4 fixture). A
second-quarter touchdown at 0:00 is valued at the second-half kickoff, and in overtime a defensive touchdown
ends the game (NCAA): the offense's WP after it is 0.

## Not verified

- The checks cover only the six seasons listed, and every division in each file. The FBS-only filter was
  not applied.
- Touchdown rows carry the largest gaps between the published `wp_after` and the next `wp_before` because
  that `wp_after` is the model's end state with possession kept on the post-try score (traced above); the
  gap's size per row is measured, not decomposed further.
- The chained values come from cfbWAR's shipped `cfb_player_war._chained_naive_wpa`, which the script
  imports. The 2026-12-13 rerun with it reproduced every number above.

Run:

```bash
.venv/Scripts/python.exe -X utf8 tools/models/cfb_player_war/check_naive_wpa.py <pbp_dir> --fails fails.csv
```

The run took 8 seconds for all six seasons on 2026-12-13, with the per-type tables for 2024-2026 (those
need `cfb_schedules_<season>.parquet` next to the pbp).
