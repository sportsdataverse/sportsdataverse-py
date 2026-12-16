<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [CFB fixtures](#cfb-fixtures)
  - [Sources](#sources)
  - [Games the whole-game oracle leans on](#games-the-whole-game-oracle-leans-on)
  - [cfbfastR R kicker oracle (`cfbfastr_r_opening_kickoff.csv`)](#cfbfastr-r-kicker-oracle-cfbfastr_r_opening_kickoffcsv)
  - [Overtime rule sets (C-M6)](#overtime-rule-sets-c-m6)
  - [cfb4th oracle slice (`cfb4th_2023_slice.csv`, task 1.5)](#cfb4th-oracle-slice-cfb4th_2023_slicecsv-task-15)
  - [Other files here](#other-files-here)
  - [Captures](#captures)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# CFB fixtures

Provenance for the ESPN college-football captures under this directory (quality program task 1.2,
finding C-L14). Every `summary_<game_id>*` file is a real ESPN summary payload for one game; nothing
here is synthetic and nothing is a stored copy of the processor's output.

## Sources

The source URL of every summary is
`https://site.api.espn.com/apis/site/v2/sports/football/college-football/summary?event=<game_id>`.
Three forms are committed (the **form** column below):

- **trimmed** -- `summary_<id>_trimmed.json.gz`: copied from `cfbfastR-cfb-raw/cfb/json/raw/<id>.json`
  (the scraper's store of that same endpoint) and reduced to `boxscore`, `drives`, `gameInfo`,
  `header`, `pickcenter` and `scoringPlays`, the keys the processor reads (see `_trimmed` in
  `tests/cfb/test_cfb_pbp_offline.py`). The whole game is kept.
- **raw allowlist** -- `summary_<id>.json`: `CFBPlayProcess(gameId=<id>, raw=True).espn_cfb_pbp()`,
  the endpoint's payload filtered to the processor's key allowlist (`tools/capture_cfb_fixtures.py`).
- **full summary** -- `summary_<id>.json`: the endpoint's payload as returned (it also carries keys
  such as `meta`, `news` or `wallclockAvailable`).

The capture date of the older files was not recorded; the **first committed** column (commit, date,
PR) is the latest date the payload can be from. `summary_401112489_trimmed.json.gz` was captured for
task 1.2 on 2026-10-11 (10:05 UTC) with
`CFBPlayProcess(gameId=401112489, raw=True).espn_cfb_pbp()`, one request, and trimmed as above; its
play ids match `cfbfastR-cfb-raw/cfb/json/raw/401112489.json` exactly (236 plays).

## Games the whole-game oracle leans on

- **400547866** (Kansas @ West Virginia, 2014) -- an away-kicked game (the home team receives) for
  C-NF-2 / C-M13: before task 2.6 the processor's row-1 value named the receiving team, so the column
  was not even a game-wide constant, and its home-kicked partners 400547699 and 400547865 were wrong
  on every row.
  `tests/cfb/test_cfb_whole_game_oracle.py` reads the opening kicker from the feed on 85 captures, 43
  of them kicked off by the home team.
- **400559176** (West Alabama @ Jacksonville State, 2014) -- the feed contradicts itself: ESPN files
  the opening kickoff under the RECEIVING team (West Alabama, 2695: "N/A kickoff for 55 yds, Daryl
  Collins return for 23 yds to the WAlab 33"), who then snaps first. Jacksonville State (55, home)
  kicked; the oracle settles it from the snap order (`_opening_kicker`). Not in cfbfastR's R tree.
- **401301042** -- the `summary_pickcenter` odds round trip (C-M19).
- **401856682** -- the Q4 Fumble Recovery (Own) with ESPN's degenerate `end` block (supp-002).

## cfbfastR R kicker oracle (`cfbfastr_r_opening_kickoff.csv`)

A second, independent opening-kicker oracle: cfbfastR's own R output, not sdv-py's. For each of the 89
captures from 2014-2026 found in `cfbfastR-dev/cfbfastR-data/data/rds/pbp_players_pos_<season>.rds`
(written by `week.R` -> `cfbfastR::cfbd_pbp_data(year, week, epa_wpa = TRUE)` on CFBD data; that tree
at commit `afd26c5`, 2026-10-11), the row holds the value of `receives_2H_kickoff` on cfbfastR's game
play 1 (1 = the home team kicked off), the home and away schools, and play 1's `play_type` and
`def_pos_team`. Extracted on 2026-10-11 with R 4.6.1:

```r
d <- readRDS(sprintf("data/rds/pbp_players_pos_%d.rds", season))
x <- d[d$game_id == game_id, ]; x <- x[order(x$game_play_number), ]
c(x$receives_2H_kickoff[1], x$home[1], x$away[1], x$play_type[1], x$def_pos_team[1])
```

The test compares it with the feed oracle where cfbfastR's play 1 is the kickoff (its rule falls back
to the first scrimmage play's defense otherwise, which CFBD's play order makes unreliable) and the
feed names the kicker: 64 of 64 agree.

## Overtime rule sets (C-M6)

One capture inside each CFB overtime rule set (NCAA football rules), each reaching the
overtime its rule is about; `tools/check_ot_era_captures.py` checks them.

| rule set | rule id | capture | why |
|---|---|---|---|
| <2019 | `cfb-1996-overtime-introduced` | 243040130 | Michigan State @ Michigan, 2004: three overtimes, the third forcing two-point tries; no shootout |
| 2019-20 | `cfb-2019-overtime-shootout-from-fifth` | 401112489 | North Carolina @ Virginia Tech, 2019-10-19: six overtimes, the two-point shootout from the fifth. ESPN files every overtime-1-to-5 row as period 5, the two touchdowns as period 6 and the winning try as period 10 |
| 2021+ | `cfb-2021-overtime-shootout-from-third` | 401282146 | Alabama @ Auburn, 2021: four overtimes, the shootout from the third |

The check reads ESPN's period LABEL, not an overtime count: on 401112489 ESPN files overtimes 1-5 as
period 5, so the label alone cannot tell the third overtime from the fifth. The processor's gate
(`_ot_no_touchdown_before`, table `model_vars.OT_SHOOTOUT_FROM_PERIOD`) therefore takes a try as a
shootout attempt when the season has a shootout and the row is either labeled inside it or not
preceded by a touchdown; `tests/cfb/test_cfb_overtime_eras.py` holds one test per rule set (401628439,
whose attempts are labeled 5, 9 and 12, covers 2021+ alongside 401282146). Two captures pin the table's
cuts, both trimmed from `cfbfastR-cfb-raw/cfb/json/raw/<id>.json` (committed there 2026-07-29,
`5c7cc45df3`) for task 3.2:

- **272870068** (Nevada @ Boise State, 2007, four overtimes all filed as period 5): Nevada's forced
  third-overtime try "Two-point conversion attempt, PASS FAILED." is filed before its touchdown; no
  shootout before 2019, so it is the touchdown's try.
- **401524025** (Arizona @ USC, 2023, three overtimes): "Caleb Williams Run for Two-Point Conversion"
  (period 7) follows the second-overtime touchdown; from 2021 the third overtime is a shootout.

Task 3.4 (g) adds two, trimmed the same way from `cfbfastR-cfb-raw/cfb/json/raw/<id>.json`:

- **401866418** (Jacksonville State @ Ohio, 2026, four overtimes; `89812aa7b4`): ESPN's period-6
  "End of OT." marker carries 17-34 (the first one, period 5, carries 31-31), which reaches the
  shootout attempts as a 7-point margin (the linescore has 27-27); those attempts have a null win
  probability.
- **401677180** (Pittsburgh @ Toledo, 2024, six overtimes; `af9c0c24cb`): ESPN's scores run Toledo 2
  ahead from the third overtime (42-44 where the linescore has 42-42), so the fifth overtime's first
  attempt starts on -2; a shootout period that does not open tied has a null win probability.

Other overtime captures: 252600087, 262522509, 322802005, 332570254, 400547980, 400869264,
400869817, 401112081, 401301042, 401628439 (eight overtimes), 401752854, 401754543, 401754554,
401754585, 401761665, 401762461, 401762856, 401858224.

## cfb4th oracle slice (`cfb4th_2023_slice.csv`, task 1.5)

Read by `tests/cfb/test_cfb_fourth_down.py::test_cfb4th_oracle_2023` (gap-C-124). 302 rows x 24 cols.

- **Oracle (`cfb4th_*` columns).** cfb4th 0.1.2 `add_4th_probs()` under R 4.6.1, run 2026-10-11 00:47 EDT by
  the live-local check on `cfbfastR::load_cfb_pbp(2023)` (the R-produced `cfbfastR-data` release, 254,090
  rows): fourth downs with a yard line, `spread` and `over_under` in periods 1-4 (21,851 rows),
  `set.seed(7); f[sample(nrow(f), 500), ]`, 490 scored. Script (verbatim in the check's directory,
  `cfb4th_oracle.R`):

```r
d <- cfbfastR::load_cfb_pbp(2023)
f <- d %>% filter(down == 4, !is.na(yards_to_goal), !is.na(spread), !is.na(over_under), period <= 4)
set.seed(7); f <- f[sample(nrow(f), 500), ] %>% arrange(game_id, id_play)
p <- cfb4th::add_4th_probs(f)   # -> cfb4th_oracle_2023.csv (sha256 prefix 0c3f86e9ce1534d1)
```

- **Inputs (every other column).** The sdv-py release pbp the Python surface reads,
  `sportsdataverse.cfb.load_cfb_pbp([2023])` (sportsdataverse-data `cfb_pbp` 2023 asset, read 2026-10-11),
  restricted to `id` + the `_PBP_COLS` sources of `cfb/cfb_fourth_down.py` (the release has no
  `ot_second_possession`; every row is regulation). Joined to the oracle on the play-state key
  (`game_id, period, start.TimeSecsRem, start.down, start.distance, start.yardsToEndzone`; R ids are
  float-rounded, so `id_play` cannot be the key), deduplicated on that key: 302 rows (255 of the 412
  oracle games exist in the Python 2023 asset, W-H6), 293 with a finite oracle `go_wp`.
- **2H-kickoff flag (regenerated 2026-12-01).** `start.pos_team_receives_2H_kickoff` was the release's old
  `1 - is_home` value. It is now the published definition: true only in periods 1-2 for the possession team that
  kicked off the first half (`firstHalfKickoffTeamId` in each game's cfbfastR-cfb-raw final; the possession team is
  the home or away team by `start.is_home`). 173 of 302 rows changed (132 true->false, 41 false->true); no other
  column changed. The retrained WP boosters read this flag, so a stale value mis-scored the 2023 slice.
- The R `spread` is NOT an input here: its sign is opposite ESPN's `homeTeamSpread` (substituting it
  collapses `go_wp` corr to 0.39), so the Python inputs stay native.

## Other files here

`fox/`, `series/` and `wp_overtime/` carry their own READMEs.
`partial_final_322450006.json.gz` (`tests/football/sources/test_dispatch.py`): ESPN's summary of 322450006 (2012,
final, 26 plays), captured 2026-12-07 for Game on Paper's GAMEONPAPER-3 fix and gzipped unchanged; a final
`corrupt_pbp_check` leaves unmodelled. Outside the `summary_*` globs. The rest are described in the
docstrings of the tests that read them: `cbs_cfb/` (`tests/cfb/cbs_pbp/test_to_espn_summary.py`; the two
`*_participants.json.gz` files, a trimmed CBS bundle beside the same game's ESPN play states and participant
names, captured 2026-11-30, in `tests/cfb/cbs_pbp/test_participants.py`),
`yahoo_cfb/` (`tests/cfb/yahoo_pbp/test_to_espn_summary.py`, `tests/cfb/test_cfb_yahoo_ext.py`; its
`participants/` subfolder has its own README),
`participants_401856682.json` (`tests/cfb/test_cfb_box_score_denominators.py`,
`tests/cfb/test_cfb_jersey_special_teams.py`, `tests/cfb/test_cfb_player_slots.py`), `player_slots/plays.json`
(`tests/cfb/test_cfb_player_slots.py`: 20 plays from 12 games of 2025-26, captured 2026-11-30, one per slot rule:
each play's processed columns from `CFBPlayProcess` on the ESPN summary, its core-v2 `participants` pivoted by
`play_participants_from_items` (only the non-empty roles kept), and its row in the `espn_cfb_play_participants`
release, whose lists are text) and `fox_cfb_event_41616_data.json`
(`tests/cfb/test_cfb_pbp_fox_offline.py`). `pass_rule_leftovers/` (`tests/cfb/test_cfb_pass_rule_leftovers.py`) holds eight trimmed games (252450254, 252460228, 252532305, 252600218, 262522509, 400869478, 401757284, 401757299) and `kick_rows.parquet`, 643 rows of the `espn_cfb_pbp` release read 2026-12-15: every punt and kickoff that states a loss on the kick, every kickoff return for a loss and every punt return that lost 15 or more, with the receiver's next start (`next_start`). `rush_typed_passes/` (`tests/cfb/test_cfb_rush_typed_passes.py`, which also reads `review_laterals/`'s 313160024) holds 401111653 (2019, Clemson @ Georgia Tech), trimmed the same way, whose "Tobias Oliver sacked by ..." ESPN typed a rush. `review_laterals/` (`tests/cfb/test_cfb_review_and_laterals.py`) holds eight trimmed captures (the `trimmed` form above, from `cfbfastR-cfb-raw` on 2026-11-24, outside the whole-game oracle's glob): 303580202 (2010) and 313160024 (2011) with an old-NCAA review note, 401752747 (2025) and 401856671 (2026) with an overturned touchdown, 401856666 and 401858440 (2026) with a lateral, 401864432 and 401866410 (2026, read from `cfbfastR-cfb-raw` on 2026-12-15) with a lateral name that ran into its clause, plus `lateral_aux_<id>.json.gz` for those two (the game's play participants and its roster cut to the id, name, team and jersey fields). `turnover_scorer/` (`tests/cfb/test_cfb_turnover_scorer.py`, ACC-0245) holds three trimmed captures (the `trimmed` form above, from `cfbfastR-cfb-raw` on 2026-12-15): 401013365 (2018), an interception its passer's team fumbled back into its own touchdown, and two defensive interception-return touchdowns that stay the defense's, 400934555 (2017, the interceptor's own fumble recovery) and 272580057 (2007, a row whose scoreboard jumps for both teams). `supp002/` holds 37 trimmed captures (the `trimmed` form above,
`pass_rule_0344/` (`tests/cfb/test_cfb_pass_rule_fumbles_laterals.py`) holds five trimmed captures (the `trimmed` form above, from `cfbfastR-cfb-raw` commits `b598a0f3c0`, `5152067107`, `1e73ee9657` (2026-07-29) and `e818e28535` (2026-07-28); outside the whole-game oracle's glob): 401761640 (2025, Marshall @ Coastal Carolina) with a pick whose returner fumbled, typed "Fumble Recovery (Opponent)", and a "Fumble"-typed completion; 312460025 (2011, Fresno State @ California) with a strip-sack returned for a touchdown, typed "Extra Point Good" by ESPN; 401757309 (2025, New Mexico State @ UTEP) and 401012865 (2018, Wisconsin @ Iowa) with a lateral after the catch ("lateral to", "lat. to"); and 252460127 (2005, Kent State @ Michigan State) with a fumbled catch whose return reads "for no gain" (ACC-2026-0344).
from `cfbfastR-cfb-raw` at `98deb3f091`) for the supp-002 candidate count
(`tests/cfb/test_cfb_supp002_degenerate_end.py`); they are not `summary_*` files, so the whole-game
oracle does not pick them up.
`usage_players_{2025,2026}_slice.parquet` and `usage_position_groups_{2025,2026}_slice.parquet`
(`tests/cfb/test_cfb_usage_split_hook.py`) are Alabama's three most-targeted players (2025: Germie Bernard 102,
Ryan Coleman-Williams 71, Isaiah Horton 57; 2026: Rico Scott 68, then Lotzeir Brooks and Coleman-Williams at 57,
both kept) and its three position groups with the most targets (WR, RB and TE in 2025; WR, TE and RB in 2026), cut from the `sportsdataverse-data` release assets `espn_cfb_usage_players` and
`espn_cfb_usage_position_groups`. The 2025 files come from the 2026-12-04 rebuild, which carries `rush_epa`,
`target_epa`, `epa_per_rush` and `epa_per_target`; the 2026 files from the asset published 2026-12-01, before
that split, which has none of the four.
`return_tds/` holds 1 trimmed capture (the `trimmed` form above, from `cfbfastR-cfb-raw` commit `653144b98a`,
2026-06-14): 302820166, New Mexico State @ New Mexico 2010, a punt the punting team recovers in the end zone. It
drives `test_the_box_gives_a_punting_team_touchdown_to_no_returner`.

`drive_meta/` holds 2 trimmed captures (the `trimmed` form above, from `cfbfastR-cfb-raw/cfb/json/raw/<id>.json`
at `ee755dc65a`, trimmed 2026-10-22) whose drives never carry one key: 272560120 (2007, no `start.clock`) and
400547808 (2014, no `team`). They drive `test_drive_columns_no_drive_carries_keep_the_documented_type`
(task 5.1, C-L5 / R980-1); they are not `summary_*` files at the top level, so the whole-game oracle does not pick them up.
`rush_forms/282782655_trimmed.json.gz` (Tulane @ Army, 2008) is one more trimmed capture, from
`cfbfastR-cfb-raw/cfb/json/raw/282782655.json` at `9c61a436cc`, for the directional rush-loss reader
(`test_stated_rush_yardage_is_read`, EX-1.2-a, play 282782655087); it is not a `summary_*` file either.
`stranded_copies/` holds 8 trimmed captures (the `trimmed` form above, from `cfbfastR-cfb-raw/cfb/json/raw/<id>.json`
at `19865a79e3`, trimmed 2026-10-20): 252462426, 292900218, 400548291, 401282272, 401309834, 401327913, 401524051 and
401636866. Each holds one real row that a key of the stranded-copy rule in `_drop_espn_play_copies` keeps or drops
(`test_a_stranded_copy_needs_every_key_of_its_twin`, R312-1 / R312-2). They are not `summary_*` files either.
`two_point/` holds 2 trimmed captures (the `trimmed` form above, from `cfbfastR-cfb-raw/cfb/json/raw/<id>.json`, trimmed 2026-12-12): 401282256
(Florida Atlantic @ Old Dominion, 2021, at `3beb80ebeb`) and 401858241 (Missouri State @ SMU, 2026, at
`d5cda396ae`), each with a touchdown row whose two-point result ESPN's pointAfterAttempt and the scoreboard disagree on
(`test_two_point_result_follows_the_scoreboard_where_espn_disagrees`, #1636). They are not `summary_*` files either.
`final_score/` holds 13 trimmed captures (the `trimmed` form above, from `cfbfastR-cfb-raw/cfb/json/raw/<id>.json` at
`b598a0f3c0`, committed there 2026-07-29, trimmed 2026-12-12): the 2025 games whose play-by-play ended on a score that
is not the final (`tests/cfb/test_cfb_final_score_gaps.py`, NM-0405). 401752730, 401752794, 401752863, 401756906,
401757224, 401760396 and 401762838 carry a score ESPN books again on the next kickoff; 401757301 a running score wrong
from the first quarter; 401757303, 401761635 and 401762508 plays filed after "End of 4th quarter". Two guard the fix's
edges: 401756966 (2025), whose lone stale post-final copy the clock test already moves and the new rule leaves alone,
and
400934543 (Kansas State @ Texas Tech, 2017, at `e789a8db4c`), which ends off its final in a way the repair must leave
alone. They are not `summary_*` files either.
`snapshot_copies/` holds 5 trimmed captures (the `trimmed` form above, from `cfbfastR-cfb-raw/cfb/json/raw/<id>.json`
at `5d81242edc`, trimmed 2026-10-30) for the live-feed snapshot rule `_drop_feed_snapshot_copies`: 292620166 (UTEP @
New Mexico State, 2009; drives refiled whole, 1,417 rows), 312602572 (Southeastern Louisiana @ Southern Miss, 2011;
growing prefixes, 889 rows), 400756912 (Miami @ Florida Atlantic, 2015; one completion 74 times, 1,493 rows), 401013351
(Wisconsin @ Penn State, 2018; back-to-back timeouts at 0:03, both real) and 400547745 (Louisville @ Clemson, 2014; a
copy filed ahead of the penalty that set it up). They are not `summary_*` files either: the whole-game oracle would
read their snapshot noise as the game.
`qb_hurry/game_roster_401754579.json.gz` is the game roster of 401754579 (Georgia Tech @ NC State, 2025), from
`cfbfastR-cfb-raw/cfb/game_rosters/json/401754579.json` at `b598a0f3c0`, cut to `athlete_id`, `team_id`, `full_name`,
`last_name` and `jersey`, for the hurrier's roster match (`tests/cfb/test_cfb_qb_hurrier.py`).
`actor_details/` holds 2 trimmed captures, their rosters and one participants frame, with its own README, for the
actor slots' jerseys and positions (`tests/cfb/test_cfb_actor_details.py`); they are not `summary_*` files.
`fair_catch/` holds 5 trimmed captures with its own README, for the kickoff fair-catch spot rule
(`tests/cfb/test_cfb_kickoff_fair_catch_spot.py`); they are not `summary_*` files either.
`ot_timeouts/` holds 9 trimmed captures (the `trimmed` form above, from `cfbfastR-cfb-raw/cfb/json/raw/<id>.json` at
`b598a0f3c0`, trimmed 2026-11-01) for the overtime timeout windows (`tests/cfb/test_cfb_ot_timeout_windows.py`):
401754372 (California @ Virginia Tech, 2025, two overtimes; its row order files Cal's OT1 touchdown between two
Virginia Tech OT1 rows) and 401760426 (San Diego State @ New Mexico, 2025, two overtimes; New Mexico's OT2 timeout is
filed under a second-quarter drive). Added 2026-12-13 from `cfbfastR-cfb-raw` `6dd0d70f67` (ACC-2026-0222):
401757286 (Western Kentucky @ Louisiana Tech, 2025, OT; a timeout that keeps an earlier snap's sequence number) and
401752764 (Auburn @ Vanderbilt, 2025, OT) for the 2025+ overtime row order, and 213070145 (Arkansas @ Ole Miss, 2001,
seven overtimes) and 252812711 (Ball State @ Western Michigan, 2005, five), whose linescores collapse every overtime
into one entry (the test reads the top-level 272870068, Nevada @ Boise State 2007, four, the same way); and
401858496 (Indiana @ Michigan, 2026), 401752749 (Texas @ Mississippi State, 2025) and 401862694 (The Citadel @
Charlotte, 2026, three overtimes), whose timeouts the wall clock places against their sequence numbers. They are
not `summary_*` files at the top level, so the whole-game oracle does not pick them up.
`punt_yards/` holds 1 trimmed capture (the `trimmed` form above, from `cfbfastR-cfb-raw` `6dd0d70f67`, 2026-12-13,
ACC-2026-0222) for `tests/cfb/test_cfb_punt_for_yards.py`: 282992633 (Alabama @ Tennessee, 2008), whose "Team punt
for no gain to the Alab 32" published 32. Kept out of the top level so the whole-game oracle does not pick it up.
`nm0293/` holds 20 trimmed captures (the `trimmed` form above, fetched from the summary endpoint 2026-12-10,
one request each) for the producer fixes behind the validation cron's CFB findings
(`tests/cfb/test_cfb_nm0293_definitional_fixes.py`): 252440248 (Oregon @ Houston, 2005), 252460025 (Sacramento
State @ California, 2005), 262872751 (Utah @ Wyoming, 2006), 292830166 (Utah State @ New Mexico State, 2009),
302542097 (Old Dominion @ Campbell, 2010), 400869071 (Kentucky @ Louisville, 2016), 401281949 (Louisiana Tech @
Mississippi State, 2021), 401643788 (Northwestern State @ South Alabama, 2024), 401856787 (Southern @ Houston,
2026) and 401861968 (Old Dominion @ UConn, 2026). Five more were trimmed 2026-12-11 from `cfbfastR-cfb-raw`
`aa1bc742f4` (`cfb/json/raw/{game_id}.json`): 282990235 (Southern Miss @ Memphis, 2008), 303030030 (Oregon @ USC,
2010), 303312390 (South Florida @ Miami, 2010), 400547746 (Syracuse @ Clemson, 2014) and 401282230 (Louisiana Tech
@ UTEP, 2021).
Five serve the snap-state repair (`tests/cfb/test_cfb_nm0319_snap_state.py`, NM-0319): 401761632 (Texas State @
Marshall, 2025), fetched from the summary endpoint 2026-12-10, and four trimmed 2026-12-11 from `cfbfastR-cfb-raw`
`6082aaceec`: 242480201 (Bowling Green @ Oklahoma, 2004), 263150197 (Baylor @ Oklahoma State, 2006), 400548203
(Utah State @ Arkansas State, 2014) and 400760493 (Army @ Eastern Michigan, 2015).
`box_convention/` holds 3 trimmed captures (the `trimmed` form above, fetched from the summary endpoint 2026-11-19,
one request each) for the NCAA box-score rushing convention (`tests/cfb/test_cfb_box_rushing_convention.py`):
401856864 (Utah @ Arizona), 401856884 (Florida @ Kentucky) and 401856889 (Alabama @ Vanderbilt), all 2026 week 12.
`stuff_end_states/` holds one trimmed capture with its own README, 401856886 (Auburn @ Mississippi State, 2026-11-14),
for the stuff flags and two broken end states (`tests/cfb/test_cfb_pbp_processor_fixes.py`); not a `summary_*` file either.

## Captures

| game id | season | game | last period | form | file | first committed |
|---|---|---|---|---|---|---|
| 242972641 | 2004 | Texas Longhorns @ Texas Tech Red Raiders | 4 | trimmed | `summary_242972641_trimmed.json.gz` | `12ddb2ad28` 2026-09-22 #567 |
| 243040130 | 2004 | Michigan State Spartans @ Michigan Wolverines | 7 | raw allowlist | `summary_243040130.json` | `c578431ac2` 2026-09-17 #517 |
| 243040265 | 2004 | USC Trojans @ Washington State Cougars | 4 | trimmed | `summary_243040265_trimmed.json.gz` | `c146e82803` 2026-09-26 #585 |
| 243042579 | 2004 | Tennessee Volunteers @ South Carolina Gamecocks | 4 | raw allowlist | `summary_243042579.json` | `7c30c24442` 2026-09-17 #506 |
| 243110264 | 2004 | Arizona Wildcats @ Washington Huskies | 4 | trimmed | `summary_243110264_trimmed.json.gz` | `50d24c9978` 2026-09-26 #588 |
| 243392572 | 2004 | California Golden Bears @ Southern Miss Golden Eagles | 4 | trimmed | `summary_243392572_trimmed.json.gz` | `ffa116cd09` 2026-09-26 #586 |
| 252452117 | 2005 | Indiana Hoosiers @ Central Michigan Chippewas | 4 | trimmed | `summary_252452117_trimmed.json.gz` | re-filed plays, 2026-12-16, from `cfbfastR-cfb-raw` `f52206ed6f` |
| 252460252 | 2005 | Boston College Eagles @ BYU Cougars | 4 | raw allowlist | `summary_252460252.json` | `7c30c24442` 2026-09-17 #506 |
| 252530142 | 2005 | New Mexico Lobos @ Missouri Tigers | 4 | trimmed | `summary_252530142_trimmed.json.gz` | re-filed plays, 2026-12-16, from `cfbfastR-cfb-raw` `f52206ed6f` |
| 252532751 | 2005 | Louisiana Monroe Warhawks @ Wyoming Cowboys | 4 | raw allowlist | `summary_252532751.json` | `7c30c24442` 2026-09-17 #506 |
| 252600087 | 2005 | Michigan State Spartans @ Notre Dame Fighting Irish | 5 | raw allowlist | `summary_252600087.json` | `e9c3ca7c48` 2026-09-18 #538 |
| 252740026 | 2005 | Washington Huskies @ UCLA Bruins | 4 | full summary | `summary_252740026.json` | `5fc20535a6` 2026-08-29 |
| 260020057 | 2005 | Iowa Hawkeyes @ Florida Gators | 4 | trimmed | `summary_260020057_trimmed.json.gz` | re-filed plays, 2026-12-15, from `cfbfastR-cfb-raw` `f52206ed6f` |
| 262522509 | 2006 | Miami (OH) RedHawks @ Purdue Boilermakers | 5 | raw allowlist | `summary_262522509.json` | `14e1c8c10f` 2026-09-17 #526 |
| 262660245 | 2006 | Louisiana Tech Bulldogs @ Texas A&M Aggies | 4 | raw allowlist | `summary_262660245.json` | `14e1c8c10f` 2026-09-17 #526 |
| 262940151 | 2006 | SMU Mustangs @ East Carolina Pirates | 4 | full summary | `summary_262940151.json` | `bc28eda428` 2026-08-29 |
| 263080052 | 2006 | Virginia Cavaliers @ Florida State Seminoles | 4 | trimmed | `summary_263080052_trimmed.json.gz` | re-filed plays, 2026-12-15, from `cfbfastR-cfb-raw` `f52206ed6f` |
| 272650152 | 2007 | Clemson Tigers @ NC State Wolfpack | 4 | trimmed | `summary_272650152_trimmed.json.gz` | `edd88af3b2` 2026-09-26 #580 |
| 272650194 | 2007 | Northwestern Wildcats @ Ohio State Buckeyes | 4 | trimmed | `summary_272650194_trimmed.json.gz` | `99484724be` 2026-10-01 #651 |
| 272792711 | 2007 | Akron Zips @ Western Michigan Broncos | 4 | trimmed | `summary_272792711_trimmed.json.gz` | re-filed plays, 2026-12-16, from `cfbfastR-cfb-raw` `f52206ed6f` |
| 272870068 | 2007 | Nevada Wolf Pack @ Boise State Broncos | 5 | trimmed | `summary_272870068_trimmed.json.gz` | task 3.2 (#792), 2026-10-11, from `cfbfastR-cfb-raw` `5c7cc45df3` |
| 282410024 | 2008 | Oregon State Beavers @ Stanford Cardinal | 4 | trimmed | `summary_282410024_trimmed.json.gz` | `50d24c9978` 2026-09-26 #588 |
| 282430151 | 2008 | Virginia Tech Hokies @ East Carolina Pirates | 4 | trimmed | `summary_282430151_trimmed.json.gz` | `ffa116cd09` 2026-09-26 #586 |
| 282432641 | 2008 | Eastern Washington Eagles @ Texas Tech Red Raiders | 4 | trimmed | `summary_282432641_trimmed.json.gz` | `ffa116cd09` 2026-09-26 #586 |
| 282570328 | 2008 | Utah Utes @ Utah State Aggies | 4 | trimmed | `summary_282570328_trimmed.json.gz` | `50d24c9978` 2026-09-26 #588 |
| 282640084 | 2008 | Ball State Cardinals @ Indiana Hoosiers | 4 | trimmed | `summary_282640084_trimmed.json.gz` | `99484724be` 2026-10-01 #651 |
| 282710130 | 2008 | Wisconsin Badgers @ Michigan Wolverines | 4 | trimmed | `summary_282710130_trimmed.json.gz` | `ffa116cd09` 2026-09-26 #586 |
| 282782116 | 2008 | SMU Mustangs @ UCF Knights | 4 | trimmed | `summary_282782116_trimmed.json.gz` | re-filed plays, 2026-12-16, from `cfbfastR-cfb-raw` `f52206ed6f` |
| 292542649 | 2009 | Colorado Buffaloes @ Toledo Rockets | 4 | trimmed | `summary_292542649_trimmed.json.gz` | `ffa116cd09` 2026-09-26 #586 |
| 292550142 | 2009 | Bowling Green Falcons @ Missouri Tigers | 4 | trimmed | `summary_292550142_trimmed.json.gz` | re-filed plays, 2026-12-15, from `cfbfastR-cfb-raw` `f52206ed6f` |
| 292810142 | 2009 | Nebraska Cornhuskers @ Missouri Tigers | 4 | trimmed | `summary_292810142_trimmed.json.gz` | `ffa116cd09` 2026-09-26 #586 |
| 293182305 | 2009 | Nebraska Cornhuskers @ Kansas Jayhawks | 4 | trimmed | `summary_293182305_trimmed.json.gz` | `ffa116cd09` 2026-09-26 #586 |
| 293250145 | 2009 | LSU Tigers @ Ole Miss Rebels | 4 | trimmed | `summary_293250145_trimmed.json.gz` | `50d24c9978` 2026-09-26 #588 |
| 302450154 | 2010 | Presbyterian College Blue Hose @ Wake Forest Demon Deacons | 4 | trimmed | `summary_302450154_trimmed.json.gz` | `ffa116cd09` 2026-09-26 #586 |
| 302540025 | 2010 | Colorado Buffaloes @ California Golden Bears | 4 | raw allowlist | `summary_302540025.json` | `e9c3ca7c48` 2026-09-18 #538 |
| 302890150 | 2010 | Miami Hurricanes @ Duke Blue Devils | 4 | trimmed | `summary_302890150_trimmed.json.gz` | re-filed plays, 2026-12-15, from `cfbfastR-cfb-raw` `f52206ed6f` |
| 303102638 | 2010 | SMU Mustangs @ UTEP Miners | 4 | trimmed | `summary_303102638_trimmed.json.gz` | `88acd48d21` 2026-09-30 #643 |
| 312600158 | 2011 | Washington Huskies @ Nebraska Cornhuskers | 4 | trimmed | `summary_312600158_trimmed.json.gz` | re-filed plays, 2026-12-15, from `cfbfastR-cfb-raw` `f52206ed6f` |
| 312742426 | 2011 | Air Force Falcons @ Navy Midshipmen | 5 | trimmed | `summary_312742426_trimmed.json.gz` | re-filed plays, 2026-12-15, from `cfbfastR-cfb-raw` `f52206ed6f` |
| 313090025 | 2011 | Washington State Cougars @ California Golden Bears | 4 | trimmed | `summary_313090025_trimmed.json.gz` | `ffa116cd09` 2026-09-26 #586 |
| 322430041 | 2012 | Massachusetts Minutemen @ Connecticut Huskies | 4 | trimmed | `summary_322430041_trimmed.json.gz` | `c146e82803` 2026-09-26 #585 |
| 322590228 | 2012 | Furman Paladins @ Clemson Tigers | 4 | trimmed | `summary_322590228_trimmed.json.gz` | `50d24c9978` 2026-09-26 #588 |
| 322802005 | 2012 | Navy Midshipmen @ Air Force Falcons | 5 | trimmed | `summary_322802005_trimmed.json.gz` | `ffa116cd09` 2026-09-26 #586 |
| 322942309 | 2012 | Western Michigan Broncos @ Kent State Golden Flashes | 4 | trimmed | `summary_322942309_trimmed.json.gz` | re-filed plays, 2026-12-15, from `cfbfastR-cfb-raw` `f52206ed6f` |
| 323150249 | 2012 | South Alabama Jaguars @ North Texas Mean Green | 4 | trimmed | `summary_323150249_trimmed.json.gz` | re-filed plays, 2026-12-15, from `cfbfastR-cfb-raw` `f52206ed6f` |
| 332570254 | 2013 | Oregon State Beavers @ Utah Utes | 5 | raw allowlist | `summary_332570254.json` | `7c30c24442` 2026-09-17 #506 |
| 332850349 | 2013 | Eastern Michigan Eagles @ Army Black Knights | 4 | trimmed | `summary_332850349_trimmed.json.gz` | re-filed plays, 2026-12-16, from `cfbfastR-cfb-raw` `f52206ed6f` |
| 332852449 | 2013 | Missouri State Bears @ North Dakota State Bison | 4 | trimmed | `summary_332852449_trimmed.json.gz` | `50d24c9978` 2026-09-26 #588 |
| 332990030 | 2013 | Utah Utes @ USC Trojans | 4 | raw allowlist | `summary_332990030.json` | `c578431ac2` 2026-09-17 #517 |
| 333130023 | 2013 | San Diego State Aztecs @ San Jose State Spartans | 4 | raw allowlist | `summary_333130023.json` | `c578431ac2` 2026-09-17 #517 |
| 333270278 | 2013 | New Mexico Lobos @ Fresno State Bulldogs | 4 | trimmed | `summary_333270278_trimmed.json.gz` | re-filed plays, 2026-12-16, from `cfbfastR-cfb-raw` `f52206ed6f` |
| 400547673 | 2014 | Tulane Green Wave @ Duke Blue Devils | 4 | trimmed | `summary_400547673_trimmed.json.gz` | `01d3c1ad62` 2026-09-30 #636 |
| 400547699 | 2014 | Memphis Tigers @ SMU Mustangs | 4 | trimmed | `summary_400547699_trimmed.json.gz` | `c7a7803182` 2026-10-01 #649 |
| 400547865 | 2014 | Baylor Bears @ Texas Longhorns | 4 | trimmed | `summary_400547865_trimmed.json.gz` | `190438a6b2` 2026-09-30 #641 |
| 400547866 | 2014 | Kansas Jayhawks @ West Virginia Mountaineers | 4 | trimmed | `summary_400547866_trimmed.json.gz` | `190438a6b2` 2026-09-30 #641 |
| 400547980 | 2014 | Northwestern Wildcats @ Notre Dame Fighting Irish | 5 | trimmed | `summary_400547980_trimmed.json.gz` | `c146e82803` 2026-09-26 #585 |
| 400548023 | 2014 | Rice Owls @ Texas A&M Aggies | 4 | trimmed | `summary_400548023_trimmed.json.gz` | `190438a6b2` 2026-09-30 #641 |
| 400548110 | 2014 | Western Michigan Broncos @ Idaho Vandals | 4 | trimmed | `summary_400548110_trimmed.json.gz` | cfb 3.4 R837-1, 2026-10-19, from `cfbfastR-cfb-raw` `ee755dc65a` |
| 400548134 | 2014 | Army Black Knights @ Kent State Golden Flashes | 4 | trimmed | `summary_400548134_trimmed.json.gz` | `46b754c9fb` 2026-09-30 #637 |
| 400548250 | 2014 | Utah State Aggies @ Boise State Broncos | 4 | trimmed | `summary_400548250_trimmed.json.gz` | `ffa116cd09` 2026-09-26 #586 |
| 400548335 | 2014 | Vanderbilt Commodores @ Mississippi State Bulldogs | 4 | trimmed | `summary_400548335_trimmed.json.gz` | re-filed plays, 2026-12-15, from `cfbfastR-cfb-raw` `f52206ed6f` |
| 400548425 | 2014 | Idaho Vandals @ Georgia Southern Eagles | 4 | trimmed | `summary_400548425_trimmed.json.gz` | `ffa116cd09` 2026-09-26 #586 |
| 400559176 | 2014 | West Alabama Tigers @ Jacksonville State Gamecocks | 4 | trimmed | `summary_400559176_trimmed.json.gz` | `01d3c1ad62` 2026-09-30 #636 |
| 400756970 | 2015 | Miami Hurricanes @ Duke Blue Devils | 4 | trimmed | `summary_400756970_trimmed.json.gz` | `99484724be` 2026-10-01 #651 |
| 400763571 | 2015 | Indiana Hoosiers @ Maryland Terrapins | 4 | trimmed | `summary_400763571_trimmed.json.gz` | `46b754c9fb` 2026-09-30 #637 |
| 400787459 | 2015 | Texas State Bobcats @ Georgia Southern Eagles | 4 | trimmed | `summary_400787459_trimmed.json.gz` | `46b754c9fb` 2026-09-30 #637 |
| 400869264 | 2016 | Texas State Bobcats @ Ohio Bobcats | 7 | trimmed | `summary_400869264_trimmed.json.gz` | `71a8f0863f` 2026-09-30 #639 |
| 400869270 | 2016 | Central Michigan Chippewas @ Oklahoma State Cowboys | 4 | full summary | `summary_400869270.json` | `fd65da22d9` 2026-06-30 #148 |
| 400869703 | 2016 | Minnesota Golden Gophers @ Wisconsin Badgers | 4 | trimmed | `summary_400869703_trimmed.json.gz` | re-filed plays, 2026-12-15, from `cfbfastR-cfb-raw` `f52206ed6f` |
| 400869817 | 2016 | Nicholls Colonels @ South Alabama Jaguars | 5 | raw allowlist | `summary_400869817.json` | `c578431ac2` 2026-09-17 #517 |
| 400876049 | 2016 | Middle Tennessee Blue Raiders @ Hawai'i Rainbow Warriors | 4 | trimmed | `summary_400876049_trimmed.json.gz` | `50d24c9978` 2026-09-26 #588 |
| 400944842 | 2017 | Louisiana Monroe Warhawks @ Louisiana Ragin' Cajuns | 6 | trimmed | `summary_400944842_trimmed.json.gz` | re-filed plays, 2026-12-16, from `cfbfastR-cfb-raw` `f52206ed6f` |
| 400953391 | 2017 | San Diego State Aztecs @ Army Black Knights | 4 | trimmed | `summary_400953391_trimmed.json.gz` | `c921519970` 2026-09-19 #554 |
| 401012682 | 2018 | Oregon State Beavers @ Ohio State Buckeyes | 4 | raw allowlist | `summary_401012682.json` | `c578431ac2` 2026-09-17 #517 |
| 401032062 | 2018 | Western Michigan Broncos @ BYU Cougars | 4 | raw allowlist | `summary_401032062.json` | `3173503f76` 2026-06-08 #92 |
| 401110775 | 2019 | UT Martin Skyhawks @ Florida Gators | 4 | raw allowlist | `summary_401110775.json` | `c578431ac2` 2026-09-17 #517 |
| 401112081 | 2019 | Baylor Bears @ TCU Horned Frogs | 5 | raw allowlist | `summary_401112081.json` | `3173503f76` 2026-06-08 #92 |
| 401112265 | 2019 | Boston College Eagles @ Rutgers Scarlet Knights | 4 | trimmed | `summary_401112265_trimmed.json.gz` | re-filed plays, 2026-12-15, from `cfbfastR-cfb-raw` `f52206ed6f` |
| 401112489 | 2019 | North Carolina Tar Heels @ Virginia Tech Hokies | 10 | trimmed | `summary_401112489_trimmed.json.gz` | this PR, 2026-10-11 |
| 401135269 | 2019 | BYU Cougars @ Hawai'i Rainbow Warriors | 4 | raw allowlist | `summary_401135269.json` | `3173503f76` 2026-06-08 #92 |
| 401234597 | 2020 | North Carolina Tar Heels @ Boston College Eagles | 4 | trimmed | `summary_401234597_trimmed.json.gz` | `a43428ecf9` 2026-09-25 #577 |
| 401234617 | 2020 | Georgia Tech Yellow Jackets @ Boston College Eagles | 4 | trimmed | `summary_401234617_trimmed.json.gz` | `99484724be` 2026-10-01 #651 |
| 401236002 | 2020 | TCU Horned Frogs @ Texas Longhorns | 4 | full summary | `summary_401236002.json` | `fd65da22d9` 2026-06-30 #148 |
| 401282146 | 2021 | Alabama Crimson Tide @ Auburn Tigers | 8 | trimmed | `summary_401282146_trimmed.json.gz` | `ffa116cd09` 2026-09-26 #586 |
| 401282183 | 2021 | Georgia Southern Eagles @ Florida Atlantic Owls | 4 | trimmed | `summary_401282183_trimmed.json.gz` | re-filed plays, 2026-12-16, from `cfbfastR-cfb-raw` `f52206ed6f` |
| 401282184 | 2021 | SE Louisiana Lions @ Louisiana Tech Bulldogs | 4 | trimmed | `summary_401282184_trimmed.json.gz` | re-filed plays, 2026-12-15, from `cfbfastR-cfb-raw` `f52206ed6f` |
| 401287938 | 2021 | Oklahoma Sooners @ Baylor Bears | 4 | trimmed | `summary_401287938_trimmed.json.gz` | re-filed plays, 2026-12-16, from `cfbfastR-cfb-raw` `f52206ed6f` |
| 401301042 | 2021 | East Carolina Pirates @ Memphis Tigers | 5 | raw allowlist | `summary_401301042.json` | `c578431ac2` 2026-09-17 #517 |
| 401309542 | 2021 | Wagner Seahawks @ Buffalo Bulls | 4 | trimmed | `summary_401309542_trimmed.json.gz` | re-filed plays, 2026-12-15, from `cfbfastR-cfb-raw` `f52206ed6f` |
| 401309611 | 2021 | Troy Trojans @ UL Monroe Warhawks | 4 | raw allowlist | `summary_401309611.json` | `c578431ac2` 2026-09-17 #517 |
| 401309854 | 2021 | Arizona State Sun Devils @ BYU Cougars | 4 | raw allowlist | `summary_401309854.json` | `3173503f76` 2026-06-08 #92 |
| 401309899 | 2021 | Arizona Wildcats @ Washington State Cougars | 4 | trimmed | `summary_401309899_trimmed.json.gz` | re-filed plays, 2026-12-16, from `cfbfastR-cfb-raw` `f52206ed6f` |
| 401327913 | 2021 | Fordham Rams @ Nebraska Cornhuskers | 4 | trimmed | `summary_401327913_trimmed.json.gz` | re-filed plays, 2026-12-15, from `cfbfastR-cfb-raw` `f52206ed6f` |
| 401403886 | 2022 | Ole Miss Rebels @ Georgia Tech Yellow Jackets | 4 | trimmed | `summary_401403886_trimmed.json.gz` | `99484724be` 2026-10-01 #651 |
| 401411109 | 2022 | Florida State Seminoles @ Louisville Cardinals | 4 | trimmed | `summary_401411109_trimmed.json.gz` | `12ddb2ad28` 2026-09-22 #567 |
| 401416598 | 2022 | Eastern Michigan Eagles @ Louisiana Ragin' Cajuns | 4 | trimmed | `summary_401416598_trimmed.json.gz` | re-filed plays, 2026-12-16, from `cfbfastR-cfb-raw` `f52206ed6f` |
| 401420836 | 2022 | Drake Bulldogs @ North Dakota State Bison | 4 | trimmed | `summary_401420836_trimmed.json.gz` | cfb 3.4 R837-1, 2026-10-19, from `cfbfastR-cfb-raw` `882a510899` |
| 401424416 | 2022 | Albany Great Danes @ Baylor Bears | 4 | full summary | `summary_401424416.json` | `a0c17d9a5e` 2026-08-29 |
| 401425418 | 2022 | Grambling Tigers @ Arkansas State Red Wolves | 4 | full summary | `summary_401425418.json` | `4b2d0b4676` 2026-08-29 |
| 401520349 | 2023 | Massachusetts Minutemen @ Army Black Knights | 4 | trimmed | `summary_401520349_trimmed.json.gz` | `d7ba21f92e` 2026-09-27 #596 |
| 401524025 | 2023 | Arizona Wildcats @ USC Trojans | 7 | trimmed | `summary_401524025_trimmed.json.gz` | task 3.2 (#792), 2026-10-11, from `cfbfastR-cfb-raw` `5c7cc45df3` |
| 401525860 | 2023 | UCF Knights @ Kansas Jayhawks | 4 | trimmed | `summary_401525860_trimmed.json.gz` | `edd88af3b2` 2026-09-26 #580 |
| 401525903 | 2023 | Kansas Jayhawks @ Cincinnati Bearcats | 4 | trimmed | `summary_401525903_trimmed.json.gz` | `50d24c9978` 2026-09-26 #588 |
| 401551769 | 2023 | Ole Miss Rebels @ Penn State Nittany Lions | 4 | trimmed | `summary_401551769_trimmed.json.gz` | re-filed plays, 2026-12-15, from `cfbfastR-cfb-raw` `f52206ed6f` |
| 401628334 | 2024 | USC Trojans @ LSU Tigers | 4 | full summary | `summary_401628334.json` | `fd65da22d9` 2026-06-30 #148 |
| 401628344 | 2024 | Buffalo Bulls @ Missouri Tigers | 4 | full summary | `summary_401628344.json` | `4a5dc77674` 2026-08-29 |
| 401628374 | 2024 | Georgia Bulldogs @ Alabama Crimson Tide | 4 | full summary | `summary_401628374.json` | `dbcc7837f7` 2026-08-29 |
| 401628416 | 2024 | Mississippi State Bulldogs @ Tennessee Volunteers | 4 | trimmed | `summary_401628416_trimmed.json.gz` | re-filed plays, 2026-12-15, from `cfbfastR-cfb-raw` `f52206ed6f` |
| 401628439 | 2024 | Georgia Tech Yellow Jackets @ Georgia Bulldogs | 12 | trimmed | `summary_401628439_trimmed.json.gz` | `ffa116cd09` 2026-09-26 #586 |
| 401628455 | 2024 | Akron Zips @ Ohio State Buckeyes | 4 | full summary | `summary_401628455.json` | `c5ae9ef0f2` 2026-06-03 #91 |
| 401628559 | 2024 | Penn State Nittany Lions @ Minnesota Golden Gophers | 4 | trimmed | `summary_401628559_trimmed.json.gz` | `edd88af3b2` 2026-09-26 #580 |
| 401636866 | 2024 | UCF Knights @ TCU Horned Frogs | 4 | trimmed | `summary_401636866_trimmed.json.gz` | re-filed plays, 2026-12-15, from `cfbfastR-cfb-raw` `f52206ed6f` |
| 401636889 | 2024 | Baylor Bears @ Iowa State Cyclones | 4 | full summary | `summary_401636889.json` | `825258e81b` 2026-08-29 |
| 401636929 | 2024 | Baylor Bears @ West Virginia Mountaineers | 4 | raw allowlist | `summary_401636929.json` | `7c30c24442` 2026-09-17 #506 |
| 401643775 | 2024 | North Texas Mean Green @ South Alabama Jaguars | 4 | trimmed | `summary_401643775_trimmed.json.gz` | `a69a6d063e` 2026-09-30 #631 |
| 401644749 | 2024 | Western Michigan Broncos @ Buffalo Bulls | 4 | full summary | `summary_401644749.json` | `825258e81b` 2026-08-29 |
| 401645333 | 2024 | Charlotte 49ers @ Rice Owls | 4 | raw allowlist | `summary_401645333.json` | `14e1c8c10f` 2026-09-17 #526 |
| 401645342 | 2024 | UAB Blazers @ Army Black Knights | 4 | trimmed | `summary_401645342_trimmed.json.gz` | re-filed plays, 2026-12-16, from `cfbfastR-cfb-raw` `f52206ed6f` |
| 401677087 | 2024 | South Florida Bulls @ San José State Spartans | 9 | trimmed | `summary_401677087_trimmed.json.gz` | 2026-12-15, from `cfbfastR-cfb-raw` `af9c0c24cb` (ACC-0304: a second overtime ESPN files under period 5) |
| 401677179 | 2024 | Indiana Hoosiers @ Notre Dame Fighting Irish | 4 | full summary | `summary_401677179.json` | `fd65da22d9` 2026-06-30 #148 |
| 401677180 | 2024 | Pittsburgh Panthers @ Toledo Rockets | 10 | trimmed | `summary_401677180_trimmed.json.gz` | task 3.4 (g), 2026-10-18, from `cfbfastR-cfb-raw` `af9c0c24cb` |
| 401752671 | 2025 | LSU Tigers @ Clemson Tigers | 4 | trimmed | `summary_401752671_trimmed.json.gz` | `01d3c1ad62` 2026-09-30 #636 |
| 401752679 | 2025 | Charleston Southern Buccaneers @ Vanderbilt Commodores | 4 | trimmed | `summary_401752679_trimmed.json.gz` | re-filed plays, 2026-12-16, from `cfbfastR-cfb-raw` `f52206ed6f` |
| 401752684 | 2025 | South Florida Bulls @ Florida Gators | 4 | trimmed | `summary_401752684_trimmed.json.gz` | `29c209708f` 2026-09-27 #595 |
| 401752744 | 2025 | Oklahoma Sooners @ South Carolina Gamecocks | 4 | trimmed | `summary_401752744_trimmed.json.gz` | `29c209708f` 2026-09-27 #595 |
| 401752746 | 2025 | Auburn Tigers @ Arkansas Razorbacks | 4 | full summary | `summary_401752746.json` | `fe8e1077f5` 2026-08-29 |
| 401752753 | 2025 | Mississippi State Bulldogs @ Arkansas Razorbacks | 4 | full summary | `summary_401752753.json` | `fe8e1077f5` 2026-08-29 |
| 401752817 | 2025 | Western Illinois Leathernecks @ Northwestern Wildcats | 4 | trimmed | `summary_401752817_trimmed.json.gz` | `a69a6d063e` 2026-09-30 #631 |
| 401752844 | 2025 | Iowa Hawkeyes @ Rutgers Scarlet Knights | 4 | raw allowlist | `summary_401752844.json` | `7c30c24442` 2026-09-17 #506 |
| 401752854 | 2025 | Oregon Ducks @ Penn State Nittany Lions | 6 | trimmed | `summary_401752854_trimmed.json.gz` | `0dbba992e0` 2026-09-27 #597 |
| 401752914 | 2025 | Michigan Wolverines @ Maryland Terrapins | 4 | trimmed | `summary_401752914_trimmed.json.gz` | `99484724be` 2026-10-01 #651 |
| 401752946 | 2025 | Oregon State Beavers @ Washington State Cougars | 4 | trimmed | `summary_401752946_trimmed.json.gz` | `9e20c292a6` 2026-09-27 #593 |
| 401754543 | 2025 | Florida State Seminoles @ Virginia Cavaliers | 6 | full summary | `summary_401754543.json` | `fd65da22d9` 2026-06-30 #148 |
| 401754554 | 2025 | Virginia Cavaliers @ Louisville Cardinals | 5 | trimmed | `summary_401754554_trimmed.json.gz` | `408a21e9cb` 2026-09-30 #626 |
| 401754571 | 2025 | Syracuse Orange @ Georgia Tech Yellow Jackets | 4 | full summary | `summary_401754571.json` | `fd65da22d9` 2026-06-30 #148 |
| 401754579 | 2025 | Georgia Tech Yellow Jackets @ NC State Wolfpack | 4 | full summary | `summary_401754579.json` | `fd65da22d9` 2026-06-30 #148 |
| 401754585 | 2025 | California Golden Bears @ Louisville Cardinals | 5 | trimmed | `summary_401754585_trimmed.json.gz` | `408a21e9cb` 2026-09-30 #626 |
| 401754598 | 2025 | Florida State Seminoles @ NC State Wolfpack | 4 | raw allowlist | `summary_401754598.json` | `3173503f76` 2026-06-08 #92 |
| 401754623 | 2025 | Clemson Tigers @ Georgia Tech Yellow Jackets | 4 | trimmed | `summary_401754623_trimmed.json.gz` | `408a21e9cb` 2026-09-30 #626 |
| 401756930 | 2025 | Baylor Bears @ Cincinnati Bearcats | 4 | trimmed | `summary_401756930_trimmed.json.gz` | `c146e82803` 2026-09-26 #585 |
| 401756960 | 2025 | Kansas State Wildcats @ Utah Utes | 4 | trimmed | `summary_401756960_trimmed.json.gz` | `edd88af3b2` 2026-09-26 #580 |
| 401760376 | 2025 | UNLV Rebels @ Miami (OH) RedHawks | 4 | trimmed | `summary_401760376_trimmed.json.gz` | re-filed plays, 2026-12-16, from `cfbfastR-cfb-raw` `f52206ed6f` |
| 401760395 | 2025 | Nevada Wolf Pack @ New Mexico Lobos | 4 | trimmed | `summary_401760395_trimmed.json.gz` | re-filed plays, 2026-12-15, from `cfbfastR-cfb-raw` `f52206ed6f` |
| 401760419 | 2025 | Nevada Wolf Pack @ Wyoming Cowboys | 4 | full summary | `summary_401760419.json` | `bc28eda428` 2026-08-29 |
| 401761622 | 2025 | Southern Miss Golden Eagles @ Georgia Southern Eagles | 4 | trimmed | `summary_401761622_trimmed.json.gz` | `0dbba992e0` 2026-09-27 #597 |
| 401761632 | 2025 | Texas State Bobcats @ Marshall Thundering Herd | 6 | trimmed | `summary_401761632_trimmed.json.gz` | re-filed plays, 2026-12-16, from `cfbfastR-cfb-raw` `f52206ed6f` |
| 401761656 | 2025 | Marshall Thundering Herd @ App State Mountaineers | 4 | trimmed | `summary_401761656_trimmed.json.gz` | `408a21e9cb` 2026-09-30 #626 |
| 401761657 | 2025 | Old Dominion Monarchs @ Georgia Southern Eagles | 4 | trimmed | `summary_401761657_trimmed.json.gz` | `9e20c292a6` 2026-09-27 #593 |
| 401761665 | 2025 | UL Monroe Warhawks @ Louisiana Ragin' Cajuns | 5 | trimmed | `summary_401761665_trimmed.json.gz` | `408a21e9cb` 2026-09-30 #626 |
| 401761667 | 2025 | South Alabama Jaguars @ Texas State Bobcats | 4 | trimmed | `summary_401761667_trimmed.json.gz` | re-filed plays, 2026-12-16, from `cfbfastR-cfb-raw` `f52206ed6f` |
| 401762461 | 2025 | North Texas Mean Green @ Western Michigan Broncos | 5 | trimmed | `summary_401762461_trimmed.json.gz` | `408a21e9cb` 2026-09-30 #626 |
| 401762818 | 2025 | New Hampshire Wildcats @ Ball State Cardinals | 4 | trimmed | `summary_401762818_trimmed.json.gz` | re-filed plays, 2026-12-15, from `cfbfastR-cfb-raw` `f52206ed6f` |
| 401762835 | 2025 | Toledo Rockets @ Bowling Green Falcons | 4 | trimmed | `summary_401762835_trimmed.json.gz` | `29c209708f` 2026-09-27 #595 |
| 401762856 | 2025 | Kent State Golden Flashes @ Akron Zips | 5 | trimmed | `summary_401762856_trimmed.json.gz` | `408a21e9cb` 2026-09-30 #626 |
| 401762858 | 2025 | Buffalo Bulls @ Central Michigan Chippewas | 4 | raw allowlist | `summary_401762858.json` | `7c30c24442` 2026-09-17 #506 |
| 401777353 | 2025 | Indiana Hoosiers @ Ohio State Buckeyes | 4 | trimmed | `summary_401777353_trimmed.json.gz` | `408a21e9cb` 2026-09-30 #626 |
| 401778334 | 2025 | Wake Forest Demon Deacons @ Mississippi State Bulldogs | 4 | trimmed | `summary_401778334_trimmed.json.gz` | `edd88af3b2` 2026-09-26 #580 |
| 401831583 | 2025 | Arizona Wildcats @ SMU Mustangs | 4 | trimmed | `summary_401831583_trimmed.json.gz` | `ffa116cd09` 2026-09-26 #586 |
| 401856682 | 2026 | Ohio State Buckeyes @ Texas Longhorns | 4 | full summary | `summary_401856682.json` | `f9e3485176` 2026-09-15 #499 |
| 401856766 | 2026 | North Carolina Tar Heels @ TCU Horned Frogs | 4 | full summary | `summary_401856766.json` | `bc9664a898` 2026-08-29 |
| 401856798 | 2026 | Bowling Green Falcons @ Iowa State Cyclones | 4 | trimmed | `summary_401856798_trimmed.json.gz` | re-filed plays, 2026-12-16, from `cfbfastR-cfb-raw` `f52206ed6f` |
| 401858213 | 2026 | Florida A&M Rattlers @ Miami Hurricanes | 4 | raw allowlist | `summary_401858213.json` | `5538e69b03` 2026-09-17 #503 |
| 401858221 | 2026 | Old Dominion Monarchs @ Virginia Tech Hokies | 4 | raw allowlist | `summary_401858221.json` | `7c30c24442` 2026-09-17 #506 |
| 401858224 | 2026 | Wake Forest Demon Deacons @ Purdue Boilermakers | 6 | raw allowlist | `summary_401858224.json` | `c578431ac2` 2026-09-17 #517 |
| 401858228 | 2026 | Mercer Bears @ Georgia Tech Yellow Jackets | 4 | trimmed | `summary_401858228_trimmed.json.gz` | `03746fc162` 2026-09-25 #571 |
| 401858426 | 2026 | Northern Illinois Huskies @ Iowa Hawkeyes | 4 | raw allowlist | `summary_401858426.json` | `7c30c24442` 2026-09-17 #506 |
| 401858435 | 2026 | Indiana State Sycamores @ Purdue Boilermakers | 4 | raw allowlist | `summary_401858435.json` | `5538e69b03` 2026-09-17 #503 |
| 401858439 | 2026 | Howard Bison @ Indiana Hoosiers | 4 | raw allowlist | `summary_401858439.json` | `5538e69b03` 2026-09-17 #503 |
| 401862838 | 2026 | Temple Owls @ Memphis Tigers | 4 | trimmed | `summary_401862838_trimmed.json.gz` | re-filed plays, 2026-12-16, from `cfbfastR-cfb-raw` `f52206ed6f` |
| 401866418 | 2026 | Jacksonville State Gamecocks @ Ohio Bobcats | 8 | trimmed | `summary_401866418_trimmed.json.gz` | task 3.4 (g), 2026-10-18, from `cfbfastR-cfb-raw` `89812aa7b4` |
| 401934107 | 2026 | Weber State Wildcats @ South Dakota State Jackrabbits | 4 | trimmed | `summary_401934107_trimmed.json.gz` | re-filed plays, 2026-12-16, from `cfbfastR-cfb-raw` `f52206ed6f` |
