<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [Four disputed NBA games](#four-disputed-nba-games)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# Four disputed NBA games

The original producer #87 reconciliation ledger is unchanged. On 2026-12-23
all four played games still matched that ledger exactly, including the
per-player differences on each side. The scoring lineup checks flag 40, 0,
4 and 0 events in ledger order. Treat those indices as review candidates.
A substitution within a possession can also create a difference.

Run `python -m tools.nba_disputed_games tests/fixtures/nba_disputes`.
Exit 1 means the hold remains. To repeat with new sources put the following
files in a separate flat directory for 1997 and 2004 and pass its path.
These fixtures retain only the four games and columns used by the check.

- sportsdataverse/sportsdataverse-data releases nba_stats_possessions and
  nba_stats_schedules supplied nba_possessions_YEAR and nba_schedule_YEAR.
- sportsdataverse/hoopR-nba-stats-data at ab148d1c8104d62f3791f2b3f1b53e390736e702
  supplied nba_play_by_play_YEAR, player_game_logs_YEAR and team_game_logs_YEAR
  from the corresponding nba_stats parquet directories.

Do not infer scoring plays from the final totals. Retain both years on hold
until corrected events and lineups resolve the differences. A fresh fit and
comparison with 2025–27 controls still require separate release review.

**Additional evidence, checked 2026-12-24.** The released schedules and all
740 disputed possessions still match the original projections. In
`nba_v2_events.parquet`, retain each game's complete event sequence from
hoopR-nba-stats-data `396decb7e328`, archive/nba_stats_pbp_v2. In
`nba_v2_lines.json`, retain the team IDs, period scores and total from the
LineScore result of hoopR-nba-stats-raw `e4eb6da6494a`, boxscoresummaryv2.
These are two NBA feeds. Agreement between them is useful for diagnosis
but does not constitute independent provider confirmation.

- 0029600070. Cleveland's quarters total 101 and Denver's 86. The same
  table lists 108 and 79 as final totals. Denver player 36 scores seven
  points in V2 events 317, 320 and 330. The
  [Nuggets media guide, page 128](https://kseblobstorage.blob.core.windows.net/sitefiles/Nuggets%20PDF/2026-27%20Denver%20Nuggets%20Media%20Guide.pdf#page=128)
  supports 101–86. The lineup and roster records still need correction.
- 0029600332. V2 stops with 19 seconds remaining at 123–81. The quarter
  totals agree with 123–83. The missing Fuller basket is unverified.
- 0029600370. V2 ends at 0:01 with an unattributed event. The last score
  is 91–76. The quarter totals are 93–79. The two player differences
  cannot establish when or on which possessions those points were scored.
- 0020300778. The [ESPN ending](https://www.espn.com/nba/playbyplay/_/gameId/240218003)
  shows 120–98 after Steve Smith's dunk at 0:13.9 and at the end of the
  game. Jeffries has five points and no made threes in the ESPN box.
  NBA V2 event 462 credits him with a three at 0:00. The contradiction
  remains. `espn_240218003.json` retains the game crosswalk, final three
  rows and player box fields from hoopR-nba-data `82b5cf01bff6` for 2004.

Run `python -m tools.validation.nba_release_review DIRECTORY 1997 2004`
on **complete** public schedule, possessions and player impact files, plus
`nba_player_impact_card.json`. This checks individual offensive and defensive
possession counts even if the strict reader rejects the card. Both years
covered all 1,189 scheduled finals. Neither had a verified alignment stamp.

| Season | Regular possessions | Players only in fit | Common players with different offense / defense counts |
| --- | ---: | --- | ---: |
| 1997 | 217,364 | 1477 | 305 / 315 |
| 2004 | 216,873 | None | 346 / 348 |

The possession releases on December 23 postdate both December 22 impact
files. Matching the four disputed scores alone cannot verify these fits.
Recheck the complete seasons against corrected feeds and fresh producer
cards before reconsidering the hold.


**Ordered scoring replay.** Pass `--v2 tests/fixtures/nba_disputes` to cross-check archived NBA score
changes and processed events in chronological order. The two feeds use
different identifiers. Period markers repeat the running score, so the
trace matches only changes and requires the same scorer, team and score
on both sides. Every possession must appear in order.

The four games have 99, 119, 99 and 116 scoring changes. At
hoopR-nba-stats-data revision 6842b81d3a04, all 433 still mapped to the
same possession numbers as the frozen projections, even though seven
processed event indices shifted. The three disputed baskets by player
36 map from V2 events 317, 320 and 330 to possessions 135, 137 and 141.
The final Jeffries three maps from event 462 to possession 193. Neither
mapping resolves the official score conflicts. The first game's lineup
flags fell from 40 to 33 in the newer feed.

The 452-game 2027 possession snapshot (88,899 rows) also failed the
published-fit digest and player-count checks against the earlier 434-game
impact snapshot. Compare only assets with matching cutoffs when using
2027 as a control. The historical holds remain independent of that lag.
