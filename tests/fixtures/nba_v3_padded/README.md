<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [nba_v3_padded](#nba_v3_padded)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# nba_v3_padded

`0020000376.json` is the `playbyplayv3` capture of game 0020000376, ATL @ TOR on 2000-12-20, copied unchanged from
`hoopR-nba-stats-raw/nba_stats/json/playbyplayv3/2001/` on 2026-12-05.

It is one of 11 games of 2000-01 (0020000374-0020000383 and 0020000389) whose payload pads `actionType` to 40
characters (`"Foul"` + 36 blanks; 4,820 of the 11 games' rows), and on its Jump Ball and Substitution rows writes
`subType` as `" "`. Unstripped, every action mapped to `event_type` `"other"`, and `build_possessions` returned 4
possessions, one per period.

Used by `tests/nba/test_nba_enhanced_pbp_padding.py`.
