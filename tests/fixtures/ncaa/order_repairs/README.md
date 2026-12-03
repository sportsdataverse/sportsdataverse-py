<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [stats.ncaa.org play-by-play pages for `parse_ncaa_bb_game_pbp(order_repairs=True)`](#statsncaaorg-play-by-play-pages-for-parse_ncaa_bb_game_pbporder_repairstrue)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# stats.ncaa.org play-by-play pages for `parse_ncaa_bb_game_pbp(order_repairs=True)`

Unmodified (line endings normalized to LF) `https://stats.ncaa.org/contests/<id>/play_by_play` pages, copied from the
`ncaa-mbb-hoops-raw` fetch cache (`.ncaa_fetch_cache/stats.ncaa.org/contests/<id>/play_by_play.html`).

| file | contest | captured | why |
|---|---|---|---|
| `pbp_3953854.html` | MBB 2024 | 2026-08-01 | The event-order audit's R3 example: at 19:03 of the 1st half Gillis's offensive rebound of his own missed FT 2of2 sorts ahead of the FT trip. Two more R3 cases (12:13, 37:27). |
| `pbp_180935.html` | MBB 2017 | 2026-08-02 | One of the three released MBB games with missing-score rows: the page posts a score on scoring rows only, so 321 of 390 rows carry none. |

Used by `tests/mbb/test_mbb_ncaa_order_repairs.py`.
