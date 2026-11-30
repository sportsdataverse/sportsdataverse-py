<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [stats.ncaa.org LiveStats qualifier fixtures](#statsncaaorg-livestats-qualifier-fixtures)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# stats.ncaa.org LiveStats qualifier fixtures

Play-by-play pages (`https://stats.ncaa.org/contests/{id}/play_by_play`), gzipped HTML, copied from the
`pages.play_by_play` field of the raw captures in `sportsdataverse/ncaa-mbb-hoops-raw` and
`sportsdataverse/ncaa-wbb-hoops-raw` (`{mbb,wbb}/raw/{season}/{id}.json.gz`, captured 2026-07). Not re-scraped.

| League | Season | Contest ids |
|---|---|---|
| MBB | 2025-26 | 6388769, 6388905 |
| MBB | 2026-27 | 6607173, 6607592 |
| WBB | 2025-26 | 6387146, 6387150 |
| WBB | 2026-27 | 6607281, 6607283 |
| MBB | 2009-10, 2014-15 | 1107641, 514736 (pre-LiveStats V1 text, no qualifiers) |

Used by `tests/mbb/test_mbb_ncaa_qualifiers.py` to check the qualifier flags and foul / turnover subtypes
that `parse_ncaa_bb_game_pbp` reads from `event_description` against the raw token counts in each page.
