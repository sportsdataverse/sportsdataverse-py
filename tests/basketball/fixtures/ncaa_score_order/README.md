<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [Score order games: stats.ncaa.org](#score-order-games-statsncaaorg)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [Score order games: stats.ncaa.org](#score-order-games-statsncaaorg)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# Score order games: stats.ncaa.org

Five real contests whose score columns the plays' point totals alone cannot place, for the score-order tests in
`tests/basketball/test_sources_ncaa.py` (`_normalise` in `sportsdataverse/mbb/ncaa_pbp/to_espn_summary.py`).

`games.json.gz` is `{contest id: rows}`, gzipped compact: every row, in file order and unchanged, with the eleven
columns `_normalise` reads. The rows come from the published release files, read 2026-12-25: tags `ncaa_mbb_pbp` and
`ncaa_wbb_pbp`, one parquet a season. ESPN's finals are from the `espn_mens_college_basketball_schedules` and `espn_womens_college_basketball_schedules` releases, matched on
date and both ESPN team ids.

| Contest id | League, date | Last score as published (home, away columns) | ESPN final (home, away) | What it holds |
|---|---|---|---|---|
| 6438957 | MBB, 2025-11-03 | 75, 76 | 75, 76 | the plays add up to 75, 74: as far from the final either way round |
| 1608341 | MBB, 2018-12-16 | 63, 63 | 68, 64 | the plays stop at a level score |
| 1716904 | WBB, 2019-03-11 | 62, 75 | 75, 62 | away first throughout; plays listed twice and a stretch missing make the point totals say home first |
| 1718192 | MBB, 2019-03-14 | 63, 55 | 63, 55 | away first, except the last score |
| 530657 | MBB, 2015-03-12 | 74, 57 | 74, 57 | away first, except the last score |

Over the eight published seasons 2015, 2019, 2023 and 2026 (both leagues, 43,487 games) the point totals tied in 75
games and kept 18 away-first games as they were. With the baskets deciding, none of the 43,340 games that could be
matched to ESPN's schedule ends with ESPN's final reversed, and each of the 357 matched games turned round ends on it.
