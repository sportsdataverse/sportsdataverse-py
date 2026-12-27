<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [NBA impact files for two seasons still missing complete coverage](#nba-impact-files-for-two-seasons-still-missing-complete-coverage)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# NBA impact files for two seasons still missing complete coverage

The [producer correction](https://github.com/sportsdataverse/hoopR-nba-stats-data/pull/106)
averages offensive and defensive possession counts for wins above replacement (WAR).
The old calculation added them and therefore awarded twice the wins.
The [December 26, 2026 run](https://github.com/sportsdataverse/hoopR-nba-stats-data/actions/runs/51902243185)
corrected the published values without refitting player ratings.

The four Parquet files are original Git blobs from
[hoopR-nba-stats-data](https://github.com/sportsdataverse/hoopR-nba-stats-data).
Read `nba_stats/player_impact/parquet/nba_player_impact_{year}.parquet` at
these revisions to reproduce the comparison.

| Directory | Producer revision | Matching public release |
| --- | --- | --- |
| before | `36029865a285abd3e89c85f8c155b7194ddaf490` | The original two refused file digests |
| after | `93cb561cc76802634f8bbd1112ec8c2da18198ed` | The December 26 assets under the `nba_player_impact` tag in sportsdataverse-data |

Run `python -m pytest -q tests/tools/test_nba_history.py` from the package root.
The test checks all four SHA-256 digests and matches each row by season,
season type and player ID. Each file has 442 regular-season rows and 188
playoff rows. Across the 1,260 pairs, every WAR value halved exactly.
The other 81 columns, including ranks and percentiles, were identical.

The two season entries in the parent directory's December 23 impact card
match both producer revisions. Neither has a fit stamp. The producer's
[coverage record](https://github.com/sportsdataverse/hoopR-nba-stats-data/blob/93cb561cc76802634f8bbd1112ec8c2da18198ed/nba_stats/player_impact/blocked_seasons.json)
lists incomplete games 0029600070, 0029600332 and 0029600370 for 1997,
and 0020300778 for 2004. Both seasons remain refused. Set
`SDV_PY_LIVE_TESTS=1` and rerun with `-s` to check the current files and
print each finished season's status. A new card entry or a change to any
of the three release digests needs review unless a verified fit supersedes it.
