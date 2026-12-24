<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [Savant leaderboard release fixtures](#savant-leaderboard-release-fixtures)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# Savant leaderboard release fixtures

`mlb_savant_fielding_run_value_{2016,2026}.parquet`: the first 2 rows of each variant of the same-named
assets of the `mlb_savant_fielding_run_value` release on sportsdataverse-data (captured from Baseball
Savant on 2026-12-16), every column kept. Savant added columns between the two seasons, so together they
exercise the union in `load_mlb_savant_leaderboard`.

`mlb_savant_spin_direction_2026.parquet`: every row of seven pitchers who throw both a four-seam fastball and
a changeup, from the same-named asset of the `mlb_savant_spin_direction` release, every column kept.

`lahman_teams.parquet`: 170 rows of `teams.parquet` in the `mlb_lahman` release, every column kept: the 2025
season, the Athletics franchise from 1901, the 1915 Federal League and the 1937 Negro American League. Data by
SABR and Sean Lahman, CC BY-SA 3.0 (<https://sabr.org/lahman-database/>).

`mlb_team_aliases.csv`: the current MLB id and Fox name of the 30 clubs, 60 rows of
`mlb_groups/mlb_team_aliases` on sportsdataverse-data. It is the independent map `load_mlb_team_ids` is
checked against.
