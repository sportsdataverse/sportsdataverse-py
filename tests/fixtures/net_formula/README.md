# NET formula fixtures

Real captures behind `tests/mbb/test_mbb_net_formula.py`. Nothing here is synthetic.
The season-end checks in that file read `tests/fixtures/bb_college_season/` (its README).

| File | Rows | Source | Notes |
|---|---:|---|---|
| `mbb_net_daily.parquet` | 2,543 | The NCAA's official daily men's NET ranking | Seven publication dates: 2023-12-05, 2024-01-15, 2024-02-15, 2024-03-17 (362 teams each) and 2026-12-09, 2026-12-20, 2027-01-01 (365 each). Cols: `season, as_of_date, team_id, ncaa_team, net_rank`. |
| `mbb_schedule_2027.parquet` | 2,978 | `load_mbb_schedule([2027])` (ESPN, sportsdataverse-data) through `normalize_college_schedule`, read 2027-01-02 | Games through 2026-12-31. Same columns and types as `bb_college_season/mbb_schedule_2025.parquet`. |
| `mbb_team_box_2027.parquet` | 5,942 | `load_mbb_team_boxscore([2027])`, read 2027-01-02 | The box rows of those games. Same ten columns as `bb_college_season/mbb_team_box_2025.parquet`. |
| `blend_golden.parquet` | 2,174 | `season_inputs(...).resume` at commit `9abd266a`, the last one before `net_method` existed | What `net_method="blend"` must keep returning: `net_estimate`, its rank, `sos`, `wab`, the quadrant records and `quality_wins`, for three tables a league (`24_sel`: 2024 through Selection Sunday; `25_nov12_prior`, `25_dec10_prior`: 2025 on those dates with the preseason prior). |

## The daily rankings

The 2024 dates are from the daily archive in [bchare/ncaabball](https://github.com/bchare/ncaabball)
(`NET_Rankings`, one file per publication day), the 2027 dates of December from the same archive
and 2027-01-01 from the ranking page on ncaa.com. A ranking published on a day counts games through
the day before, so `as_of_date` is the publication date and the tests pass it as it is.

The NCAA names teams. Each name was matched to its ESPN team id by the games themselves: two
teams are the same when their dated results (opponent score, own score) agree, so no name
similarity is involved. Every team is matched on every date, each id once.

The dates were chosen to cover the season, not for how well they fit: one from the week the NCAA
first publishes (2023-12-05, 7.2 Division I games a team), mid January, mid February, Selection
Sunday, and three dates of the running season.

## Rebuilding

`mbb_net_daily.parquet` and the two 2027 files were written by one script, kept with the study
that recovered the formula (not in this repository). A rebuild needs the archive above and the
two loaders, and must keep the column types of the 2025 files. `blend_golden.parquet` cannot be
rebuilt from this checkout by design: it is the output of the code before the change.

## Observed (2027-01-02)

Official rank against `net_estimate_rank` under the default `net_method="auto"`, with the site
corrections: teams, exact, within two places, mean miss, worst miss.

| Date | Teams | Exact | Within 2 | Mean | Worst |
|---|---:|---:|---:|---:|---:|
| 2023-12-05 | 362 | 126 | 314 | 1.2707 | 17 |
| 2024-01-15 | 362 | 192 | 339 | 0.7514 | 9 |
| 2024-02-15 | 362 | 190 | 339 | 0.7735 | 9 |
| 2024-03-17 | 362 | 198 | 338 | 0.7569 | 8 |
| 2026-12-09 | 365 | 229 | 355 | 0.5260 | 5 |
| 2026-12-20 | 365 | 195 | 356 | 0.6301 | 11 |
| 2027-01-01 | 365 | 246 | 358 | 0.4384 | 7 |

The test floors are these numbers with a small margin (4 exact, 2 within two, 0.02 mean, 1 worst).
What is left of the 2024 gap is box score differences between ESPN and the NCAA's own statistics
(offensive rebounds in 163 team rows, turnovers in 122), which ESPN data cannot close.

## Women's seasons

`wbb_schedule_{2021,2022,2023,2025,2026,2027}.parquet` and `wbb_team_box_{same}.parquet` are the
ESPN women's college basketball schedule and team box releases of sportsdataverse-data
(`espn_womens_college_basketball_schedules`, `..._team_boxscores`) as fetched 2027-01-02, with the
schedule normalized (`normalize_college_schedule`) and both cut to the columns and types of
`bb_college_season/wbb_schedule_2025.parquet` and `wbb_team_box_2025.parquet`. 2027 holds games
before 2027-01-02. The 2025 pair is here as well as in `bb_college_season/`, because the committed
2025 schedule there is missing games and is the frozen input of other tests: it is not replaced.

`wbb_net_season.parquet`: `season`, `as_of_date` (the first date the ranking does not cover; null
for the whole season), `team_id` (ESPN id), `net_rank`, `source`. Rankings are the women's NET as
mirrored by warrennolan.com (2021, 2022, 2025 through the national final; 2023 and 2026 at Selection
Sunday) and the NCAA's own page for games through 2027-01-01. The mirror repeats a rank for two
teams in 2021, four in 2022 and two in 2023; `fit_net_formula_weight` refuses repeated ranks, so a
fit on those seasons drops them.

Observed 2027-01-02 under the default `net_method="auto"` (the formula on each of these dates):

| Season | Teams | Exact | Within 2 | Mean | Worst | Blend mean | Fitted weight (bundled) |
|---|---:|---:|---:|---:|---:|---:|---:|
| 2021 | 343 | 162 | 318 | 0.8426 | 6 | 11.07 | 0.62 (0.62) |
| 2022 | 356 | 222 | 346 | 0.6320 | 46 | 5.73 | 0.19 (0.19) |
| 2023 | 361 | 170 | 328 | 1.0803 | 31 | 5.18 | 0.79 (0.74) |
| 2025 | 362 | 283 | 360 | 0.2541 | 3 | 4.73 | 0.84 (0.85) |
| 2026 | 363 | 283 | 363 | 0.2424 | 2 | 5.03 | 1.26 (1.27) |
| 2027 | 363 | 307 | 363 | 0.1598 | 2 | 7.72 | 0.96 (0.96) |

In 2023 `college_teams` ranks three teams that were not Division I (ESPN ids 2639, 2714, 3195), so
the résumé has 364 rows against 361 official ones. Without the four women's site corrections the
2027 row is 293 exact, 361 within two, 0.2259.
