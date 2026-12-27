# College adjusted-breakdowns fixtures (season 2025, men's and women's)

The real 2024-25 ESPN schedule and team box releases (`load_mbb_schedule(2025)`, `load_mbb_team_boxscore(2025)`
and the women's twins, downloaded 2026-12-25), every row, trimmed to the columns
`sportsdataverse.mbb.mbb_adjusted_breakdowns.adjusted_breakdowns` reads plus the display names:

| file | rows | columns |
|---|---|---|
| `schedule_mbb_2025.parquet` | 6,299 games | 13 |
| `team_box_mbb_2025.parquet` | 12,572 team games | 14 |
| `schedule_wbb_2025.parquet` | 5,983 games | 13 |
| `team_box_wbb_2025.parquet` | 11,920 team games | 14 |

The function returns exactly the same table from these files as from the full ones (compared with
`assert_frame_equal(..., check_exact=True)` when they were made). Written with
`df.select(columns).write_parquet(path, compression="zstd", compression_level=19)`.

Used by `tests/mbb/test_mbb_adjusted_breakdowns.py`. The teams, home edges and league means that test expects
come from the study that chose the rates, which computed them with its own code from the full files.
