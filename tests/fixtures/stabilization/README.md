# Football and NHL split-half reliability curves

`football_hockey_fits.csv` is `python -m tools.fit_football_hockey_stabilization --data <cache> --write`, run on
2026-12-22 against the public `sportsdataverse-data` releases: `espn_{nfl,cfb}_adv_{passing,rushing,receiving,team}`,
`cfb_schedules` (season type and division) and `nhl_{skater,goalie,team}_boxscores`. Nothing is synthetic: every point
is a correlation of real odd-game and even-game rates.

144 rows, one per (league, table, rate, span). `span` is `train` or `holdout`, `seasons` its range (starting year in
football, END year in the NHL). `m` is the sample where the rate is half signal, `inf` when it sits past twice the
curve's largest sample; `m_unclipped` is the same fit without that cap. `m_lo90` / `m_hi90` are the 90% range over 200
resamples of the entities. `curve` is `n:r:entities;...`. Names and ids never leave the tool.

Read by `tests/tools/test_fit_football_hockey_stabilization.py`.
