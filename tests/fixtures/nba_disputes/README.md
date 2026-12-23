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

