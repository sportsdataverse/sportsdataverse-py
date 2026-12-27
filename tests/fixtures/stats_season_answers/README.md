# Season-level stats answers, and the season each one says it is for

Real `stats.nba.com` / `stats.wnba.com` bodies from the public capture stores, each
result table cut to its first two rows. Everything else, the echoed `parameters`
included, is as served. No synthetic fixtures.

Sources: `sportsdataverse/hoopR-nba-stats-raw` at `f1f9114` (`nba_stats/json/`) and
`sportsdataverse/wehoop-wnba-stats-raw` at `bb786c4` (`wnba_stats/json/`). The year in a
file name is the store year: the season's END year for the NBA, the calendar year for
the WNBA.

| File | Capture | Echoed season | What it holds |
|---|---|---|---|
| `nba_assisttracker_2024_unread.json` | `assisttracker/2024/regular-season_totals.json` | `Season: null` | the all-time assist count, filed under 2023-24 |
| `nba_assisttracker_2026.json` | `assisttracker/2026/regular-season_totals.json` | `2025-26` | that season's count |
| `nba_leaguegamefinder_2027_playoffs_unread.json` | `leaguegamefinder/2027/playoffs.json` | `Season: null` | the 2026 Finals, filed under 2026-27 |
| `nba_leaguegamefinder_2027_regular.json` | `leaguegamefinder/2027/regular-season.json` | `2026-27` | that season's games |
| `nba_leaguegamelog_2027_playoffs_empty.json` | `leaguegamelog/2027/playoffs.json` | `2026-27` | no rows: those playoffs have not been played |
| `nba_playoffpicture_2005_unread.json` | `playoffpicture/2005.json` | `SeasonID: 22022` | the 2022-23 playoff picture, filed under 2004-05 |
| `nba_leaguedashoppptshot_2020.json` | `leaguedashoppptshot/2020/regular-season_totals.json` | none (`SeasonYear` is blank) | 2019-20, as asked |
| `wnba_leaguegamefinder_2015_playoffs_unread.json` | `leaguegamefinder/2015/playoffs.json` | `Season: null` | the 2025 Finals, filed under 2015 |
| `wnba_leaguegamefinder_2026_playoffs.json` | `leaguegamefinder/2026/playoffs.json` | `2026` | that season's playoffs |

The roster used beside these is `../nba_stats/commonteamroster_1610612747_2023_24.json`.
