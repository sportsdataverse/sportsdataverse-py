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
| `pbp_239521.html` | MBB 2016 | 2026-08-03 | A one-row score typo (NM-0178): a foul at 36:07 of the 2nd half posts the 78-72 final, so the next row's 66-68 dips. The P6 rebuilt score reproduces the line score (78-72) with no dip. |
| `pbp_239656.html` | MBB 2016 | 2026-08-03 | A period-boundary dip (NM-0178): the 40:00 substitutions post the 1st half's 44-34 after 82-78. The rebuilt score reproduces the line score (82-81) with no dip. |
| `pbp_239546.html` | MBB 2016 | 2026-08-03 | A half-boundary dip (52-30 at 19:59, 51-30 at 20:00) in a game whose line score (103-71) matches neither the posted (106-73) nor the rebuilt (107-73) final, so the running score falls back to the page's posted score (`score_source` `"ncaa"`). |
| `pbp_321580.html` | WBB 2017 | 2026-08-14 | One of the audit's 2,041 released WBB dip games (ACC-2026-0129), copied from the `ncaa-wbb-hoops-raw` fetch cache: an "Enters Game" row at 00:00 of the 2nd quarter posts the 1st quarter's 19-20 after 30-37. The rebuilt score reproduces the line score (75-66) with no dip; `score_rebuilt_flag` marks that one row. |
| `pbp_1112376.html` | MBB 2010 | 2026-08-05 | A 2009-10 dip game in the mixed-case layout (`Preston Blackmon made Two Point Jumper`) the parser once left whole in `event_type`. Split at the event word, it rebuilds to the line score (77-62) with no dip. |
| `pbp_1350175.html` | WBB 2010 | 2026-08-14 | The same layout on a WBB halves-era dip game, copied from the `ncaa-wbb-hoops-raw` fetch cache; rebuilds to the line score (75-65). |
| `pbp_5809546.html` | MBB 2025 | 2026-08-01 | A page on which no row parses an event type (every `event_type` empty), so no shot: the rebuilt score and its flag are null and the running score carries the posted 84-69. |
| `pbp_854919.html` | MBB 2011 | 2026-08-05 | An uppercase `LAST,FIRST` V1 page (`CLARK,CAMERON made Two Point Jumper`): its parse is pinned to the output before the mixed-case 2009-10 split (`tests/mbb/test_mbb_ncaa_pbp_names.py`). |
| `pbp_1114662.html` | MBB 2010 | 2026-08-05 | A page that writes shots as `2PTR` and `PUTBACK` and clocks under ten minutes as `9:07`: the shots scored nothing and those plays sorted to the start of the period. Rebuilds to the line score (73-62). |
| `pbp_1120072.html` | MBB 2010 | 2026-08-05 | The UNC Asheville player spelled `D,J. Cunnigham`, whose events were not read (95-97 against a 114-97 line score), and two assists that follow the other team's row. |
| `pbp_1343453.html` | WBB 2010 | 2026-08-14 | An overtime game (75-71) whose line score has no overtime column, so its third play table was not read. |
| `pbp_6640714.html` | MBB 2027 | 2026-11-04 | An own goal tagged `fromturnover`, read as a turnover (90-74 against a 90-76 line score), and free-throw trips with substitutions between the throws or the second throw listed first. From the `ncaa-mbb-hoops-raw` bundle `mbb/raw/2027/6640714.json.gz`. |

Used by `tests/mbb/test_mbb_ncaa_order_repairs.py`, `tests/mbb/test_mbb_ncaa_pbp_names.py`,
`tests/mbb/test_mbb_ncaa_pbp_2010.py` and `tests/mbb/test_mbb_ncaa_ft_trips_own_goals.py`.
