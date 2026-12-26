<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [Parsed ESPN baseball tables: ESPN responses and baseballr output](#parsed-espn-baseball-tables-espn-responses-and-baseballr-output)
  - [Games](#games)
  - [Provenance](#provenance)
  - [Where baseballr is wrong](#where-baseballr-is-wrong)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# Parsed ESPN baseball tables: ESPN responses and baseballr output

The parity fixtures for the `espn_mlb_*` / `espn_college_baseball_*` functions that port baseballr's parsed ESPN
tables (`sportsdataverse/mlb/mlb_espn_parsed.py`, `sportsdataverse/baseball/college_baseball/college_baseball_espn_parsed.py`,
parsers in `sportsdataverse/baseball/_espn_baseball_parsed.py` and `_espn_baseball_game_tables.py`; the season, team, ranking and
player tables in the `*_espn_season_tables.py` modules over `_espn_baseball_season_tables.py`). Used by `tests/espn_baseball_parsed/`.

| Path | What |
|---|---|
| `espn/*.json.gz` | ESPN response bodies, unmodified, captured 2026-11-30, 2026-12-25 and 2026-12-26 |
| `urls.json` | request key (URL without scheme, `lang` / `region` dropped, query sorted) -> body file and HTTP status |
| `r/<function>__<args>.parquet` | baseballr's output for that call on those bodies; `.null` when baseballr returned `NULL` |
| `record_r.R` | writes `r/` (and, with `--capture`, `espn/` and `urls.json`) |

## Games

| League | Kind | ESPN event | Game |
|---|---|---|---|
| MLB | regular season | 401569534 | 2024-06-15 STL at CHC |
| MLB | postseason | 401701044 | 2024-10-30 LAD at NYY, World Series game 5 |
| MLB | extra innings | 401569560 | 2024-06-17 STL at MIA, 12 innings |
| MLB | consensus and TeamRankings lines | 401472391 | 2023-07-14 WSH at STL |
| MLB | DraftKings line | 401816535 | 2026-08-15 CHW at DET |
| MLB | umpires at all six bases | 320710131 | 2012-07-10 All-Star Game, no win probability |
| college | regular season | 401632269 | 2024-04-20 TENN at UK |
| college | postseason | 401675653 | 2024-06-24 TA&M at TENN, Men's College World Series final game 3 (ESPN season type 6) |
| college | extra innings | 401628775 | 2024-04-13 MSST at MISS, 12 innings |
| college | no box score or plays | 401627878 | 2024-04-13 NCSU at CLEM: ESPN's summary has the teams and the score only |

## Provenance

- ESPN summaries: `site.api.espn.com/apis/site/v2/sports/baseball/{mlb,college-baseball}/summary?event=<id>`, fetched once by
  `record_r.R --capture` at one request a second.
- ESPN Core v2 (`sports.core.api.espn.com`), captured 2026-12-25 the same way: score, records, roster entry and player
  statistics for both teams and two players of 401701044 and 401675653, and the odds records of the 2024 Cardinals and the 2026
  Rangers. Two kinds of answer are errors and are kept as such in `urls.json`: HTTP 500 for a college
  player's roster entry, and HTTP 404 for a past season's odds records.
- ESPN Core v2 and site v2, captured 2026-12-26 the same way, for the season tables: the 2025 Yankees (roster, record,
  statistics, depth chart, coaches), Tennessee, the 2013 power rankings and the 2025 college rankings, 2026 futures, 2008 free
  agents, one player's 2025 games and 2017 contract. Lists ESPN pages are stored as the pages that were read, not whole.
- baseballr: `BillPetti/baseballr` master `bfe6e7e` (2.1.0), loaded with `pkgload::load_all()`; R 4.6.1,
  httr2 1.3.0, janitor 2.2.1, dplyr 1.2.1, tidyr 1.3.2, arrow 25.0.1.

`record_r.R` replaces `baseballr:::.retry_request()`, baseballr's one HTTP entry point, with a reader over
`urls.json`, so R parses the same bytes the Python tests parse. Re-record after a baseballr change with

```sh
Rscript tests/fixtures/espn_baseball_parsed/record_r.R <path to a baseballr checkout>
```

which makes no request (a URL missing from `urls.json` stops the run); add `--capture` only to fetch a new response.

## Where baseballr is wrong

A test compares sdv-py with baseballr value by value, and asserts a value baseballr gets wrong against the ESPN payload
instead, naming the R bug:

- the play-by-play helper (`helper_espn_mlb_pbp`) returns `NULL` for a game with 10 plays or fewer
  (`R/espn_mlb_data.R:2811`);
- `espn_mlb_game_info()` has no column for the left and right field umpires of an All-Star or postseason game
  (`R/espn_mlb_game_extras.R:182-185`);
- `espn_mlb_betting()` keeps the away team's `predictor` numbers only (`R/espn_mlb_data.R:2175-2184`);
- `espn_mlb_team_season_roster()` and its college twin stop at 200 players (`R/espn_baseball_team_deep_helpers.R:203`);
- `espn_mlb_freeagents()` reads one page of 25 and returns nulls in every column but the season
  (`R/espn_mlb_transactions.R:204-213`).

`espn_mlb_athletes_index()` stops at 5,000 of about 37,700 players by default in both packages; pass a larger `limit` for all.
sdv-py leaves out baseballr's `active` argument there, which baseballr accepts and ignores because ESPN refuses it for baseball.

Three faults in the play-by-play helper that the first version of these fixtures recorded (the second team's record, the
home logo with the away team listed first, and the fourth and fifth participants) are fixed in baseballr since.

`derived/mlb_summary_401569534_away_first.json.gz` is 401569534 with the header's competitors in the other order
(ESPN lists the home team first in every captured game), written by `tests/espn_baseball_parsed/make_derived.py`;
`record_r.R` runs `helper_espn_mlb_pbp` over it. The box scores agree on every column. baseballr returns `NULL` for the player box
of a game ESPN lists no athletes for (401627878); sdv-py returns the documented columns with no rows.

The parsers also read an ESPN date with seconds (`2024-06-17T22:40:00Z`), which baseballr's `lubridate::ymd_hm()`
turns into `NA`; the summary sends `HH:MM` today, so the fixtures do not carry one (`test_espn_dates_with_seconds_parse`).

The player box always carries ESPN's 17 standard box-score columns in a fixed order (null where ESPN sent none), then any
further column ESPN sends; baseballr orders them by first appearance and omits any ESPN did not send. Every captured
game sends exactly those 17, so names and order agree here.
