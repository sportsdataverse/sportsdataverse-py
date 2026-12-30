<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [B.LEAGUE fixtures - provenance](#bleague-fixtures---provenance)
  - [Live parser captures (2026-12-23)](#live-parser-captures-2026-12-23)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# B.LEAGUE fixtures - provenance

Source: the maintainers' captures, taken live and keyless on 2026-10-12/13
(requests >= 1 s apart; robots.txt sets Crawl-delay only for msnbot/bingbot). Tests read these; nothing reads
the maintainers' private reference checkout.

| Path | What |
|---|---|
| `full/v2_504734.json.gz` | FULL, untruncated v2 context (`b-league.s3.amazonaws.com/web_json/v2_genius_contexts/504734/110.json`, fetched 2026-10-13): B1 2025-26 sec 1, Alvark Tokyo 56-81 Utsunomiya Brex. Numeric dtypes come from this. gzip because it is 576 KB raw |
| `full/v1_10693.json.gz` | FULL v1 context (`.../v1_contexts/10693/592.json`): B3 2025-26 sec 29, Veertien Mie 81-93 Tachikawa Dice (412 KB raw) |
| `captures/*.json` | the maintainers' captures (arrays cut to 3 rows): v2 504734 / 505508 / 500017 / 5856, v1 10693 / 2988, the parsed `game_detail` (ScheduleKey 1, 2016-17) and schedule / standings records |
| `html/game_detail_1.html` | a bare page around the captured `game_detail.json` record as `_contexts_s3id.data` (the real page is 0.9 MB) |
| `html/schedule_2025_1004.html.gz`, `html/standings_2025_b1.html.gz` | the REAL pages `schedule/?tab=1&year=2025&event=2&mon=10&day=04` and `standings/?year=2025&tab=1`, gzipped |
| `html/standings_2026_b1.html.gz` | the REAL page `standings/?year=2026&tab=1` of a season under way (saved 2026-12-26): two columns more, games played and the share played |
| `html/schedule_2020_0410.html.gz`, `html/schedule_2020_1010.html.gz` | the REAL pages of 2021-04-10 (a day of canceled games) and 2020-10-10 (the older short club names), saved 2026-12-23 |
| `html/schedule_2025_0116.html.gz`, `html/schedule_2026_1226.html.gz` | the REAL pages of 2026-01-16 (All-Star weekend: teams that are not in the club select) and 2026-12-26 (upcoming games, each with a nested list of ticket links), saved 2026-12-25 |
| `html/schedule_2026_0115.html.gz`, `html/schedule_2025_b2_event11.html.gz` | the REAL pages of 2027-01-15 (an All-Star team against one not known yet) and of B2's event 11 in 2025-26 (not held: the event list lacks it), saved 2026-12-25 |
| `spec_paths.json` | the spec's routes, written by `tools/codegen/gen_bleague.py` (CI has no private reference checkout) |

## Live parser captures (2026-12-23)

One real response per endpoint, saved on 2026-12-23 (UTC) from the call in the table with `return_parsed=False`.
Arrays are cut to their first entries; every value kept is as the call returned it.
Each parses to the same columns and types as the full response. Do not hand-edit.

| File | Call |
|---|---|
| `game_info.json` | `bleague_game_info(schedule_key=504734)` |
| `pbp.json` | `bleague_pbp(schedule_key=504734)` |
| `schedule_days.json` | `bleague_schedule_days(day=4, month=10, season=2026, tab=1)` |

`roster_detail_900001.html`, `roster_detail_900002.html` and `captures/roster_detail.json` (player pages, `bleague_player`)
are **made up**: no real person or club, only the layout of the real page.
