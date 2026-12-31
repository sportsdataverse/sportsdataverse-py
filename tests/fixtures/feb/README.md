<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [FEB fixtures (`intrafeb.feb.es` LiveStats API + `baloncestoenvivo.feb.es`)](#feb-fixtures-intrafebfebes-livestats-api--baloncestoenvivofebes)
  - [Live parser captures (2026-12-23)](#live-parser-captures-2026-12-23)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# FEB fixtures (`intrafeb.feb.es` LiveStats API + `baloncestoenvivo.feb.es`)

| Path | What |
|---|---|
| `full/*.json`, `full/KeyFacts.json.gz` | **Full, untruncated** bodies of ONE game, fetched 2026-10-12 with the public site token: game 2535725 (Primera FEB 2026-27, J1, Albacete 69-95 Palencia): `BoxScore`, `KeyFacts` (570 plays, 350 KB, so gzipped), `ShotChart` (122 shots), `TeamStats`, `Ranking`, plus the `overview` window of that day. The returns-schema dtypes and the dtype tests come from these: the `captures/` samples mistype rates as integers. No bearer token is in any body (a test greps for JWT-shaped strings). |
| `captures/*.json` | The maintainers' capture samples (captured 2026-10-12), arrays cut to 3 rows: five games per game route (`@2535725`-less names are the primary sample; `@2171130` and `@2207129` are 2020-21 text-only play-by-play, `@2522775` Liga Femenina Endesa 2026-27, `@2536115` Segunda FEB), and the parsed records of the schedule pages (`calendario*.json`, `resultados*.json`: the shape `feb_runtime` returns). |
| `calendario_g1_t2026.html`, `resultados_g1_t2026.html`, `resultados_g1_t2025.html` | Cut-down real pages (from the maintainers' fixture set): the header block and the content section, season select cut to 3 options plus the selected one, 2 rounds x 2 games on the calendar, 2 rows per results table; the token input is `TOKEN_REDACTED`. The HTML parser's input in the runtime tests. |
| `resultados_g1_t2019.html` | Primera FEB 2019-20 results page (saved 2026-12-23): its league table prints PT (league points) instead of DIF and %. Scripts and view state removed. |
| `spec_paths.json` | The spec's routes, written by `tools/codegen/gen_feb.py` so the tests check the YAML without the maintainers' private reference checkout (CI has none). |

`t` in the page names is the site's season START year (`t=2026` is 2026-27, the wrappers' `season=2027`).

## Live parser captures (2026-12-23)

One real response per endpoint, saved on 2026-12-23 (UTC) from the call in the table with `return_parsed=False`.
Arrays are cut to their first entries; every value kept is as the call returned it.
Each parses to the same columns and types as the full response. Do not hand-edit.

| File | Call |
|---|---|
| `game_info.json` | `feb_game_info(game_id=2535725)` |
| `results.json` | `feb_results(group=1, season=2027)` |
| `schedule.json` | `feb_schedule(group=1, season=2027)` |

`equipo_900001.html` (a squad page, `feb_team_roster`) is **made up**: no real person or club, only the layout of the real page.
