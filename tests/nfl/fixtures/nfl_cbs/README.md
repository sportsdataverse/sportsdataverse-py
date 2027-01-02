<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [CBS Sports NFL fixtures](#cbs-sports-nfl-fixtures)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# CBS Sports NFL fixtures

| file | source | notes |
|---|---|---|
| `scoreboard_2026_regular_16_cards.html` | `GET https://www.cbssports.com/nfl/scoreboard/2026/regular/16/` (HTTP 200, 2,175,611 bytes), captured 2027-01-02 | Around 2026-12 the NFL scoreboard moved to a Next.js shell with no `data-abbrev` card markup; each game now rides in the page's React-flight JSON as `\"id\":\"{id}\",\"abbrev\":\"NFL_{date}_{away}@{home}\"`. Trimmed to the first six games' flight-JSON windows, each from that pair through the `away` and `home` objects that hold the CBS team ids; the new shell has no `data-enhanced` flag, so `enhanced` parses as null. |

`2026_01_CLE_JAX.json.gz` came with #542 (`32b8586687`) and predates this README. The old-markup fixtures
`scoreboard_2019_regular_1_cards.html` / `scoreboard_2025_regular_1.html.gz` were removed when that markup
was retired.
