<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [World Amateur Golf Ranking fixtures](#world-amateur-golf-ranking-fixtures)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# World Amateur Golf Ranking fixtures

Captured 2026-12-22 from `https://worldgolfranking2021api.wagr.com/api/wagr`: the JSON behind wagr.com, and the data its event pages carry. Source: World Amateur Golf Ranking, R&A Rules Limited and the USGA.
Each file is the answer one `wagr_*` wrapper gets for the arguments below, with the request stamped under `_request`.
Long lists are cut to a few members and nothing else is changed, so totals over a cut list can fall short of the
source's own. No key is involved.

| File | Route | Arguments |
|---|---|---|
| `rankings.json` | `/rankings/getRankings` | `gender="women", page_size=25` |
| `event_types.json` | `/getEventTypes` | none |
| `countries.json` | `/getCountries` | none |
| `events.json` | `/events/getEvents` | `gender="men", year=2026, event_type=5, week=40` |
| `event.json` | `/events/{event_id}` | `event_id=272227` |
| `event_results.json` | `/events/{event_id}` | `event_id=272227` |
| `player.json` | `/playerprofile/getPlayerById` | `player_id=34568` |
| `player_events.json` | `/playerprofile/getPlayerEvents` | `player_id=34568, events="2025"` |
| `player_ranking_history.json` | `/playerprofile/getPlayerRankingGraphData` | `player_id=34568, first_year=2026, last_year=2026` |
| `number_ones.json` | `/playernumberones/getPlayerNumberOnes` | `gender="women"` |
| `turned_pro.json` | `/playersturnedpro/getPlayersTurnedPro` | `gender="men", page_size=25` |
