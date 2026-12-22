<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [Champion Data match centre fixtures](#champion-data-match-centre-fixtures)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# Champion Data match centre fixtures

Captured 2026-12-22 from `https://mc.championdata.com/data`, the static match centre files (netball and rugby
league). Each file is the answer one `champion_data_*` wrapper gets for the arguments below, with the request
stamped under `_request`. Long lists are cut to a few members and nothing else is changed, so totals over a cut list
can fall short of the feed's own. No key is involved.

| File | Route | Arguments |
|---|---|---|
| `competitions.json` | `/competitions.json` | none |
| `fixture.json` | `/{competition_id}/fixture.json` | `competition_id=12949` |
| `player_stats.json` | `/{competition_id}/{match_id}.json` | `competition_id=12949, match_id=129490101` |
| `score_flow.json` | `/{competition_id}/{match_id}.json` | `competition_id=12949, match_id=129490101` |
