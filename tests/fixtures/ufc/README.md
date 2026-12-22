<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [UFC live statistics fixtures](#ufc-live-statistics-fixtures)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# UFC live statistics fixtures

Captured 2026-12-22 from `https://d29dxerjsp82wz.cloudfront.net/api/v3`, the live statistics files behind ufc.com.
Its terms bar bulk collection, so these stay small excerpts. Each file is the answer one `ufc_*` wrapper gets for
the arguments below, with the request stamped under `_request`. Long lists are cut to a few members and nothing else
is changed, so totals over a cut list can fall short of the feed's own. No key is involved.

| File | Route | Arguments |
|---|---|---|
| `event.json` | `/event/live/{event_id}.json` | `event_id=1300` |
| `fighters.json` | `/event/live/{event_id}.json` | `event_id=1300` |
| `scorecards.json` | `/event/live/{event_id}.json` | `event_id=1300` |
| `fight_stats.json` | `/fight/live/{fight_id}.json` | `fight_id=12617` |
