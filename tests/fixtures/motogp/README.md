<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [MotoGP fixtures](#motogp-fixtures)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# MotoGP fixtures

Captured 2026-12-22 from `https://api.motogp.pulselive.com/motogp`, the results service behind motogp.com. Each file
is the answer one `motogp_*` wrapper gets for the arguments below, with the request stamped under `_request`. Long
lists are cut to a few members and nothing else is changed, so totals over a cut list can fall short of the feed's
own. No key is involved.

| File | Route | Arguments |
|---|---|---|
| `seasons.json` | `/v1/results/seasons` | none |
| `categories.json` | `/v1/results/categories` | `season_id="e88b4e43-2209-47aa-8e83-0e0b1cedde6e"` |
| `events.json` | `/v1/results/events` | `season_id="e88b4e43-2209-47aa-8e83-0e0b1cedde6e"` |
| `sessions.json` | `/v1/results/sessions` | `category_id="e8c110ad-64aa-4e8e-8a86-f2f152f6a942", event_id="f3fd8ba7-2966-46bd-8687-b92047f5e733"` |
| `session_results.json` | `/v1/results/session/{session_id}/classification` | `session_id="656efa33-5c39-4d93-b8ef-8b669fdbec05"` |
| `grid.json` | `/v1/results/event/{event_id}/category/{category_id}/grid` | `category_id="e8c110ad-64aa-4e8e-8a86-f2f152f6a942", event_id="f3fd8ba7-2966-46bd-8687-b92047f5e733"` |
| `standings.json` | `/v2/results/world-standings` | `category_id="e8c110ad-64aa-4e8e-8a86-f2f152f6a942", season_id="e88b4e43-2209-47aa-8e83-0e0b1cedde6e"` |
| `riders.json` | `/v1/riders` | none |
| `live_timing.json` | `/v1/timing-gateway/livetiming-lite` | none |
