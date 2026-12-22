<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [World Rugby fixtures](#world-rugby-fixtures)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# World Rugby fixtures

Captured 2026-12-22 from `https://api.wr-rims-prod.pulselive.com/rugby/v3`, the service behind world.rugby. Its
terms bar bulk collection, so these stay small excerpts. Each file is the answer one `world_rugby_*` wrapper gets
for the arguments below, with the request stamped under `_request`. Long lists are cut to a few members and nothing
else is changed, so totals over a cut list can fall short of the feed's own. No key is involved.

| File | Route | Arguments |
|---|---|---|
| `rankings.json` | `/rankings/{sport}` | none |
| `matches.json` | `/match` | `end_date="2026-11-22", sport="mru", start_date="2026-11-20"` |
| `match_lineups.json` | `/match/{match_id}/summary` | `match_id="9cc660b2-da6d-432e-95c2-6826b9119d22"` |
| `match_timeline.json` | `/match/{match_id}/timeline` | `match_id="9cc660b2-da6d-432e-95c2-6826b9119d22"` |
| `match_stats.json` | `/match/{match_id}/stats` | `match_id="9cc660b2-da6d-432e-95c2-6826b9119d22"` |
| `events.json` | `/event` | none |
| `event_schedule.json` | `/event/{event_id}/schedule` | `event_id="795ee1f0-cbee-4c72-b0b2-aadf1546a18e"` |
| `event_standings.json` | `/event/{event_id}/standings` | `event_id="795ee1f0-cbee-4c72-b0b2-aadf1546a18e"` |
| `event_squad.json` | `/event/{event_id}/squad/{team_id}` | `event_id="795ee1f0-cbee-4c72-b0b2-aadf1546a18e", team_id="52"` |
| `player.json` | `/player/{player_id}` | `player_id="8fd4b914-3b34-47f0-b0f7-4d668337f1f7"` |
