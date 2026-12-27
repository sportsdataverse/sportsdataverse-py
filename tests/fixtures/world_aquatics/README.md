# World Aquatics fixtures

Captured 2026-12-27 from the API behind the federation's own site, `https://api.worldaquatics.com`.
No key is involved. The terms bar robots, so these are small samples and nothing is refreshed on a schedule.

Each file is the answer one `world_aquatics_*` function gets for the arguments below, with the request stamped under `_request`. Long
lists are cut to their first members, and keys no parser reads (pictures, links, texts) are left out. Birth dates are taken out before anything is saved.

| File | Route | Arguments |
|---|---|---|
| `competitions.json` | `/fina/competitions` | `discipline=SW, start=2025-07-01, end=2025-08-31` |
| `events.json` | `/fina/competitions/{competition_id}/events` | `competition_id=4725` |
| `schedule.json` | `/fina/competitions/{competition_id}/schedule` | `competition_id=4725` |
| `medals.json` | `/fina/competitions/{competition_id}/medals` | `competition_id=4725` |
| `medalists.json` | `/fina/competitions/{competition_id}/medals` | `competition_id=4725` |
| `results.json` | `/fina/events/{event_id}` | `event_id=6301246c-86e4-498e-b99d-b2b193d87bd1` |
| `splits.json` | `/fina/events/{event_id}` | `event_id=e2210026-833f-4022-80d7-81045556ac4e` |
| `dives.json` | `/fina/events/{event_id}` | `event_id=03f597d0-b323-4660-9be3-b65bae0c95b0` |
| `water_polo_matches.json` | `/fina/events/{event_id}` | `event_id=f88f60dc-0e85-4afe-8ab0-dc72f6c16441` |
| `athletes.json` | `/fina/athletes` | `name=ledecky` |
| `athlete_results.json` | `/fina/athletes/{athlete_id}/results` | `athlete_id=1002483` |
| `athlete_medals.json` | `/fina/athletes/{athlete_id}/medals` | `athlete_id=1002483` |
| `swimming_rankings.json` | `/fina/rankings/swimming` | `gender=F, distance=800, stroke=FREESTYLE, year=2025` |
| `open_water_rankings.json` | `/fina/rankings/openWaterSwimming` | `gender=F` |
| `water_polo_rankings.json` | `/fina/rankings/waterPolo` | `gender=F` |
| `swimming_records.json` | `/fina/records/SW` | `gender=F` |

`cases/` holds events and records that the samples above do not show, cut to a few countries:

| File | Route | Arguments | Rows |
|---|---|---|---|
| `cases/results_duet.json` | `/fina/events/{event_id}` | `event_id=06aab40b-a579-48bf-a05b-42f15cc188ee` | artistic swimming duet: three routines and their totals |
| `cases/results_team.json` | `/fina/events/{event_id}` | see `_request` | artistic swimming team: two routines and their total |
| `cases/splits_neutral_relay.json` | `/fina/events/{event_id}` | `event_id=452ad4ce-feca-44ec-8a13-f8a468269795` | a relay filed under ROC whose swimmers are filed under RUS |
| `cases/swimming_records_new.json` | `/fina/records/SW` | `gender=F, pool=SCM` | new records beside the ones they beat |
