# OpenF1 fixtures

Captured 2026-12-26 from `https://api.openf1.org/v1`. The data is OpenF1's (https://openf1.org), under
[CC BY-NC-SA 4.0](https://creativecommons.org/licenses/by-nc-sa/4.0/): these files keep that licence, not the package's.

Each file is the answer one `openf1_*` function gets for the arguments below, with the request stamped under `_request`.
Long lists are cut to their first members. The race is the 2025 Abu Dhabi Grand Prix.

| File | Route | Arguments |
|---|---|---|
| `meetings.json` | `/v1/meetings` | `season=2025` |
| `sessions.json` | `/v1/sessions` | `season=2025, session_name=Race` |
| `drivers.json` | `/v1/drivers` | `session_key=9839` |
| `session_result.json` | `/v1/session_result` | `session_key=9839` |
| `starting_grid.json` | `/v1/starting_grid` | `session_key=9835` |
| `laps.json` | `/v1/laps` | `driver_number=4, session_key=9839` |
| `stints.json` | `/v1/stints` | `session_key=9839` |
| `pit_stops.json` | `/v1/pit` | `session_key=9839` |
| `positions.json` | `/v1/position` | `session_key=9839` |
| `intervals.json` | `/v1/intervals` | `driver_number=4, session_key=9839` |
| `overtakes.json` | `/v1/overtakes` | `session_key=9839` |
| `race_control.json` | `/v1/race_control` | `session_key=9839` |
| `weather.json` | `/v1/weather` | `session_key=9839` |
| `team_radio.json` | `/v1/team_radio` | `session_key=9839` |
| `championship_drivers.json` | `/v1/championship_drivers` | `session_key=9839` |
| `championship_teams.json` | `/v1/championship_teams` | `session_key=9839` |
| `car_data.json` | `/v1/car_data` | `driver_number=4, end=2025-12-07T13:05:05, session_key=9839, start=2025-12-07T13:05:00` |
| `location.json` | `/v1/location` | `driver_number=4, end=2025-12-07T13:05:05, session_key=9839, start=2025-12-07T13:05:00` |
| `session_result_qualifying.json` | `/v1/session_result` | `session_key=9835` |
| `intervals_lapped.json` | `/v1/intervals` | `session_key=9839, driver_number=6, start=2025-12-07T14:28:30` |
