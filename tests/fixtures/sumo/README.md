# Sumo-API fixtures

Captured 2026-12-26 from `https://www.sumo-api.com/api`. Sumo data provided by [Sumo-API](https://www.sumo-api.com),
free for sumo projects with that credit.

Each file is the answer one `sumo_*` function gets for the arguments below, with the request stamped under `_request`.
Long lists are cut to their first members, and the bout by bout `record` of a banzuke row is left out, as no column
reads it.

| File | Route | Arguments |
|---|---|---|
| `rikishis.json` | `/api/rikishis` | `heya=Isegahama` |
| `rikishi.json` | `/api/rikishi/{rikishi_id}` | `rikishi_id=19` |
| `rikishi_stats.json` | `/api/rikishi/{rikishi_id}/stats` | `rikishi_id=19` |
| `rikishi_matches.json` | `/api/rikishi/{rikishi_id}/matches` | `basho_id=202511, rikishi_id=19` |
| `head_to_head.json` | `/api/rikishi/{rikishi_id}/matches/{opponent_id}` | `opponent_id=22, rikishi_id=19` |
| `basho.json` | `/api/basho/{basho_id}` | `basho_id=202511` |
| `banzuke.json` | `/api/basho/{basho_id}/banzuke/{division}` | `basho_id=202511, division=Makuuchi` |
| `torikumi.json` | `/api/basho/{basho_id}/torikumi/{division}/{day}` | `basho_id=202511, day=15, division=Makuuchi` |
| `kimarite.json` | `/api/kimarite` | none |
| `kimarite_matches.json` | `/api/kimarite/{kimarite}` | `kimarite=yorikiri, limit=100` |
| `measurements.json` | `/api/measurements` | `rikishi_id=19` |
| `ranks.json` | `/api/ranks` | `rikishi_id=19` |
| `shikonas.json` | `/api/shikonas` | `rikishi_id=19` |
