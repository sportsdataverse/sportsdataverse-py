---
title: "NHL dataset loaders — Other: team_aliases–futures"
sidebar_label: "Other: team_aliases–futures"
sidebar_position: 4
description: "NHL dataset loaders — Other: team_aliases–futures — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# NHL dataset loaders — Other: team_aliases–futures

## load_nhl_team_aliases

Release: [nhl_groups](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nhl_groups) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nhl_groups/nhl_team_aliases.parquet`

:::caution[Coverage]
One season-less file: every id and name another source (cbs, fox, nhl, yahoo) uses for a team, keyed on the ESPN team id (team_id, a string; team_id_source = espn), with the seasons the source shows it on that team (valid_from / valid_to, inclusive; both null for an undated curated map). id_kind says whether source_id is the source's id for this sport's team or one id for every sport of a school; a name-only row has a null source_id. A source id means something only within its source (Fox 25 is not ESPN 25), so filter on source before joining on source_id. Seasons are the ENDING year (2025 = the 2024-25 season).
:::

### Returns {#load_nhl_team_aliases-returns}

| col_name | type | description |
|---|---|---|
| `league` | String | League code of the table ("nhl"). |
| `team_id` | String | ESPN team id the alias points to, as a string (e.g. "150"); the same id as team_id in load_nhl_team_group_seasons. Join on it to reach ESPN team data. |
| `team_id_source` | String | Id space of team_id; always "espn" in this table. |
| `source` | String | Provider that uses this id or name (in this table: cbs, fox, nhl, yahoo). |
| `source_id` | String | The source's own id for the team (e.g. Fox 25, Yahoo nba.t.1); null for a name-only row. It means something only within its source (Fox 25 is Ohio State, ESPN 25 is California), so filter on source first. |
| `id_kind` | String | "team" when source_id is the source's id for this sport's team, or "school" when it is one id for every sport of a school (the stats.ncaa.org org id, 247Sports institutionKey, On3 orgKey). |
| `name_kind` | String | Kind of label in value: "name" or "abbreviation"; null when the row carries only an id. An id with both a name and an abbreviation is two rows. |
| `value` | String | The source's own spelling of the team name or abbreviation; null when the row carries only an id. |
| `valid_from` | Int32 | First season the source shows this id or name on the team, inclusive (ENDING year: 2025 = the 2024-25 season); null, with valid_to, for an undated curated map. |
| `valid_to` | Int32 | Last season the source shows this id or name on the team, inclusive (ENDING year: 2025 = the 2024-25 season); null, with valid_from, for an undated curated map. A gap in the source splits the window into two rows. |
| `match_method` | String | How the row was tied to the ESPN team: "deterministic" (a formula or shared key, e.g. Yahoo {league}.t.{espn id}; CFBD ids are ESPN ids), "crosswalk" (carried from a published crosswalk leg), "curated" (a cited map), or for a hand-captured team directory row "alias", "exact_name" (normalized name) or "dict" (curated name dictionary). |
| `evidence` | String | The release asset or sportsdataverse/sdv-reference-data file the row came from. |

```python
load_nhl_team_aliases()
```

## load_nhl_futures

Release: [espn_nhl_futures](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nhl_futures) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_nhl_futures/futures_{season}.parquet`

:::caution[Coverage]
ESPN's NHL futures board as captured daily: one row per (snapshot day, market, sportsbook, player or team). Every price so far is DraftKings'. A market still open repeats on every as_of_date, so filter to one snapshot before counting. season is the END year like the other NHL loaders, so 2027 is the 2026-27 season and the first one published. Snapshots start on December 16, 2026 and are only added to: ESPN serves no history.
:::

### Returns {#load_nhl_futures-returns}

| col_name | type | description |
|---|---|---|
| `as_of_date` | Date | Day of the snapshot (Date, UTC). A market still open repeats on every snapshot, so filter to one as_of_date before counting rows. |
| `league` | String | League code ("nhl" on every row). |
| `season` | Int64 | Season the market belongs to (Int64), keyed by its END year (2027 for the 2026-27 season). |
| `future_id` | Int64 | ESPN id of the futures market (Int64); with as_of_date, provider_id and the athlete or team id it keys the row. |
| `future_name` | String | Name of the futures market as ESPN writes it. |
| `provider_id` | Int64 | ESPN id of the sportsbook that set the price (Int64; 100 = DraftKings). |
| `provider_name` | String | Name of the sportsbook that set the price. |
| `athlete_id` | Int64 | ESPN athlete id of the player the price is for (Int64); null in a team market. |
| `team_id` | Int64 | ESPN team id the price is for (Int64); null in a player market. |
| `value` | String | American price as ESPN writes it, a signed string ("+50000", "-150"). |
| `odds_american` | Int64 | value as a number (Int64): the profit on a 100 stake when positive, the stake that wins 100 when negative. |

```python
load_nhl_futures(seasons=2027)
```
