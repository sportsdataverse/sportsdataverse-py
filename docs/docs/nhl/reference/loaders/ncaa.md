---
title: "NHL dataset loaders — NCAA (stats.ncaa.org)"
sidebar_label: "NCAA (stats.ncaa.org)"
sidebar_position: 2
description: "NHL dataset loaders — NCAA (stats.ncaa.org) — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# NHL dataset loaders — NCAA (stats.ncaa.org)

## load_ncaa_mhockey_groups

Release: [ncaa_mhockey_groups](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_mhockey_groups) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/ncaa_mhockey_groups/ncaa_mhockey_groups.parquet`

:::caution[Coverage]
One season-less file: one row per group lineage (the D-I root subdivision ncaa_mhockey:d1 and the conferences) with the first and last season it had members. group_id is SDV's own id (e.g. ncaa_mhockey:hockey-east) and names a lineage: a rename that keeps continuity keeps the id (the MAAC's hockey league, Atlantic Hockey and Atlantic Hockey America are one id), a new body gets a new one (the CCHA revived in 2021-22 is ncaa_mhockey:ccha, the original ncaa_mhockey:ccha-1971), and notes records each call. Seasons are the ENDING year (2026 = the 2025-26 season); coverage is men's D-I from 1999 (1998-99, USCHO's first archived season).
:::

### Returns {#load_ncaa_mhockey_groups-returns}

| col_name | type | description |
|---|---|---|
| `league` | String | League code of the table ("ncaa_mhockey"); the prefix of every group_id in it. |
| `group_id` | String | SDV group id, {league}:{slug} (e.g. ncaa_mhockey:hockey-east). It names a lineage: renames that keep continuity keep the id, and a new body (a new conference, or a merger the sources treat as new) gets a new one. |
| `level` | String | Hierarchy level of the group: "subdivision" (the D-I root, ncaa_mhockey:d1) or "conference"; college hockey has no league or division level here. |
| `first_season` | Int32 | First season in which the group had at least one member (ENDING year (2026 = the 2025-26 season)). |
| `last_season` | Int32 | Last season in which the group had at least one member (ENDING year (2026 = the 2025-26 season)); 2027 for a group still active in the current season. |
| `notes` | String | Builder notes on the group: the lineage decisions behind its group_id and any source caveats (e.g. a past member ESPN still lists); null when there are none. |

```python
load_ncaa_mhockey_groups()
```

## load_ncaa_mhockey_group_seasons

Release: [ncaa_mhockey_groups](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_mhockey_groups) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/ncaa_mhockey_groups/ncaa_mhockey_group_seasons.parquet`

:::caution[Coverage]
One season-less file: one row per group per season it existed, with its name, short name, abbreviation and parent group AS OF that season (never today's label applied to the past) and its member count. USCHO shows today's conference names, so the per-season labels come from sdv-reference-data's cited curated/ncaa_mhockey_groups.csv windows. season is the ENDING year (2026 = the 2025-26 season); 1999-2027.
:::

### Returns {#load_ncaa_mhockey_group_seasons-returns}

| col_name | type | description |
|---|---|---|
| `league` | String | League code of the table ("ncaa_mhockey"); the prefix of every group_id in it. |
| `group_id` | String | SDV group id, {league}:{slug} (e.g. ncaa_mhockey:hockey-east). It names a lineage: renames that keep continuity keep the id, and a new body (a new conference, or a merger the sources treat as new) gets a new one. |
| `season` | Int32 | Season the row describes (ENDING year (2026 = the 2025-26 season)). |
| `level` | String | Hierarchy level of the group: "subdivision" (the D-I root, ncaa_mhockey:d1) or "conference"; college hockey has no league or division level here. |
| `name` | String | Full name of the group as of that season, not today's name (e.g. 'ECAC Hockey League' through 2007, 'ECAC Hockey' from 2008). |
| `short_name` | String | Short display name of the group as of that season (e.g. 'Hockey East'). |
| `abbreviation` | String | Abbreviation of the group as of that season (e.g. 'HEA', 'D-I'). |
| `parent_group_id` | String | group_id one level up as of that season: ncaa_mhockey:d1 for every conference; null for the ncaa_mhockey:d1 root itself. |
| `n_teams` | Int32 | Number of member teams in the group that season (for the d1 root, every D-I team in USCHO's standings that season). |

```python
load_ncaa_mhockey_group_seasons()
```

## load_ncaa_mhockey_group_aliases

Release: [ncaa_mhockey_groups](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_mhockey_groups) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/ncaa_mhockey_groups/ncaa_mhockey_group_aliases.parquet`

:::caution[Coverage]
One season-less file: every name, abbreviation, slug, code and source id that a source (espn, uscho, sdv) uses for a group, each with the seasons it is valid for (valid_from / valid_to, inclusive; null valid_to = still in use). ESPN rows start in 2025 (2024-25), the first season ESPN's core groups track membership. Match a source's conference label here to reach group_id.
:::

### Returns {#load_ncaa_mhockey_group_aliases-returns}

| col_name | type | description |
|---|---|---|
| `league` | String | League code of the table ("ncaa_mhockey"); the prefix of every group_id in it. |
| `group_id` | String | SDV group id, {league}:{slug} (e.g. ncaa_mhockey:hockey-east). It names a lineage: renames that keep continuity keep the id, and a new body (a new conference, or a merger the sources treat as new) gets a new one. |
| `source` | String | Source that uses this label or id (in this table: espn, uscho, sdv); 'uscho' is USCHO's standings, 'espn' ESPN's core college-hockey groups, and 'sdv' marks SDV's own labels. |
| `source_id` | String | The source's own id for the group as a string: USCHO's conference id or ESPN's group id (e.g. '52' for Hockey East); null for sdv rows. |
| `name_kind` | String | Kind of label in value: 'name', 'short_name', 'abbreviation' (sdv, espn), 'slug' (espn) or 'code' (USCHO's conference code, e.g. 'he'). |
| `value` | String | The label exactly as the source writes it; match a source's conference label against it to reach group_id. |
| `valid_from` | Int32 | First season the alias is valid for, inclusive (ENDING year (2026 = the 2025-26 season)); never null in the published table. |
| `valid_to` | Int32 | Last season the alias is valid for, inclusive (ENDING year (2026 = the 2025-26 season)); null = unbounded (still in use). |

```python
load_ncaa_mhockey_group_aliases()
```

## load_ncaa_mhockey_team_group_seasons

Release: [ncaa_mhockey_groups](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_mhockey_groups) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/ncaa_mhockey_groups/ncaa_mhockey_team_group_seasons_{season}.parquet`

:::caution[Coverage]
One row per team per season: the SDV subdivision (always ncaa_mhockey:d1) and conference group ids the team belonged to that season (conference_id null for an independent; division_id always null), the team name as USCHO listed it that season, the source (uscho: USCHO's D-I standings, on every row), and whether ESPN's core groups agreed (set from 2025 = 2024-25 on, null before, as ESPN's older trees are frozen, and null for a team ESPN's group lists do not carry, such as Maryville in 2027). team_id is a string ESPN team id (team_id_source espn on every row), mapped from USCHO's team slug by sdv-reference-data's curated/ncaa_hockey_espn_teams.csv; usually the school id, but some newer programs have one id per gender (LIU: men 110133, women 2341). season is the ENDING year (2026 = the 2025-26 season); seasons 1999-2027, and 2021 (2020-21) holds only the 51 teams USCHO's standings list that season.
:::

### Returns {#load_ncaa_mhockey_team_group_seasons-returns}

| col_name | type | description |
|---|---|---|
| `league` | String | League code of the table ("ncaa_mhockey"); the prefix of every group_id in it. |
| `season` | Int32 | Season of the membership (ENDING year (2026 = the 2025-26 season)). |
| `team_id` | String | ESPN men's college-hockey team id as a string (Utf8, as published), e.g. '103' for Boston College; usually the school's ESPN id, but a few newer programs have a separate id per gender. |
| `team_id_source` | String | Id space of team_id; always 'espn' in this table. |
| `team_name` | String | Team name as USCHO listed it that season, not today's (e.g. 'MSU-Mankato' in 1999, 'Minnesota State' from 2000). |
| `subdivision_id` | String | SDV group_id of the team's subdivision that season; always 'ncaa_mhockey:d1'. |
| `conference_id` | String | SDV group_id of the team's conference that season (e.g. 'ncaa_mhockey:hockey-east'); null for a D-I independent. |
| `division_id` | String | SDV group_id of the team's division; always null, as college hockey has no division level. |
| `source` | String | Source the membership was taken from; always 'uscho' (USCHO's per-season D-I standings). |
| `sources_agree` | Boolean | Whether ESPN's core college-hockey groups put the team in the same conference that season (an independent agrees when ESPN files it under its Independent group); null before 2025 and for a team missing from ESPN's group lists. |
| `notes` | String | Builder notes: 'uscho=<USCHO team slug>', then '; independent' for a team with no conference, and an ESPN disagreement or gap ('; ESPN: <group_id>', '; not in ESPN's group lists') where there is one. |

```python
load_ncaa_mhockey_team_group_seasons(seasons=2026)
```

## load_ncaa_whockey_groups

Release: [ncaa_whockey_groups](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_whockey_groups) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/ncaa_whockey_groups/ncaa_whockey_groups.parquet`

:::caution[Coverage]
One season-less file: one row per group lineage (the D-I root subdivision ncaa_whockey:d1 and the conferences) with the first and last season it had members. group_id is SDV's own id (e.g. ncaa_whockey:hockey-east) and names a lineage: a rename that keeps continuity keeps the id (the CHA's women's division and Atlantic Hockey America are one id), a new body gets a new one, and notes records each call. Seasons are the ENDING year (2026 = the 2025-26 season); coverage is women's D-I from 1999 (1998-99, USCHO's first archived season).
:::

### Returns {#load_ncaa_whockey_groups-returns}

| col_name | type | description |
|---|---|---|
| `league` | String | League code of the table ("ncaa_whockey"); the prefix of every group_id in it. |
| `group_id` | String | SDV group id, {league}:{slug} (e.g. ncaa_whockey:hockey-east). It names a lineage: renames that keep continuity keep the id, and a new body (a new conference, or a merger the sources treat as new) gets a new one. |
| `level` | String | Hierarchy level of the group: "subdivision" (the D-I root, ncaa_whockey:d1) or "conference"; college hockey has no league or division level here. |
| `first_season` | Int32 | First season in which the group had at least one member (ENDING year (2026 = the 2025-26 season)). |
| `last_season` | Int32 | Last season in which the group had at least one member (ENDING year (2026 = the 2025-26 season)); 2027 for a group still active in the current season. |
| `notes` | String | Builder notes on the group: the lineage decisions behind its group_id and any source caveats (e.g. a past member ESPN still lists); null when there are none. |

```python
load_ncaa_whockey_groups()
```

## load_ncaa_whockey_group_seasons

Release: [ncaa_whockey_groups](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_whockey_groups) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/ncaa_whockey_groups/ncaa_whockey_group_seasons.parquet`

:::caution[Coverage]
One season-less file: one row per group per season it existed, with its name, short name, abbreviation and parent group AS OF that season (never today's label applied to the past) and its member count. USCHO shows today's conference names, so the per-season labels come from sdv-reference-data's cited curated/ncaa_whockey_groups.csv windows. season is the ENDING year (2026 = the 2025-26 season); 1999-2027.
:::

### Returns {#load_ncaa_whockey_group_seasons-returns}

| col_name | type | description |
|---|---|---|
| `league` | String | League code of the table ("ncaa_whockey"); the prefix of every group_id in it. |
| `group_id` | String | SDV group id, {league}:{slug} (e.g. ncaa_whockey:hockey-east). It names a lineage: renames that keep continuity keep the id, and a new body (a new conference, or a merger the sources treat as new) gets a new one. |
| `season` | Int32 | Season the row describes (ENDING year (2026 = the 2025-26 season)). |
| `level` | String | Hierarchy level of the group: "subdivision" (the D-I root, ncaa_whockey:d1) or "conference"; college hockey has no league or division level here. |
| `name` | String | Full name of the group as of that season, not today's name (e.g. 'College Hockey America' through 2024, 'Atlantic Hockey America' from 2025). |
| `short_name` | String | Short display name of the group as of that season (e.g. 'Hockey East'). |
| `abbreviation` | String | Abbreviation of the group as of that season (e.g. 'HEA', 'D-I'). |
| `parent_group_id` | String | group_id one level up as of that season: ncaa_whockey:d1 for every conference; null for the ncaa_whockey:d1 root itself. |
| `n_teams` | Int32 | Number of member teams in the group that season (for the d1 root, every D-I team in USCHO's standings that season). |

```python
load_ncaa_whockey_group_seasons()
```

## load_ncaa_whockey_group_aliases

Release: [ncaa_whockey_groups](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_whockey_groups) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/ncaa_whockey_groups/ncaa_whockey_group_aliases.parquet`

:::caution[Coverage]
One season-less file: every name, abbreviation, code and source id that a source (uscho, sdv) uses for a group, each with the seasons it is valid for (valid_from / valid_to, inclusive; null valid_to = still in use). ESPN lists no women's college-hockey groups, so there are no espn rows. Match a source's conference label here to reach group_id.
:::

### Returns {#load_ncaa_whockey_group_aliases-returns}

| col_name | type | description |
|---|---|---|
| `league` | String | League code of the table ("ncaa_whockey"); the prefix of every group_id in it. |
| `group_id` | String | SDV group id, {league}:{slug} (e.g. ncaa_whockey:hockey-east). It names a lineage: renames that keep continuity keep the id, and a new body (a new conference, or a merger the sources treat as new) gets a new one. |
| `source` | String | Source that uses this label or id (in this table: uscho, sdv); 'uscho' is USCHO's standings and 'sdv' marks SDV's own labels. |
| `source_id` | String | The source's own id for the group as a string: USCHO's conference id (e.g. '5' for women's Hockey East); null for sdv rows. |
| `name_kind` | String | Kind of label in value: 'name', 'short_name', 'abbreviation' (sdv) or 'code' (USCHO's conference code, e.g. 'he'). |
| `value` | String | The label exactly as the source writes it; match a source's conference label against it to reach group_id. |
| `valid_from` | Int32 | First season the alias is valid for, inclusive (ENDING year (2026 = the 2025-26 season)); never null in the published table. |
| `valid_to` | Int32 | Last season the alias is valid for, inclusive (ENDING year (2026 = the 2025-26 season)); null = unbounded (still in use). |

```python
load_ncaa_whockey_group_aliases()
```

## load_ncaa_whockey_team_group_seasons

Release: [ncaa_whockey_groups](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_whockey_groups) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/ncaa_whockey_groups/ncaa_whockey_team_group_seasons_{season}.parquet`

:::caution[Coverage]
One row per team per season: the SDV subdivision (always ncaa_whockey:d1) and conference group ids the team belonged to that season (conference_id null for an independent; division_id always null), the team name as USCHO listed it that season and the source (uscho: USCHO's D-I standings, on every row); ESPN lists no women's groups, so sources_agree is null on every row. team_id is a string ESPN team id (team_id_source espn on every row), mapped from USCHO's team slug by sdv-reference-data's curated/ncaa_hockey_espn_teams.csv; usually the school id, but some newer programs have one id per gender (LIU: women 2341, men 110133). season is the ENDING year (2026 = the 2025-26 season); seasons 1999-2027 (1999 and 2000, before the 2001 start of the NCAA women's championship, are the top level the builder treats as D-I), and 2021 (2020-21) holds only the 30 teams USCHO's standings list that season.
:::

### Returns {#load_ncaa_whockey_team_group_seasons-returns}

| col_name | type | description |
|---|---|---|
| `league` | String | League code of the table ("ncaa_whockey"); the prefix of every group_id in it. |
| `season` | Int32 | Season of the membership (ENDING year (2026 = the 2025-26 season)). |
| `team_id` | String | ESPN women's college-hockey team id as a string (Utf8, as published), e.g. '103' for Boston College; usually the school's ESPN id, but a few newer programs have a separate id per gender. |
| `team_id_source` | String | Id space of team_id; always 'espn' in this table. |
| `team_name` | String | Team name as USCHO listed it that season, not today's (e.g. 'MSU-Mankato' through 2003, 'Minnesota State' from 2004). |
| `subdivision_id` | String | SDV group_id of the team's subdivision that season; always 'ncaa_whockey:d1'. |
| `conference_id` | String | SDV group_id of the team's conference that season (e.g. 'ncaa_whockey:hockey-east'); null for a D-I independent. |
| `division_id` | String | SDV group_id of the team's division; always null, as college hockey has no division level. |
| `source` | String | Source the membership was taken from; always 'uscho' (USCHO's per-season D-I standings). |
| `sources_agree` | Boolean | Whether a second source agreed on the membership; always null here, because ESPN lists no women's college-hockey groups and USCHO is the only source. |
| `notes` | String | Builder notes: 'uscho=<USCHO team slug>', then '; independent' for a team with no conference. |

```python
load_ncaa_whockey_team_group_seasons(seasons=2026)
```
