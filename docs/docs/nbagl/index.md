---
title: NBA G League
sidebar_label: NBA G League
description: "sdv-py NBA G League: endpoint references, dataset loaders and parsers for NBA G League in the SportsDataverse Python package."
---
# NBA G League (`sportsdataverse.nbagl`)

## Data sources

| Source | APIs / hosts | Functions | Auth |
|---|---|---:|---|
| [ESPN](#espn) | `site.api.espn.com`, `site.web.api.espn.com`, `sports.core.api.espn.com` | 114 | none |
| [sportsdataverse-data releases](#sportsdataverse-data-releases) | `github.com` | 6 | none |
| [G League Stats API](#g-league-stats-api) | `stats.nba.com` | 94 | none (curl_cffi chrome TLS impersonation) |

## ESPN {#espn}

| Reference | Functions |
|---|---:|
| [ESPN site API (v2)](reference/site) | 23 |
| [ESPN web API (v3)](reference/web) | 6 |
| [ESPN core API (v2)](reference/core) | 84 |
| [ESPN FPI API (fitt v3)](reference/fitt) | 1 |

## sportsdataverse-data releases {#sportsdataverse-data-releases}

| Reference | Functions |
|---|---:|
| [sportsdataverse-data releases](reference/loaders) | 6 |

## G League Stats API {#g-league-stats-api}

| Reference | Functions |
|---|---:|
| [G League Stats API (stats.nba.com, LeagueID=20)](reference/nbagl_stats) | 94 |

## See also

- [sdvplot](https://sdvplot.sportsdataverse.org/) — `surface("nbagl")` draws the G League court in a team's colors
- [sportypy](https://sportypy.sportsdataverse.org/) — the G League court sdvplot draws with

## Examples

Worked examples — executed notebooks rendered as pages (refreshed weekly against the live APIs):

- [Quickstart](../tutorials/01_quickstart.md)
