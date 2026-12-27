---
title: Cricket
sidebar_label: Cricket
description: "sdv-py Cricket: endpoint references, dataset loaders and parsers for Cricket in the SportsDataverse Python package."
---
# Cricket (`sportsdataverse.cricket`)

## Data sources

| Source | APIs / hosts | Functions | Auth |
|---|---|---:|---|
| [ESPN](#espn) | `site.api.espn.com`, `site.web.api.espn.com`, `sports.core.api.espn.com` | 114 | none |
| [Cricsheet](#cricsheet) | `cricsheet.org` | 10 | none (open data under ODC-BY 1.0; credit Cricsheet) |

## ESPN {#espn}

| Reference | Functions |
|---|---:|
| [ESPN site API (v2)](reference/site) | 23 |
| [ESPN web API (v3)](reference/web) | 6 |
| [ESPN core API (v2)](reference/core) | 84 |
| [ESPN FPI API (fitt v3)](reference/fitt) | 1 |

## Cricsheet {#cricsheet}

| Reference | Functions |
|---|---:|
| [Cricsheet ball-by-ball files and registers (cricsheet.org; open data, credit Cricsheet)](reference/cricsheet) | 10 |

## See also

- [sdvplot](https://sdvplot.sportsdataverse.org/) — `team_colors("cricket", ...)` gives each national side's colors

## Examples

Worked examples — executed notebooks rendered as pages (refreshed weekly against the live APIs):

- [Quickstart](../tutorials/01_quickstart.md)
