---
title: Golf
sidebar_label: Golf
description: "sdv-py Golf: endpoint references, dataset loaders and parsers for Golf in the SportsDataverse Python package."
---
# Golf (`sportsdataverse.golf`)

## Data sources

| Source | APIs / hosts | Functions | Auth |
|---|---|---:|---|
| [ESPN](#espn) | `site.api.espn.com`, `site.web.api.espn.com`, `sports.core.api.espn.com` | 46 | none |
| [PGA TOUR GraphQL API](#pga-tour-graphql-api) | `orchestrator.pgatour.com` | 26 | public frontend key (read from pgatour.com on first use; $PGA_API_KEY to supply one) |
| [LPGA and Epson Tour site data](#lpga-and-epson-tour-site-data) | `www.lpga.com` | 12 | none (undocumented routes behind lpga.com and epsontour.com) |
| [DP World Tour page data](#dp-world-tour-page-data) | `www.europeantour.com` | 4 | none (the data its own pages carry) |
| [World Amateur Golf Ranking](#world-amateur-golf-ranking) | `worldgolfranking2021api.wagr.com`, `www.wagr.com` | 11 | none (undocumented API and event pages behind wagr.com; credit The R&A and the USGA) |
| [Ladies European Tour](#ladies-european-tour) | `api.euro.ocs-software.com` | 13 | none (undocumented data files behind ladieseuropeantour.com) |

## ESPN {#espn}

| Reference | Functions |
|---|---:|
| [ESPN site API (v2)](reference/site) | 9 |
| [ESPN web API (v3)](reference/web) | 2 |
| [ESPN core API (v2)](reference/core) | 35 |

## PGA TOUR GraphQL API {#pga-tour-graphql-api}

| Reference | Functions |
|---|---:|
| [PGA TOUR GraphQL API (orchestrator.pgatour.com; runtime only, public frontend key or $PGA_API_KEY)](reference/pgatour) | 26 |

## LPGA and Epson Tour site data {#lpga-and-epson-tour-site-data}

| Reference | Functions |
|---|---:|
| [LPGA and Epson Tour site data (lpga.com, epsontour.com; runtime only, no key)](reference/lpga) | 12 |

## DP World Tour page data {#dp-world-tour-page-data}

| Reference | Functions |
|---|---:|
| [DP World Tour page data (europeantour.com; runtime only, no key)](reference/dpworld) | 4 |

## World Amateur Golf Ranking {#world-amateur-golf-ranking}

| Reference | Functions |
|---|---:|
| [World Amateur Golf Ranking (wagr.com; runtime only, no key)](reference/wagr) | 11 |

## Ladies European Tour {#ladies-european-tour}

| Reference | Functions |
|---|---:|
| [Ladies European Tour data files (ladieseuropeantour.com; runtime only, no key)](reference/let) | 13 |

## Examples

Worked examples — executed notebooks rendered as pages (refreshed weekly against the live APIs):

- [Quickstart](../tutorials/01_quickstart.md)
