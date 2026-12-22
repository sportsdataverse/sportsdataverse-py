---
title: Australian football
sidebar_label: Australian football
description: "sdv-py Australian football: endpoint references, dataset loaders and parsers for Australian football in the SportsDataverse Python package."
---
# Australian football (`sportsdataverse.australian_football`)

## Data sources

| Source | APIs / hosts | Functions | Auth |
|---|---|---:|---|
| [ESPN](#espn) | `site.api.espn.com`, `sports.core.api.espn.com` | 36 | none |
| [AFL API v2](#afl-api-v2) | `aflapi.afl.com.au` | 8 | none (undocumented API behind afl.com.au) |
| [Squiggle API](#squiggle-api) | `api.squiggle.com.au` | 7 | none (identify yourself in the User-Agent when you call often) |

## ESPN {#espn}

| Reference | Functions |
|---|---:|
| [ESPN site API (v2)](reference/site) | 7 |
| [ESPN core API (v2)](reference/core) | 29 |

## AFL API v2 {#afl-api-v2}

| Reference | Functions |
|---|---:|
| [AFL API v2 (aflapi.afl.com.au; runtime only, no key)](reference/afl) | 8 |

## Squiggle API {#squiggle-api}

| Reference | Functions |
|---|---:|
| [Squiggle API (api.squiggle.com.au; tips, ladders and models)](reference/squiggle) | 7 |

## Examples

Worked examples — executed notebooks rendered as pages (refreshed weekly against the live APIs):

- [Quickstart](../tutorials/01_quickstart.md)
