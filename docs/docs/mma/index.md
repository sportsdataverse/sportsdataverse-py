---
title: MMA
sidebar_label: MMA
description: "sdv-py MMA: endpoint references, dataset loaders and parsers for MMA in the SportsDataverse Python package."
---
# MMA (`sportsdataverse.mma`)

## Data sources

| Source | APIs / hosts | Functions | Auth |
|---|---|---:|---|
| [ESPN](#espn) | `site.api.espn.com`, `site.web.api.espn.com`, `sports.core.api.espn.com` | 30 | none |
| [UFC event statistics files](#ufc-event-statistics-files) | `d29dxerjsp82wz.cloudfront.net` | 4 | none (undocumented files behind ufc.com) |

## ESPN {#espn}

| Reference | Functions |
|---|---:|
| [ESPN site API (v2)](reference/site) | 2 |
| [ESPN web API (v3)](reference/web) | 1 |
| [ESPN core API (v2)](reference/core) | 27 |

## UFC event statistics files {#ufc-event-statistics-files}

| Reference | Functions |
|---|---:|
| [UFC event statistics files (the ones ufc.com polls; runtime only, no key)](reference/ufc) | 4 |

## Examples

Worked examples — executed notebooks rendered as pages (refreshed weekly against the live APIs):

- [Quickstart](../tutorials/01_quickstart.md)
