---
title: Formula 1
sidebar_label: Formula 1
description: "sdv-py Formula 1: endpoint references, dataset loaders and parsers for Formula 1 in the SportsDataverse Python package."
---
# Formula 1 (`sportsdataverse.f1`)

## Data sources

| Source | APIs / hosts | Functions | Auth |
|---|---|---:|---|
| [Jolpica F1 API (Ergast-compatible)](#jolpica-f1-api-ergast-compatible) | `api.jolpi.ca` | 17 | none (CC BY-NC-SA 4.0; 4 req/s burst, 500 req/hour) |
| [OpenF1 API](#openf1-api) | `api.openf1.org` | 18 | none for sessions that are over (CC BY-NC-SA 4.0: credit, no commercial use) |
| [Additional functions](reference/additional) | hand-written wrappers & helpers | 2 | — |

## Jolpica F1 API (Ergast-compatible) {#jolpica-f1-api-ergast-compatible}

| Reference | Functions |
|---|---:|
| [Jolpica F1 API (api.jolpi.ca, Ergast-compatible; CC BY-NC-SA 4.0, 500 requests/hour)](reference/f1) | 15 |
| [Hand-written wrappers](reference/additional) | 2 |

## OpenF1 API {#openf1-api}

| Reference | Functions |
|---|---:|
| [OpenF1 API (api.openf1.org; since 2023, CC BY-NC-SA 4.0, no key for sessions that are over)](reference/openf1) | 18 |

## See also

- [f1dataR](https://scottyd22.github.io/f1dataR/) — the R twin over the same Jolpica (Ergast-compatible) API; wrapper and column names follow it
- [FastF1](https://docs.fastf1.dev/) — session timing, telemetry and tire data that sdv-py does not wrap
- [Jolpica F1 API](https://github.com/jolpica/jolpica-f1) — the API itself (docs, CC BY-NC-SA 4.0 terms, 500 requests/hour limit)

## Examples

Worked examples — executed notebooks rendered as pages (refreshed weekly against the live APIs):

- [Quickstart](../tutorials/01_quickstart.md)
