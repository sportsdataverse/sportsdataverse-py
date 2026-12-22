---
title: Racing (F1, IndyCar, NASCAR)
sidebar_label: Racing (F1, IndyCar, NASCAR)
description: "sdv-py Racing (F1, IndyCar, NASCAR): endpoint references, dataset loaders and parsers for Racing (F1, IndyCar, NASCAR) in the SportsDataverse Python package."
---
# Racing (F1, IndyCar, NASCAR) (`sportsdataverse.racing`)

## Data sources

| Source | APIs / hosts | Functions | Auth |
|---|---|---:|---|
| [ESPN](#espn) | `site.api.espn.com`, `sports.core.api.espn.com` | 35 | none |
| [NASCAR results files](#nascar-results-files) | `cf.nascar.com` | 17 | none (undocumented files behind nascar.com) |
| [IndyCar results](#indycar-results) | `www.indycar.com` | 6 | none (undocumented routes behind indycar.com) |
| [MotoGP results API](#motogp-results-api) | `api.motogp.pulselive.com` | 9 | none (undocumented API behind motogp.com) |

## ESPN {#espn}

| Reference | Functions |
|---|---:|
| [ESPN site API (v2)](reference/site) | 4 |
| [ESPN core API (v2)](reference/core) | 31 |

## NASCAR results files {#nascar-results-files}

| Reference | Functions |
|---|---:|
| [NASCAR results files (cf.nascar.com; runtime only, no key)](reference/nascar) | 17 |

## IndyCar results {#indycar-results}

| Reference | Functions |
|---|---:|
| [IndyCar results (www.indycar.com/api/results; runtime only, no key)](reference/indycar) | 6 |

## MotoGP results API {#motogp-results-api}

| Reference | Functions |
|---|---:|
| [MotoGP results API (api.motogp.pulselive.com; runtime only, no key)](reference/motogp) | 9 |

## Examples

Worked examples — executed notebooks rendered as pages (refreshed weekly against the live APIs):

- [Quickstart](../tutorials/01_quickstart.md)
