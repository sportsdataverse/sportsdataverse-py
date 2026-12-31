---
title: Soccer (all)
sidebar_label: Soccer (all)
description: "sdv-py Soccer (all): endpoint references, dataset loaders and parsers for Soccer (all) in the SportsDataverse Python package."
---
# Soccer (all) (`sportsdataverse.soccer`)

## Data sources

| Source | APIs / hosts | Functions | Auth |
|---|---|---:|---|
| [ESPN](#espn) | `site.api.espn.com`, `site.web.api.espn.com`, `sports.core.api.espn.com` | 114 | none |
| [sportsdataverse-data releases](#sportsdataverse-data-releases) | `github.com` | 8 | none |
| [American Soccer Analysis](#american-soccer-analysis) | `app.americansocceranalysis.com` | 16 | none |
| [FotMob](#fotmob) | `www.fotmob.com` | 14 | none (unofficial) |
| [UEFA](#uefa) | `comp.uefa.com`, `match.uefa.com`, `matchstats.uefa.com` +1 more | 7 | none |
| [FIFA](#fifa) | `api.fifa.com` | 9 | none |
| [Football-Data.co.uk](#football-data-co-uk) | `www.football-data.co.uk` | 3 | none (CSV archive) |
| [OpenLigaDB](#openligadb) | `api.openligadb.de` | 11 | none |
| [kloppy open event data](#kloppy-open-event-data) | `kloppy.pysport.org` | 12 | none (optional `soccer` extra) |
| [Wyscout open event data](#wyscout-open-event-data) | `doi.org` | 2 | none (files you download, CC BY 4.0, credit Pappalardo and others, 2019) |
| [reep football id register](#reep-football-id-register) | `github.com` | 1 | none (bundled table, CC0 1.0) |
| [Transfermarkt dataset (CC0)](#transfermarkt-dataset-cc0) | `github.com` | 7 | none (public CSV files, CC0 1.0) |
| [International soccer results (CC0)](#international-soccer-results-cc0) | `github.com` | 4 | none (public CSV files, CC0 1.0) |
| [Football Charts open dataset (CC BY 4.0)](#football-charts-open-dataset-cc-by-4-0) | `football-charts.com` | 1 | none (one public CSV on Zenodo, CC BY 4.0, credit required) |
| [Additional functions](reference/additional) | hand-written wrappers & helpers | 32 | — |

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
| [sportsdataverse-data releases](reference/loaders) | 8 |

## American Soccer Analysis {#american-soccer-analysis}

| Reference | Functions |
|---|---:|
| [American Soccer Analysis (app.americansocceranalysis.com)](reference/asa) | 16 |

## FotMob {#fotmob}

| Reference | Functions |
|---|---:|
| [FotMob data API (fotmob.com, unofficial)](reference/fotmob) | 14 |

## UEFA {#uefa}

| Reference | Functions |
|---|---:|
| [UEFA front-end APIs (comp/match/standings/matchstats.uefa.com)](reference/uefa) | 7 |

## FIFA {#fifa}

| Reference | Functions |
|---|---:|
| [FIFA public API v3 (api.fifa.com)](reference/fifa) | 9 |

## Football-Data.co.uk {#football-data-co-uk}

| Reference | Functions |
|---|---:|
| [Football-Data.co.uk CSV archive (football-data.co.uk)](reference/football_data) | 3 |

## OpenLigaDB {#openligadb}

| Reference | Functions |
|---|---:|
| [OpenLigaDB (api.openligadb.de, community German football)](reference/openligadb) | 11 |

## kloppy open event data {#kloppy-open-event-data}

| Reference | Functions |
|---|---:|
| [Hand-written wrappers](reference/additional/kloppy-open-event-data) | 12 |

## Wyscout open event data {#wyscout-open-event-data}

| Reference | Functions |
|---|---:|
| [Hand-written wrappers](reference/additional/wyscout-open-event-data) | 2 |

## reep football id register {#reep-football-id-register}

| Reference | Functions |
|---|---:|
| [Hand-written wrappers](reference/additional/reep-football-id-register) | 1 |

## Transfermarkt dataset (CC0) {#transfermarkt-dataset-cc0}

| Reference | Functions |
|---|---:|
| [Hand-written wrappers](reference/additional/transfermarkt-dataset-cc0) | 7 |

## International soccer results (CC0) {#international-soccer-results-cc0}

| Reference | Functions |
|---|---:|
| [Hand-written wrappers](reference/additional/international-soccer-results-cc0) | 4 |

## Football Charts open dataset (CC BY 4.0) {#football-charts-open-dataset-cc-by-4-0}

| Reference | Functions |
|---|---:|
| [Hand-written wrappers](reference/additional/football-charts-open-dataset-cc-by-4-0) | 1 |
## Tools and helpers

### Analytics {#analytics}

- [`SoccerVAEP`](reference/additional/analytics#SoccerVAEP)
- [`soccer_atomic_spadl`](reference/additional/analytics#soccer_atomic_spadl)
- [`soccer_game_story`](reference/additional/analytics#soccer_game_story)
- [`soccer_player_rating`](reference/additional/analytics#soccer_player_rating)
- [`soccer_team_xg`](reference/additional/analytics#soccer_team_xg)


## See also

- [kloppy](https://kloppy.pysport.org) — reads ~15 event and tracking providers behind the `soccer` extra's open-data loader
- [socceraction](https://github.com/ML-KULeuven/socceraction) — the SPADL and xT reference implementation these ports follow
- [sdvplot](https://sdvplot.sportsdataverse.org/) — `pitch_coords()` puts any provider's events on the 105 x 68 pitch
- [sdvplotR](https://sdvplotR.sportsdataverse.org/) — the R twin (`sdv_pitch_coords()`)
- [itscalledsoccer](https://github.com/American-Soccer-Analysis/itscalledsoccer) — American Soccer Analysis's own client for the API behind `asa_*`
- [soccerdata](https://github.com/probberechts/soccerdata) — FBref, Understat, WhoScored and Sofascore scrapers that sdv-py does not wrap
- [mplsoccer](https://mplsoccer.readthedocs.io) — matplotlib pitches and StatsBomb helpers that sdvplot's pitch frame interoperates with
- [Football Charts](https://www.football-charts.com/developers) — REST API and CC BY 4.0 match dataset with calibrated 1X2 probabilities and Monte Carlo season projections that sdv-py does not wrap

## Examples

Worked examples — executed notebooks rendered as pages (refreshed weekly against the live APIs):

- [Quickstart](../tutorials/01_quickstart.md)
