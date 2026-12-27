<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [genius fixtures](#genius-fixtures)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# genius fixtures

Genius Sports / FIBA LiveStats (`fibalivestats.dcd.shared.geniussports.com`, `hosted.dcd.shared.geniussports.com`,
`widget.wh.geniussports.com`), fetched 2026-10-12 through the proxy pool (the droplet IP is refused by CloudFront).
The tests read only these files, never the maintainers' private reference checkout.

| Path | What | Source |
|---|---|---|
| `full/data_2902690.json.gz` | FULL, untruncated `data.json` of ESAKE match 2902690 (Peristeri - Iraklis, overtime). Gzipped because the raw body is 516 KB (33 KB gzipped); every numeric dtype of the five game frames comes from it | `GET /data/2902690/data.json` |
| `full/data_12248.json` | FULL `data.json` of WBBL match 12248, the 2014-15 era (string scores, no `actionNumber`, no `clock`) | `GET /data/12248/data.json` |
| `captures/*.json` | the maintainers' 3-row captures (2026-10-12) used as per-route fixtures: recent-games window, `/u/` record, chooser records, a schedule record, the embed record, the widget record, and BSN 2080988 (integer `s1`/`s2`) | the maintainers' captures |
| `html/u_ESAKE_2902690.html` | the real `/u/ESAKE/2902690/` shell | `GET /u/ESAKE/2902690/` |
| `html/hosted_ESAKE_schedule.html` | the real hosted competition chooser of ESAKE (47 competitions) | `GET /ESAKE/en/schedule` |
| `html/hosted_ESAKE_28567_schedule.html` | a real hosted competition page that lists no matches (the "nothing here" case) | `GET /ESAKE/en/competition/28567/schedule?roundNumber=-1` |
| `html/hosted_ESAKE_34541_first3.html` | the first 3 real `match-wrap` blocks of ESAKE competition 34541 (the full page is 944 KB), wrapped in a minimal page | `GET /ESAKE/en/competition/34541/schedule?roundNumber=-1` |
| `html/hosted_FFBB_21849_first3.html` | the first 3 real `match-wrap` blocks of FFBB competition 21849 (LFB 2018-19), fetched 2026-10-18, wrapped in a minimal page: block 1 is an unfilled play-off slot (`To be determined`, match 1145701) with no team or match link | `GET /FFBB/en/competition/21849/schedule?roundNumber=-1` |
| `html/embednf_HKS_49946_first3.json` | the first 3 real match blocks of the HKS embed envelope (the full body is 2.5 MB) | `GET /embednf/HKS/en/competition/49946/schedule?roundNumber=-1` |
| `html/embednf_LKL_28293_first3.json` | the first 3 real match blocks of the LKL embed envelope (the full body is 730 KB), fetched 2026-12-26, between the page's own opening tag and its hidden `competitionId` field: the blocks link no team, match or competition | `GET /embednf/LKL/en/competition/28293/schedule?roundNumber=-1` |
| `html/u_IBL_253240_head.html` | the head and the `datapath` input of a real 2015-16 shell (fetched 2026-12-27): no `matchId` / `compId` inputs, no `#competitionName` | `GET /u/IBL/253240/` |
| `captures/choosers_MPBL_IBL_SBF_KKI.json` | the complete competition lists of four orgs, as the page parser reads them (2026-12-27) | `GET /{ORG}/en/schedule` |
| `captures/u_SBBF_1711704.json` | the `/u/` record of a Swedish game of 2020-21, when the LiveStats ORG was `SBBF` (2026-12-27) | `GET /u/SBBF/1711704/` |
| `html/widget_ESAKE.js` | the real ESAKE results-widget script | `GET /widget/?RFJIN037I07QV520B7WEXKV1GYNA31` |
| `spec_routes.json` | the spec's 7 routes (written by `tools/codegen/gen_genius.py`) | `genius-livestats.openapi.yaml` |

`GENIUS_PROXY` (an http(s) proxy URL) is only needed to re-capture; the tests need no network.
