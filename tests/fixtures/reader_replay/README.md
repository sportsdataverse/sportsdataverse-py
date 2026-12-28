<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [Reader replay inputs](#reader-replay-inputs)
  - [On3](#on3)
  - [NWSL](#nwsl)
  - [CBS](#cbs)
  - [Other committed captures](#other-committed-captures)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# Reader replay inputs

The registry in `tools/_feed_replay.py` pairs each file with one endpoint. The independent
`../replay_sources.json` pins the endpoint and SHA-256 of the committed input. Re-run
`tests/tools/test_reader_replay.py` and `tests/tools/test_pr_data_diff.py` after recapture.

## On3

Public GET requests to `https://api.on3.com/public/rdb/v1/` on 2026-12-28 UTC. No query
parameters. File names replace each slash in the following paths with an underscore.

| Path | Preserved data |
| --- | --- |
| `coaches/134971/profile` | Full coach profile |
| `player/89617/organizations` | Full organization response |
| `player/89617/team-targets` | All sixteen team targets |
| `player/89617/visit-center` | Five organization groups |
| `commits/organizations/1867` | First two players per status group |
| `commits/organizations/1867/latest-commits` | First two players per status group on the default page |

For both commits responses keep every group, including empty ones, in provider order.
Keep each selected player's `key`, `recruitmentKey` and `commitStatus` fields `type`,
`date`, `recruitmentYear` and `recruitmentKey`. Leave the original group counts and
pagination in place. The nested player lists are serialized by the parser, so the trimmed
rows test record identity and status dates, not full rosters. Other responses are verbatim.

## NWSL

Full responses from 2026-12-28 UTC. GET
`https://api-sdp.nwslsoccer.com/v1/nwsl/football/seasons/nwsl::Football_Season::0b6761e4701749f593690c0f338da74c/`
followed by `matchdays`, `stages` or `standings/overall`, with `locale=en-US` and the
NWSL website as referer. The league published null stages even after the postseason.
The matchdays response independently identifies four ordered stage IDs. Only the
standings response establishes table position, including equal-points teams.

## CBS

`cbs_game_50027666.json` and `cbs_scoreboard_50027666.json` are the complete `game`
and `scoreboard` objects from `tests/cfb/fixtures/cbs_cfb/cbs_cfb_401856682.json.gz`,
reformatted as JSON. The same game backs the existing NCAAF scoring plays sample.
Routes under `https://api.cbssports.com/napi/resource/` are `game/50027666`,
`game/scoring/scoreboard/50027666`, `game/scoring/plays/50027666` and
`endpoint/registry` for the four-resource registry excerpt. See
`sportsdataverse/football/cbs_common.py` and `tests/cbs/test_cbs_napi.py`.

The game includes team and venue IDs. It does **not** supply event, entrant or venue
responses. Keep those routes uncovered. The app-only 401 and unknown-game 404 warning
in `../cbs_napi/` are negative tests only.

## Other committed captures

The [SHL](../shl/README.md), [HockeyAllsvenskan](../ha/README.md) and
[Torvik](../torvik/README.md) notes give capture dates and request parameters.
The Swedish games include both played and unplayed fixtures. WBB uses the
`ncaaw` CSV for 2025, independent of men's ratings and live availability.
