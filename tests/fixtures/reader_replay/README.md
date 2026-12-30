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
parameters for the first six routes below. File names replace each slash in the following paths with an underscore.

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
rows test record identity and status dates, not full rosters. The other four responses are verbatim.

Additional public responses from 2026-12-28 UTC under the same base path follow.
Files named `filters_*.json` contain the complete bodies for `filters/sports` and
`filters/years` (no parameters), `filters/positions?sportKey=1`, and
`filters/{conferences,teams}?sportKey=1&year=2025`. Two team records lack
site metadata. Two position labels match despite different IDs.

Files named `org_1867_*_2025.json` use `organizations/1867/{route}?year=2025&sportKey=1`.
For `draft-class-by-year`, `draft-count-by-year` and `drafted-players`, append
`&page=1&pageSize=25`. Both aggregate responses report a single complete page.
The class table omits 2008, the only year with zero picks in the count table.
`draft-count-by-stars` spans classes and accounts for 133 rated picks among 176 picks.
The aggregate responses are verbatim. The seven 2025 players retain group and order,
pick and player keys, year, round, overall pick, round pick, sport key, college key
and consensus stars. Keep the recorded sport key 0 even though the query uses 1.

The 2025 draft ranking panel was captured on 2026-12-28 UTC from the same public base.
Append `year=2025&sportKey=1` to each route below except where indicated.

| Route | Additional query | Rows |
| --- | --- | ---: |
| `draft-organization-rank` | `page=1&pageSize=150` | 20 |
| `draft-pick-organization-rank` | `page=1` through `5`, `pageSize=150` | 94 |
| `drafts` | `round=1` through `7` | 257 |
| `drafts-by-stars` | `yearSpan=1` | 51 |
| `drafts-by-stars-summary` | none | 1 |
| `drafts/1867/players` | none | 4 groups, 7 players |
| `organizations/1867/drafts-by-stars-summary` | only `year=2025`, omit `sportKey` | 1 |

Keep each page, round or summary in a separate JSON file and retain all rows in source
order. The server caps ranking pages at 20 rows. Preserve pagination and all numeric
fields on the rankings and summaries, reducing the organization object to its key.
For each player in both the round and grouped routes, use the same projection as
`drafted-players` above plus `player.position.key` and `player.state.key`. Keep null
ratings as null. The grouped route reports sport key 0 and the round routes report 1.
Use the selection key to join picks. Overall picks 108, 154 and 192 each occur twice.

The national summary groups the 20 missing ratings with eight explicit zero grades.
The state table leaves out three three-star players from American Samoa, New South
Wales and Ontario. Eight organizations with no picks remain ranked. These differences
are checked against all seven round responses.

The 2025 recruiting and Alabama draft summaries were captured on 2026-12-28 UTC.
Use the same public base with these paths and query parameters.

| Path | Query | Rows |
| --- | --- | ---: |
| `team-ranking/football-2025/consensus-team-rankings` | No query, then `page=2` through `5` | 238 |
| `team-ranking/1-2025/bluechips-team-rankings` | No query, then `page=2` through `5` | 177 |
| `team-ranking/organizations/1867/summary` | `year=2025&sportKey=1` | 1 |
| `organizations/1867/draft-ranking-summary` | `year=2025&sportKey=1` | 1 |
| `organizations/1867/draft-class-by-state` | `year=2025&sportKey=1&page=1&pageSize=25` | 28 |

The draft class by state example omits pagination. Its response matches the paged
request above exactly. Both draft routes require year and sportKey.
The blue-chip route requires the numeric sport ID. Both feeds advertise 238 teams.
Only 177 have consensus ranks. Preserve page four with 27 rows and the empty fifth
page of the blue-chip feed. Keep the provider spelling `dispayConsensusScore`.
For each ranking page, preserve pagination, retain only `key`, `sportKey`, `year` and
`averageCommits` from `relatedModel`, reduce each organization to its key and omit
`averageNilValue`, `socialNilValues` and `deductionsDescription` where present.
Drop `headCoach`, `directorPersonnel` and `averageNilValue` from the recruiting summary.
Keep the conference key, name and abbreviation in the draft summary. Retain state
rows in full. Their 176 picks span all classes even with the year query. The
single-year draft summary counts seven picks.

All 78 public Recruit Database examples were checked on 2026-12-28 UTC. The
`on3_examples.json` ledger records the actual GET request relative to
`https://api.on3.com/public/rdb/`, including its API version, query spelling, HTTP
status and, for 200s, the number of observed records. Count the entries in a bare
array or paged `list`, and one for a populated single-object envelope. Retain no
body, headers or credentials in the ledger. An absent response is unverified.
When refreshing, issue each example as a public GET without following redirects.
Store the prepared request path and query, then run `tests/codegen/test_gen_on3.py`.
It compares the ledger against both rendered examples and wrapper calls.

The ledger contains 67 populated responses and five empty 200s. The primary
recruitment evaluation returned 204. Person connection and user prediction
examples returned 400. Person-sport profile, player-organization detail and the
bare team ranking index returned 404. The index also returned 404 with
`sportKey=1&year=2025`. Keep these outcomes separate from parser replay coverage.
The quote, video and collective example keys come from the existing public
`on3/quotes.json`, `on3/player_videos.json` and `on3/collective_groups.json` captures.

Additional replay inputs from the same public gateway on 2026-12-28 UTC:

| Path | Query | Preserved rows |
| --- | --- | --- |
| `team-ranking/football-2025/team-rankings` | No query, then `page=2` through `5` | All 238 teams with the same projection as consensus above |
| `nil-100` | `year=2025` | All 100 public player keys, ranks and group ranks |
| `nil-compliances/state` | `abr=AL`, `abr=FL`, `abr=TX` | Rule key, organization type, state object, state key and nullable flag |
| `collective-groups/221` | None | Key, name, organization key, type, slug and merge target key |

The team list shares all 238 organization keys with the consensus ranking. It is
a separate season-specific route from the bare index. The state route requires
`abr` even when a `stateKey` is supplied. The captures test field identity and
null handling only.

Public GET captures on 2026-12-29 UTC under the same v1 gateway keep all rows on the
requested pages and preserve pagination. They omit names, editorial text, links and media.

| Path | Query | Fields kept |
| --- | --- | --- |
| `person/{key}/primary-recruitment-evaluation` | None | Evaluation, recruitment and author keys, primary flag, category and dates |
| `person/{key}/recruitment-evaluations` | None | Same projection and provider order for both histories |
| `person-sport-rankings` | `sportKey=1&year=2025`, then append `&page=2` | All 100 ranking, person and recruitment IDs, position and consensus ranks |
| `players/industry-comparision-list` | None | First 50 people in the 2026 class, recruitment IDs and all six rating services |
| `quotes/26` | None | Quote and person IDs, category and dates |
| `videos/159962` | None | Video ID, category, date, nullable person and feature fields |

The two person keys are 89617 from the player profile and 15949 from the first
ranking page. The pages use consensus order. Player 158482 has distinct historical
and nested recruitment keys. The industry URL uses the provider's spelling
`comparision`. Each service retains its type, ranking key and year, overall and
position rank, rating and stars, including missing Rivals values. The video detail
does not attach the person ID in the player video list. Preserve the detail null.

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

On 2026-12-28 UTC, `game/{boxscore,lineup,outcomes}/50027666` each returned
HTTP 401. The lineup and outcomes bodies match `../cbs_napi/auth_401.json`.
The box score has a different app allowlist, saved in `../cbs_napi/boxscore_auth_401.json`.
The completed game records team IDs and the 24–23 score but carries no roster.

## Other committed captures

The hockey period-event routes use [DEL](../del_esports/README.md) game 4444
(full), [ICEHL](../icehl_esports/README.md) game 8161 and [EIHL](../eihl_esports/README.md)
game 4440 (both trimmed as documented). Order and timing assertions apply to retained
events only. All three captures have empty overtime and shootout arrays.

GET `https://api-web.nhle.com/v1/smartlinks` with no parameters on 2026-12-28 UTC
returned HTTP 200 and `[]` (saved with a trailing newline in `smartlinks_empty.json`).
A repeat GET on 2026-12-30 UTC again returned HTTP 200 and the same empty array.
Keep the positive field comparison open until a populated response is available.

The [SHL](../shl/README.md), [HockeyAllsvenskan](../ha/README.md) and
[Torvik](../torvik/README.md) notes give capture dates and request parameters.
The Swedish games include both played and unplayed fixtures. WBB uses the
`ncaaw` CSV for 2025, independent of men's ratings and live availability.
