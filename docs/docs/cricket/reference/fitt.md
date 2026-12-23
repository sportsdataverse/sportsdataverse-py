---
title: Cricket — ESPN FPI API (fitt v3)
sidebar_label: ESPN FPI API (fitt v3)
description: "Cricket — ESPN FPI API (fitt v3) — endpoint reference in sdv-py, the SportsDataverse Python package."
sidebar_position: 23
toc_max_heading_level: 2
---
# Cricket — ESPN FPI API (fitt v3)

`sportsdataverse.cricket` — 1 endpoint.

## espn_cricket_fpi

FPI.

**Endpoint URL:** `GET https://site.web.api.espn.com/apis/fitt/v3/sports/cricket/8048/powerindex`

**Valid URL:** [https://site.web.api.espn.com/apis/fitt/v3/sports/cricket/8048/powerindex?season=2024](https://site.web.api.espn.com/apis/fitt/v3/sports/cricket/8048/powerindex?season=2024)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `league` | `league` |  | `Y` |  | ESPN league slug, e.g. `8048` (required; no default). ESPN names cricket leagues by number (`'8048'`, the IPL, is the one this family's Site v2 routes are verified on). No ESPN route lists them all; https://site.api.espn.com/apis/site/v2/sports/cricket/scorepanel lists those in play, each with its numeric `slug` (when that is empty, its `id`, which works the same). |
| `season` | `season` |  |  | `Y` | Season (4-digit year) whose FPI table to return; defaults to the current season. |
| `limit` | `limit` |  |  | `Y` | Page size. The response is a single page for every league observed, so the default suffices. |
| `page` | `page` |  |  | `Y` | Page number, for the paginated envelope. |

### Returns {#espn_cricket_fpi-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `team_id` | Int64 | ESPN team identifier, stored as an integer (e.g., 2). |
| `team_uid` | String | ESPN universal identifier for the team, composed of sport, league and team segments (e.g., "s:40~l:46~t:2"). |
| `team_abbreviation` | String | Short uppercase team code (e.g., "BOS"). |
| `team_display_name` | String | Full team name including location (e.g., "Boston Celtics"). |
| `team_short_display_name` | String | Shortened team name, usually the nickname alone (e.g., "Celtics"). |
| `team_nickname` | String | Team nickname without the location (e.g., "Celtics"). |
| `bpi` | Float64 | ESPN Basketball Power Index, the team's overall strength rating on a net points scale. Higher is better (e.g., 7.431). |
| `bpirank` | Float64 | Team's rank among all teams by BPI, where 1 is the strongest. |
| `bpioffense` | Float64 | Offensive component of the team's BPI, on a points scale. Higher means a stronger offense. |
| `bpidefense` | Float64 | Defensive component of the team's BPI, on a points scale. Higher means a stronger defense. |
| `playoffbpi` | Float64 | Team's BPI rating as used for playoff projections, on a net points scale. |
| `offtalent` | String |  |
| `deftalent` | String |  |
| `numwins` | Float64 | Number of wins the team has recorded so far in the season. |
| `numlosses` | Float64 | Number of losses the team has recorded so far in the season. |
| `projectedw` | Float64 | Projected final regular-season win total for the team. |
| `projectedl` | Float64 | Projected final regular-season loss total for the team. |
| `probwindiv` | Float64 | Probability that the team wins its division, as a percentage. |
| `probmakeplayoffs` | Float64 | Probability that the team makes the playoffs, as a percentage. |
| `top6seed` | Float64 | Probability that the team finishes as a top 6 seed in its conference, as a percentage from 0 to 100. |
| `playinchance` | Float64 | Probability that the team plays in the play-in tournament, as a percentage from 0 to 100. |
| `playoffseed` | Float64 | Team's seed position in its conference for the playoffs, where 1 is the top seed; values run past the playoff cutoff. |
| `projdraftslot` | Float64 | Projected position of the team in the upcoming draft order. |
| `probno1draftpick` | Float64 | Probability that the team gets the number 1 overall draft pick, as a percentage. |
| `playoffbpi_playoffs` | Float64 | Team's BPI rating as used for playoff projections, on a net points scale, equal to the sum of `playoffoff` and `playoffdef`. |
| `playoffoff` | Float64 | Offensive component of the team's playoff BPI, on a points scale where higher means a stronger offense. |
| `playoffdef` | Float64 | Defensive component of the team's playoff BPI, on a points scale where higher means a stronger defense. |
| `probmakeplayoffs_playoffs` | Float64 | Probability that the team makes the playoffs, as a percentage from 0 to 100. |
| `probmakeconfsemi` | Float64 | Probability that the team reaches the conference semifinals, as a percentage. |
| `probmakeconfchamp` | Float64 | Probability that the team reaches the conference finals, as a percentage. |
| `probmaketitlegame` | Float64 | Probability that the team reaches the title game or final series, as a percentage. |
| `probwintitle` | Float64 | Probability that the team wins the league championship, as a percentage. |
| `season.displayName` | String | Display label of the season (e.g., "2023-24"). |
| `season.endDate` | String | ISO 8601 timestamp for the end of the season (e.g., "2024-06-21T06:59:00.000+00:00"). |
| `season.startDate` | String | ISO 8601 timestamp for the start of the season (e.g., "2023-10-05T07:00:00.000+00:00"). |
| `season.type.endDate` | String | ISO 8601 timestamp for the end of the season type (e.g., regular season). |
| `season.type.id` | String | ESPN identifier for the season type, as text (e.g., "2" for Regular Season). |
| `season.type.name` | String | Name of the season type (e.g., "Regular Season"). |
| `season.type.startDate` | String | ISO 8601 timestamp for the start of the season type. |
| `season.type.type` | Int64 | Numeric code for the season type (e.g., 2 for regular season). |
| `season.year` | Int64 | Year ESPN uses to label the season. For a season that crosses calendar years, basketball and hockey leagues use the year it ends (2024 for 2023-24); American football and soccer use the year it starts. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#espn_cricket_fpi-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |

### Example {#espn_cricket_fpi-example}

```python
espn_cricket_fpi(league='8048', season=2024)
```
