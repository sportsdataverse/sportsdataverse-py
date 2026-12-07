---
title: "Men's college basketball — additional Python functions — stats.ncaa.org: select_matching–validate_lineup"
sidebar_label: "stats.ncaa.org: select_matching–validate_lineup"
sidebar_position: 8
description: "Men's college basketball — additional Python functions — stats.ncaa.org: select_matching–validate_lineup — function reference in sdv-py, the SportsDataverse Python package."
---
# Men's college basketball — additional Python functions — stats.ncaa.org: select_matching–validate_lineup

### select_matching {#select_matching}

`select_matching(root: 'Tag', selector: 'str', regex: 'str') -> 'list[Tag]'`

JSoup `root.select(sel + ":matches(regex)")`: candidates whose full

text (own + every descendant's) matches `regex`.

Soupsieve has no `:matches()` pseudo-class equivalent, so this runs the
plain structural `selector` first, then filters by `re.search`
over each candidate's `jsoup_text` (own text plus descendants',
matching JSoup's `:matches()` semantics -- as opposed to
`select_matching_own`'s own-text-only `:matchesOwn()`).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `root` | `Tag` |  | The element to search within. |
| `selector` | `str` |  | A plain (soupsieve-legal) CSS selector. |
| `regex` | `str` |  | The pattern each candidate's collapsed text must `re.search`-match. |

**Returns**

Every `selector` match whose `jsoup_text` contains a `regex` match, in document order.

**Example**

```python
from sportsdataverse.mbb.mbb_ncaa_html import parse_html, select_matching
soup = parse_html("<div><p>Home Team</p><p>Away Team</p></div>")
select_matching(soup, "p", r"^Home")  # [<p>Home Team</p>]
```

### select_matching_own {#select_matching_own}

`select_matching_own(root: 'Tag', selector: 'str', regex: 'str') -> 'list[Tag]'`

JSoup `root.select(sel + ":matchesOwn(regex)")`: candidates whose

OWN text only (excluding descendant elements' text) matches `regex`.

JSoup's `Element.ownText()` walks only the element's direct
`TextNode` children, not text nested inside child elements -- the
same distinction bs4 draws between a tag's direct
`bs4.NavigableString` children and its full `.get_text()`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `root` | `Tag` |  | The element to search within. |
| `selector` | `str` |  | A plain (soupsieve-legal) CSS selector. |
| `regex` | `str` |  | The pattern each candidate's own (whitespace-collapsed) text must `re.search`-match. |

**Returns**

Every `selector` match whose own text contains a `regex` match, in document order.

**Example**

```python
from sportsdataverse.mbb.mbb_ncaa_html import parse_html, select_matching_own
soup = parse_html('<div class="card-header">Coach <b>Info</b></div>')
select_matching_own(soup, "div.card-header", r"^Coach")
# [<div class="card-header">Coach <b>Info</b></div>]
```

### shot_js_to_html {#shot_js_to_html}

`shot_js_to_html(js: 'str') -> 'list[Tag]'`

Converts client-side `addShot(...)` JS calls into parseable

`circle.shot` HTML, for pages where the shot map is built on the fly
rather than baked into the initial HTML (`ShotEventParser
.shot_js_to_html`). See the module docstring's "Scala
idiom decision" note -- the Scala's `builders`/`browser` parameters
are dropped here since the Scala body never actually uses them.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `js` | `str` |  | The concatenated `<script>` text containing one or more `addShot(x, y, ..., 'title', ...)` calls, one per line. |

**Returns**

The `circle.shot` elements reconstructed from every matching line (non-matching lines, e.g. the `addShot` function definition line itself, are silently skipped).

**Example**

```python
from sportsdataverse.mbb.mbb_ncaa_shot_parser import shot_js_to_html
js = "addShot(27.0, 77.0, 392, false, 1, 'title text', 'class', false);"
circles = shot_js_to_html(js)
```

### shot_value {#shot_value}

`shot_value(event_str: 'str') -> 'int'`

Classify a play-by-play event string as a 3, a 2, or an assist

(`ShotEnrichmentUtils.shot_value`).

Ported as an ordered first-match cascade, exactly mirroring the Scala
`match` arm order (assist is tested first, so an assist string never
falls through to a shot classifier).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `event_str` | `str` |  | The raw play-by-play event string. |

**Returns**

`0` for an assist, `3` for any 3-pointer (made or missed), `2` for any 2-pointer (made or missed), or `-1` for anything else (rebounds, turnovers, unparseable, ...).

**Example**

```python
from sportsdataverse.mbb.mbb_ncaa_pbp_glue import shot_value
shot_value("18:28:00,0-0,Eric Ayala, 3pt jumpshot made")   # 3
shot_value("18:28:00,0-0,Kyle Guy, assist")                # 0
shot_value("04:28:0,52-59,Team, rebound deadballdeadball")  # -1
```

### sides_from_box {#sides_from_box}

`sides_from_box(box_lineup: "'LineupEvent'") -> "'tuple[Optional[str], Optional[str]]'"`

`(home_team, away_team)` implied by an already-resolved box lineup.

Lets the play-by-play and shot parsers reuse the pairing `get_box_lineup`
established, so a page that names only ONE team (a non-D-I opponent has no
header on the box page) does not fail again further down the chain.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `box_lineup` | `LineupEvent` |  | A box lineup already resolved by `~sportsdataverse.mbb.mbb_ncaa_boxscore_parser.get_box_lineup`. |

**Returns**

`(home_team, away_team)`, or `(None, None)` for a NEUTRAL-site game: there `location_type` comes from the date rather than title order, so it carries no ordering information and guessing would pick the wrong roster table.

**Example**

```python
from sportsdataverse.mbb.mbb_ncaa_boxscore_parser import get_box_lineup
from sportsdataverse.mbb.mbb_ncaa_models import TeamId
from sportsdataverse.mbb.mbb_ncaa_stints import sides_from_box

box = get_box_lineup("individual_stats.html", stats_html, TeamId("Kansas"), format_version=1)
home, away = sides_from_box(box)

# Feeding the hints back into a later parse

from sportsdataverse.mbb.mbb_ncaa_stints import parse_team_name
parse_team_name(["Kansas"], TeamId("Kansas"), box.team.year, home, away)
```

### solve_rapm_league {#solve_rapm_league}

`solve_rapm_league(stints: 'pl.DataFrame', *, ridge_lambda: 'float' = 1000.0, prior_mean: "'pl.DataFrame | None'" = None, compute_se: 'bool' = True, return_as_pandas: 'bool' = False) -> "'tuple[pl.DataFrame | pd.DataFrame, dict[str, float]]'"`

Weighted sparse joint O/D ridge over matchup stints.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `stints` | `DataFrame` |  | Output of `aggregate_stints`. Two OPTIONAL columns are honoured when present, both no-ops when absent: `fit_weight` (Float64) multiplies the row's possession weight — the decay weight of a stacked multi-season design, where older seasons enter the same fit at `decay ** (t - s)`; and `y_offset` (Float64) is subtracted from the row's per-100 rate before centering, which is how a pooled design removes the season-to-season scoring-level drift that would otherwise credit a player for the era he played in. `off_poss` / `def_poss` always report real possessions, never weighted ones. |
| `ridge_lambda` | `float` | `1000.0` | L2 penalty on the possession-weighted normal equations. Because rows are weighted by possessions, the same `lambda` is exactly equivalent to a per-possession ridge with that penalty. |
| `prior_mean` | `DataFrame \| None` | `None` | Optional frame with `player_id` (Utf8), `orapm_prior` and `drapm_prior`: the ridge then shrinks each player toward THAT point instead of zero (`beta ~ N(b0, sigma^2 / lambda)`), which is the box-score-plus-minus-prior form of RAPM. Solved by re-centering — `delta = beta - b0` against the offset target `y - X b0` — so `lambda` keeps its meaning and the posterior covariance `sigma^2 (X'WX + lambda I)^-1` (hence every `*_se` column) is unchanged. Players absent from the frame keep a zero prior; a frame that overlaps NO rated player raises rather than silently degrading to the flat ridge. |
| `compute_se` | `bool` | `True` | Also return the posterior standard errors (module docstring, "Uncertainty"). Costs one dense Cholesky inverse of the `(2P+1)`-square penalised Gram matrix. One such matrix is ~0.8 GB for a D-I season (P ~ 5,000, dim ~ 10,001); the symmetrise step holds two of them at once, so the peak is ~1.6 GB and a few seconds. Switch off for pooled designs past ~20k columns. |
| `return_as_pandas` | `bool` | `False` | Return the players frame as pandas. |

**Returns**

`(players, info)`. `players` has one row per rated player: `player_id`, `orapm`, `drapm` (positive = good defense), `rapm_net = orapm + drapm` (all per 100 possessions), `off_poss`, `def_poss`, the posterior standard errors `orapm_se`, `drapm_se`, `rapm_net_se` and the sampling (sandwich) standard errors `*_se_sampling` (both net SEs include the O/D covariance; all six are null when `compute_se=False`; see the module docstring for which to publish). `info` carries `intercept` (possession-weighted league mean pts/100), `hca` (half the home-minus-away offensive gap), `ridge_lambda`, `n_stints`, `n_poss`, `prior_mean_mad` (mean |b0| over the player block — 0.0 without a prior, so a prior that silently failed to attach is visible in the output rather than only in the intent), the lsqr diagnostics and, with SEs, `sigma2` (weighted residual variance on the per-100 scale = `1e4 x` the per-possession points variance, ~1.3e4 in D-I), `df_eff` (trace of the ridge hat matrix), `hca_se` and `solve_max_abs_dev` (max |lsqr - exact| coefficient deviation -- the exact solve comes free with the factorisation and doubles as the solver-tolerance check).

**Raises**

| Exception | Description |
|---|---|
| `RuntimeError` | Lsqr stopped without converging, or the penalised Gram matrix is not positive definite (`ridge_lambda` must be > 0 for the SEs). |

**Example**

```python
from sportsdataverse.mbb.mbb_ncaa_rapm_league import (
    aggregate_stints, solve_rapm_league,
)

players, info = solve_rapm_league(aggregate_stints(resolved))
players.sort("rapm_net", descending=True).head()

# A 95% interval per player

players.with_columns(
    (pl.col("rapm_net") - 2 * pl.col("rapm_net_se")).alias("lo95"),
    (pl.col("rapm_net") + 2 * pl.col("rapm_net_se")).alias("hi95"),
)
```

### split_half_se_check {#split_half_se_check}

`split_half_se_check(resolved: 'pl.DataFrame', *, ridge_lambda: 'float' = 1000.0, refit: "'Any | None'" = None) -> "'tuple[pl.DataFrame, dict[str, float]]'"`

Odd-vs-even-game refit: are the standard errors on the right scale?

Splits `resolved` by the parity of `contest_id` (deterministic and
roster-neutral -- the halves differ by sampling noise, not by the
mid-season development or transfer drift a date split would add), fits
`solve_rapm_league` on each half, and asks per player rated in both
whether the two estimates agree to within `2 * sqrt(se_A^2 + se_B^2)`.

Two readings, both reported. Under the SAMPLING SE this is the textbook
calibration test -- ~95% coverage means `sigma2` and the inverse are
right. Under the POSTERIOR SE (the published one) coverage is expected
ABOVE nominal (~100% on real seasons): a credible interval for the truth
is wider than the estimator's repeatability, so its coverage here is a
one-sided guard (a bug that shrinks the SEs drops it), not a two-sided
calibration.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `resolved` | `DataFrame` |  | Output of `resolve_possessions` WITH its `contest_id` column (integer-like). |
| `ridge_lambda` | `float` | `1000.0` | Passed to both half fits. |
| `refit` | `Any \| None` | `None` | Optional `(half_resolved, half_index) -> (players, info)` replacing the default single-season flat-ridge half fit. Pass it when the PUBLISHED estimator is not that fit -- a pooled or prior-shrunk producer must check the standard errors it actually publishes, and it must split every pooled season by the same parity, or the two halves share possessions and the coverage is inflated by construction. |

**Returns**

`(per_player, summary)`. `per_player` has one row per player rated in both halves: `player_id`, `poss` (both halves' exposure) and, for each of `orapm` / `drapm` / `rapm_net`, `<c>_a`, `<c>_b`, `<c>_z` / `<c>_covered` (posterior SE units, |z| <= 2) and `<c>_z_sampling` / `<c>_covered_sampling` (sampling SE units). `summary` carries `n_players`, `n_games_a`, `n_games_b` and, per `<c>`, `coverage_<c>`, `coverage_sampling_<c>`, `z_sd_<c>` (a posterior/sampling ratio proxy) and `z_sd_sampling_<c>` (~1 when calibrated). Feed `per_player` to `possession_deciles` for the coverage by playing time.

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | `contest_id` is missing or not integer-like. |

**Example**

```python
per_player, summary = split_half_se_check(resolved)
print(summary["coverage_sampling_rapm_net"])   # ~0.95
possession_deciles(per_player)
```

### stack_seasons {#stack_seasons}

`stack_seasons(per_season: "'dict[int, pl.DataFrame]'", target: 'int', decay: 'float') -> 'pl.DataFrame'`

Pool several seasons' stints into ONE decayed-weight design for `target`.

Each season `s` contributes its stints with `fit_weight = decay ** (target
- s)` and `y_offset` equal to its own per-100 scoring level minus the
target season's, so a pooled fit can neither credit a player for his era's
pace nor weight a three-year-old possession like last night's. The stint
frames must be keyed by a CROSS-SEASON person id (see
`mbb_ncaa_rapm_input.build_person_keys`) or the pool rates the same human
as several different players.

**Leakage boundary.** A season strictly after `target` is refused, not
down-weighted: the estimate published for season `t` must be computable
from what was known at the end of season `t`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `per_season` | `dict[int, DataFrame]` |  | `{season: stints}`, each the output of `aggregate_stints`. Seasons `> target` raise. |
| `target` | `int` |  | The season the pooled fit is FOR. |
| `decay` | `float` |  | Per-season weight multiplier in `(0, 1]`. `1.0` pools unweighted; the producers use 0.5 (mbb) / 0.75 (wbb). |

**Returns**

One vertically concatenated stint frame carrying the extra `fit_weight` / `y_offset` columns `solve_rapm_league` reads.

| col_name | type | description |
|---|---|---|
| `off_ids` | List | Sorted player ids of the five offensive players in the stint (a list), from the resolved slot ids. |
| `def_ids` | List | Sorted player ids of the five defensive players in the stint (a list). |
| `off_team` | String | Team on offense during the stint. |
| `def_team` | String | Team on defense during the stint. |
| `is_home_offense` | Boolean | True when the home team is on offense, the home-court term of the RAPM design matrix. |
| `n_poss` | Int64 | Possessions the five-on-five unit played together in this offensive direction. |
| `pts` | Int64 | Points scored. |
| `fit_weight` | Float64 | Season weight in the pooled fit: decay ** (target - season). |
| `y_offset` | Float64 | The row's season per-100 scoring level minus the target season's, so the pool does not credit era pace. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | A season is after `target`, a season's stints carry no possessions, `decay` is outside `(0, 1]`, or `target` itself is absent from `per_season`. |

**Example**

```python
pooled = stack_seasons({2022: s22, 2023: s23, 2024: s24}, 2024, 0.5)
players, info = solve_rapm_league(pooled)
```

### start_time_from_period {#start_time_from_period}

`start_time_from_period(period: 'int', is_women_game: 'bool') -> 'float'`

The game-clock time (minutes elapsed) a period starts at.

Women's games play four 10-minute quarters then 5-minute overtimes; men's
games play two 20-minute halves then 5-minute overtimes.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `period` | `int` |  | The 1-indexed period number (1/2 = halves for men, 1-4 = quarters for women, 5+ = overtimes for both). |
| `is_women_game` | `bool` |  | Whether to use the women's (quarters) or men's (halves) period schedule. |

**Returns**

The game-clock minute the period begins at.

**Example**

```python
from sportsdataverse.mbb.mbb_ncaa_stints import start_time_from_period
start_time_from_period(2, is_women_game=False)  # 20.0 (men's 2nd half)
start_time_from_period(1, is_women_game=True)  # 0.0 (women's 1st quarter)
start_time_from_period(6, is_women_game=False)  # 45.0 (men's 2nd OT)
```

### stint_exposure {#stint_exposure}

`stint_exposure(stints: 'pl.DataFrame') -> 'pl.DataFrame'`

`player_id` -> `off_poss` / `def_poss` from a stint frame's REAL possessions.

`fit_weight` is deliberately ignored: exposure is a count of possessions
PLAYED, never a count of possessions the fit chose to believe. Callers that
need a possession total (an SPM prior's exposure shrink, a possession bin)
use this so the count means the same thing everywhere.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `stints` | `DataFrame` |  | `aggregate_stints` output (one season, or a pooled design). |

**Returns**

One row per player: `player_id`, `off_poss`, `def_poss` (Int64).

| col_name | type | description |
|---|---|---|
| `player_id` | String | Unique player identifier. |
| `off_poss` | Int64 | Offensive possessions the player was on court for; the regression weight behind orapm. |
| `def_poss` | Int64 | Defensive possessions the player was on court for; the regression weight behind drapm. |

**Example**

```python
stint_exposure(stints).sort("off_poss", descending=True).head()
```

### sum_event_stats {#sum_event_stats}

`sum_event_stats(lhs: 'LineupEventStats', rhs: 'LineupEventStats') -> 'LineupEventStats'`

Field-wise add two :class:`~sportsdataverse.mbb.mbb_ncaa_models

.LineupEventStats` (`protected def sum_event_stats`, debug-only -- the Scala's own docstring says "just used for
debug"). The Scala builds this via `shapeless.Generic` field-zipping;
this port is an explicit field-by-field call since Python has no
equivalent generic-programming machinery.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `lhs` | `LineupEventStats` |  | The left-hand stat tree. |
| `rhs` | `LineupEventStats` |  | The right-hand stat tree. |

**Returns**

A new `~sportsdataverse.mbb.mbb_ncaa_models.LineupEventStats` with every field summed (see the module's private `_sum_*` helpers for the `Optional`/nested-field summing rules).

**Example**

```python
from sportsdataverse.mbb.mbb_ncaa_lineup_enrich import sum_event_stats
from sportsdataverse.mbb.mbb_ncaa_models import LineupEventStats

sum_event_stats(LineupEventStats.empty(), LineupEventStats.empty()).num_events
```

### sum_shot_infos {#sum_shot_infos}

`sum_shot_infos(shot_infos: 'list[PlayerShotInfo]') -> 'Optional[PlayerShotInfo]'`

Field-wise sum a list of :class:`~sportsdataverse.mbb.mbb_ncaa_models

.PlayerShotInfo`\ s (`sum_shot_infos`,
debug-only).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `shot_infos` | `list[PlayerShotInfo]` |  | The list to combine, in order. |

**Returns**

`None` if `shot_infos` is empty; the single element if there's exactly one; otherwise a left-fold of pairwise field-wise sums (`reduceOption`).

**Example**

```python
from sportsdataverse.mbb.mbb_ncaa_lineup_enrich import sum_shot_infos
from sportsdataverse.mbb.mbb_ncaa_models import PlayerShotInfo

sum_shot_infos([PlayerShotInfo(ast_3pm=(1, 0, 0, 0, 0)), PlayerShotInfo(ast_3pm=(0, 1, 0, 0, 0))])
```

### td_at {#td_at}

`td_at(row: 'Tag', n: 'int') -> 'Optional[Tag]'`

JSoup `row >?> element("td:eq(n)")`: the `n`-th `<td>` child.

Soupsieve has no `:eq()` positional pseudo-class (unlike JSoup), so
this is a plain 0-indexed lookup into `row.find_all("td")`, guarded
against an out-of-range index (JSoup's `>?>` returns `None` rather
than raising when the selector matches nothing).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `row` | `Tag` |  | The row (or other container) element to search. |
| `n` | `int` |  | The 0-indexed `<td>` position. |

**Returns**

The `n`-th `<td>` descendant, or `None` if `row` has fewer than `n + 1` of them.

**Example**

```python
from sportsdataverse.mbb.mbb_ncaa_html import parse_html, td_at
soup = parse_html("<tr><td>A</td><td>B</td></tr>")
row = soup.find("tr")
td_at(row, 1).get_text()  # "B"
td_at(row, 5)  # None
```

### team_aggregate {#team_aggregate}

`team_aggregate(stints: 'pl.DataFrame', players: 'pl.DataFrame') -> 'pl.DataFrame'`

Model-implied team ratings from player coefficients.

For each team: `team_orapm` is the possession-weighted mean over its
offensive stints of the on-floor five's `orapm` sum; `team_drapm`
likewise with `drapm` over its defensive stints; `team_net` is their
sum. This is exactly what the fitted model predicts for the team's
average possession (excluding opponent terms and home-court), so it is
the faithful aggregate to hold against an external team rating (Torvik
AdjEM) in the oracle gate.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `stints` | `DataFrame` |  | Output of `aggregate_stints`. |
| `players` | `DataFrame` |  | Players frame from `solve_rapm_league` (needs `player_id`, `orapm`, `drapm`). A player absent from it contributes 0 -- the model's own convention for an unrated column. |

**Returns**

One row per team: `team`, `team_orapm`, `team_drapm`, `team_net`, `off_poss`, `def_poss`.

| col_name | type | description |
|---|---|---|
| `team` | String | Team-side label or team identifier. |
| `team_orapm` | Float64 | Possession-weighted mean, over the team's offensive stints, of the on-floor five's summed orapm (per 100). |
| `team_drapm` | Float64 | Possession-weighted mean, over the team's defensive stints, of the on-floor five's summed drapm (per 100). |
| `team_net` | Float64 | team_orapm plus team_drapm: the team's net rating implied by its players' RAPM. |
| `off_poss` | Int64 | Team's total offensive possessions (n_poss summed over the stints it had the ball); the weight behind team_orapm. |
| `def_poss` | Int64 | Team's total defensive possessions (n_poss summed over the stints it defended); the weight behind team_drapm. |

**Example**

```python
teams = team_aggregate(stints, players)
joined = teams.join(torvik, on="team", how="inner")
```

### transform_shot_location {#transform_shot_location}

`transform_shot_location(x: 'float', y: 'float', second_half_switch: 'bool', team_shooting_left_in_first_period: 'bool', is_offensive: 'bool') -> 'tuple[float, float, float, float]'`

Transforms a raw SVG pixel location into feet from the basket, always

oriented as if shooting towards the left goal (`ShotEventParser
.transform_shot_location`).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `x` | `float` |  | Raw SVG `cx` pixel coordinate. |
| `y` | `float` |  | Raw SVG `cy` pixel coordinate. |
| `second_half_switch` | `bool` |  | Whether this shot is in the "other" half of the game from `team_shooting_left_in_first_period` (each `False` factor below flips which side is treated as "left"). |
| `team_shooting_left_in_first_period` | `bool` |  | Whether the team under analysis shot towards the left goal in the first period (see `is_team_shooting_left_to_start`). |
| `is_offensive` | `bool` |  | Whether the team under analysis is shooting (an opponent shot flips the expected side again). |

**Returns**

`(x, y, alt_x, alt_y)` in feet -- the believed-correct location, then the alternative (mirror-image) location, both relative to the goal the shot is (believed to be) attacking.

**Example**

```python
from sportsdataverse.mbb.mbb_ncaa_shot_parser import transform_shot_location
transform_shot_location(310.2, 235, False, False, True)
```

### update_config {#update_config}

`update_config(**kwargs: 'object') -> 'NcaaFetchConfig'`

Update the active config in place.

**Returns**

The (mutated) global config object.

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If a passed key does not correspond to a field. |

**Example**

```python
from sportsdataverse.mbb.mbb_ncaa_fetch import update_config
update_config(proxy_url="http://user:pass@1.2.3.4:8080")
```

### validate_box_score {#validate_box_score}

`validate_box_score(team: 'TeamId', lineup: 'list[str]') -> 'Union[list[PlayerCodeId], ParseError]'`

Checks there are no duplicates in the lineup (``BoxscoreParser

.validate_box_score``).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `team` | `TeamId` |  | The team the lineup belongs to (feeds `~sportsdataverse.mbb.mbb_ncaa_stints.build_player_code`'s team-scoped misspelling corrections). |
| `lineup` | `list[str]` |  | The raw player-name strings, in whatever order they were assembled by `inject_validated_players`. |

**Returns**

`lineup`, mapped to `~sportsdataverse.mbb.mbb_ncaa_models.PlayerCodeId` (same order, no sort -- see the module docstring's "not sorted" note). When two teammates collide on the `{first-two-letters}{Surname}` scheme -- siblings, in practice -- **only the colliding players** are re-coded to `{First}{Last}` by `_disambiguate_sibling_codes`; every other player keeps the Scala-faithful code. This is a DELIBERATE divergence from `ExtractorUtils.scala`, which rejects the game: since a team's roster is the same all season, one sibling pair cost the team its ENTIRE season of lineups. A `~sportsdataverse.mbb.mbb_ncaa_data_quality.ParseError` is returned only when widening cannot separate them, i.e. two players with the SAME full name -- genuinely ambiguous, so still an error. Callers must not re-derive a code from a name after this point: `build_player_code` would undo the widening and silently drop one twin. Use `~sportsdataverse.mbb.mbb_ncaa_names.code_from_box`, which resolves against this roster.

**Example**

```python
from sportsdataverse.mbb.mbb_ncaa_boxscore_parser import validate_box_score
from sportsdataverse.mbb.mbb_ncaa_models import TeamId
validate_box_score(TeamId("Team"), ["Player One", "Player Two"])
```

### validate_lineup {#validate_lineup}

`validate_lineup(lineup_event: 'LineupEvent', box_lineup: 'LineupEvent', valid_player_codes: 'set[str]') -> 'list[ValidationError]'`

Flags a lineup stint as internally inconsistent, via 3 independent

checks (`LineupErrorAnalysisUtils.validate_lineup`).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `lineup_event` | `LineupEvent` |  | The lineup stint to validate. |
| `box_lineup` | `LineupEvent` |  | The team's box-score lineup event (`players` is the full roster) -- used both to build the name-resolution context (see `~sportsdataverse.mbb.mbb_ncaa_names.build_tidy_player_context`) and, indirectly, as the source of `players_out` for jersey-number resolution inside `~sportsdataverse.mbb .mbb_ncaa_names.tidy_player`. |
| `valid_player_codes` | `set[str]` |  | Every player code that's actually on the box score / roster for this team-season. |

**Returns**

The failing `ValidationError`\ s, in declaration order (see the module docstring's "Return shape" note) -- empty if `lineup_event` is clean. * `ValidationError.WRONG_NUMBER_OF_PLAYERS` -- `lineup_event` doesn't have exactly 5 players on the floor. * `ValidationError.UNKNOWN_PLAYERS` -- some player on the floor isn't in `valid_player_codes`. * `ValidationError.INACTIVE_PLAYERS` -- some player mentioned in `lineup_event`'s own (team-side) raw game events resolves to a code not in `valid_player_codes` (i.e. isn't on the floor, per the lineup being validated).

**Example**

```python
from sportsdataverse.mbb.mbb_ncaa_stint_validation import validate_lineup
errors = validate_lineup(lineup_event, box_lineup, {"MiMitchell", "BbBob"})
assert not errors  # a clean lineup returns []
```
