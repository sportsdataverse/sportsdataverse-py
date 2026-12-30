---
title: "Women's college basketball — additional Python functions — Analytics: ConcurrentClump–ncaa_wbb"
sidebar_label: "Analytics: ConcurrentClump–ncaa_wbb"
sidebar_position: 14
description: "Women's college basketball — additional Python functions — Analytics: ConcurrentClump–ncaa_wbb — function reference in sdv-py, the SportsDataverse Python package."
---
# Women's college basketball — additional Python functions — Analytics: ConcurrentClump–ncaa_wbb

### ConcurrentClump {#ConcurrentClump}

`ConcurrentClump(evs: 'list[RawGameEvent]' = <factory>, lineups: 'list[LineupEvent]' = <factory>) -> None`

A clump of concurrent raw events, together with the lineups that end

in that clump (`Concurrency.ConcurrentClump`).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `evs` | `list[RawGameEvent]` | `<factory>` | The raw game events in this clump, in chronological order. |
| `lineups` | `list[LineupEvent]` | `<factory>` | The lineups (if any) whose `end_min` falls in this clump. |

### PossState {#PossState}

`PossState(team_stats: 'PossCalcFragment', opponent_stats: 'PossCalcFragment', prev_clump: 'ConcurrentClump') -> None`

Running state threaded through `calculate_possessions_by_event`

(`PossessionUtils.PossState`).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `team_stats` | `PossCalcFragment` |  | Accumulated fragment for the team since the last lineup boundary. |
| `opponent_stats` | `PossCalcFragment` |  | Accumulated fragment for the opponent since the last lineup boundary. |
| `prev_clump` | `ConcurrentClump` |  | The previously-processed merged clump (used by `calculate_stats`'s and-one / deadball-rebound heuristics). |

**Methods**

#### PossState.init

`PossState.init() -> 'PossState'`

A fresh starting state (`PossState.init`) -- builds

new instances per call, matching the mutable-dataclass rationale in
`mbb_ncaa_models.py`'s `.empty()` factories.

### apply_relative_positional_overrides {#apply_relative_positional_overrides}

`apply_relative_positional_overrides(results: 'list[dict[str, str]]', team_season: 'str', recurse_count: 'int' = 0) -> 'list[dict[str, str]]'`

Recursively re-shuffle an ordered lineup per `RELATIVE_POSITION_FIXES`.

Faithful port of the private `PositionUtils.applyRelativePositionalOverrides`
(`PositionUtils.ts:657-693`). Finds the first rule (in table order) whose
`key` slots all match the current `results` codes (a `None` key slot
matches anything), applies that rule's `rule` slots (`None` = leave
unchanged, `int` = 1-based back-reference into the *pre-rule* results,
`dict` = literal replacement) to produce a new ordering, then recurses on
the new ordering -- since one swap can expose a second rule to match (e.g.
the Maryland 2019/20 Morsell/Wiggins swap can cascade into the Lindo/Smith
swap). Recursion is bounded by `recurse_count < len(rules)` (ported
verbatim from the TS bound), so it always terminates even if two rules
somehow ping-ponged each other.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `results` | `list[dict[str, str]]` |  | The current 5-slot `{"code": ..., "id": ...}` ordering (PG/SG/SF/PF/C, index 0-4). |
| `team_season` | `str` |  | Key into `RELATIVE_POSITION_FIXES`. A team/season absent from the table (or the recursion exhausting that team/season's rule count) returns `results` unchanged. |
| `recurse_count` | `int` | `0` | Internal recursion depth counter -- callers should not pass this explicitly (mirrors the TS default parameter). |

**Returns**

The (possibly re-shuffled) 5-slot ordering.

**Example**

```python
from sportsdataverse.mbb.mbb_positions import apply_relative_positional_overrides
results = [
    {"code": "AnCowan", "id": "Cowan, Anthony"},
    {"code": "ErAyala", "id": "Ayala, Eric"},
    {"code": "DaMorsell", "id": "Morsell, Darryl"},
    {"code": "AaWiggins", "id": "Wiggins, Aaron"},
    {"code": "JaSmith", "id": "Smith, Jalen"},
]
apply_relative_positional_overrides(results, "Men_Maryland_2019/20")
```

### assign_to_right_lineup {#assign_to_right_lineup}

`assign_to_right_lineup(state: 'PossState', team_stats: 'PossCalcFragment', opponent_stats: 'PossCalcFragment', clump: 'ConcurrentClump', prev_clump: 'ConcurrentClump') -> 'list[LineupEvent]'`

Assign a clump's possessions to the lineup(s) ending in it

(`PossessionUtils.assign_to_right_lineup`).

Applies the running `state` total (accumulated since the last lineup
boundary) to the *first* ending lineup only, then hands off to
`lineup_balancer` (this clump's own fragment, split across
candidates if there's more than one) and finally `lineup_fixer`
(the negative-possession clamp).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `state` | `PossState` |  | The running possession state since the last lineup boundary. |
| `team_stats` | `PossCalcFragment` |  | This clump's team-direction fragment. |
| `opponent_stats` | `PossCalcFragment` |  | This clump's opponent-direction fragment. |
| `clump` | `ConcurrentClump` |  | The merged clump ending one or more lineups. |
| `prev_clump` | `ConcurrentClump` |  | The previous merged clump. |

**Returns**

The lineup(s) ending in this clump, enriched with possession counts. Empty if `clump.lineups` is empty (see the module docstring's landmine-index note -- unreachable via `calculate_possessions_by_event`).

### build_3p_shot_info {#build_3p_shot_info}

`build_3p_shot_info(p: 'LineupStatSet') -> 'OffLuckShotInfo3P'`

3P-only shot-decomposition wrapper.

Public port of `build3PShotInfo` (`LuckUtils.ts:741-759`) --
remaps `_build_shot_info`'s generic keys to the `_3pm`/
`_3pa`/`_3p` suffixes used throughout the luck-adjustment engine.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `p` | `LineupStatSet` |  | The player's `LineupStatSet`/`IndivStatSet`-shaped dict. |

**Returns**

`{"shot_info_ast_3pm", "shot_info_early_3pa", "shot_info_scramble_3pa", "shot_info_unast_3pm", "shot_info_unknown_3pM", "shot_info_total_3p"}`.

**Example**

```python
from sportsdataverse.mbb.mbb_luck import build_3p_shot_info

info = build_3p_shot_info(player)
print(info["shot_info_total_3p"])
```

### build_adjusted_3p {#build_adjusted_3p}

`build_adjusted_3p(p: 'LineupStatSet', info: 'OffLuckShotInfo3P') -> 'OffLuckAdj3P'`

3P-only approx-unassisted/assisted-FG% wrapper.

Public port of `buildAdjusted3P` (`LuckUtils.ts:812-835`, "retained
for bwc [backwards compat]" per the upstream comment) -- a thin remap of
`_build_adjusted_fg` called with `shot_type="3p"`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `p` | `LineupStatSet` |  | The (typically base-period) player dict driving `off_3p`/ `off_3p_ast`. |
| `info` | `OffLuckShotInfo3P` |  | An `build_3p_shot_info`-shaped dict (the "biggest sample available" per the upstream comment -- normally the base period, not the sample being luck-adjusted). |

**Returns**

`{"base3P", "unassisted3P", "assisted3P", "baseAssistPct"}`.

**Example**

```python
from sportsdataverse.mbb.mbb_luck import build_3p_shot_info, build_adjusted_3p

base_info = build_3p_shot_info(base_player)
adj = build_adjusted_3p(base_player, base_info)
print(adj["assisted3P"], adj["unassisted3P"])
```

### build_efficiency_margins {#build_efficiency_margins}

`build_efficiency_margins(mutable_stat_set: 'LineupStatSet', key_override: 'str | None' = None) -> 'None'`

Derive `off_net` / `off_raw_net` on a stat set, in place.

Faithful port of `LineupUtils.buildEfficiencyMargins` (`LineupUtils.ts:145`).
`off_net` is `off_adj_ppp - def_adj_ppp` (adjusted efficiency margin);
`off_raw_net` is `off_ppp - def_ppp` (raw/unadjusted margin). Both are
only written when their two source fields are both present on
`mutable_stat_set`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `mutable_stat_set` | `LineupStatSet` |  | The `LineupStatSet` (or team-report equivalent) to mutate in place. |
| `key_override` | `str \| None` | `None` | `"value"` or `"old_value"` -- which sub-key to read from the source fields and write into `off_net` / `off_raw_net`. When `None` (the default), the upstream `nonLuckKey` fallback applies: use `"old_value"` if `mutable_stat_set["off_ppp"]["old_value"]` is present, otherwise `"value"`. When given explicitly, the written field is merged onto any existing `off_net` / `off_raw_net` dict (so a second call with the other key preserves the first call's key) rather than replacing it outright. |

**Returns**

None. `mutable_stat_set` is mutated in place.

**Example**

```python
from sportsdataverse.mbb.mbb_lineup_stats import build_efficiency_margins

build_efficiency_margins(team_info, "value")
off_ppp = team_info.get("off_ppp")
if isinstance(off_ppp, dict) and off_ppp.get("old_value") is not None:
    build_efficiency_margins(team_info, "old_value")
print(team_info["off_net"]["value"])
```

### build_exp_3p {#build_exp_3p}

`build_exp_3p(info: 'OffLuckShotTypeAndAdj3P') -> 'float'`

Expected made-3P count given a player's shot-type mix + shooting %s.

Public port of `buildExp3P` (`LuckUtils.ts:838-847`): `(assisted
3PM * assisted3P%) + (unassisted 3PM * unassisted3P%) +
(early/scramble/unknown 3PA * base3P%)`. Pure weighted sum -- no
division, so this introduces no landmine.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `info` | `OffLuckShotTypeAndAdj3P` |  | A dict carrying both `build_3p_shot_info`'s `shot_info_*` keys and `build_adjusted_3p`'s `*3P` keys (i.e. an `OffLuckShotTypeAndAdj3P`). |

**Returns**

The expected number of made 3-pointers (`3P% * total 3P`).

**Example**

```python
from sportsdataverse.mbb.mbb_luck import (
    build_3p_shot_info, build_adjusted_3p, build_exp_3p,
)

base_info = build_3p_shot_info(base_player)
info = {**build_3p_shot_info(player), **build_adjusted_3p(base_player, base_info)}
expected_makes = build_exp_3p(info)
```

### build_position {#build_position}

`build_position(confs: 'dict[str, float]', confs_no_height: 'dict[str, float] | None', player: 'dict[str, Any]', team_season: 'str') -> 'tuple[str, str]'`

Classify a player into a position label + diagnostic trace string.

Faithful port of `PositionUtils.buildPosition` (`PositionUtils.ts:401-580`)
-- the PG / s-PG / CG / WG / WF / S-PF / PF/C / C decision tree. A
`ABSOLUTE_POSITION_FIXES` manual override short-circuits the whole
tree (recursing once, with `team_season=""`, purely to compute the
diagnostic "what would this have been" string); otherwise the function
walks the confidence-threshold / assist-rate / 3PT-rate branch cascade,
applies the "too few effective possessions" (< 25) fallback, and
reconciles the result against roster metadata via `using_roster_pos`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `confs` | `dict[str, float]` |  | The 5-way positional confidence dict (`TRAD_POS_LIST` keys), typically the height-adjusted output of `build_position_confidences`. |
| `confs_no_height` | `dict[str, float] \| None` |  | The pre-height-adjustment confidences, or `None` when the caller has no height data. When present, a PG <-> s-PG flip caused solely by the height adjustment is reverted (the `maybeIgnoreHeight` closure, `ts:433-457`). The check is `is not None` (JS object-truthiness: an empty dict is still a truthy JS object), NOT a Python-falsy `if confs_no_height`. |
| `player` | `dict[str, Any]` |  | The player stat dict. Reads `key` (override lookup), `off_assist` / `off_3pr` / `off_usage` / `off_team_poss` (each `{"value": N}`-wrapped), and `roster` (a plain `{"pos": ..., "role": ...}` dict of un-wrapped strings). |
| `team_season` | `str` |  | `"{sport}_{team}_{season}"` key into `ABSOLUTE_POSITION_FIXES`. Pass `""` to disable override lookup for a given call (the recursive diagnostic call inside the override branch does exactly this). |

**Returns**

A `(position, diagnostic)` tuple. `position` is one of `ID_TO_POSITION`'s keys; `diagnostic` is a human-readable trace of which rule fired, byte-identical to the TS's template strings (including `.toFixed(1)`-style percentage formatting).

**Example**

```python
from sportsdataverse.mbb.mbb_positions import build_position, TRAD_POS_LIST
confs = dict(zip(TRAD_POS_LIST, [0.9, 0.1, 0, 0, 0]))
player = {"off_assist": {"value": 0.10}, "off_3pr": {"value": 0.20},
          "off_team_poss": {"value": 1000}, "off_usage": {"value": 0.20}}
build_position(confs, None, player, "Men_Boston College_2019/20")

# A manual-override short-circuit

build_position(confs, None, {"key": "Popovic, Nik",
    "off_usage": {"value": 1}, "off_team_poss": {"value": 200},
    "off_assist": {"value": 0.10}}, "Men_Boston College_2019/20")
```

### build_position_confidences {#build_position_confidences}

`build_position_confidences(player: 'dict[str, Any]', height_in: 'float | None' = None) -> 'tuple[dict[str, float], dict[str, Any]]'`

Build the 5-way positional confidence vector for a player.

Faithful port of `PositionUtils.buildPositionConfidences`
(`PositionUtils.ts:263-338`). Derives the six `calc_*` ratios from the
player's box-score fields, dot-products the resulting 17-feature vector
against `POSITION_FEATURE_WEIGHTS` (each field regressed via
`regress_shot_quality` and multiplied by its per-feature `scale`)
plus the `POSITION_FEATURE_INIT` intercepts, applies a softmax over
the five raw scores, and -- when `height_in` is supplied -- reweights the
confidences via `incorporate_height`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `player` | `dict[str, Any]` |  | The player stat dict (ES-aggregation bucket shape); each stat field is `{"value": N}`. Reads `total_off_assist`, `total_off_to`, `off_3p`, `off_efg`, `off_2pmid`, `off_2prim`, `total_off_fga`, `total_off_fta`, `total_off_ftm` (for the `calc_*` ratios) plus every non-`calc_` field in `POSITION_FEATURE_WEIGHTS`. |
| `height_in` | `float \| None` | `None` | Optional player height in inches. When truthy, the returned confidences are height-adjusted; when `None` / `0`, the raw softmax confidences are returned. (JS `height_in ? ... : ...` falsy check, ts:324 -- a `0` height is treated as "no height".) |

**Returns**

A `(confidences, diagnostics)` tuple. `confidences` maps each `TRAD_POS_LIST` key (in order) to its final confidence. `diagnostics` carries `"scores"` (raw scores x `0.1`, keyed by position), `"confsNoHeight"` (the pre-height confidences, present only when `height_in` is truthy, else `None`), and `"calculated"` (the six derived `calc_*` ratios). The upstream diag object has exactly these three fields -- no UI-only fields are dropped.

**Example**

```python
from sportsdataverse.mbb.mbb_positions import build_position_confidences
confs, diags = build_position_confidences(player_bucket)
print(confs["pos_pg"], diags["calculated"]["calc_ast_tov"])

# Height-adjusted confidences

confs_h, diags_h = build_position_confidences(player_bucket, 78.0)
```

### build_positional_aware_filter {#build_positional_aware_filter}

`build_positional_aware_filter(filter_str: 'str') -> 'tuple[list[dict[str, Any]], list[dict[str, Any]], bool]'`

Decompose a search-filter string into positionally-aware +ve/-ve fragments.

Faithful port of `PositionUtils.buildPositionalAwareFilter`
(`PositionUtils.ts:764-828`). Picks a fragment separator by scanning
`[";", "/", ","]` in priority order for the first one present anywhere
in `filter_str` (a fragment separator of `"!!!"` -- never itself
present -- is the "no separator found" fallback, which leaves the whole
string as a single fragment). Splits on that separator, trims whitespace,
drops empty fragments and `[`-prefixed ones (reserved for aggregation-key
filters elsewhere in the app), then routes each fragment to the positive
or negative bucket by a leading `-`, and parses each fragment's optional
`=<tokens>` position spec via `_decomp_positional_filter_fragment`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `filter_str` | `str` |  | A raw filter string, e.g. `"test1=pg / -test2=Pf+C / test3"`. |

**Returns**

A `(positive_fragments, negative_fragments, has_position)` triple. Each fragment is `{"filter": <lowercased name>, "pos": [indices]}`. `has_position` is `True` iff any fragment (either side) carried at least one recognized position token.

**Example**

```python
::

from sportsdataverse.mbb.mbb_positions import build_positional_aware_filter
build_positional_aware_filter("test1=pg / -test2=Pf+C / test3")
```

### calc_def_player_luck_adj {#calc_def_player_luck_adj}

`calc_def_player_luck_adj(sample: 'LineupStatSet', base: 'LineupStatSet', avg_eff: 'float') -> 'DefLuckAdjustmentDiags'`

Defensive 3P-luck adjustment for a single player.

Faithful port of `LuckUtils.calcDefPlayerLuckAdj` (`LuckUtils.ts:402-426`).
Unlike `calc_off_player_luck_adj`, this is **not** a pure
delegation -- see the module docstring's `calc_def_player_luck_adj`
note for the `translate()` remap this wraps around
`calc_def_team_luck_adj`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `sample` | `LineupStatSet` |  | The player's stat dict for the period being luck-adjusted (must carry `oppo_total_def_3p_made`/`oppo_total_def_3p_attempts` -- there is no player-level `def_3p` field upstream, hence the remap). |
| `base` | `LineupStatSet` |  | The player's stat dict for the baseline/reference period. |
| `avg_eff` | `float` |  | League/context average efficiency (`100` in every vendored jest call). |

**Returns**

Same shape as `calc_def_team_luck_adj`, computed against the translated (`oppo_*` -> `def_*`) player stat dicts.

**Example**

```python
from sportsdataverse.mbb.mbb_luck import calc_def_player_luck_adj

diags = calc_def_player_luck_adj(sample_player, base_player, 100.0)
print(diags["deltaDefAdjEff"])
```

### calc_def_team_luck_adj {#calc_def_team_luck_adj}

`calc_def_team_luck_adj(sample: 'LineupStatSet', base: 'LineupStatSet', avg_eff: 'float', sample_def_3pa_override: 'float | None' = None) -> 'DefLuckAdjustmentDiags'`

Defensive 3P-luck adjustment for a team (or lineup).

Faithful port of `LuckUtils.calcDefTeamLuckAdj` (`LuckUtils.ts:429-531`).
See the module docstring for the SoS-vs-luck-split formula (`LUCK_PCT`)
and the shared unguarded-division landmine.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `sample` | `LineupStatSet` |  | The team/lineup/player stat dict for the period being luck-adjusted (e.g. an on/off split or a single lineup). |
| `base` | `LineupStatSet` |  | The team/lineup/player stat dict for the baseline/reference period. |
| `avg_eff` | `float` |  | League/context average efficiency (`100` in every vendored jest call). |
| `sample_def_3pa_override` | `float \| None` | `None` | When given, used as `sampleDef3PA` instead of `sample["total_def_3p_attempts"]` -- see `calc_off_team_luck_adj`'s `sample_3pa_override` docstring for the shared "lineup regression" rationale (`LuckUtils.ts:433-434`, verbatim comment). |

**Returns**

A `DefLuckAdjustmentDiags` dict -- TS-verbatim keys (`avgEff`, `luckPct`, `baseDef3P`, `baseDef3PSos`, `baseDef3PA`, `basePoss`, `base3PSosAdj`, `sampleDef3P`, `sampleDef3PSos`, `sampleDef3PA`, `samplePoss`, `sample3PSosAdj`, `sampleDefEfg`, `sampleDefPpp`, `sampleOffSos`, `sampleDef3PRate`, `sampleDefFGA`, `sampleDefOrb`, `avg3PSosAdj`, `adjDef3P`, `delta3P`, `deltaDefEfg`, `deltaDefPppNoOrb`, `deltaMissesPct`, `deltaDefOrbFactor`, `deltaPtsOffMisses`, `deltaDefPpp`, `deltaDefAdjEff`).

**Example**

```python
from sportsdataverse.mbb.mbb_luck import calc_def_team_luck_adj

diags = calc_def_team_luck_adj(sample_team_off, base_team, 100.0)
print(diags["deltaDefAdjEff"])
```

### calc_off_player_luck_adj {#calc_off_player_luck_adj}

`calc_off_player_luck_adj(sample_player: 'LineupStatSet', base_player: 'LineupStatSet', avg_eff: 'float') -> 'OffLuckAdjustmentDiags'`

Offensive 3P-luck adjustment for a single player.

Faithful port of `LuckUtils.calcOffPlayerLuckAdj` (`LuckUtils.ts:174-187`).
Per the surprise #4, this is a literal 1-player-team delegation
to `calc_off_team_luck_adj` -- ORB effects are ignored for an
individual player (the upstream comment: "the team calc basically
works fine here, apart from ORBs, which we'll ignore").

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `sample_player` | `LineupStatSet` |  | The player's stat dict for the period being luck-adjusted. |
| `base_player` | `LineupStatSet` |  | The player's stat dict for the baseline/reference period. |
| `avg_eff` | `float` |  | League/context average efficiency (`100` in every vendored jest call). |

**Returns**

Same shape as `calc_off_team_luck_adj` -- identical to calling that function with `sample_players=[sample_player]`, `base_players_map={base_player["key"]: base_player}`.

**Example**

```python
from sportsdataverse.mbb.mbb_luck import calc_off_player_luck_adj

diags = calc_off_player_luck_adj(sample_player, base_player, 100.0)
print(diags["deltaOffAdjEff"])
```

### calc_off_team_luck_adj {#calc_off_team_luck_adj}

`calc_off_team_luck_adj(sample_team: 'LineupStatSet', sample_players: 'list[LineupStatSet]', base_team: 'LineupStatSet', base_players_map: 'dict[str, LineupStatSet]', avg_eff: 'float', sample_3pa_override: 'float | None' = None, manual_overrides: 'list[ManualOverride] | None' = None) -> 'OffLuckAdjustmentDiags'`

Offensive 3P-luck adjustment for a team (or lineup).

Faithful port of `LuckUtils.calcOffTeamLuckAdj` (`LuckUtils.ts:190-399`).
See the module docstring for the Bayesian-shrink formula, the JS-array-
truthiness / object-selection landmines, and the one unguarded-division
landmine this function carries.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `sample_team` | `LineupStatSet` |  | The team/lineup stat dict for the period being luck-adjusted (e.g. an on/off split or a single lineup). |
| `sample_players` | `list[LineupStatSet]` |  | The roster of per-player stat dicts backing `sample_team` (`samplePlayers == players.map(on/off/baseline)` per the upstream comment). |
| `base_team` | `LineupStatSet` |  | The team stat dict for the baseline/reference period (typically full-season). |
| `base_players_map` | `dict[str, LineupStatSet]` |  | `{player_key: base_period_player_stat_dict}`. |
| `avg_eff` | `float` |  | League/context average efficiency (`100` in every vendored jest call). |
| `sample_3pa_override` | `float \| None` | `None` | When given, used as `sample3PA` instead of `sample_team["total_off_3p_attempts"]`. Per the upstream comment (`LuckUtils.ts:196-198`, shared verbatim with `calc_def_team_luck_adj`'s `sample_def_3pa_override`): "when calc'ing luck on lineups, each lineup gets the total sample as its regression so its average is right over the set" -- i.e. this lets every lineup in a sweep share one common 3PA denominator (the team's) for its regression target, rather than each lineup regressing against its own much smaller, noisier 3PA count. Note that `calc_off_player_luck_adj` itself does *not* pass this (its delegation call omits it entirely) -- the jest oracle's own "3P override" cross-check (`LuckUtils.test.ts:100-115`) instead calls `calc_off_team_luck_adj` directly with the player's own 3PA as this override, purely to demonstrate the parameter's effect in isolation. |
| `manual_overrides` | `list[ManualOverride] \| None` | `None` | Per-player 3P%-expectation overrides from the UI. **A non-`None` empty list still activates the team-level override-delta branch** (JS array truthiness) -- see the module docstring's landmine note. `None` (the default) is the "no overrides at all" case. |

**Returns**

An `OffLuckAdjustmentDiags` dict -- TS-verbatim keys (`avgEff`, `samplePoss`, `sample3P`, `sample3PA`, `base3PA`, `player3PInfo` (per-player detail, sorted by descending `shot_info_total_3p`), `sampleBase3P`, `regress3P`, `sampleOff3PRate`, `sampleOffFGA`, `sampleOffOrb`, `sampleOffEfg`, `sampleOffPpp`, `sampleDefSos`, `delta3P`, `deltaOffEfg`, `deltaMissesPct`, `deltaOffPppNoOrb`, `deltaOffOrbFactor`, `deltaPtsOffMisses`, `deltaOffPpp`, `deltaOffAdjEff`).

**Example**

```python
from sportsdataverse.mbb.mbb_luck import calc_off_team_luck_adj

diags = calc_off_team_luck_adj(
    sample_team_on, sample_players_on, base_team, base_players_map, 100.0,
)
print(diags["deltaOffAdjEff"])

# With per-player manual 3P% overrides

diags = calc_off_team_luck_adj(
    sample_team_on, sample_players_on, base_team, base_players_map, 100.0,
    manual_overrides=[
        {"rowId": "Cowan, Anthony", "statName": "off_3p", "newVal": 0.5, "use": True},
    ],
)
```

### calculate_aggregated_lineup_stats {#calculate_aggregated_lineup_stats}

`calculate_aggregated_lineup_stats(lineups: 'list[LineupStatSet] | None') -> 'LineupStatSet'`

Combine all lineups into a single team stat set.

Faithful port of `LineupUtils.calculateAggregatedLineupStats`
(`LineupUtils.ts:106`). Seeds an accumulator from
`StatModels.emptyLineup()` (`{"key": "empty", "doc_count": 0}`) plus
an `all_lineups` sub-accumulator of the same shape, then merges every
lineup via `weighted_avg`: lineups without a truthy `rapmRemove`
key merge into the main accumulator, while `rapmRemove` lineups merge
into `all_lineups` instead (their contribution is folded back in
afterward). Calls `complete_weighted_avg` to turn the main
accumulator's weighted sums into weighted averages, then -- because
`StatModels.emptyLineup()` always carries `key`/`doc_count` and so
is never considered "empty" by the upstream `lodash.isEmpty` check --
unconditionally re-merges the (now-averaged) team totals into
`all_lineups` and finishes that sub-accumulator too. Finally rebuilds
`off_net` / `off_raw_net` via `build_efficiency_margins`
(value-key always; old-value-key too when the team is in luck-adjusted
mode, i.e. `off_ppp.old_value` is present) -- but only on the top-level
result, matching upstream's "don't bother for all_lineups" comment.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `lineups` | `list[LineupStatSet] \| None` |  | The per-lineup `LineupStatSet` docs to fold together (e.g. the ES aggregation buckets under `responses[0].aggregations.lineups.buckets`). `None` or an empty list yields an all-zero/empty team stat set (mirrors the upstream `lineups \|\| []` guard). |

**Returns**

The aggregated team-total `LineupStatSet`, including a nested `all_lineups` key holding the `rapmRemove`-lineups-plus-team-total composite sub-aggregate.

**Raises**

| Exception | Description |
|---|---|
| `NotImplementedError` | Propagated from `weighted_avg` / `complete_weighted_avg` if any lineup (or the accumulator) carries a `game_info` key -- see their docstrings. |

**Example**

```python
from sportsdataverse.mbb.mbb_lineup_stats import calculate_aggregated_lineup_stats

buckets = raw_response["responses"][0]["aggregations"]["lineups"]["buckets"]
team_info = calculate_aggregated_lineup_stats(buckets)
print(team_info["off_ppp"]["value"], team_info["off_poss"]["value"])

# RAPM-exclusion flag

buckets[1]["rapmRemove"] = True  # divert into all_lineups instead
team_info = calculate_aggregated_lineup_stats(buckets)
```

### calculate_possessions {#calculate_possessions}

`calculate_possessions(lineup_events: 'Iterable[LineupEvent]') -> 'list[LineupEvent]'`

Top-level entry point: calculate team/opponent possessions for a

sequence of lineup events (`PossessionUtils.calculate_possessions`).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `lineup_events` | `Iterable[LineupEvent]` |  | The lineups to enrich, in chronological order. |

**Returns**

The lineups, each enriched with possession counts.

**Example**

```python
from sportsdataverse.mbb.mbb_ncaa_possessions import calculate_possessions

enriched = calculate_possessions(lineups)
enriched[0].team_stats.num_possessions
```

### calculate_possessions_by_event {#calculate_possessions_by_event}

`calculate_possessions_by_event(raw_events_as_clumps: 'Iterable[ConcurrentClump]') -> 'list[LineupEvent]'`

Drive the batch loop + per-clump scoring over an already-flattened

clump stream (`PossessionUtils.calculate_possessions_by_event`).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `raw_events_as_clumps` | `Iterable[ConcurrentClump]` |  | The unbatched clump stream, e.g. from flat-mapping `lineup_as_raw_clumps` over several lineups. |

**Returns**

The lineups, each enriched with possession counts, in original order.

### calculate_stats {#calculate_stats}

`calculate_stats(clump: 'ConcurrentClump', prev: 'ConcurrentClump', dir: 'Direction') -> 'PossCalcFragment'`

Calculate one direction's possession-fragment for one merged clump

(`PossessionUtils.calculate_stats`).

See the upstream source's inline worked examples (and-one detection,
technical/flagrant offsetting, the deadball-rebound heuristic) for the
hand-annotated NCAA play-by-play snippets that motivate each step; this
port reproduces every step in the same order.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `clump` | `ConcurrentClump` |  | The merged clump to score. |
| `prev` | `ConcurrentClump` |  | The previously-processed merged clump (feeds the and-one and deadball-rebound heuristics -- see below). |
| `dir` | `Direction` |  | Which side (`Direction.TEAM`/`Direction.OPPONENT`) is "attacking" for this calculation. Named to match the Scala (shadows the `dir` builtin -- consistent with this port's existing precedent of naming params after their Scala originals, e.g. `RawGameEvent.for_team`'s `min`). |

**Returns**

A `~sportsdataverse.mbb.mbb_ncaa_models.PossCalcFragment` for this clump/direction.

### calculate_wbb_player_stats {#calculate_wbb_player_stats}

`calculate_wbb_player_stats(pbp: 'pl.DataFrame', *, summary_level: 'str' = 'season', season_type: 'str' = 'both', return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Add up box-score stats for each women's college basketball player from play-by-play.

`fouls` leaves technical fouls out; recent college box scores add them in, so there it is `fouls +
technical_fouls`.

`games` counts the games the feed names a player in, so a college player who only came on and did nothing else is
not counted there. A technical foul from the bench counts in
`technical_fouls` but not in `games`.

Play-by-play before 2009 records no turnovers or blocks, so they are null there, and misses many assists and
steals. 2009 has about 40% of the turnovers.

A basket the feed calls a three counts as a two when the score rose by two.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | Plays from `sportsdataverse.wbb.load_wbb_pbp`, each game's in the order they came. The published plays are already cleaned, so nothing has to run first. |
| `summary_level` | `str` | `'season'` | `"season"` for one row per player, team and season, or `"game"` for one per game. |
| `season_type` | `str` | `'both'` | `"regular"`, `"postseason"` (the NCAA tournament and the other national ones; conference tournaments are `"regular"`) or `"both"`. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. Defaults to `False`. |

**Returns**

One row per player and team, most points first. Percentages are fractions, null with no attempts; `effective_field_goal_pct` and `true_shooting_pct` reach 1.5 for a player who only made threes. Game rows have `game_id`, `game_date`, `season_type` and the opponent in place of `games`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, by the year it ends. |
| `team_id` | Int64 | ESPN team id of the player's team. |
| `team` | String | Name of the player's team. |
| `team_abbreviation` | String | Abbreviation of the player's team as ESPN writes it. |
| `player_id` | Int64 | ESPN athlete id of the player. |
| `player_name` | String | Player's name as the plays write it. |
| `games` | Int64 | Games in which a play names the player, one with nothing but a technical foul left out. |
| `points` | Int64 | Points scored from field goals and free throws. |
| `rebounds` | Int64 | Offensive and defensive rebounds together. |
| `assists` | Int64 | Baskets assisted, from the assisting player the feed names. |
| `steals` | Int64 | Balls stolen from the opponent, credited on the opponent's turnover. |
| `blocks` | Int64 | Opponent field goal attempts blocked. Null before 2009, when the plays do not record them. |
| `turnovers` | Int64 | Turnovers charged to the player. Null before 2009, when the plays do not record them. |
| `fouls` | Int64 | Personal fouls committed, without technical fouls. |
| `technical_fouls` | Int64 | Technical fouls called, kept apart from fouls. |
| `field_goals_made` | Int64 | Field goals made, threes included. |
| `field_goals_attempted` | Int64 | Field goal attempts, threes included. |
| `three_point_field_goals_made` | Int64 | Three-point field goals made, from the play's text. |
| `three_point_field_goals_attempted` | Int64 | Three-point attempts, missed ones included. |
| `free_throws_made` | Int64 | Free throws made, technical free throws included. |
| `free_throws_attempted` | Int64 | Free throw attempts, technical free throws included. |
| `offensive_rebounds` | Int64 | Rebounds of the player's own team's misses. |
| `defensive_rebounds` | Int64 | Rebounds of the opponent's misses. |
| `field_goal_pct` | Float64 | Field goals made per attempt, as a 0-1 fraction. |
| `three_point_field_goal_pct` | Float64 | Three-pointers made per attempt, as a 0-1 fraction. |
| `free_throw_pct` | Float64 | Free throws made per attempt, as a 0-1 fraction. |
| `effective_field_goal_pct` | Float64 | Field goal percentage with a three counted as one and a half makes, as a fraction (1.5 at most). |
| `true_shooting_pct` | Float64 | Points per two shooting attempts, where an attempt is a field goal attempt or 0.44 of a free throw attempt. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If a needed column is missing, or `summary_level` or `season_type` is not one of the above. |

**Example**

```python
import polars as pl
from sportsdataverse.wbb import calculate_wbb_player_stats, load_wbb_pbp
stats = calculate_wbb_player_stats(load_wbb_pbp([2025]))
print(stats.head())

# Game logs from the regular season

logs = calculate_wbb_player_stats(load_wbb_pbp([2025]), summary_level="game", season_type="regular")

# Best shooters with 200 attempts (one line)

stats.filter(pl.col("field_goals_attempted") >= 200).sort("true_shooting_pct", descending=True).head()
```

### calculate_wbb_team_stats {#calculate_wbb_team_stats}

`calculate_wbb_team_stats(pbp: 'pl.DataFrame', *, summary_level: 'str' = 'season', season_type: 'str' = 'both', return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Add up box-score stats, possessions, ratings and the four factors for each women's college basketball team from play-by-play.

A team's rebounds include the ones credited to the team itself, as its box score does, but not a rebound after
a missed first free throw.

`fouls` leaves technical fouls out; recent college box scores add them in, so there it is `fouls +
technical_fouls`.

Ratings are points per 100 possessions, counted from the feed's `possession_number`.

Play-by-play before 2009 records no turnovers or blocks and misses many assists and steals. Turnovers and
blocks are null there, and so are possessions and every rate that needs them. 2009 has about 40% of the
turnovers.

A basket the feed calls a three counts as a two when the score rose by two.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | Plays from `sportsdataverse.wbb.load_wbb_pbp`, each game's in the order they came. The published plays are already cleaned, so nothing has to run first. |
| `summary_level` | `str` | `'season'` | `"season"` for one row per team and season, or `"game"` for one per game. |
| `season_type` | `str` | `'both'` | `"regular"`, `"postseason"` (the NCAA tournament and the other national ones; conference tournaments are `"regular"`) or `"both"`. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. Defaults to `False`. |

**Returns**

One row per team, best net rating first. `opponent_` columns are the other side's; percentages are fractions. Game rows have `game_id`, `game_date`, `season_type` and the opponent in place of `games`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, by the year it ends. |
| `team_id` | Int64 | ESPN team id of the team the row is for. |
| `team` | String | Name of the team as the plays write it. |
| `team_abbreviation` | String | Team's abbreviation as ESPN writes it. |
| `games` | Int64 | Games with plays in the frame. |
| `points` | Int64 | Points scored from field goals and free throws. |
| `opponent_points` | Int64 | Points the opponents scored. |
| `possessions` | Int64 | Possessions, counted from the feed's possession numbers. Null before 2009. |
| `opponent_possessions` | Int64 | Possessions the opponents had. |
| `offensive_rating` | Float64 | Points scored per 100 possessions. |
| `defensive_rating` | Float64 | Points allowed per 100 opponent possessions. |
| `net_rating` | Float64 | Offensive rating minus defensive rating. |
| `rebounds` | Int64 | Offensive and defensive rebounds together, including those credited to the team itself. |
| `offensive_rebounds` | Int64 | Rebounds of the team's own misses, including those credited to the team itself. |
| `defensive_rebounds` | Int64 | Rebounds of the opponent's misses, including those credited to the team itself. |
| `assists` | Int64 | Baskets assisted, from the assisting player the feed names. |
| `steals` | Int64 | Balls stolen from the opponent, credited on the opponent's turnover. |
| `blocks` | Int64 | Opponent field goal attempts blocked. Null before 2009, when the plays do not record them. |
| `turnovers` | Int64 | Turnovers by players and by the team itself, such as a shot clock violation. Null before 2009, when the plays do not record them. |
| `team_turnovers` | Int64 | Turnovers charged to the team itself and to no player; part of turnovers. |
| `fouls` | Int64 | Personal fouls committed, without technical fouls. |
| `technical_fouls` | Int64 | Technical fouls called, kept apart from fouls. |
| `field_goals_made` | Int64 | Field goals made, threes included. |
| `field_goals_attempted` | Int64 | Field goal attempts, threes included. |
| `three_point_field_goals_made` | Int64 | Three-point field goals made, from the play's text. |
| `three_point_field_goals_attempted` | Int64 | Three-point attempts, missed ones included. |
| `free_throws_made` | Int64 | Free throws made, technical free throws included. |
| `free_throws_attempted` | Int64 | Free throw attempts, technical free throws included. |
| `field_goal_pct` | Float64 | Field goals made per attempt, as a 0-1 fraction. |
| `three_point_field_goal_pct` | Float64 | Three-pointers made per attempt, as a 0-1 fraction. |
| `free_throw_pct` | Float64 | Free throws made per attempt, as a 0-1 fraction. |
| `effective_field_goal_pct` | Float64 | Field goal percentage with a three counted as one and a half makes, as a fraction (1.5 at most). |
| `true_shooting_pct` | Float64 | Points per two shooting attempts, where an attempt is a field goal attempt or 0.44 of a free throw attempt. |
| `opponent_effective_field_goal_pct` | Float64 | Effective field goal percentage the team allowed, as a fraction (1.5 at most). |
| `turnover_pct` | Float64 | Turnovers per play that ends a possession (field goal attempts, 0.44 of free throw attempts and turnovers), as a 0-1 fraction. |
| `offensive_rebound_pct` | Float64 | Share of the rebounds at the basket the team shoots at that the team took, as a 0-1 fraction. |
| `defensive_rebound_pct` | Float64 | Share of the rebounds at the basket the team defends that it took, as a 0-1 fraction. |
| `free_throw_rate` | Float64 | Free throw attempts per field goal attempt. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If a needed column is missing, or `summary_level` or `season_type` is not one of the above. |

**Example**

```python
import polars as pl
from sportsdataverse.wbb import calculate_wbb_team_stats, load_wbb_pbp
stats = calculate_wbb_team_stats(load_wbb_pbp([2025]))
print(stats.select("team", "offensive_rating", "defensive_rating", "net_rating").head())

# One row per team and game

games = calculate_wbb_team_stats(load_wbb_pbp([2025]), summary_level="game")

# Best offensive rebounding teams (one line)

stats.sort("offensive_rebound_pct", descending=True).head()
```

### complete_weighted_avg {#complete_weighted_avg}

`complete_weighted_avg(mutable_acc: 'LineupStatSet', harmonic_weighting: 'bool' = False, regress_diffs: 'float' = 0.0) -> 'None'`

Finish a `weighted_avg` accumulator into true weighted averages.

Faithful port of `LineupUtils.completeWeightedAvg` (`LineupUtils.ts:752`).
Mutates `mutable_acc` in place and returns `None`, mirroring the
upstream `void` + mutable-arg contract. Recomputes the per-field weight
tables from `mutable_acc` itself (`getSimpleWeights(mutableAcc, 1,
regressDiffs)` -- note the `default_val=1`, unlike `weighted_avg`'s
`default_val=0`), then, unless `harmonic_weighting` is set, calls
`_recalculate_play_type_poss` to fix up the transition/scramble
possession fields that `weighted_avg` skipped. Finally divides every
non-ignored field's accumulated weighted sum by its matching weight
total (shot-type / `ppp_totals` / `orb_totals` / `fta_totals` /
`ast_totals` / generic FGA fallback); `total_*` and `SUM_FIELDS`
fields are left untouched (they are already true totals, not sums to be
averaged). `off_ftr` / `def_ftr` get a special non-`harmonic_weighting`
recompute straight from the accumulated `total_{off|def}_fta` rather
than dividing their own weighted sum.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `mutable_acc` | `LineupStatSet` |  | The `weighted_avg`-accumulated `LineupStatSet` to finish in place. Every field with a non-`total_`/`SUM_FIELDS` key is converted from a weighted sum to a weighted average. |
| `harmonic_weighting` | `bool` | `False` | When `True`, skips the `_recalculate_play_type_poss` fixup and uses a harmonic-style division for `off_ftr`/`def_ftr` instead of the totals-based recompute. Matches the upstream default (`False`) used by `calculate_aggregated_lineup_stats`. |
| `regress_diffs` | `float` | `0.0` | Forwarded to `_get_simple_weights` -- regression toward ~1000 possessions for on/off diff calculations. Defaults to `0.0` (no regression), matching `calculate_aggregated_lineup_stats`'s call site. |

**Returns**

None. `mutable_acc` is mutated in place.

**Raises**

| Exception | Description |
|---|---|
| `NotImplementedError` | If `mutable_acc` carries a `game_info` key -- that finishing branch is deliberately deferred (see module docstring). Not reachable via `calculate_aggregated_lineup_stats` today since `weighted_avg` already raises before a `game_info` key can land on the accumulator. |

**Example**

```python
from sportsdataverse.mbb.mbb_lineup_stats import weighted_avg, complete_weighted_avg

acc: dict = {}
for lineup in lineups:
    weighted_avg(acc, lineup)
complete_weighted_avg(acc)
print(acc["off_ppp"]["value"])  # now a true weighted average
```

### concurrent_event_handler {#concurrent_event_handler}

`concurrent_event_handler(clumps: 'Iterable[ConcurrentClump]') -> 'list[ConcurrentClump]'`

Batch a stream of singleton/boundary clumps into merged

concurrent-event clumps (`Concurrency.concurrent_event_handler` +
`StateUtils.foldLeft`'s clumping machinery -- see the module docstring for the full batching-predicate
breakdown and the post-game-break singleton port trap).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `clumps` | `Iterable[ConcurrentClump]` |  | An ordered stream of `ConcurrentClump`\ s, each either a singleton raw event (`evs=[ev]`) or a lineup-boundary marker (`evs=[]`, `lineups=[lineup]`), e.g. from `lineup_as_raw_clumps`. |

**Returns**

The merged clumps, each an in-order concatenation of one batch's `evs`/`lineups`.

### count_matching {#count_matching}

`count_matching(evs: 'Iterable[RawGameEvent]', side: 'DirFn', *parsers: 'Parser') -> 'int'`

Count events on one side matching any of the given parsers.

Ports the pervasive `clump.evs.collect { case side(ParseX(_)) => () }
.size` idiom (and its multi-arm `case side(ParseX(_)) => ();
case side(ParseY(_)) => ()` union form, when more than one parser is
passed -- e.g. the and-one free-throw count, which matches *either* a
made or a missed free throw on the same event).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `evs` | `Iterable[RawGameEvent]` |  | The events to scan. |
| `side` | `DirFn` |  | `~sportsdataverse.mbb.mbb_ncaa_models.PossessionEvent .attacking_team` or `.defending_team`, selecting which raw string (if any) to test per event. |

**Returns**

The count of matching events.

### get_stats_diff {#get_stats_diff}

`get_stats_diff(stat_set1: 'LineupStatSet', stat_set2: 'LineupStatSet', off_title: 'str', def_title: 'str | None' = None) -> 'LineupStatSet'`

Straight (unweighted) field-by-field diff of two team stat sets.

Faithful port of `LineupUtils.getStatsDiff` (`LineupUtils.ts:185`).
For every field on `stat_set1`, subtracts the matching field's
`value` (and, when both sides carry one, `old_value`) from
`stat_set2`. No possession weighting or regression -- this is a raw
subtraction, unlike `weighted_avg` / `complete_weighted_avg`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `stat_set1` | `LineupStatSet` |  | The "from" team stat set (e.g. this team). |
| `stat_set2` | `LineupStatSet` |  | The "to subtract" team stat set (e.g. the opponent, or a prior period). |
| `off_title` | `str` |  | Written into the result's `off_title` field verbatim. |
| `def_title` | `str \| None` | `None` | Written into the result's `def_title` field verbatim (`None` when omitted, mirroring the upstream optional arg). |

**Returns**

A new `LineupStatSet`: one `{"value": ..., "old_value": ..., "override": ...}` dict per field present on `stat_set1`, plus `off_title` / `def_title`. A field becomes `None` (the JS `undefined` analog) instead of a diff dict when either side is missing a `value` -- e.g. because that field was never populated for one of the two stat sets.

**Example**

```python
from sportsdataverse.mbb.mbb_lineup_stats import get_stats_diff

diff = get_stats_diff(team_a, team_b, "Team A", "Team B")
print(diff["off_ppp"]["value"])  # team_a.off_ppp - team_b.off_ppp
```

### incorporate_height {#incorporate_height}

`incorporate_height(height_in: 'float', confs: 'list[float]') -> 'list[float]'`

Reweight positional confidences by height (Bayesian-ish height prior).

Faithful port of `PositionUtils.incorporateHeight`
(`PositionUtils.ts:346-368`; see `build_height_adj_probs` in the
linked hoop-explorer blog post). For each position `i` it computes a
height-plausibility mass `cdf(height + 1) - cdf(height - 1)` under
`N(mean_i, sqrt2 * std_i)` (the `sqrt2` "height dampening" widens the
variance so the effect is not too aggressive), multiplies it into the
prior confidence, and renormalizes.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `height_in` | `float` |  | Player height in inches. |
| `confs` | `list[float]` |  | The five raw (pre-height) confidences, in `TRAD_POS_LIST` order. |

**Returns**

The five height-adjusted confidences, renormalized to sum to 1 (the `sum_product or 1` guard makes a degenerate all-zero product a no-op rather than a divide-by-zero -- see module landmine index item 1).

**Example**

```python
from sportsdataverse.mbb.mbb_positions import incorporate_height
incorporate_height(81, [0.03, 0.19, 0.49, 0.09, 0.18])
```

### inject_luck {#inject_luck}

`inject_luck(mutable_stats: 'LineupStatSet', off_luck: 'OffLuckAdjustmentDiags | None', def_luck: 'DefLuckAdjustmentDiags | None') -> 'None'`

Reversibly mutate a stat set in place with luck-adjustment deltas.

Faithful port of `LuckUtils.injectLuck` (`LuckUtils.ts:534-650`).
Works on a team, lineup, or player stat dict -- only the fields already
present on `mutable_stats` are touched (see
`_override_mutable_val`'s object-presence gate), so calling this
on a stat set that doesn't carry a given field (e.g. a bare
`{"key": ..., "doc_count": 0}` placeholder) is a safe no-op for that
field. Passing `off_luck=None, def_luck=None` resets every field this
function has ever touched back to its pre-luck value (see the module
docstring's landmine list for the exact mechanics, including the
absolute-vs-delta distinction on `def_3p`/`oppo_def_3p`).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `mutable_stats` | `LineupStatSet` |  | The stat-set dict to mutate in place. May be a team/lineup stat set (carries `off_net`/`off_raw_net`/no `oppo_total_def_3p_made`) or a player stat set (carries `oppo_total_def_3p_made`, gating the extra `oppo_def_3p` recompute -- see the module docstring's landmine #2). |
| `off_luck` | `OffLuckAdjustmentDiags \| None` |  | The output of `calc_off_team_luck_adj` / `calc_off_player_luck_adj`, or `None` to omit/reset the offensive-side fields. |
| `def_luck` | `DefLuckAdjustmentDiags \| None` |  | The output of `calc_def_team_luck_adj` / `calc_def_player_luck_adj`, or `None` to omit/reset the defensive-side fields. |

**Returns**

`None` -- this function mutates `mutable_stats` in place (TS `injectLuck` likewise returns nothing).

**Example**

```python
from sportsdataverse.mbb.mbb_luck import (
    calc_off_team_luck_adj, calc_def_team_luck_adj, inject_luck,
)

off_luck = calc_off_team_luck_adj(sample_team_on, sample_players_on, base_team, base_players_map, 100.0)
def_luck = calc_def_team_luck_adj(sample_team_off, base_team, 100.0)
inject_luck(sample_team_on, off_luck, def_luck)
print(sample_team_on["off_3p"])

# Reset back to the pre-luck values

inject_luck(sample_team_on, None, None)
```

### lineup_as_raw_clumps {#lineup_as_raw_clumps}

`lineup_as_raw_clumps(lineup: 'LineupEvent') -> 'Iterator[ConcurrentClump]'`

Turn one lineup's raw events into unprocessed singleton clumps, plus a

trailing lineup-boundary marker (`Concurrency.lineup_as_raw_clumps`).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `lineup` | `LineupEvent` |  | The lineup event to expand. |

**Returns**

One `ConcurrentClump([ev])` per raw event (in order), then a final `ConcurrentClump([], [lineup])` boundary marker.

### lineup_balancer {#lineup_balancer}

`lineup_balancer(lineups: 'list[LineupEvent]', team_stats: 'PossCalcFragment', opponent_stats: 'PossCalcFragment', clump: 'ConcurrentClump', prev_clump: 'ConcurrentClump') -> 'list[LineupEvent]'`

Attribute this clump's possessions to the candidate lineup(s)

(`PossessionUtils.assign_to_right_lineup.lineup_balancer`).

A single candidate just receives the whole clump's possessions. Multiple
candidates (a lineup change landing mid-clump) are split via a greedy
round-robin: for each direction, rank lineups by an "approximate" possession
count computed from just that lineup's own raw events at the clump's
minute, then hand out possessions one at a time to whichever lineup
currently has the highest remaining approximate share.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `lineups` | `list[LineupEvent]` |  | The candidate lineups (already updated with any running state total from `assign_to_right_lineup`). |
| `team_stats` | `PossCalcFragment` |  | This clump's team-direction fragment. |
| `opponent_stats` | `PossCalcFragment` |  | This clump's opponent-direction fragment. |
| `clump` | `ConcurrentClump` |  | The merged clump being assigned. |
| `prev_clump` | `ConcurrentClump` |  | The previous merged clump (only used for the first candidate's approximate stats -- see below). |

**Returns**

New lineup copies with `num_possessions` incremented.

### lineup_fixer {#lineup_fixer}

`lineup_fixer(lineups: 'list[LineupEvent]') -> 'list[LineupEvent]'`

Clamp obviously-broken possession counts (``PossessionUtils

.assign_to_right_lineup.lineup_fixer`).

For both `team_stats` and `opponent_stats` independently: a lineup
that scored (`pts > 0``) but was attributed zero-or-fewer possessions
is clamped to exactly 1 (you can't score on zero possessions); any
still-negative possession count is clamped to 0.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `lineups` | `list[LineupEvent]` |  | The lineups to fix (already balanced). |

**Returns**

New lineup copies with clamped `num_possessions`.

### lineup_to_team_report {#lineup_to_team_report}

`lineup_to_team_report(lineup_report: 'LineupStatSet', inc_replacement: 'bool' = False, regress_diffs: 'float' = 0.0, rep_on_off_diag_mode: 'int' = 0) -> 'LineupStatSet'`

Build per-player on/off splits out of a team's lineups.

Faithful port of `LineupUtils.lineupToTeamReport` (`LineupUtils.ts:277`).
For every distinct player across `lineup_report["lineups"]`, partitions
the team's lineups into ON (the player was on the floor) and OFF (they
weren't) buckets, merging each bucket via `weighted_avg` /
`complete_weighted_avg`. Also builds a `teammates` map of
possession overlap with every other player, and -- when
`inc_replacement=True` -- a "replacement" on-minus-off composite via
`_combine_replacement_on_off`.

Lineups whose `key` is the empty string are skipped in the
on/off-partition loop (workaround for an upstream data issue, tracked
as upstream issue #53) but still contribute to the player roster.
Every lineup's `rapmRemove` key (if present, e.g. left over from a
prior `calculate_aggregated_lineup_stats` call sharing the same
input list) is deleted as a side effect while building the roster --
`lineup_to_team_report` itself never consults `rapmRemove`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `lineup_report` | `LineupStatSet` |  | `{"lineups": [...], "avgOff": ..., "error_code": ...}` -- the per-team lineup list plus metadata (mirrors upstream's `LineupStatsModel`). Only `lineups` and `error_code` are consumed here. |
| `inc_replacement` | `bool` | `False` | When `True`, additionally builds each player's `replacement` on-minus-off composite (more expensive -- scans every OFF lineup against every ON lineup for a 4-of-5-shared- players complement match). |
| `regress_diffs` | `float` | `0.0` | Forwarded to `_combine_replacement_on_off`'s final `complete_weighted_avg` call -- regression toward ~1000 possessions for the replacement diff (only meaningful when `inc_replacement=True`). |
| `rep_on_off_diag_mode` | `int` | `0` | When `> 0`, retains diagnostic detail (`myLineups` on each player's replacement entry, plus `lineupUsage` bookkeeping) instead of discarding it after use. |

**Returns**

`{"playerMap": {code: id}, "players": [...], "error_code": ...}`. Each entry in `players` is `{"playerId", "playerCode", "teammates", "on", "off", "replacement"}` -- `on`/`off` are finished `LineupStatSet` averages (or, for a player who's always ON, an all-zero `off`); `replacement` is `None` unless `inc_replacement=True`.

**Raises**

| Exception | Description |
|---|---|
| `NotImplementedError` | Propagated from `weighted_avg` / `complete_weighted_avg` if any lineup carries a `game_info` key -- not exercised by this module's oracle fixtures (see module docstring). |

**Example**

```python
from sportsdataverse.mbb.mbb_lineup_stats import lineup_to_team_report

report = lineup_to_team_report({"lineups": buckets, "error_code": None})
for player in report["players"]:
    print(player["playerId"], player["on"]["off_poss"]["value"])

# With replacement (on-minus-off) splits

report = lineup_to_team_report(
    {"lineups": buckets, "error_code": None},
    inc_replacement=True,
    regress_diffs=-500,
)
```

### ncaa_wbb_lineups {#ncaa_wbb_lineups}

`ncaa_wbb_lineups(pbp: 'pl.DataFrame', *, include_transition: 'bool' = False, fix_tip_in: 'bool' = True, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Aggregate WBB play-by-play into per-lineup stats (wbigballR `get_lineups`).

Pure delegation to
`sportsdataverse.mbb.mbb_ncaa_lineups.ncaa_mbb_lineups` — see it
for the algorithm, column contract, and the `fix_tip_in` vocab fix.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | Play-by-play frame in the sdv-py 35-column snake_case bigballR contract (`ncaa_wbb_game_pbp` output). |
| `include_transition` | `bool` | `False` | Append the transition and half-court splits using the supplied possession and substitution timing, without reordering events that share a quarter clock. |
| `fix_tip_in` | `bool` | `True` | Count the real `"Tip In"` vocabulary (default); False reproduces R's `"Tip-In"` bug for oracle parity. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per lineup+team; see the MBB sibling for the column contract.

| col_name | type | description |
|---|---|---|
| `p1` | String | First player of the on-court five, after the five names are sorted byte-wise alphabetically so a given lineup always fills p1–p5 in the same order. |
| `p2` | String | Second player of the on-court five, in byte-wise alphabetical order of the five names. |
| `p3` | String | Third player of the on-court five, in byte-wise alphabetical order of the five names. |
| `p4` | String | Fourth player of the on-court five, in byte-wise alphabetical order of the five names. |
| `p5` | String | Fifth player of the on-court five, in byte-wise alphabetical order of the five names. |
| `team` | String | Team-side label or team identifier. |
| `mins` | Float64 | Total minutes the lineup was on the floor, summed from play-by-play event lengths (seconds divided by 60), with substitution rows excluded. |
| `o_mins` | Float64 | Minutes the lineup was on the floor during its team's offensive possessions. |
| `d_mins` | Float64 | Minutes the lineup was on the floor during the opponent's possessions. |
| `o_poss` | Float64 | Number of distinct offensive possessions the lineup played, counted by unique game id plus possession number. |
| `d_poss` | Float64 | Number of distinct defensive (opponent) possessions the lineup played, counted by unique game id plus possession number. |
| `ortg` | Float64 | Offensive rating: points scored per 100 offensive possessions (pts / o_poss * 100), rounded to 3 decimals; 0 when undefined. |
| `drtg` | Float64 | Defensive rating: points allowed per 100 defensive possessions (d_pts / d_poss * 100), rounded to 3 decimals; 0 when undefined. |
| `netrtg` | Float64 | Net rating: offensive rating minus defensive rating, computed from the unrounded ratings and then rounded to 3 decimals. |
| `pts` | Float64 | Points scored. |
| `d_pts` | Float64 | Points scored by the opponent while the lineup was on the floor. |
| `fga` | Float64 | Field goal attempts. |
| `d_fga` | Float64 | Two- and three-point field goal attempts by the opponent while the lineup was on the floor. |
| `fgm` | Float64 | Field goals made. |
| `d_fgm` | Float64 | Two- and three-point field goals made by the opponent while the lineup was on the floor. |
| `tpa` | Float64 | Three-point attempts by the lineup's team while the lineup was on the floor. |
| `d_tpa` | Float64 | Three-point attempts by the opponent while the lineup was on the floor. |
| `tpm` | Float64 | Three-pointers made by the lineup's team while the lineup was on the floor. |
| `d_tpm` | Float64 | Three-pointers made by the opponent while the lineup was on the floor. |
| `fta` | Float64 | Free throw attempts. |
| `d_fta` | Float64 | Free throw attempts by the opponent while the lineup was on the floor. |
| `ftm` | Float64 | Free throws made. |
| `d_ftm` | Float64 | Free throws made by the opponent while the lineup was on the floor. |
| `rima` | Float64 | Rim shot attempts by the lineup's team, meaning events whose type is in the rim-shot set (layups, dunks and similar), with tip-ins included by default. |
| `d_rima` | Float64 | Rim shot attempts by the opponent while the lineup was on the floor. |
| `rimm` | Float64 | Made rim shots by the lineup's team while the lineup was on the floor. |
| `d_rimm` | Float64 | Made rim shots by the opponent while the lineup was on the floor. |
| `orb` | Float64 | Offensive rebounds by the lineup's team while the lineup was on the floor. |
| `d_orb` | Float64 | Offensive rebounds by the opponent while the lineup was on the floor. |
| `drb` | Float64 | Defensive rebounds by the lineup's team while the lineup was on the floor. |
| `d_drb` | Float64 | Defensive rebounds by the opponent while the lineup was on the floor. |
| `blk` | Float64 | Blocks. |
| `d_blk` | Float64 | Blocked shots credited to the opponent while the lineup was on the floor, i.e. the lineup's own shots that were blocked. |
| `to` | Float64 | To. |
| `d_to` | Float64 | Turnovers committed by the opponent while the lineup was on the floor. |
| `ast` | Float64 | Assists. |
| `d_ast` | Float64 | Opponent events with a secondary player listed, counted as assists, while the lineup was on the floor. |
| `e_poss` | Float64 | Estimated possessions: the average of the team's and the opponent's rounded FGA + weighted FTA − ORB + TO totals. |
| `fg_pct` | Float64 | Field goal percentage (0-1). |
| `d_fg_pct` | Float64 | Opponent field goal percentage (d_fgm / d_fga) as a 0–1 fraction, rounded to 3 decimals; 0 when there were no attempts. |
| `tpp` | Float64 | Three-point percentage (tpm / tpa) as a 0–1 fraction, rounded to 3 decimals; 0 when there were no attempts. |
| `d_tpp` | Float64 | Opponent three-point percentage (d_tpm / d_tpa) as a 0–1 fraction; 0 when there were no attempts. |
| `ftp` | Float64 | Free throw percentage (ftm / fta) as a 0–1 fraction, rounded to 3 decimals; 0 when there were no attempts. |
| `d_ftp` | Float64 | Opponent free throw percentage (d_ftm / d_fta) as a 0–1 fraction; 0 when there were no attempts. |
| `efg_pct` | Float64 | Effective field goal percentage, (fgm + 0.5 * tpm) / fga, as a 0–1 fraction rounded to 3 decimals. |
| `d_efg_pct` | Float64 | Opponent effective field goal percentage, (d_fgm + 0.5 * d_tpm) / d_fga, as a 0–1 fraction. |
| `ts_pct` | Float64 | True shooting percentage (0-1). |
| `d_ts_pct` | Float64 | Opponent true shooting percentage, (d_pts / 2) / (d_fga + 0.475 * d_fta), as a fraction rounded to 3 decimals. |
| `rim_pct` | Float64 | Rim shooting percentage (rimm / rima) as a 0–1 fraction; 0 when there were no rim attempts. |
| `d_rim_pct` | Float64 | Opponent rim shooting percentage (d_rimm / d_rima) as a 0–1 fraction; 0 when there were no rim attempts. |
| `mid_pct` | Float64 | Mid-range shooting percentage: (fgm − rimm − tpm) / (fga − rima − tpa), as a 0–1 fraction. |
| `d_mid_pct` | Float64 | Opponent mid-range shooting percentage: (d_fgm − d_rimm − d_tpm) / (d_fga − d_rima − d_tpa). |
| `tp_rate` | Float64 | Share of field goal attempts that were three-pointers (tpa / fga), rounded to 3 decimals. |
| `d_tp_rate` | Float64 | Share of opponent field goal attempts that were three-pointers (d_tpa / d_fga). |
| `rim_rate` | Float64 | Share of field goal attempts taken at the rim (rima / fga), rounded to 3 decimals. |
| `d_rim_rate` | Float64 | Share of opponent field goal attempts taken at the rim (d_rima / d_fga). |
| `mid_rate` | Float64 | Share of field goal attempts that were mid-range, (fga − rima − tpa) / fga. |
| `d_mid_rate` | Float64 | Share of opponent field goal attempts that were mid-range, (d_fga − d_rima − d_tpa) / d_fga. |
| `ft_rate` | Float64 | Ft rate. |
| `d_ft_rate` | Float64 | Opponent free throw rate: opponent free throw attempts per field goal attempt (d_fta / d_fga). |
| `ast_rate` | Float64 | Assisted share of made field goals (ast / fgm), rounded to 3 decimals. |
| `d_ast_rate` | Float64 | Assisted share of opponent made field goals (d_ast / d_fgm). |
| `to_rate` | Float64 | To rate. |
| `d_to_rate` | Float64 | Opponent turnovers per defensive possession (d_to / d_poss), rounded to 3 decimals. |
| `blk_rate` | Float64 | Share of opponent field goal attempts blocked by the lineup's team (blk / d_fga). |
| `o_blk_rate` | Float64 | Share of the team's own field goal attempts that were blocked by the opponent (d_blk / fga). |
| `orb_pct` | Float64 | Offensive rebound percentage. |
| `drb_pct` | Float64 | Defensive rebound percentage. |
| `time_per_poss` | Float64 | Average length of the lineup's offensive possessions in seconds (o_mins / o_poss * 60). |
| `d_time_per_poss` | Float64 | Average length of the opponent's possessions against the lineup in seconds (d_mins / d_poss * 60). |

**Example**

```python
from sportsdataverse.wbb.wbb_ncaa_lineups import ncaa_wbb_lineups
lineups = ncaa_wbb_lineups(pbp)
print(lineups.shape)
```
