---
title: Metric registry
sidebar_label: Metric registry
sidebar_position: 3
description: "The metric registry: one YAML source for how each published metric is named, defined and rendered across sportsdataverse packages."
---

# Metric registry

`sportsdataverse/registry/metrics.yaml` is the one source for how a published
football metric is *displayed*: its label, short label, axis label, number
format, polarity, family, qualifier, glossary slug and per-basis variants. Game
on Paper and the web platform generate their TypeScript copies from it, so a
label or a "lower is better" rule changes in one place. Descriptions are not
here; they stay in `manual_column_descriptions.yaml`.

## The file

One entry per **base** metric (`EPAplay`, `success`, `havoc`, ...), in a
constrained YAML the package reads without PyYAML (PyYAML is a dev-only
dependency, so the wheel cannot use it; the test suite pins the reader against
PyYAML on the real file):

```yaml
- key: EPAplay
  label: EPA/Play
  short: EPA/Play
  axis: EPA per play
  format: num2
  polarity: higher
  family: efficiency
  qualifier: null
  glossary_slug: null
  variants:
    total: TEPA
    per_play: EPAplay
    per_game: EPAgame
    per_drive: EPAdrive
```

| key | meaning |
| --- | --- |
| `key` | the base column name, as the producer publishes it, or `table.column` where one table gives it its own meaning (below) |
| `label` | the full title: Game on Paper's `SDV_BASE_METRIC_TITLES`, verbatim, where it has the key; otherwise written here |
| `short` | the column header; the resolver rewrites it for a phase (`EPA/Play` → `EPA/DB` / `EPA/Rush`, `SR%` → `Pass SR%`) |
| `axis` | the chart axis label |
| `format` | `num2` / `num1` / `pct1` / `int` — Game on Paper's `[1,2,2]` / `[1,2,1]` / `[100,2,1]` / `[1,2,0]` formatting triples |
| `polarity` | `higher` or `lower`, from the offense or player perspective. Transcribed from the producer's rank directions (`cfbfastR-cfb-data` `team_summaries.py`): `havoc`, `play_stuffed`, `third_down_distance` and `start_position` are `lower` |
| `family` | `efficiency`, `explosiveness`, `volume`, `tendency`, `situational`, `drive`, `adjusted`. Consumers must not color `tendency` (`passrate`, `pass_oe`, ...): style, not quality |
| `qualifier` | `dropbacks`, `carries`, `targets` or `null` — the denominator a phase-bound metric is measured against (`EPAdropback`, `line_yards`, `catchpct`) |
| `glossary_slug` | the web glossary anchor, or `null` until one exists |
| `variants` | the per-basis siblings of the same quantity (`{}` when none); every sibling lists the whole group |

A plain `- key:` list with two-space fields and a four-space `variants:` block is
the whole grammar; anything else is a loud `ValueError` from
`load_metric_registry()`, which also checks the ten keys, the enums, key
uniqueness, that every variant names a registered metric and that every table's
own entry has a general one.

### One column, two meanings

A few columns are named for the play, so what they count depends on the table.
`comp` is a passer's completions and a receiver's catches. Those tables have
their own entry beside the general one, keyed `table.column` for every league or
`league.table.column` for one:

| entry | shown as | why |
| --- | --- | --- |
| `comp` | Catches | the general entry, and the receiving tables' |
| `passing.comp` | Completions | the same column in a passing table |
| `passing_td` | Passing TDs | the general entry, and the passing tables' |
| `receiving.passing_td` | Receiving TDs | touchdowns the receiver caught |
| `att` | Attempts | the general entry; `nfl.passing` counts every pass thrown |
| `cfb.passing.att` | Attempts (no INT) | `cfb.passing` counts interceptions apart, in `pass_int` |

## The resolver

`resolve(column, table=None)` maps any published column onto its entry:

```text
base [_off | _def | _margin] [_pass | _rush] [_rank | _pct | _n | _pos_pct | _conf_pct]
```

The exact column is tried before any suffix is peeled, so a registered `X_pct`
is its own entry rather than `X` + `_pct`. Only the `adjusted` family also
accepts the prefix and infix spellings its columns use (`adj_off_epa`,
`adj_def_epa`, `net_adj_epa`, `off_strength_faced`); `def_pass_rate` resolves
to nothing.

Pass the `table` the column is in, as `league.table`, whenever you know it.
`resolve("comp", "cfb.passing")` tries `cfb.passing.comp`, then `passing.comp`,
then `comp`; without a table only the general entry answers, so a passing table's
`comp` reads "Catches". The `key` returned is the column's own name either way.
A release's name works too: `espn_cfb_passing` and `cfb_passing` are read as
`cfb.passing`, and `nfl_passing` as `nfl.passing`.

The table alone (`passing`) gives only what holds in every league.
`resolve("att", "passing")` answers "Attempts", because the college meaning
("Attempts (no INT)") belongs to `cfb.passing` and a bare `passing` doesn't say
which league it is.

The resolver returns the entry's ten keys plus `side`, `phase`,
`suffix` (each `None` when absent) and the **effective** `polarity`:

- `_def` flips the base's polarity: `third_down_distance_def` is `higher`,
  `havoc_def` is `higher`, `adj_def_epa` is `lower`.
- `_margin` (and `net_`) is always `higher`. The producer writes every margin as
  good-minus-bad (`EPAplay_off - EPAplay_def`, but `havoc_def - havoc_off` and
  `start_position_def - start_position_off`) and ranks them all descending, so
  a margin never inherits a `lower` base.
- anything else keeps the base's.

`label` and `short` are rewritten for a phase but carry no `Off` / `Def` /
`Net` side prefix; Game on Paper prepends that itself.

```python
from sportsdataverse.registry import load_metric_registry, resolve

resolve("EPAplay_off_pass_rank")
# {'key': 'EPAplay', 'label': 'EPA/Dropback', 'short': 'EPA/DB', ..., 'side': 'off',
#  'phase': 'pass', 'suffix': '_rank', 'polarity': 'higher'}
resolve("comp", "cfb.passing")["label"]  # 'Completions'
resolve("comp", "cfb.receiving")["label"]  # 'Catches'
resolve("not_a_metric")  # None
len(load_metric_registry())  # one dict per base metric, plus the tables' own entries
```

## The TypeScript module

```sh
uv run python -m sportsdataverse.registry --ts --target gop   # 4-space indent (astro)
uv run python -m sportsdataverse.registry --ts --target web   # 2-space indent (prettier)
```

Both targets export the same shape. `METRICS: Record<string, MetricEntry>` holds
the general entries, so each of its keys is a column name; `TABLE_METRICS` holds
the tables' own. `resolveMetric(column, table?): ResolvedMetric | null` reads
both and is a line-for-line port of `resolve()` (the optional `side` / `phase` / `suffix` are omitted rather than
`undefined`). The output is deterministic and headed by three comment lines:

```text
// generated by sportsdataverse.registry
// sportsdataverse 0.1.4 -- target gop. The sha256 below covers the body (...), not the whole file; ...
// sha256: <hex digest of everything below these three lines>
```

The digest covers the **body** -- everything after the three header lines --
not the whole file, so a consumer verifies its copy was regenerated rather
than hand-edited by hashing exactly that:

```ts
const lines = source.split("\n")
const expected = lines[2].replace("// sha256: ", "")
const body = lines.slice(3).join("\n") // everything after the three header lines
// sha256(body) === expected, else the file was hand-edited
```

The version line is outside the digest but inside the file, so a consumer
that diffs its committed copy against a fresh render (Game on Paper's sync
test) goes red on every sdv-py bump. That is by design: bumping the dependency
is the moment to regenerate.

Game on Paper keeps `astro/src/resources/metricRegistry.ts` honest with that
sync test; the web platform regenerates `frontend/lib/platform/metricRegistry.ts`
from a sibling sdv-py checkout and checks the body digest in its own tests.

## Adding or changing a metric

1. Edit `sportsdataverse/registry/metrics.yaml` (one entry per base metric; a
   new sibling joins every member's `variants`). A column that means something
   else in one table gets a `table.column` entry too.
2. `uv run pytest tests/test_metric_registry.py -q` — the reader/PyYAML parity,
   the enum checks and the Game on Paper title oracle all run offline.
3. Regenerate each consumer's copy with the command above and commit it there.
