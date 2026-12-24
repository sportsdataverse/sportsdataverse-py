<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [`mlb_chadwick_register` fixtures](#mlb_chadwick_register-fixtures)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# `mlb_chadwick_register` fixtures

Verbatim slices of two Chadwick Baseball Bureau register shards, used by
`tests/mlb/test_mlb_people_register.py` so `load_mlb_chadwick_register()` runs offline.
The register is published under ODC-By 1.0 (Chadwick Baseball Bureau,
<https://github.com/chadwickbureau/register>).

| File | Provenance | Rows | sha256 |
|---|---|---|---|
| `people-e.csv` | header + 2 verbatim lines of `data/people-e.csv` at register commit `ba48ce1` (2026-11-01): Ichiro Suzuki (`key_mlbam` 400085, `key_fangraphs` 1101) and the shard's first row (no `key_mlbam`) | 2 | `bf41a1276c1186567341f8a2fa033e8bb1a3ba2cb3366ee15c46c31dc86e6ed4` |
| `people-f.csv` | header + 3 verbatim lines of `data/people-f.csv` at the same commit: Mike Trout (`key_mlbam` 545361), the shard's first row (no `key_mlbam`) and file line 1442, Motohiro Shima (zero-padded `key_npb` `01905114`) | 3 | `cecf2a3ceebd1f015e1556377bbaa93f2d1e01eea1842ca37b232e0f99d7b999` |
| `names.csv` | header + first 5 lines of `data/names.csv` at commit `836c6e8` (2026-12-02) | 5 | `dc5bfdcf991c2ce31b6fb30a4884ef378b2528ea31ef1359797600759867994d` |
| `countries.csv` | header + first 5 lines of `data/countries.csv` at commit `836c6e8` (2026-12-02) | 5 | `d0fd293dcaff044ba5c1d79a933cdcb1e28030255cd803935f229568affb13f3` |
| `links.csv` | header + first 5 lines of `data/links.csv` at commit `836c6e8` (2026-12-02) | 5 | `ebbcca4a83f08b04c7c31c4958597d7d08474e4b12f9ca4d164f87207563a123` |
| `lookup-sample.csv` | header + every line of the register read on 2026-12-24 whose last name is Trout, Acuña, Griffey, Ohtani, Yastrzemski or Judge | 86 | `501fc2da85c4c55c661fd15676edf48e865730c0144a1b3f4f326b98ba9496f5` |
| `lookup-expected.json` | name and id lookups with the `key_mlbam` each must find in `lookup-sample.csv` | n/a | `e66b293ec02c547ac185ed5274fd79dcce1f552ce96d330942254c26647abc37` |

The test serves the other 14 shards as the real header line with no rows. Captured 2026-11-26.

Id dtypes as loaded: `key_mlbam`, `key_fangraphs` Int64; every other `key_*` Utf8 (`key_npb` is
zero-padded upstream: 331 of its values start with `0`).
Full register at capture: 527,990 people, 137,320 with `key_mlbam` (no duplicate `key_mlbam`),
`key_person` unique.
