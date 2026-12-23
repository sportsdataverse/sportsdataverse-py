"""Every committed capture of every native endpoint that has a parser, by the capture tooling's conventions.

One enumeration shared by ``tests/codegen/test_native_schema_sweep.py`` (which re-derives each
``schemas/native/<stem>/<short>.yaml`` from its captures) and ``tools/pr_data_diff.py`` (which profiles
every parser on the same captures at a PR's base and head), so the two can never drift apart.

Captures are found by the conventions the capture tooling writes: ``native_fixture_map.yaml``,
``tests/fixtures/<stem>/<short>.json``, ``.../endpoints/<short>.json`` and the nba_stats overrides. A
capture saved under any other name is listed in ``native_capture_index.yaml``.
"""

from __future__ import annotations

import functools
from pathlib import Path
from typing import Dict, List, NamedTuple, Tuple, Union

import yaml

from tools.codegen import gen_nba_stats, generate, spec

ROOT = Path(__file__).resolve().parents[2]
NATIVE = ROOT / "tools/codegen/schemas/native"
FIX = ROOT / "tests/fixtures"
# {stem: {file: short}}; a file that feeds several endpoints names a list of shorts.
NATIVE_FIXTURE_MAP: Dict[str, Dict[str, Union[str, List[str]]]] = (
    yaml.safe_load((ROOT / "tools/codegen/native_fixture_map.yaml").read_text(encoding="utf-8")) or {}
)
# {stem: {short: path under tests/fixtures/}}
CAPTURE_INDEX: Dict[str, Dict[str, str]] = yaml.safe_load(
    (ROOT / "tools/codegen/native_capture_index.yaml").read_text(encoding="utf-8")
)
_PARAMS = spec.load_parameters(generate.ENDPOINTS / "parameters.yaml")


class NativeCase(NamedTuple):
    """One (endpoint, committed capture) pair: ``stem``/``short`` name the endpoint, ``cap`` the capture."""

    stem: str
    short: str
    cap: Path


@functools.lru_cache(maxsize=None)
def api(stem: str) -> spec.FlatApi:
    """The parsed ``endpoints/<stem>.yaml``."""
    return spec.load_flat_api(generate.ENDPOINTS / f"{stem}.yaml", _PARAMS)


def stems() -> List[str]:
    """Every native stem with a ``schemas/native/<stem>/`` directory, sorted."""
    return sorted(p.name for p in NATIVE.iterdir() if p.is_dir())


def parsed_endpoints() -> List[Tuple[str, str, str]]:
    """``(stem, short, parser)`` of every endpoint that names a parser, captured or not, over every native API YAML."""
    flat = [p.stem for p in sorted(generate.ENDPOINTS.glob("*.yaml")) if "\nparser_module:" in p.read_text("utf-8")]
    return [(stem, e.short, e.parser) for stem in flat for e in api(stem).endpoints if e.parser]


def captures(stem: str, short: str) -> List[Path]:
    """Every committed capture of ``stem``/``short``, by the conventions the capture tooling writes."""
    mapped = (NATIVE_FIXTURE_MAP.get(stem) or {}).items()
    found = [FIX / stem / f for f, s in mapped if short in ([s] if isinstance(s, str) else s)]
    found += [FIX / stem / f"{short}.json", FIX / stem / "endpoints" / f"{short}.json"]
    if stem in gen_nba_stats.STEMS:
        found.append(gen_nba_stats.capture_path(stem, short))
    if short in CAPTURE_INDEX.get(stem, {}):
        found.append(FIX / CAPTURE_INDEX[stem][short])
    return sorted({p for p in found if p.exists()})


def cases() -> List[NativeCase]:
    """One :class:`NativeCase` per committed capture of every schema'd endpoint whose YAML names a parser."""
    out: List[NativeCase] = []
    for stem in stems():
        by_short = {e.short: e for e in api(stem).endpoints}
        for f in sorted((NATIVE / stem).glob("*.yaml")):
            ep = by_short.get(f.stem)
            if ep is None or not ep.parser:
                continue
            out.extend(NativeCase(stem, f.stem, cap) for cap in captures(stem, f.stem))
    return out
