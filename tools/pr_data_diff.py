"""Profile every parser on the committed fixtures at two commits, then diff the frames column by column.

A pull request that touches parser or producer code changes what the parsers emit; this tool shows
how. ``profile`` runs every parser the repo already maps to a committed capture and writes one
parquet per output frame plus a ``manifest.json``; ``diff`` compares two profiles (a PR's base and
head) and writes a short markdown report of the frames that changed. ``.github/workflows/data-diff.yml``
runs both on every parser PR and posts the report as one sticky comment.

Usage::

    uv run python tools/pr_data_diff.py profile --src <checkout> --out <dir>
    uv run python tools/pr_data_diff.py diff --base <dir> --head <dir> --md <file> [--full <file>]

``profile --src`` imports ``sportsdataverse`` from ``<checkout>`` only: the editable install's finder is
dropped first, and the tool exits nonzero if the package or a parser module still resolves anywhere
else. A checkout whose package fails to import is recorded as that error on every case. The fixture
bytes come from ``--fixtures`` (default and normal use: this checkout), so both sides parse the same
bytes and only the code differs. The case list (which parser on which capture) is this checkout's plus,
when ``--src`` is another checkout that has this tool, that checkout's own: a removed endpoint, mapping
or fixture stays in the base's profile, and a repointed one runs each side's own parser. A base without
the tool runs head's list, and the report says so. The case list covers these sources:

- every native endpoint on every committed capture (``tools/codegen/native_captures.py``, shared with
  ``tests/codegen/test_native_schema_sweep.py``);
- 247Sports RDB, 247Sports site pages and Yahoo tennis matches with shared or prefixed schemas in both modes;
- VTB Infobasket, FIBA GDAP, Sportpress, CBA, TBF and KZS schema captures in both output modes;
- every ESPN ``ENDPOINT_PARSERS`` entry on its per-league captures ``tests/fixtures/espn/<short>_<league>.json``
  (the leagues ``generate.py --schemas`` reads), plus the curated returns-schema parsers
  (``espn_captures.schema_parsers``) on the same captures where the registry does not reach them;
- the soccer/cricket ESPN parsers on their ``site-v2`` captures (``espn_captures.SPORT_SCHEMAS``);
- ACB schema inputs with their request metadata and compressed play-by-play body;
- basketball schema captures in both modes, including ABA helper rows with game metadata;
- offline CFB cleaning and scoring, WBB bundle persistence and stamped NCAA-to-ESPN game IDs;
- both output modes on the four provider capture directories below, including nested captures.

NCAA football and baseball HTML producers also receive the contest ID from the capture name.

Each profile records its fixture checkout revision, SHA-256 digest per input and the case IDs and
transforms that consume it, including the crosswalk schedule. For the scoring, storage and direct
provider inputs, tests/fixtures/replay_sources.json pins reviewed sources. Rebuild a file from its
Git object with git show REVISION:PATH (binary-safe output for gzip). A first_commit date is the
first known repository snapshot when no capture timestamp was recorded. Refresh the reviewed digest
and source notes only after validating a replacement against the corresponding parser or oracle.

A parser that raises is a case-level finding, not a crash. ``diff`` exits 0 on any difference (the
report is informational) and nonzero when the tool fails or no frame could be compared. Every report
lists what was not compared: cases that raise on both sides, frames or columns it could not read back,
mapped endpoints without a case, and changed parser files that no case runs.
"""

from __future__ import annotations

import argparse
import hashlib
import gzip
import importlib
import importlib.util
import json
import math
import re
import subprocess
import sys
import tempfile
import time
import warnings
from collections import Counter
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Any, Callable, Dict, Iterable, List, Optional, Set, Tuple
from unittest.mock import patch

import polars as pl
import yaml

if TYPE_CHECKING or __package__:
    from . import _download_replay as http
    from . import _feed_replay as feeds
else:
    import _download_replay as http
    import _feed_replay as feeds

ROOT = Path(__file__).resolve().parents[1]
MARKER = "<!-- sdv-data-diff -->"
MANIFEST = "manifest.json"
TOOL = "tools/pr_data_diff.py"
PLAN_VERSION = 9  # sparse Fox, NCAA lineup and NHL stint adapters
# ``*_id``, ``id``, ``*_key`` and ``*Id``: the id / join-key columns the one-dtype-per-id rule covers.
ID_RE = re.compile(r"^id$|_id$|_key$|[A-Za-z0-9]Id$")
NULL_POINTS = 1.0  # a null-rate move is shown when it exceeds this many percentage points
DEFAULT_CAP = 60  # table rows in the capped (comment) report
LIST_CAP = 10  # names per list in the capped report
CELL_CHARS = 300  # a longer change cell (a long column list) is clipped in the capped report
# What a parser run may raise: a polars panic is a BaseException, not an Exception.
_RAISES = (Exception, pl.exceptions.PanicException)
_FIXTURE = re.compile(r"tests/(?:[^/]+/)?fixtures/")
_PARSE_FN = re.compile(r"^(?:def )?(_?parse\w*)\s*[(=]", re.M)  # a module's own parse functions (def or assigned)


# ----------------------------------------------------------------------------------------- plan


def _drop_editable_finders() -> None:
    """Forget setuptools' editable finders: one would serve a submodule a checkout lacks from the installed tree."""
    sys.meta_path[:] = [f for f in sys.meta_path if not getattr(f, "__module__", "").startswith("__editable__")]


# Directory -> module. These public parsers accept every captured payload in
# their family, including books, error responses and provider-specific variants.
_PROVIDER_MODULES = {
    "kalshi": "sportsdataverse.odds.kalshi_parsers",
    "polymarket": "sportsdataverse.odds.polymarket_parsers",
    "openligadb": "sportsdataverse.soccer.openligadb_parsers",
    "thesportsdb": "sportsdataverse.providers.thesportsdb.thesportsdb_parsers",
}


def _provider_cases(fixtures: Path) -> Iterable[Dict[str, str]]:
    for provider, module in _PROVIDER_MODULES.items():
        for path in sorted((fixtures / "tests" / "fixtures" / provider).rglob("*.json")):
            for mode in ("polars", "pandas"):
                yield {
                    "parser": f"{provider}.parse_{provider}",
                    "module": module,
                    "attr": f"parse_{provider}",
                    "fixture": path.relative_to(fixtures).as_posix(),
                    "mode": mode,
                }


def _basketball_cases(fixtures: Path, mapped: Dict[str, str]) -> Iterable[Dict[str, str]]:
    from tools.codegen import basketball_captures

    for capture in basketball_captures.cases():
        module, attr = mapped[capture.label].split(":")
        fx = capture.path.relative_to(ROOT).as_posix()
        if not (fixtures / fx).is_file():
            continue
        case = {"parser": capture.label, "module": module, "attr": attr, "fixture": fx}
        if capture.request is not None:
            case["metadata"] = json.dumps({"_request": capture.request}, sort_keys=True)
        if capture.transform:
            case["transform"] = capture.transform
        for mode in ("polars", "pandas"):
            yield {**case, "mode": mode}


@dataclass(frozen=True)
class _Producer:
    """Entrypoint and offline inputs for a producer that does not accept a single response body."""

    module: str
    attr: str
    captures: tuple[str, ...]
    gaps: tuple[str, ...]


_XWALK_SCHEDULE = "tests/fixtures/ncaa_espn_game_xwalk/mbb_2027_espn_schedule.json"
_CFB_SUMMARIES = ("tests/cfb/fixtures/summary_401856682.json", "tests/cfb/fixtures/summary_401112081.json")
_NCAA_HTML = {
    "baseball.ncaa_pbp": _Producer(
        "sportsdataverse.baseball.college_baseball.college_baseball_ncaa_pbp",
        "parse_college_baseball_ncaa_pbp",
        tuple(
            f"tests/fixtures/college_baseball_ncaa/mba_pbp_{contest}.html"
            for contest in (
                "755683",
                "1829869",
                "6356679",
                "6356680",
                "6357953",
            )
        ),
        (),
    ),
    "cfb.ncaa_pbp": _Producer(
        "sportsdataverse.cfb.cfb_ncaa_pbp",
        "parse_cfb_ncaa_pbp",
        tuple(
            f"tests/fixtures/cfb_ncaa/{name}.html"
            for name in (
                "cfb_ncaa_pbp_5336803",
                "cfb_ncaa_pbp_5361446",
                "cfb_ncaa_pbp_5362535",
                "mfb_pbp_5336803",
                "mfb_pbp_5362431",
            )
        ),
        (),
    ),
}
_PRODUCERS = {
    **_NCAA_HTML,
    "cfb.clean_plays": _Producer(
        "sportsdataverse.cfb.cfb_pbp",
        "CFBPlayProcess",
        _CFB_SUMMARIES,
        (),
    ),
    "cfb.score_plays": _Producer(
        "sportsdataverse.cfb.cfb_pbp",
        "CFBPlayProcess",
        _CFB_SUMMARIES,
        (),
    ),
    "ncaa.parse_bundle": _Producer(
        "sportsdataverse.scrape.ncaa.parse",
        "parse_bundle",
        ("tests/fixtures/ncaa/wbb_raw/wbb/raw/2015/385627.json.gz",),
        (),
    ),
    "ncaa.build_season_xwalk": _Producer(
        "sportsdataverse.scrape.ncaa.espn_game_xwalk",
        "build_season_xwalk",
        ("tests/fixtures/ncaa_espn_game_xwalk/mbb_2027_parsed.json",),
        ("espn_schedule_side",),
    ),
}


def _producer_cases(fixtures: Path) -> Iterable[dict[str, str]]:
    for label, producer in _PRODUCERS.items():
        if label == "ncaa.build_season_xwalk" and not (fixtures / _XWALK_SCHEDULE).is_file():
            continue
        for path in producer.captures:
            if (fixtures / path).is_file():
                yield {
                    "parser": label,
                    "module": producer.module,
                    "attr": producer.attr,
                    "fixture": path,
                    "invoke": label,
                }


def _validate_producer(case: dict[str, str], version: int) -> None:
    label = case["invoke"]
    if (
        version < 7
        or not isinstance(label, str)
        or (label not in _PRODUCERS and (version < 8 or label not in feeds.INVOKES))
    ):
        raise ValueError(f"unsupported producer {label!r} for plan version {version}")
    if label in feeds.PANELS:
        module, attr, paths = feeds.PANELS[label]
        if (
            version < 9
            or case.get("fixture") not in paths
            or (case.get("parser"), case.get("module"), case.get("attr")) != (label, module, attr)
        ):
            raise ValueError(f"unsupported capture or reader for {label}")
    if any(key in case for key in ("mode", "transform", "metadata", "registry")):
        raise ValueError(f"producer {label} cannot use endpoint parser options")


def build_plan(fixtures: Path) -> Dict[str, Any]:
    """The case list: ``replay_cases``, ``mapped`` (parser label -> ``module:function``), ``uncovered`` labels, ``version``.

    Imports this checkout's ``tools.codegen`` and ``sportsdataverse`` (for ``ENDPOINT_PARSERS``),
    so ``profile`` runs it in a child process and never imports two ``sportsdataverse`` trees at once.
    Each case names the module and attribute to call, not the callable, so ``profile`` resolves it
    in the checkout under test. Fixture paths are relative to the repo root; a case is kept only when
    its capture exists under ``fixtures``. ``uncovered`` are the mapped parsers that no case runs.
    """
    if str(ROOT) not in sys.path:
        sys.path.insert(0, str(ROOT))
    from sportsdataverse._common_espn_parsers import ENDPOINT_PARSERS
    from tools.codegen import espn_captures, gen_acb, native_captures

    cases: List[Dict[str, str]] = []
    mapped: Dict[str, str] = {}  # parser label -> module:function
    covered = set()  # the labels at least one capture reaches
    for stem, short, parser in native_captures.parsed_endpoints():
        mapped[f"{stem}.{short}"] = f"sportsdataverse.{native_captures.api(stem).parser_module}:{parser}"
    for c in native_captures.cases():
        fx = c.cap.resolve().relative_to(ROOT).as_posix()
        if (fixtures / fx).exists():
            label = f"{c.stem}.{c.short}"
            module, _, attr = mapped[label].partition(":")
            covered.add(label)
            cases.append({"parser": label, "module": module, "attr": attr, "fixture": fx})
    # ACB uses source-specific filenames and request keys, including compressed full bodies.
    for short, entry in gen_acb.ENDPOINTS.items():
        label = f"acb.{short}"
        capture = entry[2]
        fx = capture.path.relative_to(ROOT).as_posix()
        if label in mapped and (fixtures / fx).is_file():
            module, _, attr = mapped[label].partition(":")
            covered.add(label)
            cases.append(
                {
                    "parser": label,
                    "module": module,
                    "attr": attr,
                    "fixture": fx,
                    "metadata": json.dumps({gen_acb.REQUEST_KEY: capture.request}, sort_keys=True),
                }
            )
    for case in _basketball_cases(fixtures, mapped):
        cases.append(case)
        covered.add(case["parser"])
    leagues = espn_captures.league_order()

    def rel(p: Path) -> str:
        return p.resolve().relative_to(ROOT).as_posix()

    reached: dict[tuple[str, int], str] = {}  # capture and live callable identity
    aliases: dict[str, str] = {}
    for short in sorted(ENDPOINT_PARSERS):
        fn = ENDPOINT_PARSERS[short]
        label = f"espn.{short}"
        mapped[label] = f"{fn.__module__}:{fn.__qualname__}"
        for lg in leagues:
            fx = rel(espn_captures.capture_path(short, lg))
            if (fixtures / fx).exists():
                covered.add(label)
                _record_alias(reached, (fx, id(fn)), label)
                cases.append(
                    {
                        "parser": label,
                        "module": "sportsdataverse._common_espn_parsers",
                        "registry": "ENDPOINT_PARSERS",
                        "attr": short,
                        "fixture": fx,
                    }
                )
    # The curated returns-schema parsers (``generate.py --schemas``) read ``<name>_<league>.json`` too, some
    # under a name the registry does not use (``teams`` is ``parse_teams``; the registry calls it ``teams_site``).
    for name, (fn, _kind) in espn_captures.schema_parsers().items():
        label = f"espn.{fn.__name__}"
        mapped[label] = f"{fn.__module__}:{fn.__qualname__}"
        for lg in leagues:
            fx = rel(espn_captures.capture_path(name, lg))
            if (fixtures / fx).exists():
                covered.add(label)
                if (fx, id(fn)) in reached:
                    _record_alias(aliases, label, reached[(fx, id(fn))])
                else:
                    cases.append({"parser": label, "module": fn.__module__, "attr": fn.__name__, "fixture": fx})
    for sport, _prefix, sport_leagues, endpoints, modpath in espn_captures.SPORT_SCHEMAS:
        for schema_key, (attr, _kind) in endpoints.items():
            label = f"{sport}.{attr}"
            mapped[label] = f"{modpath}:{attr}"
            for lg in sport_leagues:
                fx = rel(espn_captures.sport_path(sport, lg, schema_key))
                if (fixtures / fx).exists():
                    covered.add(label)
                    cases.append({"parser": label, "module": modpath, "attr": attr, "fixture": fx})
    for provider, module in _PROVIDER_MODULES.items():
        mapped[f"{provider}.parse_{provider}"] = f"{module}:parse_{provider}"
    for case in _provider_cases(fixtures):
        covered.add(case["parser"])
        cases.append(case)
    for label, producer in _PRODUCERS.items():
        mapped[label] = f"{producer.module}:{producer.attr}"
    for case in _producer_cases(fixtures):
        covered.add(case["parser"])
        cases.append(case)
    _supplemental_cases(fixtures, cases, mapped, covered)
    plan = _complete_plan(cases, mapped, covered)
    plan["coverage"] = _coverage(plan, aliases)
    return plan


def _supplemental_cases(fixtures: Path, cases: list[dict[str, str]], mapped: dict[str, str], covered: set[str]) -> None:
    from sportsdataverse._common_espn_parsers import SUMMARY_SECTION_PARSERS

    for label, path in feeds.native_inputs():
        if label in mapped and (fixtures / path).is_file():
            module, attr = mapped[label].split(":")
            covered.add(label)
            for mode in ("polars", "pandas"):
                cases.append(dict(parser=label, module=module, attr=attr, fixture=path, mode=mode))

    # Retain these mappings even when a capture is deleted from the checkout.
    for label, (module, attr, _) in feeds.PANELS.items():
        mapped[label] = f"{module}:{attr}"
    for case in feeds.extra_cases(ROOT):
        attr = case["attr"]
        if case.get("registry") == "SUMMARY_SECTION_PARSERS":
            parser_name = getattr(SUMMARY_SECTION_PARSERS[attr], "__name__", None)
            if not isinstance(parser_name, str) or not parser_name:
                raise ValueError(f"Summary parser {attr!r} has no function name")
            attr = parser_name
        mapped.setdefault(case["parser"], f"{case['module']}:{attr}")
        if all((fixtures / f).is_file() for f in [case["fixture"], *feeds.secondary(case)]):
            covered.add(case["parser"])
            cases.append(case)


def _record_alias(mapping: dict, key: str | tuple[str, int], target: str) -> None:
    """Require one unambiguous endpoint across all leagues and schema names."""
    previous = mapping.setdefault(key, target)
    if previous != target:
        raise ValueError(f"ambiguous replay alias: {previous} and {target}")


def _coverage(plan: dict[str, Any], aliases: dict[str, str]) -> dict[str, Any]:
    """Separate direct cases and schema aliases from endpoints that merely share their parser."""
    mapped = plan["mapped"]
    gaps = set(plan["uncovered"])
    direct = {case["parser"] for case in plan["replay_cases"]}
    if direct & gaps or not (direct | gaps) <= mapped.keys():
        raise ValueError("case labels disagree with parser mapping")
    examples = {mapped[k]: k for k in sorted(direct, reverse=True)}
    aliases = {k: v for k, v in aliases.items() if k not in direct}
    if aliases.keys() != mapped.keys() - direct - gaps or any(
        v not in direct or mapped[k] != mapped[v] for k, v in aliases.items()
    ):
        raise ValueError("alias lacks a matching capture and parser")
    for c in plan["replay_cases"]:
        if c["parser"] in feeds.PANELS:
            _validate_case(c, PLAN_VERSION)
    reasons = _reader_gaps(gaps, mapped)
    for k, reason in reasons.items():
        reason["owner"] = mapped[k].partition(":")[0]
        reason["shared_target"] = examples.get(mapped[k])
    return {"direct": len(direct), "aliases": aliases, "gaps": reasons}


def _reader_gaps(gaps: set[str], mapped: dict[str, str]) -> dict[str, dict[str, Any]]:
    """Resolve generated names with the same reservations and deprecations as codegen."""
    from tools.codegen import generate, native_captures

    reasons: dict[str, dict[str, Any]] = {}
    supplemental = {label for label, _ in feeds.native_inputs()}
    available = {label for label, path in feeds.native_inputs() if (ROOT / path).is_file()}
    for stem, prefix in generate.FLAT_APIS:
        if not any(k.startswith(stem + ".") for k in gaps):
            continue
        api = native_captures.api(stem)
        path = generate._flat_dest(prefix, api.module)
        source = path.read_text(encoding="utf-8") if path.is_file() else ""
        for item in generate.flat_endpoints(api):
            short = item.ep.short
            label = f"{stem}.{short}"
            if label not in gaps:
                continue
            reader = item.fn_name if f"def {item.fn_name}(" in source else None
            missing = []
            schema = native_captures.NATIVE / stem / f"{short}.yaml"
            if label in supplemental and item.ep.returns_schema:
                schema = native_captures.NATIVE.parent / f"{item.ep.returns_schema}.yaml"
            if not schema.is_file():
                missing.append("returns schema")
            if label not in available and not native_captures.captures(stem, short):
                missing.append("registered capture")
            reasons[label] = {
                "registry": stem,
                "status": "deprecated" if item.deprecation else "active" if reader else "no reader",
                "reader": reader if not item.deprecation else None,
                "missing": ", ".join(missing) or "replay input in fixture checkout",
            }
    shared = {
        k for k in gaps if k.startswith("espn.") and mapped[k].startswith("sportsdataverse._common_espn_parsers:")
    }
    if shared:
        reasons.update(_espn_gaps(shared, mapped))
    for label in gaps - reasons.keys():
        retired = label in {f"espn.calendar_{s}" for s in ("offseason", "ondays", "postseason", "regular_season")}
        reasons[label] = {
            "registry": "ENDPOINT_PARSERS" if label in shared else "direct",
            "status": "retired" if retired else "unmapped" if label in shared else "direct",
            "reader": None,
            "missing": "endpoint mapping" if label in shared else "required capture or secondary input",
        }
    return reasons


def _espn_gaps(shared: set[str], mapped: dict[str, str]) -> dict[str, dict[str, Any]]:
    from tools.codegen import generate, spec

    reasons: dict[str, dict[str, Any]] = {}
    endpoints = generate.ENDPOINTS
    leagues = spec.load_leagues(endpoints / "leagues.yaml")
    params = spec.load_parameters(endpoints / "parameters.yaml")
    apis = [spec.load_espn_api(endpoints / f"{a}.yaml", params) for a in generate.ESPN_APIS]
    for api in apis:
        for ep in api.endpoints:
            label = f"espn.{ep.short}"
            if label in shared and ep.parser == mapped[label].partition(":")[2]:
                reasons[label] = {
                    "registry": api.api,
                    "status": "deprecated" if ep.deprecated else "no reader",
                    "reader": None,
                    "missing": f"espn/{ep.short}_<league>.json",
                }
    # One package-visible reader is enough to establish an active route.
    pending = {k for k, v in reasons.items() if v["status"] == "no reader"}
    for league in leagues.leagues:
        if not pending:
            break
        for item in generate.documented_espn_endpoints(league, apis, leagues.hosts):
            label = f"espn.{item.ep.short}"
            if label in pending and not item.deprecation and item.ep.parser == mapped[label].partition(":")[2]:
                reasons[label].update(status="active", reader=item.fn_name)
                pending.remove(label)
    return reasons


def _complete_plan(cases: list[dict[str, str]], mapped: dict[str, str], covered: set[str]) -> dict[str, Any]:
    """Assign stable comparison keys. A parser alias may be covered by a case with a different label."""
    for c in cases:
        c["id"] = f"{c['parser']} @ {c['fixture']}"
        if "mode" in c:
            c["id"] += f" ({c['mode']})"
    dupes = sorted(k for k, n in Counter(c["id"] for c in cases).items() if n > 1)
    if dupes:
        raise ValueError(f"duplicate case ids: {dupes[:5]}")
    uncovered = sorted(set(mapped) - covered)
    # Old launchers read "cases" without checking the version. Make them stop
    # before they can pass an untransformed provider envelope to a parser.
    return {"version": PLAN_VERSION, "replay_cases": cases, "mapped": mapped, "uncovered": uncovered}


def _validate_case(case: object, version: int) -> None:
    """Check explicit replay inputs before importing a checkout or writing any output."""
    if not isinstance(case, dict):
        raise ValueError("expected a replay case object")
    if case.get("parser") in feeds.PANELS and case.get("invoke") != case["parser"]:
        raise ValueError("missing replay adapter")
    if "invoke" in case:
        _validate_producer(case, version)
    if "mode" in case and case["mode"] not in ("polars", "pandas"):
        raise ValueError(f"unsupported capture mode {case['mode']!r}")
    if case.get("transform") == "scb_request" and version >= 6:
        _scb_request(case)
    elif "transform" in case and (
        version < 5 or case["transform"] not in ("items", "data", "kzs_envelope", "cba_pages", "aba_rows")
    ):
        raise ValueError(f"unsupported capture transform {case['transform']!r} for plan version {version}")
    if not isinstance(case.get("id"), str) or not case["id"].strip():
        raise ValueError("expected nonempty id for replay case")


def _read_plan(path: Path) -> Dict[str, Any]:
    """Validate replay semantics before importing a checkout or writing any frames."""
    plan = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(plan, dict):
        raise ValueError("expected a JSON plan object")
    # Unversioned explicit subsets used the same case format as v4.
    version = plan.get("version", 4)
    if type(version) is not int or version not in (2, 3, 4, 5, 6, 7, 8, PLAN_VERSION):
        raise ValueError(f"unsupported replay plan version {version!r}")
    field = "replay_cases" if version >= 5 else "cases"
    cases = plan.get(field)
    if not isinstance(cases, list) or ("cases" in plan and "replay_cases" in plan):
        raise ValueError(f"expected only {field!r} for plan version {version}")
    seen: set[str] = set()
    for case in cases:
        _validate_case(case, version)
        if case["id"] in seen:
            raise ValueError(f"duplicate case id: {case['id']}")
        seen.add(case["id"])
    return {
        "version": PLAN_VERSION,
        "replay_cases": cases,
        "mapped": plan["mapped"],
        "uncovered": plan["uncovered"],
        "coverage": plan.get("coverage"),
    }


def _plan_in_child(checkout: Path, fixtures: Path) -> Dict[str, Any]:
    """``checkout``'s :func:`build_plan` in a fresh interpreter (it imports that checkout's ``sportsdataverse``)."""
    with tempfile.TemporaryDirectory() as tmp:
        out = Path(tmp) / "plan.json"
        cmd = [sys.executable, str(checkout / TOOL), "_plan", "--fixtures", str(fixtures), "--out", str(out)]
        r = subprocess.run(cmd, cwd=checkout, capture_output=True, text=True, encoding="utf-8", errors="replace")
        if r.returncode:
            print(r.stderr[-4000:], file=sys.stderr)
            raise RuntimeError((r.stderr.strip().splitlines() or [f"exit code {r.returncode}"])[-1])
        return _read_plan(out)


def _plan_for(src: Path, fixtures: Path) -> Dict[str, Any]:
    """This checkout's plan joined with ``src``'s own, whose mapping wins; ``note`` says when ``src`` had none."""
    plan = _plan_in_child(ROOT, fixtures)
    if src == ROOT:
        return plan
    if not (src / TOOL).exists():
        why = f"it has no `{TOOL}`"
    else:
        try:
            own = _plan_in_child(src, src)  # its own fixtures: one that head deleted is still a case
            # Both revisions read the same request context with the same fixture bytes.
            # Keep the base implementation for cases it knows, even if head repointed them.
            # Replay the union on identical bytes, but measure coverage against
            # the original checkout before adding cases or replacing metadata.
            if own.get("coverage"):
                own["coverage_index"] = _fixture_index(src, own["replay_cases"])
            merged = {c["id"]: c for c in plan["replay_cases"]}
            for case in own["replay_cases"]:
                head = merged.get(case["id"])
                if head is not None:
                    for key in ("metadata", "transform", "invoke"):
                        case.pop(key, None)
                        if key in head:
                            case[key] = head[key]
                merged[case["id"]] = case
            own["replay_cases"] = list(merged.values())
            own["mapped"] = {str(k): str(v) for k, v in own["mapped"].items()}
            own["uncovered"] = [k for k in own["uncovered"] if own["mapped"][k]]
            return own
        except (RuntimeError, ValueError, KeyError, TypeError, AttributeError) as exc:  # no list, or a malformed one
            why = f"its own case list could not be used ({_tick(_error(exc))})"
    plan["note"] = (
        f"{why}, so it ran head's case list: an endpoint, parser mapping or fixture that this PR removes or "
        "repoints is not reported"
    )
    return plan


# -------------------------------------------------------------------------------------- profile


def _under(path: Optional[Path], src: Path, name: str = "sportsdataverse") -> str:
    """``path`` as text; exits nonzero unless it lies inside ``src`` (an editable install's finder won)."""
    if path is None or not path.resolve().is_relative_to(src):
        raise SystemExit(f"pr_data_diff: --src {src} was not imported; {name} resolved to {path}")
    return str(path.resolve())


def import_from(src: Path) -> Tuple[str, Optional[str]]:
    """Import ``sportsdataverse`` from ``src``: ``(its __init__ path, the import error or None)``.

    Exits nonzero when the package resolves outside ``src``; an import that raises inside ``src``
    (a broken checkout) is returned, so every case records it instead of the tool crashing.
    """
    src = src.resolve()
    _drop_editable_finders()
    sys.path.insert(0, str(src))
    importlib.invalidate_caches()
    try:
        import sportsdataverse
    except _RAISES as exc:  # noqa: BLE001 -- a checkout that cannot import is a finding on every case
        spec = importlib.util.find_spec("sportsdataverse")
        return _under(Path(spec.origin) if spec is not None and spec.origin else None, src), _error(exc)
    return _under(Path(sportsdataverse.__file__), src), None


def _resolve(case: Dict[str, str], src: Path) -> Callable[..., Any]:
    """The parser a case names; exits nonzero when its module did not come from ``src``."""
    mod = importlib.import_module(case["module"])
    _under(Path(mod.__file__) if mod.__file__ else None, src.resolve(), case["module"])
    parser: object = (
        getattr(mod, case["registry"])[case["attr"]] if case.get("registry") else getattr(mod, case["attr"])
    )
    if not callable(parser):
        raise TypeError(f"{case['module']}:{case['attr']} is not a parser")
    return parser


def _as_frames(out: Any) -> Tuple[Dict[str, pl.DataFrame], List[str]]:
    """A parser's return value as ``{section: frame}`` (``""`` for a single frame), plus the non-frame sections."""

    def one(v: Any) -> Optional[pl.DataFrame]:
        if isinstance(v, pl.LazyFrame):
            v = v.collect()
        if isinstance(v, pl.DataFrame):
            return v
        if type(v).__module__.startswith("pandas") and type(v).__name__ == "DataFrame":
            return pl.from_pandas(v)
        return None

    single = one(out)
    if single is not None:
        return {"": single}, []
    if isinstance(out, dict):
        frames = {str(k): f for k, v in out.items() if (f := one(v)) is not None}
        if frames or not out:
            return frames, [str(k) for k in out if str(k) not in frames]
    raise TypeError(f"the parser returned {type(out).__name__}, not a frame or a dict of frames")


def _error(exc: BaseException) -> str:
    msg = str(exc).strip().splitlines()
    return f"{type(exc).__name__}: {msg[0][:200]}" if msg else type(exc).__name__


def _scb_request(case: Dict[str, str]) -> Dict[str, Any]:
    raw = case.get("metadata")
    if not isinstance(raw, str):
        raise ValueError("SCB capture requires encoded metadata")
    metadata = json.loads(raw)
    request = metadata.get("_request") if isinstance(metadata, dict) else None
    if not isinstance(request, dict):
        raise ValueError("SCB capture requires _request metadata")
    return request


def _prepare_capture(payload: Any, case: Dict[str, str]) -> Any:
    """Apply the shared plan to either checkout, without importing the other revision's runtime."""
    if case.get("transform") == "scb_request":
        request = _scb_request(case)
        for row in payload if isinstance(payload, list) else [payload]:
            if isinstance(row, dict):
                row["_request"] = dict(request)
        return payload
    if "transform" in case:
        payload = _capture_body(payload, case["transform"])
    if "metadata" in case:
        payload.update(json.loads(case["metadata"]))
    return payload


def _capture_body(payload: Any, transform: str) -> Any:
    """Reconstruct the provider envelope from the shared fixture bytes on either revision."""
    if transform == "aba_rows":
        return {"rows": payload}
    if transform == "kzs_envelope":
        data = payload["data"]
        return data if isinstance(data, dict) else {"items": data}
    if transform == "cba_pages":
        records = [row for quarter in sorted(payload, key=int) for row in payload[quarter]["records"]]
        return {"records": records, "total": len(records)}
    if transform in ("items", "data"):
        return {transform: payload} if isinstance(payload, list) else payload
    raise ValueError(f"unknown capture transform: {transform}")


def _crosswalk(parser: Callable[..., pl.DataFrame], contests: dict, fixtures: Path) -> dict[str, pl.DataFrame]:
    """Rebuild 2027's parsed NCAA tree and supply the captured ESPN schedule at the network boundary."""
    schedule = pl.DataFrame(
        json.loads((fixtures / _XWALK_SCHEDULE).read_text(encoding="utf-8")),
        schema={
            "espn_game_id": pl.String,
            "game_date": pl.String,
            "home_espn_team_id": pl.String,
            "away_espn_team_id": pl.String,
        },
    ).with_columns(pl.col("game_date").str.to_date())
    with tempfile.TemporaryDirectory() as directory:
        root = Path(directory)
        league = root / "mbb"
        (league / "json").mkdir(parents=True)
        for contest_id, parsed in contests.items():
            if not contest_id.isdecimal():
                raise ValueError(f"invalid NCAA contest id {contest_id!r}")
            (league / "json" / f"{contest_id}.json").write_text(json.dumps(parsed), encoding="utf-8")
        pl.DataFrame({"contest_id": list(contests), "season": ["2027"] * len(contests)}).write_parquet(
            league / "schedule_master.parquet"
        )
        module = sys.modules[parser.__module__]
        with patch.object(module, "espn_schedule_side", return_value=schedule):
            frame = parser(root, "mbb", 2027)
        module.write_season_xwalk(root, "mbb", 2027, frame)
        module.stamp_parsed(root, "mbb", 2027)
        # Read the files, including null IDs for unmatched games. A correct in-memory
        # crosswalk does not guarantee that existing contests were actually updated.
        stored = []
        for contest_id in sorted(contests):
            path = league / "json" / f"{contest_id}.json"
            parsed = json.loads(path.read_text(encoding="utf-8"))
            for family in ("teams", "linescore"):
                for index, row in enumerate(parsed[family]):
                    stored.append((contest_id, family, index, row["espn_game_id"]))
        return {
            "crosswalk": frame,
            "stamped": pl.DataFrame(
                stored,
                schema=["contest_id", "family", "row_index", "espn_game_id"],
                orient="row",
                infer_schema_length=None,
            ),
        }


def _invoke_producer(label: str, parser: Callable[..., Any], payload: dict, fixtures: Path) -> dict[str, pl.DataFrame]:
    """Use the profiled checkout's code with the launcher's shared capture inputs."""
    if label == "cfb.clean_plays":
        processor = parser(gameId=int(payload["header"]["id"]))
        processor.espn_cfb_pbp(summary=payload)  # supplied summaries never fetch odds or rosters
        rows = processor.run_cleaning_pipeline()["plays"]
        return {"plays": pl.DataFrame(rows, infer_schema_length=None)}
    if label == "cfb.score_plays":
        # Keep the scored run separate so a scoring failure cannot hide cleaning drift.
        processor = parser(gameId=int(payload["header"]["id"]), join_participants=False)
        processor.espn_cfb_pbp(summary=payload)
        processor.run_processing_pipeline()
        return {
            "scored": processor.plays_frame.select(
                "game_id", "id", "period", "start.TimeSecsRem", "EPA", "wp_before", "wp_after", "home_wp_after"
            )
        }
    if label == "ncaa.parse_bundle":
        with tempfile.TemporaryDirectory() as root:
            parsed = parser(payload, league="wbb", root=root)
            module = sys.modules[parser.__module__]
            path = module.write_parsed(root, "wbb", str(parsed["contest_id"]), parsed)
            stored = json.loads(module.read_parsed_text(path))
        # Keep empty datasets and parse_errors visible in both representations.
        return {
            prefix + name: pl.DataFrame(rows, infer_schema_length=None)
            for prefix, record in (("", parsed), ("stored_", stored))
            for name, rows in record.items()
            if isinstance(rows, list)
        }
    if label == "ncaa.build_season_xwalk":
        return _crosswalk(parser, payload, fixtures)
    raise ValueError(f"unknown producer {label!r}")


def _read_capture(path: Path) -> Any:
    if path.suffix == ".parquet":
        return pl.read_parquet(path)
    if path.name.endswith(".json.gz"):
        with gzip.open(path, "rt", encoding="utf-8") as stream:
            return json.load(stream)
    text = path.read_text(encoding="utf-8")
    return json.loads(text) if path.suffix == ".json" else text


def run_cases(cases: Iterable[Dict[str, str]], fixtures: Path, src: Path) -> Dict[str, Dict[str, Any]]:
    """Run each case on ``src``'s code: ``{case id: {"case", "frames", "error", "parser", "skipped"}}``.

    ``parser`` is the function that ran (``module:name``), ``skipped`` the sections that are not frames."""
    results: Dict[str, Dict[str, Any]] = {}
    for case in cases:
        res: Dict[str, Any] = {"case": case, "frames": {}, "error": None}
        try:
            parser = _resolve(case, src)
            res["parser"] = f"{parser.__module__}:{parser.__qualname__}"
            payload = _prepare_capture(_read_capture(fixtures / case["fixture"]), case)
            if "mode" in case:
                pandas = case["mode"] == "pandas"
                with warnings.catch_warnings(record=True) as caught:
                    warnings.simplefilter("always")
                    output = parser(payload, return_as_pandas=pandas)
                res["warnings"] = [f"{w.category.__name__}: {w.message}" for w in caught]
                # Preserve the native schema before converting pandas to Polars for comparison.
                res["native"] = [type(output).__module__, type(output).__name__, *map(str, output.dtypes)]
            else:
                with warnings.catch_warnings():
                    warnings.simplefilter("ignore")
                    if case.get("invoke") in _NCAA_HTML:
                        contest = Path(case["fixture"]).stem.rsplit("_", 1)[1]
                        output = {"events": parser(payload, contest_id=contest)}
                    elif case.get("invoke") in feeds.INVOKES:
                        output = feeds.invoke(parser, payload, case, fixtures, res)
                    elif "invoke" in case:
                        output = _invoke_producer(case["invoke"], parser, payload, fixtures)
                    else:
                        output = parser(payload)
            if case.get("parser") == "espn.summary.boxscore_team" and case.get("mode") == "pandas":
                output = feeds.preserve_mixed_stats(output)
            res["frames"], res["skipped"] = _as_frames(output)
        except _RAISES as exc:  # noqa: BLE001 -- a parser that raises is a finding to report, not a crash
            res["error"] = _error(exc)
        results[case["id"]] = res
    return results


def _frame_key(case_id: str, section: str) -> str:
    return f"{case_id} [{section}]" if section else case_id


def _unwritable(dtype: pl.DataType | pl.datatypes.DataTypeClass) -> bool:
    """An Object column, or a struct with no fields at any depth: the dtypes parquet refuses."""
    if dtype == pl.Object:
        return True
    if isinstance(dtype, pl.Struct):
        return not dtype.fields or any(_unwritable(f.dtype) for f in dtype.fields)
    inner = getattr(dtype, "inner", None)
    return inner is not None and _unwritable(inner)


def _as_text(df: pl.DataFrame) -> Tuple[pl.DataFrame, List[str]]:
    """``df`` with its unwritable columns as text (``repr`` per value); their values are never compared."""
    cols = [c for c, t in df.schema.items() if _unwritable(t)]
    text = [pl.Series(c, [None if v is None else repr(v) for v in df[c].to_list()], dtype=pl.String) for c in cols]
    return df.with_columns(text), cols


def _negative_examples(fixtures: Path) -> dict[str, dict[str, str]]:
    """Document recorded refusals separately. These must never become replay cases."""
    observations = {}
    for label, name, status in (
        ("cbs_napi.league", "cbs_napi/auth_401", "refused"),
        ("cbs_napi.game_scoring_plays", "cbs_napi/warnings_404", "no data"),
        ("cbs_napi.game_boxscore", "cbs_napi/boxscore_auth_401", "refused"),
        ("cbs_napi.game_lineup", "cbs_napi/auth_401", "refused"),
        ("cbs_napi.game_outcomes", "cbs_napi/auth_401", "refused"),
        ("nhl_api_web.smartlinks", "reader_replay/smartlinks_empty", "empty"),
    ):
        path = fixtures / "tests/fixtures" / (name + ".json")
        if not path.is_file():
            continue
        payload = json.loads(path.read_bytes())
        if status == "empty":
            valid = payload == []
        elif status == "refused":
            valid = isinstance(payload, dict) and payload.get("code") == 401
        else:
            valid = isinstance(payload, dict) and any(
                isinstance(w, dict) and w.get("code") == 404 for w in payload.get("warnings", [])
            )
        observations[label] = {path.stem: status if valid else "unverified"}
    # The bare index returned an empty 404. Its season-specific siblings have real rows,
    # but those pages cannot supply positive evidence for this distinct route.
    receipts = fixtures / "tests/fixtures/reader_replay/on3_examples.json"
    if receipts.is_file():
        index = json.loads(receipts.read_bytes()).get("examples", {}).get("team_ranking", {})
        missing = index.get("request") == "v1/team-ranking" and index.get("status") == 404
        observations["on3.team_ranking"] = {receipts.stem: "no data" if missing else "unverified"}
    return observations


def _reader_evidence(manifest: dict) -> dict[str, dict[str, str]]:
    """Preserve mixed outcomes by case, including return modes and zero-row tables."""
    records: dict[str, dict[str, str]] = {}
    for cid, case in manifest["cases"].items():
        label = case.get("reader_label")
        if not label:
            continue
        frames = [manifest["frames"][key] for key in case["frames"]]
        if case.get("error") or not frames or any(f.get("write_error") for f in frames):
            state = "unverified"
        elif any(f["height"] > 0 for f in frames):
            state = "nonempty"
        else:
            state = "empty"
        records.setdefault(label, {})[cid] = state
    for key, row in manifest.get("negative_examples", {}).items():
        records.setdefault(key, {}).update(row)
    return records


def write_profile(out: Path, results: Dict[str, Dict[str, Any]], meta: Dict[str, Any]) -> Dict[str, Any]:
    """Write one parquet per frame plus ``manifest.json`` (schema, height, null counts) into ``out``."""
    out.mkdir(parents=True, exist_ok=True)
    cases: Dict[str, Any] = {}
    frames: Dict[str, Any] = {}
    for cid, res in results.items():
        cases[cid] = {
            "error": res["error"],
            "frames": [],
            "module": res["case"].get("module"),
            "reader_label": res["case"].get("parser"),
            "parser": res.get("parser"),
            "skipped": res.get("skipped", []),
            "warnings": res.get("warnings", []),
            "native": res.get("native"),
            "runtime": res.get("runtime"),
        }
        for section, df in res["frames"].items():
            key = _frame_key(cid, section)
            cases[cid]["frames"].append(key)
            entry: Dict[str, Any] = {
                "case": cid,
                "section": section,
                "height": df.height,
                "schema": [[c, str(t)] for c, t in df.schema.items()],
                "nulls": {c: df[c].null_count() for c in df.columns},
                "file": None,
            }
            name = hashlib.sha1(key.encode("utf-8")).hexdigest()[:20] + ".parquet"
            try:
                df.write_parquet(out / name)
                entry["file"] = name
            except _RAISES:  # noqa: BLE001 -- retried below with the unwritable columns as text
                try:
                    text_df, entry["text_columns"] = _as_text(df)
                    text_df.write_parquet(out / name)
                    entry["file"] = name
                except _RAISES as exc:  # noqa: BLE001 -- the diff names an unwritable frame as not compared
                    entry["write_error"] = _error(exc)
            frames[key] = entry
    manifest = {**meta, "cases": cases, "frames": frames}
    manifest["reader_evidence"] = _reader_evidence(manifest)
    (out / MANIFEST).write_text(json.dumps(manifest, indent=1, sort_keys=True), encoding="utf-8")
    return manifest


def _git_sha(src: Path) -> Optional[str]:
    try:
        out = subprocess.run(["git", "-C", str(src), "rev-parse", "HEAD"], capture_output=True, text=True, check=True)
    except (OSError, subprocess.CalledProcessError):
        return None
    return out.stdout.strip() or None


def _capture_digest(path: Path) -> str:
    """Fingerprint text as committed (LF) and compressed bundles byte for byte."""
    content = path.read_bytes()
    if path.suffix in (".json", ".html"):
        content = content.replace(b"\r\n", b"\n")
    return hashlib.sha256(content).hexdigest()


def _fixture_index(fixtures: Path, cases: list[dict[str, str]]) -> dict[str, Any]:
    """Record each input once, even when multiple parsers or return modes consume it."""
    index: dict[str, Any] = {}
    for case in cases:
        paths = [case["fixture"], *feeds.secondary(case)]
        if case.get("invoke") == "ncaa.build_season_xwalk":
            paths.append(_XWALK_SCHEDULE)
        for path in paths:
            if path not in index:
                try:
                    digest = _capture_digest(fixtures / path)
                except OSError:
                    # Preserve the case-level read error from run_cases in the report.
                    digest = None
                index[path] = {"sha256": digest, "uses": []}
            index[path]["uses"].append(
                {
                    "case": case["id"],
                    "transform": case.get("transform") or case.get("invoke"),
                }
            )
    return index


def verify_replay_sources(root: Path, manifest: dict[str, Any]) -> None:
    """Verify the reviewed scoring, storage and provider inputs against their pinned digests."""
    from datetime import date

    if not re.fullmatch(r"[0-9a-f]{40}", manifest["revision"]) or not (root / manifest["expected"]).is_file():
        raise ValueError("missing replay revision or expected results")
    paths: set[str] = set()
    first: dict[str, str] = {}
    for group in manifest["groups"]:
        date.fromisoformat(group["date"])
        if (
            group["date_kind"] not in ("captured", "first_commit")
            or not group["provider"]
            or not group["transformation"]
        ):
            raise ValueError("incomplete source metadata")
        if not (root / group["source"]).is_file():
            raise ValueError(f"missing source reference: {group['source']}")
        for capture in group["captures"]:
            path = capture["file"]
            if path in paths:
                raise ValueError(f"duplicate replay path: {path}")
            paths.add(path)
            if not capture["event"] or not (root / path).is_file():
                raise ValueError(f"missing replay input: {path}")
            actual = _capture_digest(root / path)
            if actual != capture["sha256"]:
                raise ValueError(f"replay digest mismatch: {path}")
            # Two Polymarket routes returned the same market. Require an explicit reference.
            if first.get(actual) != capture.get("same_payload_as"):
                raise ValueError(f"unrecorded duplicate or incorrect alias: {path}")
            first.setdefault(actual, path)
    required = {case["fixture"] for case in _provider_cases(root)}
    required.update(path for producer in _PRODUCERS.values() for path in producer.captures)
    required.add(_XWALK_SCHEDULE)
    required.update(path for c in feeds.extra_cases(ROOT) for path in [c["fixture"], *feeds.secondary(c)])
    required.update(path for _, path in feeds.native_inputs())
    required.update(http.captures())
    if paths != required:
        raise ValueError(f"unmatched replay inputs: {sorted(paths ^ required)}")


def profile(
    src: Path, fixtures: Path, out: Path, plan_file: Optional[Path] = None, *, require_source_plan: bool = False
) -> Dict[str, Any]:
    """Profile ``src``'s parsers on the cases of ``plan_file`` (default: :func:`_plan_for`) into ``out``."""
    t0 = time.perf_counter()
    src, fixtures = src.resolve(), fixtures.resolve()
    if plan_file:
        try:
            plan = _read_plan(plan_file)
            # A checkout can supply a partial mapping for a plan join. Explicit runs need executable cases.
            for case in plan["replay_cases"]:
                for key in ("module", "attr", "fixture"):
                    if not isinstance(case.get(key), str) or not case[key].strip():
                        raise ValueError(f"expected nonempty {key} for replay case")
        except (KeyError, ValueError) as exc:
            raise SystemExit(
                f"pr_data_diff: invalid plan {plan_file}: {exc}. Regenerate it with this launcher."
            ) from exc
        plan["note"] = f"it ran only the {len(plan['replay_cases'])} cases of `{plan_file.name}`"
    else:
        plan = _plan_for(src, fixtures)
        if require_source_plan and plan.get("note"):
            raise SystemExit(f"pr_data_diff: source inventory required for {src}. Refusing fallback: {plan['note']}")
    cases = plan["replay_cases"]
    sdv_file, import_error = import_from(src)
    if import_error:
        results = {c["id"]: {"case": c, "frames": {}, "error": import_error} for c in cases}
    else:
        results = run_cases(cases, fixtures, src)
    meta = {
        "src": str(src),
        "fixture_revision": _git_sha(fixtures),
        "negative_examples": _negative_examples(fixtures) if not plan_file else {},
        "fixture_index": _fixture_index(fixtures, cases),
        "coverage_index": plan.get("coverage_index"),
        "git_sha": _git_sha(src),
        "sportsdataverse_file": sdv_file,
        "import_error": import_error,
        "polars": pl.__version__,
        "n_cases": len(cases),
        "case_list_note": plan.get("note"),
        "mapped": plan["mapped"],
        "uncovered": plan["uncovered"],
        "coverage": plan.get("coverage") if not plan_file else None,
        "http_traces": http.collect(fixtures) if not plan_file and not import_error else None,
        "elapsed_s": round(time.perf_counter() - t0, 1),
    }
    return write_profile(out, results, meta)


# ----------------------------------------------------------------------------------------- diff


@dataclass
class FrameDiff:
    """What changed in one frame, or in one case (it raised, is on one side only, or runs another parser)."""

    key: str
    rows: List[Tuple[str, str]] = field(default_factory=list)  # (column or "(rows)" etc., change)
    is_case: bool = False


@dataclass
class Report:
    """Everything :func:`render` writes."""

    base_sha: Optional[str]
    head_sha: Optional[str]
    n_frames: int  # on either side, of the cases that parse on both
    n_compared: int  # of those, the ones whose values were read on both sides
    n_cases: int
    changed: List[FrameDiff]
    both_raise: List[Tuple[str, str]]
    not_compared: List[Tuple[str, str]]  # (frame or case, why its values were not compared)
    notes: List[str]  # how a side's case list falls short
    mapped: Dict[str, str]  # head's parser label -> module:function
    uncovered: Set[str]  # the labels of those that no case runs
    remapped: List[Tuple[str, str]]  # base's uncovered labels that head removed or repointed
    ran: Set[str]  # the modules, and the module:function names, that a case ran on either side
    base_src: Optional[Path]  # the base checkout, for the text of a file head deleted
    failure: Optional[str]  # why this diff shows nothing
    id_conflicts: Dict[str, Dict[str, int]]  # at head: id name -> {dtype: frame count}
    new_id_conflicts: List[str]
    panels: dict[str, int] = field(default_factory=dict)
    coverage: dict[str, Any] | None = None
    new_active: list[str] = field(default_factory=list)
    reader_changes: dict[str, list[str]] = field(default_factory=dict)
    reader_evidence: dict[str, dict[str, str]] = field(default_factory=dict)
    compared_readers: set[str] = field(default_factory=set)
    generated: dict[str, dict] = field(default_factory=dict)
    trace_findings: dict[str, list[str]] | None = None


def _load_manifest(d: Path) -> Dict[str, Any]:
    manifest = json.loads((d / MANIFEST).read_text(encoding="utf-8"))
    if (
        not isinstance(manifest, dict)
        or not isinstance(manifest.get("cases"), dict)
        or not isinstance(manifest.get("frames"), dict)
    ):
        raise ValueError(f"invalid profile manifest in {d}")
    return manifest


def _pct(n: int, d: int) -> float:
    return 100.0 * n / d if d else 0.0


def _share(n: int, d: int) -> str:
    """``n`` of ``d`` as a percentage that never rounds a change down to nothing."""
    p = _pct(n, d)
    return f"{p:.1f}%" if p >= 0.1 or not n else "<0.1%"


def _same(x: Any, y: Any) -> bool:
    """Python-value equality where null equals null and NaN equals NaN, through lists and structs."""
    if isinstance(x, float) and isinstance(y, float) and math.isnan(x) and math.isnan(y):
        return True
    if isinstance(x, (list, tuple)) and isinstance(y, (list, tuple)):
        return len(x) == len(y) and all(_same(a, b) for a, b in zip(x, y, strict=True))
    if isinstance(x, dict) and isinstance(y, dict):
        return x.keys() == y.keys() and all(_same(x[k], y[k]) for k in x)
    try:
        return bool(x == y)
    except (TypeError, ValueError):  # e.g. an array's ambiguous truth value
        return repr(x) == repr(y)


def _changed_rows(a: pl.Series, b: pl.Series) -> int:
    """How many positions hold a different value (null equals null, NaN equals NaN)."""
    nested = a.dtype.is_nested() or b.dtype.is_nested() or pl.Object in (a.dtype, b.dtype)
    if nested or (a.dtype != b.dtype and a.dtype.is_integer() and b.dtype.is_integer()):
        return sum(not _same(x, y) for x, y in zip(a.to_list(), b.to_list(), strict=True))
    if a.dtype != b.dtype:
        try:  # the common supertype first (Datetime us vs ns, Float32 vs Float64 keep equal values equal)
            to = pl.concat([a.head(0).to_frame("v"), b.head(0).to_frame("v")], how="vertical_relaxed")["v"].dtype
            a, b = a.cast(to), b.cast(to)
        except _RAISES:  # noqa: BLE001 -- no supertype: compare as text
            a, b = a.cast(pl.String, strict=False), b.cast(pl.String, strict=False)
    return int((~a.eq_missing(b)).sum())


def _as_key(s: pl.Series) -> pl.Series:
    return s.cast(pl.String, strict=False).sort(nulls_last=True)


def _sort_keys(bdf: pl.DataFrame, hdf: pl.DataFrame, ids: List[str], ties: List[str]) -> List[str]:
    """The id columns, then the other flat columns, whose values match on both sides as a multiset.

    Sorting on a column whose values changed would misalign rows and blame unchanged columns, so only
    the stable ones order the rows; with no id columns the parsers' own order is kept."""
    if not ids:
        return []
    keys = []
    for c in ids + ties:
        try:
            if _as_key(bdf[c]).equals(_as_key(hdf[c]), null_equal=True):
                keys.append(c)
        except _RAISES:  # noqa: BLE001 -- a column that will not sort as text (Duration, binary) is no key
            continue
    return keys


def _sorted(df: pl.DataFrame, keys: List[str]) -> pl.DataFrame:
    """A stable sort on ``keys`` as text, so both sides order alike whatever their dtypes."""
    if not keys:
        return df
    return df.sort([pl.col(c).cast(pl.String, strict=False) for c in keys], maintain_order=True, nulls_last=True)


def _flat(dtype: str) -> bool:
    return not dtype.startswith(("List", "Array", "Struct", "Object", "Map", "Duration", "Binary"))


def _tick(name: str) -> str:
    return "`" + name.replace("`", "'") + "`"


def _value_changes(
    b: Dict[str, Any], h: Dict[str, Any], bdir: Path, hdir: Path, shared: List[str]
) -> Tuple[Dict[str, int], bool]:
    """``{column: rows whose value changed}`` for the columns of two equal-height frames, and whether the rows moved."""
    bs, hs = dict(b["schema"]), dict(h["schema"])
    bdf, hdf = pl.read_parquet(bdir / b["file"]), pl.read_parquet(hdir / h["file"])
    flat = [c for c in shared if _flat(bs[c]) and _flat(hs[c])]
    ids = [c for c in flat if ID_RE.search(c)]
    keys = _sort_keys(bdf, hdf, ids, [c for c in flat if c not in ids])
    bsorted, hsorted = _sorted(bdf, keys), _sorted(hdf, keys)
    as_text = [pl.col(c).cast(pl.String, strict=False) for c in keys]
    moved = not bdf.select(as_text).equals(hdf.select(as_text))
    reordered = moved and bsorted.select(as_text).equals(hsorted.select(as_text))
    text = set(b.get("text_columns", [])) | set(h.get("text_columns", []))  # repr text: never compared
    return {c: n for c in shared if c not in text and (n := _changed_rows(bsorted[c], hsorted[c]))}, reordered


def _first_event(b: dict, h: dict, bdir: Path, hdir: Path) -> str | None:
    """Find the first differing event in source order, including a dropped substitution."""
    from itertools import zip_longest

    base = pl.read_parquet(bdir / b["file"])
    head = pl.read_parquet(hdir / h["file"])
    for old, new in zip_longest(base.iter_rows(named=True), head.iter_rows(named=True)):
        if not _same(old, new):
            return " → ".join(
                f"game {r['game_id']}, event {r['event_index']} (P{r['period']} {r['clock']})" if r else "absent"
                for r in (old, new)
            )
    return None


def _compare_frames(
    key: str, b: Dict[str, Any], h: Dict[str, Any], bdir: Path, hdir: Path
) -> Tuple[FrameDiff, Optional[str], bool]:
    """What changed in a frame, why some or all values were not compared (``None``: all were), and if any were."""
    fd = FrameDiff(key)
    bs, hs = dict(b["schema"]), dict(h["schema"])
    if b["height"] != h["height"]:
        fd.rows.append(("(rows)", f"{b['height']} → {h['height']}; values not compared"))
    added = [f"{_tick(c)} {t}" for c, t in hs.items() if c not in bs]
    removed = [f"{_tick(c)} {t}" for c, t in bs.items() if c not in hs]
    if added:
        fd.rows.append((f"(+{len(added)} columns)", ", ".join(added)))
    if removed:
        fd.rows.append((f"(-{len(removed)} columns)", ", ".join(removed)))
    shared = [c for c in hs if c in bs]
    if shared != [c for c in bs if c in hs]:
        fd.rows.append(("(column order)", "the shared columns are in another order"))
    per_col: Dict[str, List[str]] = {}
    for c in shared:
        if bs[c] != hs[c]:
            per_col.setdefault(c, []).append(f"dtype {bs[c]} → {hs[c]}")
        bn, hn = _pct(b["nulls"][c], b["height"]), _pct(h["nulls"][c], h["height"])
        if abs(hn - bn) > NULL_POINTS:
            per_col.setdefault(c, []).append(f"nulls {bn:.1f}% → {hn:.1f}%")
    not_compared = None
    compared = b["height"] == h["height"] == 0  # no rows on either side: the schema is all there is
    if b["height"] == h["height"] and h["height"] and shared:
        text = sorted((set(b.get("text_columns", [])) | set(h.get("text_columns", []))) & set(shared))
        if text:
            not_compared = f"columns parquet cannot hold: {', '.join(map(_tick, text))}"
        if b["file"] and h["file"]:
            try:
                changes, reordered = _value_changes(b, h, bdir, hdir, shared)
                compared = len(text) < len(shared)
                if reordered:
                    fd.rows.append(("(row order)", "the same rows in another order"))
                for c, n in changes.items():
                    per_col.setdefault(c, []).append(f"{_share(n, h['height'])} of rows changed")
            except _RAISES as exc:  # noqa: BLE001 -- one frame's odd dtype must not sink the whole diff
                not_compared = f"all values: {_tick(_error(exc))}"
        else:
            not_compared = f"all values: {_tick(b.get('write_error') or h.get('write_error') or 'no parquet')}"
    fd.rows += [(_tick(c), "; ".join(v)) for c, v in per_col.items()]
    _describe_changes(fd, b, h, bdir, hdir, not_compared)
    return fd, not_compared, compared


def _describe_changes(fd: FrameDiff, b: dict, h: dict, bdir: Path, hdir: Path, not_compared: str | None) -> None:
    key, hs = fd.key, dict(h["schema"])
    shared = hs.keys() & dict(b["schema"]).keys()
    if (
        fd.rows
        and key.startswith("mbb.ncaa_lineups @")
        and "event_index" in shared
        and b["file"]
        and h["file"]
        and not not_compared
    ):
        try:
            event = _first_event(b, h, bdir, hdir)
        except _RAISES as exc:  # noqa: BLE001 -- retain the finding when a frame cannot be read
            event = f"event unavailable ({_error(exc)})"
        if event:
            fd.rows.insert(0, ("(first difference)", event))
    if fd.rows:
        ids_at_head = [f"{_tick(c)} {t}" for c, t in hs.items() if ID_RE.search(c)]
        if ids_at_head:
            fd.rows.append(("(ids at head)", " · ".join(ids_at_head)))


def _id_dtypes(m: Dict[str, Any]) -> Dict[str, Dict[str, int]]:
    """``{id column: {dtype: frames}}`` over every frame (an all-null ``Null`` column carries no dtype)."""
    out: Dict[str, Dict[str, int]] = {}
    for f in m["frames"].values():
        for c, t in f["schema"]:
            if ID_RE.search(c) and t != "Null":
                out.setdefault(c, {}).setdefault(t, 0)
                out[c][t] += 1
    return out


def _case_rows(bc: Dict[str, Any], hc: Dict[str, Any]) -> List[Tuple[str, str]]:
    """The findings on a case itself: another parser ran, or a side raised (not the same error on both)."""
    rows, (be, he) = [], (bc["error"], hc["error"])
    if bc["parser"] and hc["parser"] and bc["parser"] != hc["parser"]:
        rows.append(("(parser)", f"{_tick(bc['parser'])} → {_tick(hc['parser'])}"))
    for key in ("warnings", "native", "runtime"):
        if bc.get(key) != hc.get(key):
            rows.append((f"({key})", f"{_tick(str(bc.get(key)))} → {_tick(str(hc.get(key)))}"))
    if be and he:
        if be != he:
            rows.append(("(error)", f"base raised {_tick(be)}; head raises {_tick(he)}"))
    elif he:
        rows.append(("(error)", f"head raises {_tick(he)}"))
    elif be:
        rows.append(("(error)", f"parses on head; base raised {_tick(be)}"))
    return rows


def _case_inputs(manifest: dict[str, Any]) -> dict[str, dict[str, str | None]]:
    """Invert the fixture ledger once so secondary inputs such as schedules count too."""
    inputs: dict[str, dict[str, str | None]] = {}
    for path, entry in manifest.get("fixture_index", {}).items():
        digest = entry.get("sha256")
        for use in entry["uses"]:
            inputs.setdefault(use["case"], {})[path] = digest
    return inputs


def _unmatched_inputs(base: dict[str, str | None], head: dict[str, str | None]) -> str | None:
    if not base or not head:
        return "missing capture fingerprints"
    for path in sorted(base.keys() | head.keys()):
        if not base.get(path) or not head.get(path):
            return f"missing capture fingerprint for {_tick(path)}"
        if base[path] != head[path]:
            return f"capture bytes differ for {_tick(path)}"
    return None


def _captures_by_reader(manifest: dict, inputs: dict) -> dict[str, set[tuple[str, str | None]]]:
    """Compare capture identities, independent of case IDs and backend multiplicity."""
    if manifest.get("coverage_index") is not None:
        inputs = _case_inputs({"fixture_index": manifest["coverage_index"]})
    captures: dict[str, set[tuple[str, str | None]]] = {}
    for case, record in manifest["cases"].items():
        if label := record.get("reader_label"):
            captures.setdefault(label, set()).update(inputs.get(case, {}).items())
    return captures


def _positive_changes(base: dict, head: dict) -> dict[str, list[str]]:
    """Compare labels with any populated case only when both profiles recorded outcomes."""
    if "reader_evidence" not in base or "reader_evidence" not in head:
        return {}

    def populated(profile: dict) -> set[str]:
        return {label for label, cases in profile["reader_evidence"].items() if "nonempty" in cases.values()}

    old, new = populated(base), populated(head)
    changes = {}
    if old - new:
        changes["Lost nonempty coverage"] = sorted(old - new)
    if new - old:
        changes["Gained nonempty coverage"] = sorted(new - old)
    return changes


def _reader_changes(base: dict, head: dict, before: dict, after: dict) -> dict[str, list[str]]:
    """Keep gap churn visible even if the overall gap count does not change."""
    old, new = base.get("coverage"), head.get("coverage")
    if not old or not new:
        return {}
    previous, current = old["gaps"], new["gaps"]
    changes: dict[str, list[str]] = {}
    for label in sorted(previous.keys() | current.keys()):
        a, b = previous.get(label), current.get(label)
        if a is None:
            changes.setdefault("Added gaps", []).append(f"{label} ({b['status']}, {b['missing']})")
        elif b is None:
            state = (
                "removed from registry"
                if label not in head["mapped"]
                else "alias"
                if label in new["aliases"]
                else "direct"
            )
            changes.setdefault("Removed gaps", []).append(f"{label} ({a['status']} → {state})")
        elif a != b:
            fields = [f"{k}: {a.get(k)} → {b.get(k)}" for k in sorted(a.keys() | b.keys()) if a.get(k) != b.get(k)]
            changes.setdefault("Changed gap reasons", []).append(f"{label} ({', '.join(fields)})")
    for label in sorted(old["aliases"].keys() | new["aliases"].keys()):
        src, dst = old["aliases"].get(label), new["aliases"].get(label)
        if src != dst:
            changes.setdefault("Alias changes", []).append(f"{label} ({src or 'none'} → {dst or 'none'})")
    if "fixture_index" in base and "fixture_index" in head:
        changes.update(_capture_changes(base, head, before, after))
    return changes


def _capture_changes(base: dict, head: dict, before: dict, after: dict) -> dict[str, list[str]]:
    changes: dict[str, list[str]] = {}
    # Older manifests omitted the public label. Do not infer it from a
    # shared parser or turn an upgrade of the launcher into a coverage loss.
    if any("reader_label" not in c for m in (base, head) for c in m["cases"].values()):
        return changes
    left, right = _captures_by_reader(base, before), _captures_by_reader(head, after)
    for label in sorted(left.keys() | right.keys()):
        old, new = left.get(label, set()), right.get(label, set())
        for title, delta in (
            ("Removed captures", old - new),
            ("Added captures", new - old),
        ):
            for path, digest in sorted(delta):
                changes.setdefault(title, []).append(f"{label} ({path} @ {digest or 'unverified'})")
    return changes


def diff_profiles(base: Path, head: Path) -> Report:
    """Compare two ``profile`` outputs: what changed, what could not be compared, and the head's id dtypes."""
    bm, hm = _load_manifest(base), _load_manifest(head)
    # Legacy pairs predate the ledger. Never silently mix a verified input set with an unknown one.
    indexed = "fixture_index" in bm or "fixture_index" in hm
    before, after = _case_inputs(bm), _case_inputs(hm)
    changed: List[FrameDiff] = []
    both_raise: List[Tuple[str, str]] = []
    not_compared: List[Tuple[str, str]] = []
    comparable: set[str] = set()
    generated = {}
    panels: Counter[str] = Counter()
    n_frames = n_compared = 0
    ids = sorted(set(bm["cases"]) | set(hm["cases"]))
    for cid in ids:
        bc, hc = bm["cases"].get(cid), hm["cases"].get(cid)
        if bc is None or hc is None:
            side = "no such case on base" if bc is None else "removed at head: no such case there"
            changed.append(FrameDiff(cid, [("(case)", side)], is_case=True))
            continue
        rows = _case_rows(bc, hc)
        if rows:
            changed.append(FrameDiff(cid, rows, is_case=True))
        if bc["error"] and hc["error"]:
            both_raise.append((cid, _tick(hc["error"])))
        if bc["error"] or hc["error"]:
            continue
        if indexed:
            mismatch = _unmatched_inputs(before.get(cid, {}), after.get(cid, {}))
            if mismatch:
                not_compared.append((cid, mismatch))
                n_frames += len(set(bc["frames"]) | set(hc["frames"]))
                continue
        skipped = sorted(set(bc["skipped"]) | set(hc["skipped"]))
        if skipped:
            not_compared.append((cid, f"sections that are not frames: {', '.join(map(_tick, skipped))}"))
        elif not bc["frames"] and not hc["frames"]:
            not_compared.append((cid, "the parser returned no frame on either side"))
        for key in sorted(set(bc["frames"]) | set(hc["frames"])):
            n_frames += 1
            if key not in bc["frames"] or key not in hc["frames"]:
                side = "added at head" if key not in bc["frames"] else "removed at head"
                changed.append(FrameDiff(key, [("(frame)", side)]))
                continue
            fd, why, compared = _compare_frames(key, bm["frames"][key], hm["frames"][key], base, head)
            n_compared += compared
            if compared and not why:
                comparable.add(cid)
                label = cid.partition(" @ ")[0]
                panels[label] += 1
                if hc.get("runtime") and bc.get("runtime") and hm["frames"][key]["height"]:
                    generated[cid] = hc["runtime"]
            if fd.rows:
                changed.append(fd)
            if why:
                not_compared.append((key, why))
    failure = None
    if bm.get("import_error") and hm.get("import_error"):
        failure = f"`sportsdataverse` does not import on either side (head: {_tick(hm['import_error'])})"
    elif not n_compared:
        failure = "no frame's values could be read and compared on both sides, so nothing was compared"
    remapped = []
    for k in bm["uncovered"]:  # a captured label shows as a (parser) or (case) finding instead
        was, now = bm["mapped"][k], hm["mapped"].get(k)
        if now != was:
            remapped.append((k, f"{_tick(was)} → {_tick(now)}" if now else f"{_tick(was)}, removed at head"))
    cases = [manifest["cases"][cid] for manifest in (bm, hm) for cid in comparable]
    ran = {m for c in cases for m in (c["module"], c["parser"], (c["parser"] or "").partition(":")[0]) if m}
    if generated:
        ran.add("sportsdataverse._codegen_runtime")
    traces = None
    if any(m.get("http_traces") is not None for m in (bm, hm)):
        traces = http.compare(bm.get("http_traces") or {}, hm.get("http_traces") or {})
    hid, bid = _id_dtypes(hm), _id_dtypes(bm)
    conflicts = {c: t for c, t in sorted(hid.items()) if len(t) > 1}
    new = [c for c in conflicts if len(bid.get(c, {})) < 2 or not set(conflicts[c]) <= set(bid[c])]
    return Report(
        base_sha=bm.get("git_sha"),
        head_sha=hm.get("git_sha"),
        n_frames=n_frames,
        n_compared=n_compared,
        n_cases=len(ids),
        changed=changed,
        both_raise=both_raise,
        not_compared=not_compared,
        notes=[f"{side}: {m['case_list_note']}" for side, m in (("Base", bm), ("Head", hm)) if m.get("case_list_note")],
        mapped=hm["mapped"],
        uncovered=set(hm["uncovered"]),
        coverage=hm.get("coverage"),
        reader_changes={**_positive_changes(bm, hm), **_reader_changes(bm, hm, before, after)},
        reader_evidence=hm.get("reader_evidence", {}),
        panels={k: n for k, n in panels.items() if k in feeds.PANELS},
        new_active=sorted(
            label
            for label, reason in (hm.get("coverage") or {}).get("gaps", {}).items()
            if reason["status"] == "active"
            and (
                label not in bm["uncovered"]
                or (bm.get("coverage") or {}).get("gaps", {}).get(label, {}).get("status", "active") != "active"
            )
        ),
        remapped=remapped,
        compared_readers={
            label
            for cid in comparable
            if (label := hm["cases"][cid].get("reader_label")) and bm["cases"][cid].get("reader_label") == label
        },
        ran=ran,
        generated=generated,
        trace_findings=traces,
        base_src=Path(bm["src"]) if bm.get("src") else None,
        failure=failure,
        id_conflicts=conflicts,
        new_id_conflicts=new,
    )


def _cell(s: str) -> str:
    return s.replace("|", "\\|").replace("\n", " ")


def _clip(s: str, cap: Optional[int]) -> str:
    """``s`` cut to about ``CELL_CHARS`` at a list boundary, closing a cut code span, in the capped report."""
    if cap is None or len(s) <= CELL_CHARS:
        return s
    cut = s.rfind(", ", 0, CELL_CHARS)
    out = s[:cut] if cut > 0 else s[: CELL_CHARS - 1]
    return out + ("`" if out.count("`") % 2 else "") + ", …"


def _code(s: str) -> str:
    return _tick(_cell(s)) if s else ""


def _sha(s: Optional[str]) -> str:
    return f"`{s[:7]}`" if s else "?"


def _id_line(c: str, t: Dict[str, int]) -> str:
    return f"{_tick(c)} (" + ", ".join(f"{k} ×{v}" for k, v in sorted(t.items(), key=lambda kv: -kv[1])) + ")"


def _listed(items: List[str], cap: Optional[int], sep: str = "; ") -> str:
    """``items`` joined, cut to ``LIST_CAP`` names in the capped report."""
    more = len(items) - LIST_CAP
    if cap is None or more <= 0:
        return sep.join(items)
    return sep.join(items[:LIST_CAP]) + f" and {more} more (named in the `data-diff` artifact)"


def _yaml_labels(path: str, text: str, r: Report) -> Tuple[List[str], List[str]]:
    """The parser labels an endpoint YAML maps at head, and those no case runs through the parser it names."""
    if "\nparser_module:" in text:
        labels = [k for k in r.mapped if k.startswith(Path(path).stem + ".")]
        return labels, [k for k in labels if k in r.uncovered]
    # an ESPN host's YAML: its cases come from ENDPOINT_PARSERS, under the same short names
    parsers = {
        f"espn.{e['short']}": e["parser"]
        for e in ((yaml.safe_load(text) or {}).get("endpoints") or [])
        if e.get("parser")
    }
    return list(parsers), [
        k for k, fn in parsers.items() if k in r.uncovered or r.mapped.get(k, "").partition(":")[2] != fn
    ]


def _parser_names(module: str, text: str) -> list[str]:
    """Include known uncovered producers whose names fall outside the parse* convention."""
    names = _PARSE_FN.findall(text)
    for producer in _PRODUCERS.values():
        if module == producer.module:
            names.extend(name for name in producer.gaps if f"def {name.rsplit('.', 1)[-1]}(" in text)
    return names


def _changed_parser_lines(r: Report, changed_files: List[str], cap: Optional[int]) -> List[str]:
    """The files this PR changes whose output no case, or not every case, checks."""
    none: List[str] = []
    partly: List[str] = []
    other: List[str] = []
    affected: set[str] = set()
    for f in sorted(set(changed_files)):
        yml = re.fullmatch(r"tools/codegen/endpoints/\w+\.yaml", f)
        if not yml and not f.startswith("sportsdataverse/"):
            continue
        roots = [root for root in (ROOT, r.base_src) if root and (root / f).is_file()]  # head's copy, else base's
        text = roots[0].joinpath(f).read_text(encoding="utf-8") if roots and (yml or f.endswith(".py")) else ""
        name = _tick(f) + ("" if (ROOT / f).exists() else " (deleted)")
        unrun: List[str] = []
        if yml:
            labels, gaps = _yaml_labels(f, text, r)
            affected.update(labels)
            ran, is_parser = len(gaps) < len(labels), bool(labels)
        elif f.endswith(".py"):
            mod = f[: -len(".py")].replace("/", ".").removesuffix(".__init__")
            module_labels = {k for k, target in r.mapped.items() if target.partition(":")[0] == mod}
            affected.update(module_labels)
            gaps = sorted(r.uncovered & module_labels)
            fns = _parser_names(mod, text)
            unrun = [fn for fn in dict.fromkeys(fns) if fn[0] != "_" and f"{mod}:{fn}" not in r.ran]
            ran, is_parser = mod in r.ran, bool(gaps or fns or "parser" in f.rpartition("/")[2])
        else:
            gaps, ran, is_parser = [], False, False
        if not ran:
            (none if is_parser else other).append(name)
        elif gaps or unrun:
            why = [f"{len(gaps)} endpoints without a case"] if gaps else []
            why += [f"no case calls {_listed([_tick(fn) for fn in unrun], cap, ', ')} directly"] if unrun else []
            partly.append(f"{name} ({'; '.join(why)})")
    lines = []
    if none:
        lines.append(f"- **{len(none)} parser files this PR changes have no case, so a change in their output ")
        lines[-1] += f"does not show here:** {_listed(none, cap)}"
    if partly:
        lines.append(f"- {len(partly)} parser files this PR changes are only partly covered: {_listed(partly, cap)}")
    if other:
        lines.append(
            f"- {len(other)} other library files this PR changes are run by no case directly, so their output "
        )
        lines[-1] += f"was not checked: {_listed(other, cap)}"
    # A case for another label sharing the same callable cannot establish equivalence.
    aliases = (r.coverage or {}).get("aliases", {})
    for reason, readers in (
        ("without a capture", affected & r.uncovered),
        (
            "planned but without comparable frames",
            affected.intersection(r.mapped) - r.uncovered - aliases.keys() - r.compared_readers,
        ),
    ):
        if readers:
            lines.append(
                f"- Changed endpoint labels {reason} ({len(readers)}): {_listed(list(map(_tick, sorted(readers))), cap)}"
            )
    env = [_tick(f) for f in ("pyproject.toml", "uv.lock") if f in changed_files]
    if env:
        lines.append(f"- This PR changes {' and '.join(env)}, but both sides ran in head's environment: what a ")
        lines[-1] += "dependency change does to the output does not show here."
    return lines


def _active_gap_groups(gaps: dict[str, Any], evidence: dict[str, dict[str, str]]) -> dict[str, list[str]]:
    """Partition active gaps by available evidence without crediting shared parsers."""
    groups: dict[str, list[str]] = {}
    for name, gap in sorted(gaps.items()):
        if gap["status"] != "active":
            continue
        states = set(evidence.get(name, {}).values())
        if "refused" in states:
            reason = "Access refused in archive"
        elif states.intersection({"empty", "no data"}):
            reason = "No rows in archive"
        elif "registered capture" in gap["missing"]:
            reason = "Capture needed"
        else:
            reason = "Check registered input and schema"
        groups.setdefault(reason, []).append(name)
    return groups


def _coverage_lines(r: Report, cap: int | None) -> list[str]:
    if not r.coverage:
        return []
    reasons, aliases = r.coverage["gaps"], r.coverage["aliases"]
    lines = []
    if r.new_active:
        lines.append(
            f"- **Newly uncovered active readers ({len(r.new_active)})** {_listed(list(map(_tick, r.new_active)), cap)}"
        )
    lines.append(
        f"- {r.coverage['direct']} labels have direct cases, {len(aliases)} are schema aliases and {len(reasons)} have no case. Sharing a parser does not exercise another endpoint."
    )
    if r.reader_evidence:
        lines.append(
            "- **Reader evidence** · A label can have several outcomes. Empty frames and refusals provide no positive row evidence."
        )
        for state in ("nonempty", "empty", "refused", "no data", "unverified"):
            labels = sorted(label for label, records in r.reader_evidence.items() if state in records.values())
            suffix = ""
            if labels and (state != "nonempty" or cap is None):
                suffix = " " + _listed([_tick(k) for k in labels], cap)
            lines.append(f"  - {state} ({len(labels)}){suffix}")
    for reason, readers in _active_gap_groups(reasons, r.reader_evidence).items():
        lines.append(f"- {reason} ({len(readers)}) {_listed(list(map(_tick, readers)), cap)}")
    for title, values in r.reader_changes.items():
        lines.append(f"- **{title} ({len(values)})** {_listed(list(map(_tick, values)), cap)}")
    ordered = sorted(reasons, key=lambda k: (reasons[k]["status"] != "active", bool(reasons[k]["shared_target"]), k))
    for status, count in Counter(reasons[k]["status"] for k in ordered).items():
        labels = [k for k in ordered if reasons[k]["status"] == status]
        lines.append(f"- {status.capitalize()} ({count}) — {_listed(list(map(_tick, labels)), cap)}")
    if aliases:
        lines.append(f"- Schema aliases — {_listed([f'{_tick(k)} → {_tick(v)}' for k, v in aliases.items()], cap)}")
    if cap is None:
        lines += [
            "",
            "| Label | Status | Registry | Example active reader | Parser owner | Missing input | Shares target with |",
            "|---|---|---|---|---|---|---|",
        ]
        for k in ordered:
            fields = ("status", "registry", "reader", "owner", "missing", "shared_target")
            lines.append("| " + " | ".join([_tick(k), *[_code(reasons[k][f] or "—") for f in fields]]) + " |")
    return lines


def _supplemental_lines(r: Report, paths: list[str] | None, cap: int | None) -> list[str]:
    lines = []
    for label, count in sorted(r.panels.items()):
        module, attr, _ = feeds.PANELS[label]
        path = module.replace(".", "/") + ".py"
        if cap is None or paths is None or path in paths:
            lines.append(f"- {_tick(path)} · {_tick(attr)} · {count} frames compared")
    if r.generated:
        lines += ["", "**Generated readers through the shared runtime**", ""]
        for cid, trace in sorted(r.generated.items()):
            lines.append(
                f"- {_tick(cid)}: {_tick(trace['reader'])} → {_tick(trace['parser'])}, parameters {_tick(json.dumps(trace['params'], sort_keys=True))}, context {_tick(json.dumps(trace['context'], sort_keys=True))}"
            )
    if r.trace_findings is not None and (
        cap is None or paths is None or set(paths) & http.TRIGGER_PATHS or any(r.trace_findings.values())
    ):
        lines += ["", f"**HTTP replay ({http.COUNT} expected traces, separate from parser frames)**", ""]
        for category, keys in r.trace_findings.items():
            lines.append(f"- {len(keys)} {category}" + (f": {_listed([_tick(k) for k in keys], cap)}" if keys else ""))
    return lines


def render(r: Report, cap: Optional[int] = DEFAULT_CAP, changed_files: Optional[List[str]] = None) -> str:
    """The markdown report; ``cap`` bounds the table rows (``None``: the full report, for the artifact).

    ``changed_files`` are the paths the PR changed (``None``: not known, and the report says so)."""
    lines = [MARKER, "### Parser data diff", ""]
    shas = f"base {_sha(r.base_sha)} → head {_sha(r.head_sha)}"
    gaps = (
        ("cases raise on both sides", r.both_raise),
        ("frames or cases hold values that could not be compared", r.not_compared),
        ("mapped parsers without a case were removed or repointed", r.remapped),
    )
    but = "; ".join(f"{len(items)} {what}" for what, items in gaps if items)
    but = f" **Not everything was compared:** {but}." if but else ""
    if r.failure:
        lines.append(f"**The data diff failed:** {r.failure} ({shas}). Nothing here shows the output is unchanged.")
    elif not r.changed:
        lines.append(
            f"No change on the {r.n_compared} frames compared ({shas}, {r.n_cases} parser × fixture cases).{but}"
        )
    if r.changed:
        n_case = sum(fd.is_case for fd in r.changed)
        lines += [
            *([""] if r.failure else []),
            f"{shas}: **{len(r.changed) - n_case} of {r.n_frames} frames changed; {n_case} of {r.n_cases} cases "
            "raise differently, run another parser or are on one side only** "
            f"(a case is a parser × fixture; both sides read head's fixtures).{but}",
            "",
            "| frame or case | column | change |",
            "|---|---|---|",
        ]
        rows = [(fd.key if i == 0 else "", col, ch) for fd in r.changed for i, (col, ch) in enumerate(fd.rows)]
        shown = rows if cap is None else rows[:cap]
        lines += [f"| {_code(k)} | {_cell(c)} | {_cell(_clip(ch, cap))} |" for k, c, ch in shown]
        if len(rows) > len(shown):
            more = len(r.changed) - sum(1 for k, _, _ in shown if k)
            lines += [
                "",
                f"…and {len(rows) - len(shown)} more rows ({more} more frames or cases): "
                "the full table is in the `data-diff` artifact.",
            ]
    if r.changed and r.id_conflicts:
        lines += [
            "",
            f"**Id dtypes at head:** {len(r.id_conflicts)} id or key column names carry more than one dtype "
            f"across frames ({len(r.new_id_conflicts)} new in this PR).",
        ]
        listed = r.new_id_conflicts[:15] if cap is not None else list(r.id_conflicts)
        lines += [
            f"- {_id_line(c, r.id_conflicts[c])}" + (" **new**" if c in r.new_id_conflicts else "") for c in listed
        ]
    lines.extend(_supplemental_lines(r, changed_files, cap))
    lines += ["", "**Not compared**", ""]
    if changed_files is None:
        lines.append("- The files this PR changes were not given, so a changed parser without a case is not named.")
    else:
        lines += _changed_parser_lines(r, changed_files, cap)
    lines += [f"- {n}." for n in r.notes]
    for what, items in gaps:
        names = [f"{_tick(k)} ({why})" for k, why in items]
        lines.append(f"- {len(items)} {what}" + (f": {_listed(names, cap)}" if items else "") + ".")
    targets = set(r.mapped.values())
    planned = {target for label, target in r.mapped.items() if label not in r.uncovered}
    lines.append(f"- {len(planned)} of {len(targets)} distinct parser targets are in the fixture plan.")
    line = f"- {len(r.uncovered)} of {len(r.mapped)} endpoint labels have no case in the fixture plan"
    lines.append(
        line
        + (f": {_listed([_tick(k) for k in sorted(r.uncovered)], None)}." if cap is None and not r.coverage else ".")
    )
    extra = {k for k in r.mapped if feeds.supplemental(k)}
    if extra:
        lines.append(
            f"- On the original inventory, {len(r.uncovered - extra)} of {len(r.mapped) - len(extra)} labels have no case. The supplemental panel adds {len(extra)} labels."
        )
    lines.extend(_coverage_lines(r, cap))
    if changed_files is not None:
        fixtures = [_tick(f) for f in sorted(changed_files) if _FIXTURE.match(f)]
        lines += ["", f"Fixtures changed in this PR ({len(fixtures)}; both sides read head's copies)"]
        lines[-1] += f": {_listed(fixtures, cap)}" if fixtures else "."
    return re.sub(r"@(?=\w)", "@\u200b", "\n".join(lines)) + "\n"  # a column or error text must not @-mention anyone


# ------------------------------------------------------------------------------------------ cli


def main(argv: Optional[List[str]] = None) -> int:
    ap = argparse.ArgumentParser(description=(__doc__ or "").split("\n\n")[0])
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("profile", help="run every mapped parser on every fixture; one parquet per frame")
    p.add_argument("--src", type=Path, required=True, help="the checkout whose sportsdataverse is profiled")
    p.add_argument("--fixtures", type=Path, default=ROOT, help="the checkout whose committed fixtures are read")
    p.add_argument("--out", type=Path, required=True)
    plans = p.add_mutually_exclusive_group()
    plans.add_argument(
        "--require-source-plan",
        action="store_true",
        help="stop before profiling if the source inventory is unavailable or incompatible",
    )
    plans.add_argument(
        "--plan", type=Path, help="a saved build_plan JSON file (use the same launcher for both revisions)"
    )
    d = sub.add_parser("diff", help="compare two profiles and write a markdown report")
    d.add_argument("--base", type=Path, required=True)
    d.add_argument("--head", type=Path, required=True)
    d.add_argument("--md", type=Path, required=True, help="the capped report (the PR comment)")
    d.add_argument("--full", type=Path, help="the uncapped report (the job artifact)")
    d.add_argument("--changed-files", type=Path, help="a file listing the paths the PR changed, one per line")
    d.add_argument("--cap", type=int, default=DEFAULT_CAP)
    d.add_argument("--base-sha", help="the base commit to name in the report (default: the profile's)")
    d.add_argument("--head-sha", help="the head commit to name in the report (default: the profile's)")
    plan = sub.add_parser("_plan", help=argparse.SUPPRESS)
    plan.add_argument("--fixtures", type=Path, default=ROOT)
    plan.add_argument("--out", type=Path, required=True)
    a = ap.parse_args(argv)

    if a.cmd == "_plan":
        _drop_editable_finders()
        a.out.write_text(json.dumps(build_plan(a.fixtures.resolve())), encoding="utf-8")
        return 0
    if a.cmd == "profile":
        m = profile(a.src, a.fixtures, a.out, a.plan, require_source_plan=a.require_source_plan)
        raised = sum(1 for c in m["cases"].values() if c["error"])
        print(f"profiled {m['n_cases']} cases -> {len(m['frames'])} frames ({raised} raised) in {m['elapsed_s']}s")
        return 0
    rep = diff_profiles(a.base, a.head)
    rep.base_sha, rep.head_sha = a.base_sha or rep.base_sha, a.head_sha or rep.head_sha
    files = None
    if a.changed_files:
        files = [ln.strip() for ln in a.changed_files.read_text(encoding="utf-8").splitlines() if ln.strip()]
    a.md.parent.mkdir(parents=True, exist_ok=True)
    a.md.write_text(render(rep, a.cap, files), encoding="utf-8")
    if a.full:
        a.full.parent.mkdir(parents=True, exist_ok=True)
        a.full.write_text(render(rep, None, files), encoding="utf-8")
    if rep.failure:
        print(f"pr_data_diff: {rep.failure}", file=sys.stderr)
        return 1
    print(f"{len(rep.changed)} findings on {rep.n_compared} frames compared")
    return 0


if __name__ == "__main__":
    sys.exit(main())
