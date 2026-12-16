"""Profile every parser on the committed fixtures at two commits, then diff the frames column by column.

A pull request that touches parser or producer code changes what the parsers emit; this tool shows
how. ``profile`` runs every parser the repo already maps to a committed capture and writes one
parquet per output frame plus a ``manifest.json``; ``diff`` compares two profiles (a PR's base and
head) and writes a short markdown report of the frames that changed. ``.github/workflows/data-diff.yml``
runs both on every parser PR and posts the report as one sticky comment.

Usage::

    uv run python tools/pr_data_diff.py profile --src <checkout> --out <dir>
    uv run python tools/pr_data_diff.py diff --base <dir> --head <dir> --md <file> [--full <file>]

``profile --src`` imports ``sportsdataverse`` from ``<checkout>`` (first on ``sys.path``) and exits
nonzero if it would resolve anywhere else: an editable install's finder would otherwise win and
profile the wrong code. A checkout whose package fails to import is recorded as that error on every
case. The case list (which parser on which capture) comes from this tool's own checkout and the
fixture bytes from ``--fixtures`` (default and normal use: this checkout), so both sides run the same
cases on the same bytes and only the code differs. The cases reuse the repo's enumerations, never a
list of their own:

- every native endpoint on every committed capture (``tools/codegen/native_captures.py``, shared with
  ``tests/codegen/test_native_schema_sweep.py``);
- every ESPN ``ENDPOINT_PARSERS`` entry on its per-league captures ``tests/fixtures/espn/<short>_<league>.json``
  (the leagues ``generate.py --schemas`` reads), plus the curated returns-schema parsers
  (``generate._return_schema_parsers``) on the same captures where the registry does not reach them;
- the soccer/cricket ESPN parsers on their ``site-v2`` captures (``generate._SPORT_SPECIFIC_SCHEMAS``).

A parser that raises is a case-level finding, not a crash. ``diff`` exits 0 whatever it finds (the
report is informational); either subcommand exits nonzero only when the tool itself fails.
"""

from __future__ import annotations

import argparse
import hashlib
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
from typing import Any, Callable, Dict, Iterable, List, Optional, Tuple

import polars as pl

ROOT = Path(__file__).resolve().parents[1]
MARKER = "<!-- sdv-data-diff -->"
MANIFEST = "manifest.json"
# ``*_id``, ``id``, ``*_key`` and ``*Id``: the id / join-key columns the one-dtype-per-id rule covers.
ID_RE = re.compile(r"^id$|_id$|_key$|[A-Za-z0-9]Id$")
NULL_POINTS = 1.0  # a null-rate move is shown when it exceeds this many percentage points
DEFAULT_CAP = 60  # table rows in the capped (comment) report
CELL_CHARS = 300  # a longer change cell (a long column list) is clipped in the capped report
# What a parser run may raise: a polars panic is a BaseException, not an Exception.
_RAISES = (Exception, pl.exceptions.PanicException)


# ----------------------------------------------------------------------------------------- plan


def build_plan(fixtures: Path) -> List[Dict[str, str]]:
    """Every (parser, capture) case this checkout maps, as JSON-ready dicts.

    Imports this checkout's ``tools.codegen`` and ``sportsdataverse`` (for ``ENDPOINT_PARSERS``),
    so ``profile`` runs it in a child process and never imports two ``sportsdataverse`` trees at once.
    Each case names the module and attribute to call, not the callable, so ``profile`` resolves it
    in the checkout under test. Fixture paths are relative to the repo root; a case is kept only when
    its capture exists under ``fixtures``.
    """
    if str(ROOT) not in sys.path:
        sys.path.insert(0, str(ROOT))
    from sportsdataverse._common_espn_parsers import ENDPOINT_PARSERS
    from tools.codegen import generate, native_captures

    cases: List[Dict[str, str]] = []
    for c in native_captures.cases():
        api = native_captures.api(c.stem)
        ep = next(e for e in api.endpoints if e.short == c.short)
        fx = c.cap.resolve().relative_to(ROOT).as_posix()
        if (fixtures / fx).exists():
            cases.append(
                {
                    "parser": f"{c.stem}.{c.short}",
                    "module": f"sportsdataverse.{api.parser_module}",
                    "attr": ep.parser,
                    "fixture": fx,
                }
            )
    leagues = generate._espn_capture_leagues()

    def rel(p: Path) -> str:
        return p.resolve().relative_to(ROOT).as_posix()

    covered = set()  # (fixture, function): a curated schema parser already reached through the registry
    for short in sorted(ENDPOINT_PARSERS):
        fn = ENDPOINT_PARSERS[short]
        for lg in leagues:
            fx = rel(generate._espn_capture(short, lg))
            if (fixtures / fx).exists():
                covered.add((fx, fn.__module__, fn.__qualname__))
                cases.append(
                    {
                        "parser": f"espn.{short}",
                        "module": "sportsdataverse._common_espn_parsers",
                        "registry": "ENDPOINT_PARSERS",
                        "attr": short,
                        "fixture": fx,
                    }
                )
    # The curated returns-schema parsers (``generate.py --schemas``) read ``<name>_<league>.json`` too, some
    # under a name the registry does not use (``teams`` is ``parse_teams``; the registry calls it ``teams_site``).
    for name, (fn, _kind) in generate._return_schema_parsers().items():
        for lg in leagues:
            fx = rel(generate._espn_capture(name, lg))
            if (fixtures / fx).exists() and (fx, fn.__module__, fn.__qualname__) not in covered:
                cases.append(
                    {"parser": f"espn.{fn.__name__}", "module": fn.__module__, "attr": fn.__name__, "fixture": fx}
                )
    for sport, _prefix, sport_leagues, endpoints, modpath in generate._SPORT_SPECIFIC_SCHEMAS:
        for schema_key, (attr, _kind) in endpoints.items():
            for lg in sport_leagues:
                fx = rel(generate._sport_capture(sport, lg, schema_key))
                if (fixtures / fx).exists():
                    cases.append({"parser": f"{sport}.{attr}", "module": modpath, "attr": attr, "fixture": fx})
    for c in cases:
        c["id"] = f"{c['parser']} @ {c['fixture']}"
    dupes = sorted(k for k, n in Counter(c["id"] for c in cases).items() if n > 1)
    if dupes:
        raise ValueError(f"duplicate case ids: {dupes[:5]}")
    return cases


def _plan_in_child(fixtures: Path) -> List[Dict[str, str]]:
    """:func:`build_plan` in a fresh interpreter (it imports this checkout's ``sportsdataverse``)."""
    with tempfile.TemporaryDirectory() as tmp:
        out = Path(tmp) / "plan.json"
        cmd = [sys.executable, str(Path(__file__).resolve()), "_plan", "--fixtures", str(fixtures), "--out", str(out)]
        r = subprocess.run(cmd, cwd=ROOT, capture_output=True, text=True, encoding="utf-8", errors="replace")
        if r.returncode:
            raise SystemExit(f"pr_data_diff: building the case list failed:\n{r.stderr[-4000:]}")
        return json.loads(out.read_text(encoding="utf-8"))


# -------------------------------------------------------------------------------------- profile


def _under(path: Optional[Path], src: Path) -> str:
    """``path`` as text; exits nonzero unless it lies inside ``src`` (an editable install's finder won)."""
    if path is None or not path.resolve().is_relative_to(src):
        raise SystemExit(f"pr_data_diff: --src {src} was not imported; sportsdataverse resolved to {path}")
    return str(path.resolve())


def import_from(src: Path) -> Tuple[str, Optional[str]]:
    """Import ``sportsdataverse`` from ``src``: ``(its __init__ path, the import error or None)``.

    Exits nonzero when the package resolves outside ``src``; an import that raises inside ``src``
    (a broken checkout) is returned, so every case records it instead of the tool crashing.
    """
    src = src.resolve()
    sys.path.insert(0, str(src))
    importlib.invalidate_caches()
    try:
        import sportsdataverse
    except _RAISES as exc:  # noqa: BLE001 -- a checkout that cannot import is a finding on every case
        spec = importlib.util.find_spec("sportsdataverse")
        return _under(Path(spec.origin) if spec is not None and spec.origin else None, src), _error(exc)
    return _under(Path(sportsdataverse.__file__), src), None


def _resolve(case: Dict[str, str]) -> Callable[..., Any]:
    mod = importlib.import_module(case["module"])
    if case.get("registry"):
        return getattr(mod, case["registry"])[case["attr"]]
    return getattr(mod, case["attr"])


def _as_frames(out: Any) -> Dict[str, pl.DataFrame]:
    """A parser's return value as ``{section: frame}`` (``""`` for a single frame)."""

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
        return {"": single}
    if isinstance(out, dict):
        frames = {str(k): f for k, v in out.items() if (f := one(v)) is not None}
        if frames or not out:
            return frames
    raise TypeError(f"the parser returned {type(out).__name__}, not a frame or a dict of frames")


def _error(exc: BaseException) -> str:
    msg = str(exc).strip().splitlines()
    return f"{type(exc).__name__}: {msg[0][:200]}" if msg else type(exc).__name__


def run_cases(cases: Iterable[Dict[str, str]], fixtures: Path) -> Dict[str, Dict[str, Any]]:
    """Run each case; ``{case id: {"case": case, "frames": {section: frame}, "error": str | None}}``."""
    results: Dict[str, Dict[str, Any]] = {}
    for case in cases:
        res: Dict[str, Any] = {"case": case, "frames": {}, "error": None}
        try:
            parser = _resolve(case)
            path = fixtures / case["fixture"]
            text = path.read_text(encoding="utf-8")
            payload = json.loads(text) if path.suffix == ".json" else text
            with warnings.catch_warnings():
                warnings.simplefilter("ignore")
                res["frames"] = _as_frames(parser(payload))
        except _RAISES as exc:  # noqa: BLE001 -- a parser that raises is a finding to report, not a crash
            res["error"] = _error(exc)
        results[case["id"]] = res
    return results


def _frame_key(case_id: str, section: str) -> str:
    return f"{case_id} [{section}]" if section else case_id


def _unwritable(dtype: pl.DataType) -> bool:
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


def write_profile(out: Path, results: Dict[str, Dict[str, Any]], meta: Dict[str, Any]) -> Dict[str, Any]:
    """Write one parquet per frame plus ``manifest.json`` (schema, height, null counts) into ``out``."""
    out.mkdir(parents=True, exist_ok=True)
    cases: Dict[str, Any] = {}
    frames: Dict[str, Any] = {}
    for cid, res in results.items():
        cases[cid] = {"error": res["error"], "frames": []}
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
                except _RAISES as exc:  # noqa: BLE001 -- an unwritable frame only skips the value compare
                    entry["write_error"] = _error(exc)
            frames[key] = entry
    manifest = {**meta, "cases": cases, "frames": frames}
    (out / MANIFEST).write_text(json.dumps(manifest, indent=1, sort_keys=True), encoding="utf-8")
    return manifest


def _git_sha(src: Path) -> Optional[str]:
    try:
        out = subprocess.run(["git", "-C", str(src), "rev-parse", "HEAD"], capture_output=True, text=True, check=True)
    except (OSError, subprocess.CalledProcessError):
        return None
    return out.stdout.strip() or None


def profile(
    src: Path, fixtures: Path, out: Path, plan: Optional[Path] = None, only: Optional[str] = None
) -> Dict[str, Any]:
    """Profile ``src``'s parsers on the cases of ``plan`` (default: this checkout's) into ``out``."""
    t0 = time.perf_counter()
    fixtures = fixtures.resolve()
    cases = json.loads(plan.read_text(encoding="utf-8")) if plan else _plan_in_child(fixtures)
    if only:
        cases = [c for c in cases if only in c["id"]]
    sdv_file, import_error = import_from(src)
    if import_error:
        results = {c["id"]: {"case": c, "frames": {}, "error": import_error} for c in cases}
    else:
        results = run_cases(cases, fixtures)
    meta = {
        "src": str(src.resolve()),
        "git_sha": _git_sha(src),
        "sportsdataverse_file": sdv_file,
        "import_error": import_error,
        "polars": pl.__version__,
        "n_cases": len(cases),
        "elapsed_s": round(time.perf_counter() - t0, 1),
    }
    return write_profile(out, results, meta)


# ----------------------------------------------------------------------------------------- diff


@dataclass
class FrameDiff:
    """What changed in one frame (or one case, when a side raised or a frame is on one side only)."""

    key: str
    rows: List[Tuple[str, str]] = field(default_factory=list)  # (column or "(rows)" etc., change)


@dataclass
class Report:
    """Everything :func:`render` writes."""

    base_sha: Optional[str]
    head_sha: Optional[str]
    n_frames: int
    n_cases: int
    changed: List[FrameDiff]
    both_raise: List[Tuple[str, str]]
    id_conflicts: Dict[str, Dict[str, int]]  # at head: id name -> {dtype: frame count}
    new_id_conflicts: List[str]


def _load_manifest(d: Path) -> Dict[str, Any]:
    return json.loads((d / MANIFEST).read_text(encoding="utf-8"))


def _pct(n: int, d: int) -> float:
    return 100.0 * n / d if d else 0.0


def _same(x: Any, y: Any) -> bool:
    """Python-value equality where null equals null and NaN equals NaN, through lists and structs."""
    if isinstance(x, float) and isinstance(y, float) and math.isnan(x) and math.isnan(y):
        return True
    if isinstance(x, (list, tuple)) and isinstance(y, (list, tuple)):
        return len(x) == len(y) and all(_same(a, b) for a, b in zip(x, y))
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
        return sum(not _same(x, y) for x, y in zip(a.to_list(), b.to_list()))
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


def _value_changes(b: Dict[str, Any], h: Dict[str, Any], bdir: Path, hdir: Path, shared: List[str]) -> Dict[str, int]:
    """``{column: rows whose value changed}`` for the shared columns of two equal-height frames."""
    bs, hs = dict(b["schema"]), dict(h["schema"])
    bdf, hdf = pl.read_parquet(bdir / b["file"]), pl.read_parquet(hdir / h["file"])
    flat = [c for c in shared if _flat(bs[c]) and _flat(hs[c])]
    ids = [c for c in flat if ID_RE.search(c)]
    keys = _sort_keys(bdf, hdf, ids, [c for c in flat if c not in ids])
    bdf, hdf = _sorted(bdf, keys), _sorted(hdf, keys)
    text = set(b.get("text_columns", [])) | set(h.get("text_columns", []))  # repr text: never compared
    return {c: n for c in shared if c not in text and (n := _changed_rows(bdf[c], hdf[c]))}


def _compare_frames(key: str, b: Dict[str, Any], h: Dict[str, Any], bdir: Path, hdir: Path) -> FrameDiff:
    fd = FrameDiff(key)
    bs, hs = dict(b["schema"]), dict(h["schema"])
    if b["height"] != h["height"]:
        fd.rows.append(("(rows)", f"{b['height']} → {h['height']}"))
    added = [f"{_tick(c)} {t}" for c, t in hs.items() if c not in bs]
    removed = [f"{_tick(c)} {t}" for c, t in bs.items() if c not in hs]
    if added:
        fd.rows.append((f"(+{len(added)} columns)", ", ".join(added)))
    if removed:
        fd.rows.append((f"(-{len(removed)} columns)", ", ".join(removed)))
    shared = [c for c in hs if c in bs]
    per_col: Dict[str, List[str]] = {}
    for c in shared:
        if bs[c] != hs[c]:
            per_col.setdefault(c, []).append(f"dtype {bs[c]} → {hs[c]}")
        bn, hn = _pct(b["nulls"][c], b["height"]), _pct(h["nulls"][c], h["height"])
        if abs(hn - bn) > NULL_POINTS:
            per_col.setdefault(c, []).append(f"nulls {bn:.1f}% → {hn:.1f}%")
    not_compared = None
    if b["height"] == h["height"] and h["height"] and shared:
        if b["file"] and h["file"]:
            try:
                for c, n in _value_changes(b, h, bdir, hdir, shared).items():
                    per_col.setdefault(c, []).append(f"{_pct(n, h['height']):.1f}% of rows changed")
            except _RAISES as exc:  # noqa: BLE001 -- one frame's odd dtype must not sink the whole diff
                not_compared = _error(exc)
        else:
            not_compared = b.get("write_error") or h.get("write_error") or "no parquet"
    fd.rows += [(_tick(c), "; ".join(v)) for c, v in per_col.items()]
    if fd.rows and not_compared:  # alone it is not a change: an unwritable frame is unwritable on every PR
        fd.rows.append(("(values)", f"not compared: {not_compared}"))
    if fd.rows:
        ids_at_head = [f"{_tick(c)} {t}" for c, t in hs.items() if ID_RE.search(c)]
        if ids_at_head:
            fd.rows.append(("(ids at head)", " · ".join(ids_at_head)))
    return fd


def _id_dtypes(m: Dict[str, Any]) -> Dict[str, Dict[str, int]]:
    """``{id column: {dtype: frames}}`` over every frame (an all-null ``Null`` column carries no dtype)."""
    out: Dict[str, Dict[str, int]] = {}
    for f in m["frames"].values():
        for c, t in f["schema"]:
            if ID_RE.search(c) and t != "Null":
                out.setdefault(c, {}).setdefault(t, 0)
                out[c][t] += 1
    return out


def _case_finding(cid: str, be: Optional[str], he: Optional[str]) -> Optional[FrameDiff]:
    """The finding for a case that raised on at least one side (``None``: the same error on both)."""
    if be and he:
        return None if be == he else FrameDiff(cid, [("(error)", f"base raised {be}; head raises {he}")])
    if he:
        return FrameDiff(cid, [("(error)", f"head raises {he}")])
    return FrameDiff(cid, [("(error)", f"parses on head; base raised {be}")])


def diff_profiles(base: Path, head: Path) -> Report:
    """Compare two ``profile`` outputs: the frames and cases that changed, plus the head's id dtypes."""
    bm, hm = _load_manifest(base), _load_manifest(head)
    changed: List[FrameDiff] = []
    both_raise: List[Tuple[str, str]] = []
    for cid in sorted(set(bm["cases"]) | set(hm["cases"])):
        bc, hc = bm["cases"].get(cid), hm["cases"].get(cid)
        if bc is None or hc is None:
            side = "profiled on head only" if bc is None else "profiled on base only"
            changed.append(FrameDiff(cid, [("(case)", side)]))
            continue
        if bc["error"] or hc["error"]:
            finding = _case_finding(cid, bc["error"], hc["error"])
            if finding is None:
                both_raise.append((cid, hc["error"]))
            else:
                changed.append(finding)
            continue
        for key in sorted(set(bc["frames"]) | set(hc["frames"])):
            if key not in bc["frames"] or key not in hc["frames"]:
                side = "added at head" if key not in bc["frames"] else "removed at head"
                changed.append(FrameDiff(key, [("(frame)", side)]))
                continue
            fd = _compare_frames(key, bm["frames"][key], hm["frames"][key], base, head)
            if fd.rows:
                changed.append(fd)
    hid, bid = _id_dtypes(hm), _id_dtypes(bm)
    conflicts = {c: t for c, t in sorted(hid.items()) if len(t) > 1}
    new = [c for c in conflicts if len(bid.get(c, {})) < 2 or not set(conflicts[c]) <= set(bid[c])]
    return Report(
        base_sha=bm.get("git_sha"),
        head_sha=hm.get("git_sha"),
        n_frames=len(hm["frames"]),
        n_cases=len(hm["cases"]),
        changed=changed,
        both_raise=both_raise,
        id_conflicts=conflicts,
        new_id_conflicts=new,
    )


def _cell(s: str) -> str:
    return s.replace("|", "\\|").replace("\n", " ")


def _clip(s: str, cap: Optional[int]) -> str:
    """``s`` cut to about ``CELL_CHARS`` at a list boundary (never inside a code span) in the capped report."""
    if cap is None or len(s) <= CELL_CHARS:
        return s
    cut = s.rfind(", ", 0, CELL_CHARS)
    return (s[:cut] if cut > 0 else s[: CELL_CHARS - 1]) + ", …"


def _code(s: str) -> str:
    return _tick(_cell(s)) if s else ""


def _sha(s: Optional[str]) -> str:
    return f"`{s[:7]}`" if s else "?"


def _id_line(c: str, t: Dict[str, int]) -> str:
    return f"{_tick(c)} (" + ", ".join(f"{k} ×{v}" for k, v in sorted(t.items(), key=lambda kv: -kv[1])) + ")"


def render(r: Report, cap: Optional[int] = DEFAULT_CAP, changed_fixtures: Iterable[str] = ()) -> str:
    """The markdown report; ``cap`` bounds the table rows (``None``: the full report, for the artifact)."""
    lines = [MARKER, "### Parser data diff", ""]
    fixtures = sorted(changed_fixtures)
    fx_line = (
        f"Fixtures changed in this PR ({len(fixtures)}; head's copies are profiled on both sides): "
        + ", ".join(_tick(f) for f in fixtures[:10])
        + (f" and {len(fixtures) - 10} more" if len(fixtures) > 10 else "")
    )
    if not r.changed:
        return "\n".join([*lines, f"No parser output changed on {r.n_frames} frames."]) + "\n"
    lines.append(
        f"base {_sha(r.base_sha)} → head {_sha(r.head_sha)}: **{len(r.changed)} of {r.n_frames} frames changed** "
        f"({r.n_cases} parser × fixture cases, head's fixtures on both sides)."
    )
    lines += ["", "| frame | column | change |", "|---|---|---|"]
    rows = [(fd.key if i == 0 else "", col, ch) for fd in r.changed for i, (col, ch) in enumerate(fd.rows)]
    shown = rows if cap is None else rows[:cap]
    lines += [f"| {_code(k)} | {_cell(c)} | {_cell(_clip(ch, cap))} |" for k, c, ch in shown]
    if len(rows) > len(shown):
        more_frames = len(r.changed) - sum(1 for k, _, _ in shown if k)
        lines += [
            "",
            f"…and {len(rows) - len(shown)} more rows ({more_frames} more frames): "
            "the full table is in the `data-diff` artifact.",
        ]
    if r.id_conflicts:
        lines += [
            "",
            f"**Id dtypes at head:** {len(r.id_conflicts)} id or key column names carry more than one dtype "
            f"across frames ({len(r.new_id_conflicts)} new in this PR).",
        ]
        listed = r.new_id_conflicts[:15] if cap is not None else list(r.id_conflicts)
        lines += [
            f"- {_id_line(c, r.id_conflicts[c])}" + (" **new**" if c in r.new_id_conflicts else "") for c in listed
        ]
    if r.both_raise and cap is None:
        lines += ["", f"**Raise on both sides ({len(r.both_raise)}):**"]
        lines += [f"- {_tick(k)}: {_cell(e)}" for k, e in r.both_raise]
    if fixtures:
        lines += ["", fx_line]
    return "\n".join(lines) + "\n"


# ------------------------------------------------------------------------------------------ cli


def main(argv: Optional[List[str]] = None) -> int:
    ap = argparse.ArgumentParser(description=(__doc__ or "").split("\n\n")[0])
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("profile", help="run every mapped parser on every fixture; one parquet per frame")
    p.add_argument("--src", type=Path, required=True, help="the checkout whose sportsdataverse is profiled")
    p.add_argument("--fixtures", type=Path, default=ROOT, help="the checkout whose committed fixtures are read")
    p.add_argument("--out", type=Path, required=True)
    p.add_argument("--plan", type=Path, help="a case list (JSON) instead of this checkout's enumeration")
    p.add_argument("--only", help="profile only the cases whose id contains this text")
    d = sub.add_parser("diff", help="compare two profiles and write a markdown report")
    d.add_argument("--base", type=Path, required=True)
    d.add_argument("--head", type=Path, required=True)
    d.add_argument("--md", type=Path, required=True, help="the capped report (the PR comment)")
    d.add_argument("--full", type=Path, help="the uncapped report (the job artifact)")
    d.add_argument("--changed-fixtures", type=Path, help="a file listing the fixtures the PR changed, one per line")
    d.add_argument("--cap", type=int, default=DEFAULT_CAP)
    d.add_argument("--base-sha", help="the base commit to name in the report (default: the profile's)")
    d.add_argument("--head-sha", help="the head commit to name in the report (default: the profile's)")
    plan = sub.add_parser("_plan", help=argparse.SUPPRESS)
    plan.add_argument("--fixtures", type=Path, default=ROOT)
    plan.add_argument("--out", type=Path, required=True)
    a = ap.parse_args(argv)

    if a.cmd == "_plan":
        a.out.write_text(json.dumps(build_plan(a.fixtures.resolve())), encoding="utf-8")
        return 0
    if a.cmd == "profile":
        m = profile(a.src, a.fixtures, a.out, a.plan, a.only)
        raised = sum(1 for c in m["cases"].values() if c["error"])
        print(f"profiled {m['n_cases']} cases -> {len(m['frames'])} frames ({raised} raised) in {m['elapsed_s']}s")
        return 0
    rep = diff_profiles(a.base, a.head)
    rep.base_sha, rep.head_sha = a.base_sha or rep.base_sha, a.head_sha or rep.head_sha
    fixtures: List[str] = []
    if a.changed_fixtures and a.changed_fixtures.exists():
        fixtures = [ln.strip() for ln in a.changed_fixtures.read_text(encoding="utf-8").splitlines() if ln.strip()]
    a.md.parent.mkdir(parents=True, exist_ok=True)
    a.md.write_text(render(rep, a.cap, fixtures), encoding="utf-8")
    if a.full:
        a.full.parent.mkdir(parents=True, exist_ok=True)
        a.full.write_text(render(rep, None, fixtures), encoding="utf-8")
    print(f"{len(rep.changed)} of {rep.n_frames} frames changed")
    return 0


if __name__ == "__main__":
    sys.exit(main())
