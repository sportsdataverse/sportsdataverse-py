"""Run the mutation registry: apply each registered mutant, run its test, expect red.

Every row of ``tests/mutants/registry.yaml`` names a source ``file``, a ``snippet`` that occurs
exactly once in it (never a line number, so an edit above the site does not orphan the row),
the ``mutant`` text that replaces the snippet, the pytest ``test`` that must go red, and the
``finding`` it guards. ``expected: kill`` rows fail this script when the test stays green;
``expected: {survive_until: <task>}`` rows document a test gap the audit measured and are
reported, never fatal, until that task lands (an early kill is reported as ``killed early``).

The mutation is a plain text replacement applied in place and restored in a ``finally``; no
mutmut, no extra dependency. If the runner is killed hard (SIGKILL, power loss) the ``finally``
cannot run: ``git checkout -- <file>`` restores the site; CI checkouts are disposable.

Exit status is 1 iff a ``kill`` row survived, or ANY row could not be applied: the snippet
drifted or is duplicated, the test file is gone, the mutant does not compile, a ``kill`` row's
test is already red without the mutant, the test selects nothing (pytest rc 5), or pytest
crashed / hung. An error is never an
expected outcome, whatever ``expected`` says: otherwise a refactor would orphan a
``survive_until`` row with CI green.

Every pytest subprocess (the unmutated baseline and the mutated run alike) runs with
``PYTHONDONTWRITEBYTECODE=1`` and a ``PYTHONPYCACHEPREFIX`` directory that holds nothing keyed on time.
Without that, a baseline run leaves a ``.pyc`` keyed on the source's integer-second mtime and size, and a
same-length mutant written in the same second imports the ORIGINAL bytecode (a false SURVIVED); a ``.pyc``
left by an earlier run or step is ignored the same way.

With ``CACHE_MIN_ROWS`` rows or more, that directory is filled once, before the first row, with
``checked-hash`` ``.pyc`` files of the standard library, site-packages and the rows' own trees. Python
compares such a file with a hash of the source's bytes on every import, so a mutant is always recompiled,
and everything else is not: an import-only test fell from 17.6 s to 5.7 s (2026-12-22). With an empty
directory each run compiled polars, pandas and the package again, twice a row, and the nightly shards
ran out of their 45 minutes.

Usage::

    uv run --frozen python tools/run_mutants.py            # run every row
    uv run --frozen python tools/run_mutants.py --only ratings-level   # one group / finding / id
    uv run --frozen python tools/run_mutants.py --shard 2/8  # rows 1, 9, 17, ... (0-based) of N CI shards (the matrix width)
    uv run --frozen python tools/run_mutants.py --list     # print the rows, run nothing
    uv run --frozen python tools/run_mutants.py --dry-run  # validate snippets + tests, run nothing
    uv run --frozen python tools/run_mutants.py --dry-run --paths a.py b.py  # rows touching these files (pre-commit)
    uv run --frozen python tools/run_mutants.py --changed-since HEAD^1        # rows the PR touches (PR CI)

The full registry runs nightly (``quality.yml``, schedule). A PR runs the dry-run over every row, so a
stale snippet fails before the merge, plus the rows whose source, test file or registry entry it edits,
capped by ``--max-rows`` and ``--budget``. A weakened conftest, fixture or helper selects no row: the
nightly run catches that.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import shlex
import subprocess
import sys
import sysconfig
import tempfile
import time
from pathlib import Path
from typing import Any, Dict, List, Optional

import yaml

ROOT = Path(__file__).resolve().parents[1]
REGISTRY = ROOT / "tests" / "mutants" / "registry.yaml"
#: The test command: this interpreter (CI runs the runner under ``uv run --frozen python``), so a
#: timeout kills pytest itself rather than a ``uv`` wrapper that could leave it running.
PYTEST_CMD = [sys.executable, "-m", "pytest"]
PYTEST_ARGS = ["-x", "-q", "-p", "no:cacheprovider"]
#: Seconds one pytest run may take before the row is an error (and the source is restored).
ROW_TIMEOUT = 900
#: Rows from which building the shared bytecode cache (~20 s on 4 cores) costs less than it saves
#: (~12 s per pytest run, two runs per ``kill`` row).
CACHE_MIN_ROWS = 3
#: The interpreter's own trees, compiled into that cache beside the rows' trees.
LIBRARY_DIRS = tuple(sysconfig.get_path(name) for name in ("stdlib", "platstdlib", "purelib", "platlib"))
#: pytest exit codes read as "the mutant made the test red": 1 = tests failed, 2 = interrupted
#: (collection errors under a mutant that breaks an import land here; a mutant that does not
#: compile is rejected before pytest runs, and a `kill` row's test must be green beforehand).
KILLED_RCS = (1, 2)
SURVIVED_RCS = (0,)  # 5 (nothing collected) is an error: a test that selects nothing proves nothing


class _StrictLoader(yaml.SafeLoader):
    """SafeLoader that rejects a mapping key given twice (safe_load would keep the last one)."""

    def construct_mapping(self, node: yaml.nodes.MappingNode, deep: bool = False) -> dict[Any, Any]:
        keys = [self.construct_object(k, deep=deep) for k, _ in node.value]
        dupes = sorted({k for k in keys if keys.count(k) > 1})
        if dupes:
            raise yaml.constructor.ConstructorError(None, None, f"duplicate key(s) {dupes}", node.start_mark)
        return super().construct_mapping(node, deep=deep)


def load_registry(path: Path) -> List[Dict[str, Any]]:
    rows = yaml.load(path.read_text(encoding="utf-8"), Loader=_StrictLoader)  # noqa: S506 -- SafeLoader subclass
    if not isinstance(rows, list) or not rows:
        raise SystemExit(f"{path}: expected a non-empty list of rows")
    seen = set()
    for i, r in enumerate(rows):
        missing = [k for k in ("id", "file", "snippet", "mutant", "test", "finding", "expected") if not r.get(k)]
        if missing:
            raise SystemExit(f"{path}: row {i} ({r.get('id', '?')}) is missing {missing}")
        if "line" in r:
            raise SystemExit(f"{path}: row {r['id']} is keyed on line:; key rows on snippet: only")
        if r["id"] in seen:
            raise SystemExit(f"{path}: duplicate id {r['id']}")
        seen.add(r["id"])
        exp = r["expected"]
        if exp != "kill" and not (isinstance(exp, dict) and exp.get("survive_until")):
            raise SystemExit(f"{path}: row {r['id']}: expected must be `kill` or `{{survive_until: <task>}}`")
        if r["snippet"] == r["mutant"]:
            raise SystemExit(f"{path}: row {r['id']}: mutant equals snippet")
    return rows


def survive_until(row: Dict[str, Any]) -> Optional[str]:
    exp = row["expected"]
    return str(exp["survive_until"]) if isinstance(exp, dict) else None


def group_of(row: Dict[str, Any]) -> str:
    return str(row.get("group") or row["finding"])


def select(rows: List[Dict[str, Any]], only: Optional[str]) -> List[Dict[str, Any]]:
    if not only:
        return rows
    picked = [r for r in rows if only in (r["id"], r["finding"], group_of(r))]
    if not picked:
        raise SystemExit(f"--only {only}: no row has that id, finding or group")
    return picked


def shard(rows: List[Dict[str, Any]], spec: Optional[str]) -> List[Dict[str, Any]]:
    """Shard ``I/N`` (1-based) of the rows, round-robin by registry order: the N shards partition the rows."""
    if not spec:
        return rows
    try:
        i, n = (int(x) for x in spec.split("/"))
    except ValueError:
        raise SystemExit(f"--shard {spec}: expected I/N, e.g. 2/4") from None
    if not 1 <= i <= n:
        raise SystemExit(f"--shard {spec}: need 1 <= I <= N")
    picked = rows[i - 1 :: n]
    if not picked:  # a matrix wider than the registry must not report a green shard that ran nothing
        raise SystemExit(f"--shard {spec}: selects no rows ({len(rows)} rows across {n} shards)")
    return picked


def test_file_of(row: Dict[str, Any]) -> str:
    return shlex.split(row["test"])[0].split("::")[0]


def _norm(path: str) -> str:
    return path.replace("\\", "/").removeprefix("./")


def touching(rows: List[Dict[str, Any]], paths: List[str]) -> List[Dict[str, Any]]:
    """The rows whose source ``file`` or test file is one of ``paths`` (repo-relative)."""
    norm = {_norm(p) for p in paths}
    return [r for r in rows if _norm(r["file"]) in norm or _norm(test_file_of(r)) in norm]


def _git(args: List[str], root: Path, what: str) -> str:
    out = subprocess.run(["git", *args], cwd=root, capture_output=True, encoding="utf-8", errors="replace", check=False)
    if out.returncode:
        raise SystemExit(f"{what}: git {args[0]} failed: {out.stderr.strip()}")
    return out.stdout


def merge_base(ref: str, root: Path) -> str:
    """The commit ``HEAD`` branched from ``ref`` (CI: ``HEAD^1`` on a PR merge commit, which is its own merge base).

    Both the changed paths and the registry comparison start here, so ``--changed-since origin/main`` on a branch
    ignores what main gained since the branch point.
    """
    return _git(["merge-base", ref, "HEAD"], root, f"--changed-since {ref}").strip()


def changed_paths(base: str, root: Path) -> List[str]:
    """Files that differ between ``base`` and ``HEAD``.

    Commit to commit, never the working tree: the CI lint job runs ``ruff check`` (``fix = true``) first,
    and a file it rewrites in the checkout must not select rows. ``-z``: paths with spaces or non-ASCII.
    """
    out = _git(["diff", "--name-only", "-z", base, "HEAD"], root, f"--changed-since {base}")
    return [_norm(p) for p in out.split("\0") if p]


def changed_rows(rows: List[Dict[str, Any]], base: str, registry_rel: str, root: Path) -> List[Dict[str, Any]]:
    """The rows that are new, or differ from the same id's row in the registry at ``base``."""
    shown = subprocess.run(
        ["git", "show", f"{base}:{registry_rel}"], cwd=root, capture_output=True, encoding="utf-8", errors="replace"
    )
    if shown.returncode:  # the registry does not exist at base (the commit itself was resolved by merge_base)
        return rows
    old = {r["id"]: r for r in (yaml.load(shown.stdout, Loader=_StrictLoader) or [])}  # noqa: S506 -- SafeLoader subclass
    return [r for r in rows if old.get(r["id"]) != r]


def mutate(text: str, row: Dict[str, Any]) -> str:
    return text.replace(row["snippet"], row["mutant"], 1)


def check_site(row: Dict[str, Any], root: Path) -> Optional[str]:
    """Why the mutant cannot be applied, or None."""
    src = root / row["file"]
    if not src.is_file():
        return f"file not found: {row['file']}"
    text = src.read_text(encoding="utf-8")
    n = text.count(row["snippet"])
    if n != 1:
        return f"snippet occurs {n} times in {row['file']} (need exactly 1)"
    if src.suffix == ".py":
        try:
            compile(mutate(text, row), row["file"], "exec")
        except SyntaxError as e:
            return f"mutant does not compile: {e.msg} (line {e.lineno})"
    test_file = test_file_of(row)
    if not (root / test_file).exists():
        return f"test not found: {test_file}"
    return None


def build_pycache(rows: List[Dict[str, Any]], root: Path, cache: Path) -> None:
    """Fill ``cache`` with checked-hash bytecode of the interpreter's libraries and the rows' own trees.

    ``checked-hash``, never the default (mtime and size, which a same-second, same-length mutant shares with
    the original) and never ``unchecked-hash`` (the source is not looked at). A file that does not compile
    (site-packages ships some templates) gets no ``.pyc`` and is compiled on import, as without the cache, so
    compileall's exit status is ignored.
    """
    tops = {root / Path(rel).parts[0] for r in rows for rel in (r["file"], test_file_of(r))}
    trees = sorted({*LIBRARY_DIRS, *(str(top) for top in tops if top.exists())})
    env = {**os.environ, "PYTHONPYCACHEPREFIX": str(cache)}
    env.pop("PYTHONDONTWRITEBYTECODE", None)
    cmd = [sys.executable, "-m", "compileall", "-qq", "-j", "0", "--invalidation-mode", "checked-hash", *trees]
    subprocess.run(cmd, cwd=root, env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, check=False)


def _pytest(row: Dict[str, Any], root: Path, pycache: Optional[Path] = None) -> Dict[str, Any]:
    """Run the row's test. ``pycache``: a directory :func:`build_pycache` filled; None = an empty one."""
    cmd = [*PYTEST_CMD, *shlex.split(row["test"]), *PYTEST_ARGS]
    with tempfile.TemporaryDirectory(prefix="run-mutants-pycache-", ignore_cleanup_errors=True) as cache:
        env = {**os.environ, "PYTHONDONTWRITEBYTECODE": "1", "PYTHONPYCACHEPREFIX": str(pycache or cache)}
        try:
            # argv is a list built from the committed registry, run with shell=False (no shell parsing).
            # pytest's output is UTF-8; decoding it with the locale codec (cp1252 on Windows) raises in
            # the reader thread and leaves proc.stdout None. `replace` keeps a stray byte from killing the run.
            proc = subprocess.run(  # nosemgrep: python.lang.security.audit.dangerous-subprocess-use-audit
                cmd,
                cwd=root,
                env=env,
                capture_output=True,
                text=True,
                encoding="utf-8",
                errors="replace",
                timeout=ROW_TIMEOUT,
            )
        except subprocess.TimeoutExpired:
            return {"rc": None, "tail": f"timed out after {ROW_TIMEOUT}s"}
    # A skip-only selection exits zero even if no assertion ran. Treat it like
    # an empty selection on both sides of the mutation. Mixed runs still count.
    if (
        proc.returncode == 0
        and re.search(r"\b\d+ skipped\b", proc.stdout)
        and not re.search(r"\b[1-9]\d* passed\b", proc.stdout)
    ):
        return {"rc": 5, "tail": "all selected tests skipped or no passes"}
    tail = (proc.stdout + proc.stderr).strip().splitlines()[-1:]
    return {"rc": proc.returncode, "tail": tail[0] if tail else ""}


def run_row(row: Dict[str, Any], root: Path, pycache: Optional[Path] = None) -> Dict[str, Any]:
    """Apply the mutant, run the test, restore the file. Returns status/rc/seconds/detail."""
    why = check_site(row, root)
    if why:
        return {"status": "error", "detail": why, "seconds": 0.0}
    src = root / row["file"]
    original = src.read_bytes()
    t0 = time.monotonic()
    if row["expected"] == "kill":  # a red test proves nothing about the mutant
        base = _pytest(row, root, pycache)
        if base["rc"] != 0:
            return {
                "status": "error",
                "rc": base["rc"],
                "seconds": time.monotonic() - t0,
                "detail": f"test is not green without the mutant: {base['tail']}",
            }
    try:
        # Match check_site's universal newlines. Raw CRLF bytes otherwise leave
        # multiline snippets untouched, producing false survivors on Windows.
        text = src.read_text(encoding="utf-8")
        changed = mutate(text, row)
        if changed == text:
            return {"status": "error", "detail": "mutation did not change the source", "seconds": time.monotonic() - t0}
        src.write_bytes(changed.encode("utf-8"))
        run = _pytest(row, root, pycache)
    finally:
        src.write_bytes(original)
    rc = run["rc"]
    if rc in KILLED_RCS:
        status, detail = "killed", ""
    elif rc in SURVIVED_RCS:
        status, detail = "survived", run["tail"]
    elif rc == 5:
        status, detail = "error", f"no tests collected (pytest rc 5): {run['tail']}"
    else:
        status, detail = "error", run["tail"]
    return {"status": status, "rc": rc, "seconds": time.monotonic() - t0, "detail": detail}


def diagnose_selector(row: Dict[str, Any], root: Path, pycache: Optional[Path]) -> str:
    """Check whether a narrower selection missed a killing test in the same file.

    This is diagnostic only. A broader kill never excuses the registered survival.
    Only widen a single node or a single file with a keyword filter. Preserve
    other command forms since removing options can change how tests run.
    """
    parts = shlex.split(row["test"])
    if not (len(parts) == 1 and "::" in parts[0] or len(parts) == 3 and parts[1] == "-k"):
        return ""
    path = test_file_of(row)
    if not path.endswith(".py"):
        return ""
    full = run_row({**row, "test": shlex.quote(path)}, root, pycache)
    if full["status"] == "killed" and full["rc"] == 1:
        return f"SELECTOR: {row['id']} survives its filter but fails in {path}. Review the excluded tests."
    if full["status"] == "error" or full.get("rc") != 0:
        return f"SELECTOR: {row['id']} full-file check inconclusive (rc={full.get('rc')}): {full['detail']}"
    return f"SELECTOR: {row['id']} also survives {path}"


def prioritize(rows: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Alternate scoring and storage regressions before other capped rows."""
    scoring = []
    storage = []
    others = []
    for row in rows:
        source = row["file"]
        if source.endswith("/_scores.py") or "score" in row["id"] or "scoring" in row["id"]:
            scoring.append(row)
        elif source in {"sportsdataverse/scrape/ncaa/capture.py", "sportsdataverse/scrape/ncaa/pages.py"}:
            storage.append(row)
        else:
            others.append(row)
    paired = [row for pair in zip(scoring, storage) for row in pair]
    return paired + scoring[len(storage) :] + storage[len(scoring) :] + others


def _outcome(result: dict[str, Any]) -> str:
    label = str(result["status"])
    if label == "error":
        return "timeout" if "rc" in result and result["rc"] is None else "invalid"
    return label


def report_selection(
    selected: list[dict[str, Any]],
    results: list[tuple[dict[str, Any], dict[str, Any], str]],
) -> dict[str, int]:
    """Account for every selected id, including rows deferred to nightly CI."""
    counts = dict.fromkeys(("killed", "survived", "invalid", "timeout", "untested"), 0)
    seen = set()
    for row, result, _ in results:
        seen.add(row["id"])
        counts[_outcome(result)] += 1
    pending = [r["id"] for r in selected if r["id"] not in seen]
    counts["untested"] = len(pending)
    print(f"SELECTION: {len(selected)} selected, " + ", ".join(f"{v} {k}" for k, v in counts.items()))
    if pending:
        print("Untested (nightly registry): " + ", ".join(pending))
    return counts


def _checkout(root: Path) -> str:
    return subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=root, text=True).strip()


def write_outcomes(
    path: Path,
    selected: list[dict[str, Any]],
    results: list[tuple[dict[str, Any], dict[str, Any], str]],
    *,
    checkout: str | None = None,
) -> None:
    """Match a deferred ID only to the same registry definition in a later run."""
    statuses = {r["id"]: _outcome(result) for r, result, _ in results}
    timings = {r["id"]: round(result["seconds"], 3) for r, result, _ in results if "seconds" in result}
    entries = [
        {
            "id": r["id"],
            "definition": hashlib.sha256(json.dumps(r, sort_keys=True, default=str).encode()).hexdigest(),
            "status": statuses.get(r["id"], "untested"),
            **({"seconds": timings[r["id"]]} if r["id"] in timings else {}),
        }
        for r in selected
    ]
    path.write_text(
        json.dumps({"checkout": checkout, "rows": entries} if checkout else entries) + "\n", encoding="utf-8"
    )


def main(argv: Optional[List[str]] = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument(
        "--diagnose-selectors",
        action="store_true",
        help="retry unexpected filtered survivals on the full test file, without changing the verdict",
    )
    ap.add_argument("--outcomes", type=Path, help="write JSON outcomes including deferred IDs")
    ap.add_argument("--registry", type=Path, default=REGISTRY)
    ap.add_argument("--root", type=Path, default=ROOT, help="source tree the rows' paths are relative to")
    ap.add_argument("--only", help="run the rows with this id, finding or group only")
    ap.add_argument("--shard", help="run shard I/N (1-based, round-robin) of the selected rows")
    ap.add_argument("--list", action="store_true", help="print the rows and exit")
    ap.add_argument("--dry-run", action="store_true", help="validate every snippet and test path; run nothing")
    picker = ap.add_mutually_exclusive_group()
    picker.add_argument(
        "--paths",
        nargs="*",
        help="only the rows whose source or test file is one of these (pre-commit passes the staged files)",
    )
    picker.add_argument(
        "--changed-since",
        metavar="REF",
        help="only the rows whose source or test file differs from REF, or whose registry row is new or edited",
    )
    ap.add_argument(
        "--max-rows", type=int, help="run at most this many of the selected rows (the nightly full run covers the rest)"
    )
    ap.add_argument(
        "--budget",
        type=float,
        metavar="SECONDS",
        help="start no new row after this many seconds (the first row always runs; the nightly run covers the rest)",
    )
    args = ap.parse_args(argv)
    if args.max_rows is not None and args.max_rows < 1:
        ap.error(f"--max-rows {args.max_rows}: must be at least 1")

    rows = select(load_registry(args.registry), args.only)
    base = merge_base(args.changed_since, args.root) if args.changed_since else None
    paths = changed_paths(base, args.root) if base else args.paths
    if paths is not None:
        try:
            registry_rel = args.registry.resolve().relative_to(args.root.resolve()).as_posix()
        except ValueError:
            registry_rel = ""
        paths = [_norm(p) for p in paths]
        first: List[Dict[str, Any]] = []
        if registry_rel and registry_rel in paths:
            # an edited registry: against a ref, only its new/edited rows; from pre-commit (no ref), every row
            first = changed_rows(rows, base, registry_rel, args.root) if base else rows
        ids = {r["id"] for r in first}
        touched = [r for r in touching(rows, paths) if r["id"] not in ids]
        if args.max_rows is not None or args.budget is not None:
            first, touched = prioritize(first), prioritize(touched)
        rows = first + touched
        if not rows:  # nothing this change can break; an empty selection is not an error here
            if not (args.list or args.dry_run):
                report_selection([], [])
                if args.outcomes:
                    write_outcomes(args.outcomes, [], [], checkout=_checkout(args.root))
            print(f"REGISTRY: no row touches the {len(paths)} changed path(s)")
            return 0
    selected = shard(rows, args.shard)
    if args.max_rows is not None and len(rows) > args.max_rows:
        print(
            f"REGISTRY: {len(rows)} rows selected; running the first {args.max_rows} (the nightly run covers the rest)"
        )
        rows = rows[: args.max_rows]
    rows = shard(rows, args.shard)
    print(f"REGISTRY: {len(rows)} rows ({args.registry}){f' shard {args.shard}' if args.shard else ''}")
    if args.list or args.dry_run:
        problems = [(row, reason) for row in rows if args.dry_run and (reason := check_site(row, args.root))]
        if problems:
            print("Mutation sites to repair (ID, source, test and reason):")
            for row, reason in problems:
                print(f"  {row['id']}  {row['file']}  ->  {row['test']}  !! {reason}")
        if args.list or not problems:
            for r in rows:
                exp = "kill" if r["expected"] == "kill" else f"survive_until {survive_until(r)}"
                print(f"  {r['id']:<42} {r['finding']:<8} {exp:<22} {r['file']}  ->  {r['test']}")
        if args.dry_run:
            print(f"DRY-RUN: {len(rows) - len(problems)}/{len(rows)} rows applicable")
        return int(bool(problems))

    results = []
    with tempfile.TemporaryDirectory(prefix="run-mutants-pycache-", ignore_cleanup_errors=True) as tmp:
        start = time.monotonic()
        pycache = Path(tmp) if len(rows) >= CACHE_MIN_ROWS else None
        if pycache:
            build_pycache(rows, args.root, pycache)
            print(f"REGISTRY: bytecode cache built in {time.monotonic() - start:.0f}s")
        for i, r in enumerate(rows):
            # ponytail: checked between rows only, so one hung row can still run ROW_TIMEOUT twice past the budget
            if args.budget is not None and i and time.monotonic() - start >= args.budget:
                print(f"REGISTRY: {args.budget:g}s budget spent; {len(rows) - i} rows left for the nightly run")
                break
            res = run_row(r, args.root, pycache)
            until = survive_until(r)
            if res["status"] == "error":
                verdict = "FAIL"  # never expected, whatever `expected` says
            elif until is None:
                verdict = "OK" if res["status"] == "killed" else "FAIL"
            else:
                verdict = "killed early" if res["status"] == "killed" else f"expected (until {until})"
            if args.diagnose_selectors and verdict == "FAIL" and res["status"] == "survived":
                diagnosis = diagnose_selector(r, args.root, pycache)
                if diagnosis:
                    print(diagnosis)
            results.append((r, res, verdict))
            rc = f" rc={res['rc']}" if res.get("rc") is not None else ""
            detail = f"  {res['detail']}" if res.get("detail") else ""
            print(
                f"{res['status'].upper():<9} {r['id']:<42} {r['finding']:<8} {res['seconds']:6.1f}s{rc}  [{verdict}]{detail}",
                flush=True,
            )

    groups: Dict[str, List[Any]] = {}
    for r, res, _ in results:
        groups.setdefault(group_of(r), []).append(res["status"] == "killed")
    for g, ks in groups.items():
        print(f"{g}: {sum(ks)}/{len(ks)} mutants killed")

    report_selection(selected, results)
    if args.outcomes:
        write_outcomes(args.outcomes, selected, results, checkout=_checkout(args.root))
    fatal = [r["id"] for r, res, v in results if v == "FAIL"]
    killed = sum(res["status"] == "killed" for _, res, _ in results)
    early = sum(v == "killed early" for _, _, v in results)
    errors = sum(res["status"] == "error" for _, res, _ in results)
    print(
        f"MUTANTS: {killed} killed ({early} early), {len(results) - killed - errors} survived, {errors} errors, "
        f"{len(fatal)} unexpected -> {'FAIL ' + ', '.join(fatal) if fatal else 'OK'}"
    )
    return 1 if fatal else 0


if __name__ == "__main__":
    sys.exit(main())
