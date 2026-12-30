"""Scraping-domain checks: raw per-game captures in the ``-raw`` repos.

Four deterministic checks per source (``tools/validation/raw_sources.json``),
each over the repo's own schedule/manifest and its committed captures:

* ``raw_integrity``: every listed capture is non-empty (from the listing, no
  reads), and each sampled capture parses, is not an empty payload, and carries
  the game id its filename names (or, for a family with ``inner_id_column``, the
  id the schedule maps that filename to). Configured final states must be present,
  and all resolved id paths must agree. Integrity errors block baseline refresh.
* ``raw_completeness``: every completed, due game of the scanned seasons has a
  capture in each family (ERROR, with a sample of missing ids), except those the
  source's ``known_missing`` explains; captures newer
  than every scheduled game mean the schedule fell behind the scraper (ERROR);
  for a source whose schedule has a ``link`` to a second source, a day of the
  second source's games with no row here, or more than ``max_unlinked`` of a
  season's, mean the scraper missed them (ERROR; fewer is a WARN);
  any other capture the schedule lacks, and any game captured in one family but
  not its sibling, is a WARN that needs judgment (exhibitions and re-keyed games
  are real cases).
* ``raw_schema_drift``: top- and second-level key sets and JSON value types of
  the sampled captures against the committed baseline
  (``raw_baselines/<source>.json``). See :func:`check_schema_drift` for the
  ERROR/WARN split.
* ``raw_freshness`` (every family): in season (some game dated in the last
  ``freshness_days`` that should be over by now), the newest capture of a
  completed game lags the newest completed game by at most ``freshness_days``;
  a window whose games are none marked completed means the schedule itself
  stopped updating. Out of season it reports INFO only, so the off-season never
  false-alarms, unless captures are newer than the whole schedule (INFO
  pointing at ``raw_completeness``'s schedule-behind ERROR) or the quiet spell
  outlasts the league's ``max_offseason_days`` (ERROR: a stalled scraper).

Cost is bounded: listings come from ``git ls-tree`` (trees only), and only
``sample_newest + sample_random`` captures per family are read. The random part
is seeded by ``as_of``, so each run looks at a different slice of the scanned
seasons.

Refresh a baseline with ``python -m tools.validation.checks.raw_capture
--refresh <source>`` (``all`` for every source). The refresh measures
``baseline_sample`` captures and is written through
``_refresh_guard.write_guarded``: a key or a type that the committed baseline
has and the new measurement lacks blocks the write until it is explained and
accepted with ``--accept-worse[=families/<family>/...]``.
"""

from __future__ import annotations

import datetime as dt
import json
import os
import random
import re
import sys
from collections import defaultdict
from pathlib import Path
from typing import Any

import polars as pl

from sportsdataverse.validation.findings import Finding, Severity
from tools.validation.checks._refresh_guard import _within, parse_accept, write_guarded
from tools.validation.college_schedule import school_scope
from tools.validation.raw_repo import Entry, RawRepo, id_text, load_schedule

CONFIG_PATH = Path(__file__).resolve().parents[1] / "raw_sources.json"
BASELINE_DIR = Path(__file__).resolve().parent / "raw_baselines"
ROOT_ENV = "SDV_VALIDATION_RAW_ROOT"

#: Below this many baseline files a key's "present in every file" is not evidence enough to gate on.
MIN_REQUIRED_FILES = 20
#: List sections longer than this are read up to here (a play list is a few hundred long).
LIST_ELEMENTS = 5000
#: Cap on per-finding sample rows.
SAMPLE_CAP = 20
#: At most this many linked-source games without a row here are read as ordinary crosswalk misses, so a season's
#: first weeks do not trip on a few (a whole season of the NCAA repos had 0 to 26, measured 2026-12-27).
UNLINKED_FLOOR = 15
#: A date with at least this many linked-source games, half or more of them without a row here, was missed. In
#: 2025-26 and 2026-27 no date of the NCAA repos had more than one such game (measured 2026-12-27).
LOST_DAY_GAMES = 5
#: Child keys made only of digits are ids (``timeouts.{team_id}``), not schema.
ID_KEY = "{id}"
_SOFT_TYPES = frozenset({"null", "empty"})
#: Drift kinds that are an ERROR when they persist in the newest captures (else WARN).
_GATED_KINDS = frozenset({"missing key", "type change", "emptied"})


# --------------------------------------------------------------------------- config


def load_config(path: Path | None = None) -> dict[str, Any]:
    """The raw-sources config file (default :data:`CONFIG_PATH`)."""
    return json.loads((path or CONFIG_PATH).read_text(encoding="utf-8"))


def source_names(path: Path | None = None) -> list[str]:
    """Registered source names, in config order."""
    return list(load_config(path)["sources"])


def source_config(name: str, path: Path | None = None) -> dict[str, Any]:
    """One source's config with the defaults filled in.

    Raises:
        KeyError: If ``name`` is not registered.
    """
    cfg = load_config(path)
    return {**cfg["defaults"], **cfg["sources"][name], "name": name}


def checkout_path(cfg: dict[str, Any], root: str | os.PathLike[str] | None = None) -> Path:
    """Where the source's checkout lives (``root`` or ``$SDV_VALIDATION_RAW_ROOT``, plus ``checkout``).

    Raises:
        KeyError: If neither ``root`` nor the environment variable is set.
    """
    base = root if root is not None else os.environ[ROOT_ENV]
    return Path(base) / cfg["checkout"]


# --------------------------------------------------------------------------- signatures


def jtype(value: Any) -> str:
    """JSON value type; an empty object or array is ``"empty"`` (ESPN emits ``{}`` and ``[]`` interchangeably)."""
    if value is None:
        return "null"
    if isinstance(value, bool):
        return "bool"
    if isinstance(value, (int, float)):
        return "number"
    if isinstance(value, str):
        return "string"
    if isinstance(value, dict):
        return "object" if value else "empty"
    if isinstance(value, list):
        return "array" if value else "empty"
    return type(value).__name__


def _child(key: str) -> str:
    return ID_KEY if key.isdigit() else key


def signature(payload: Any) -> dict[str, dict]:
    """A capture's key/type signature.

    Returns:
        ``{"top": {key: type}, "second": {section: {"types": {child: {types}}, "always": [children]}}}``.
        An object section's children are its keys; a list section (keyed ``name[]``)
        has the union of its object elements' keys as ``types`` and the keys every
        element carries as ``always``. Digit-only child keys collapse to ``{id}``.
    """
    top: dict[str, str] = {}
    second: dict[str, dict] = {}
    if not isinstance(payload, dict):
        return {"top": top, "second": second}
    for key, value in payload.items():
        top[key] = jtype(value)
        types: dict[str, set[str]] = defaultdict(set)
        if isinstance(value, dict) and value:
            for ck, cv in value.items():
                types[_child(ck)].add(jtype(cv))
            second[key] = {"types": dict(types), "always": set(types)}
        elif isinstance(value, list) and value:
            always: set[str] | None = None
            for elem in value[:LIST_ELEMENTS]:
                if not isinstance(elem, dict):
                    # A null or scalar row cannot satisfy an every-row key requirement.
                    always = set()
                    continue
                keys = {_child(ck) for ck in elem}
                always = keys if always is None else always & keys
                for ck, cv in elem.items():
                    types[_child(ck)].add(jtype(cv))
            # Retain nonempty lists even if every object lost every child.
            second[key + "[]"] = {"types": dict(types), "always": always or set()}
    return {"top": top, "second": second}


def build_baseline(sigs: list[dict]) -> dict[str, Any]:
    """Key presence and type shares (4 dp) over a family's signatures.

    ``present`` is the share of files carrying the key; for a section's child,
    ``always`` is the share of files where every element carries it, and shares
    are over the files where the section is a non-empty container.
    """
    n = len(sigs)
    pcount: dict[str, int] = defaultdict(int)
    tcount: dict[str, dict[str, int]] = defaultdict(lambda: defaultdict(int))
    parents: dict[str, int] = defaultdict(int)
    spresent: dict[str, dict[str, int]] = defaultdict(lambda: defaultdict(int))
    salways: dict[str, dict[str, int]] = defaultdict(lambda: defaultdict(int))
    scount: dict[str, dict[str, dict[str, int]]] = defaultdict(lambda: defaultdict(lambda: defaultdict(int)))
    for s in sigs:
        for k, t in s["top"].items():
            pcount[k] += 1
            tcount[k][t] += 1
        for parent, sec in s["second"].items():
            parents[parent] += 1
            for ck, types in sec["types"].items():
                spresent[parent][ck] += 1
                salways[parent][ck] += ck in sec["always"]
                for t in types:
                    scount[parent][ck][t] += 1
    top = {
        k: {"present": round(pcount[k] / n, 4), "types": {t: round(c / n, 4) for t, c in sorted(tcount[k].items())}}
        for k in sorted(pcount)
    }
    second = {}
    for parent in sorted(parents):
        m = parents[parent]
        second[parent] = {
            "n_files": m,
            "keys": {
                ck: {
                    "present": round(spresent[parent][ck] / m, 4),
                    "always": round(salways[parent][ck] / m, 4),
                    "types": {t: round(c / m, 4) for t, c in sorted(scount[parent][ck].items())},
                }
                for ck in sorted(spresent[parent])
            },
        }
    return {"n_files": n, "top": top, "second": second}


# --------------------------------------------------------------------------- helpers


def _resolve(payload: Any, path: list[Any]) -> Any:
    node = payload
    for step in path:
        if isinstance(step, int) and isinstance(node, list) and -len(node) <= step < len(node):
            node = node[step]
        elif isinstance(step, str) and isinstance(node, dict) and step in node:
            node = node[step]
        else:
            return None
    return node


def inner_id(payload: Any, id_paths: list[list[Any]]) -> str | None:
    """The first id that resolves along ``id_paths``, as text."""
    for path in id_paths:
        got = id_text(_resolve(payload, path))
        if got:
            return got
    return None


def unfinished(payload: Any, final: dict[str, Any] | None) -> str | None:
    """The state inside a capture that says its game was not over when it was saved, or ``None``.

    Args:
        payload: The parsed capture.
        final: The family's ``final`` config: ``path`` to the game state and the ``in`` list of finished states.

    Returns:
        ``None`` for a finished game, for a family without the config, and for a capture that carries no state
        (:func:`check_integrity` reports a missing configured state separately).
    """
    state = id_text(_resolve(payload, final["path"])) if final else None
    return state if final and state and state not in final["in"] else None


def scanned_seasons(sched: pl.DataFrame, as_of: dt.date, n: int) -> list[int]:
    """The ``n`` latest seasons with a completed game on or before ``as_of``."""
    seasons = (
        sched.filter(pl.col("completed") & (pl.col("date") <= as_of)).get_column("season").unique().sort().to_list()
    )
    return [int(s) for s in seasons[-n:]]


def list_family(repo: RawRepo, fam: dict[str, Any], seasons: list[int]) -> tuple[dict[str, Entry], bool]:
    """Captures of one family as ``{id: Entry}``, and whether the layout is season-partitioned.

    A family's optional ``ids`` regex drops captures of games the schedule's ``keep`` leaves out (NBA
    preseason and All-Star games, saved in some seasons only), which would otherwise read as orphans.
    """
    suffix = fam["suffix"]
    wanted = re.compile(fam["ids"]) if "ids" in fam else None
    partitioned = "{season}" in fam["dir"]
    dirs = [fam["dir"].format(season=s) for s in seasons] if partitioned else [fam["dir"]]
    out: dict[str, Entry] = {}
    for d in dirs:
        for e in repo.list_dir(d):
            gid = e.name[: -len(suffix)]
            if e.name.endswith(suffix) and (wanted is None or wanted.match(gid)):
                out[gid] = e
    return out, partitioned


def _fid(fam: dict[str, Any]) -> str:
    return fam.get("schedule_id", "id")


def pick_sample(
    captured: dict[str, Entry], scoped: pl.DataFrame, fid: str, newest: int, rand: int, seed: str
) -> list[str]:
    """Deterministic sample: the ``newest`` captures by game date first, then ``rand`` seeded-random others."""
    have = scoped.filter(pl.col(fid).is_in(list(captured))).sort(["date", fid], descending=True, nulls_last=True)
    ids = have.get_column(fid).to_list()
    head, rest = ids[:newest], sorted(ids[newest:])
    rng = random.Random(seed)
    return head + (rng.sample(rest, rand) if len(rest) > rand else rest)


def _finding(check: str, sev: Severity, cfg: dict[str, Any], message: str, **kw: Any) -> Finding:
    return Finding(check, sev, cfg["league"], cfg["name"], message, **kw)


def _max_date(frame: pl.DataFrame) -> dt.date | None:
    value = frame.get_column("date").max()
    return value if isinstance(value, dt.date) else None


def _numeric_max(ids: list[str]) -> int | None:
    return max((int(i) for i in ids), default=None) if ids and all(i.isdigit() for i in ids) else None


# --------------------------------------------------------------------------- checks


def captures_ahead(
    repo: RawRepo, fam: dict[str, Any], sched: pl.DataFrame, captured: dict[str, Entry], partitioned: bool
) -> list[str]:
    """Captures newer than everything the schedule knows: the schedule fell behind the scraper.

    Numeric ids (ESPN and NHL ids grow over time): every listed capture id above
    the largest scheduled id. Season-partitioned layout, in addition: every
    capture under a season directory newer than the newest scheduled season,
    which also covers non-numeric ids such as nfl-raw's ``2026_18_TEN_HOU``. A
    flat layout with non-numeric ids has no order to compare, so nothing is
    reported for it (no registered source has that layout).
    """
    ahead: set[str] = set()
    top_known = _numeric_max(sched.get_column(_fid(fam)).drop_nulls().to_list())
    if top_known is not None:
        ahead |= {i for i in captured if i.isdigit() and int(i) > top_known}
    top_season = sched.get_column("season").max()
    if partitioned and isinstance(top_season, int):
        parent = fam["dir"].split("{season}")[0].rstrip("/")
        newer = [int(d) for d in repo.list_subdirs(parent) if d.isdigit() and int(d) > top_season]
        ahead |= set(list_family(repo, fam, newer)[0])
    return sorted(ahead, reverse=True)


def _orphan_ranges(known: list[str], unlisted: list[str]) -> dict[str, int]:
    """Partition by numeric ID range only. This does not establish dates or game status."""
    if not known or not all(i.isascii() and i.isdecimal() for i in known):
        return {"unknown": len(unlisted)}
    low, high = min(map(int, known)), max(map(int, known))
    counts = {"below": 0, "within": 0, "above": 0, "unknown": 0}
    for gid in unlisted:
        if not gid.isascii() or not gid.isdecimal():
            counts["unknown"] += 1
            continue
        value = int(gid)
        counts["below" if value < low else "above" if value > high else "within"] += 1
    return counts


def _crosswalk_scope(repo: RawRepo, cfg: dict[str, Any], unlisted: list[str]) -> dict[str, Any]:
    """Match flat NCAA JSON IDs to raw season directories with no corresponding crosswalk."""
    spec = cfg["schedule"]
    raw = cfg["families"].get("raw")
    if spec.get("format") != "crosswalk" or not raw or not raw["dir"].endswith("/{season}"):
        return {}
    directory, _, template = spec["path"].rpartition("/")
    files = {entry.name for entry in repo.list_dir(directory)}
    ids = set(unlisted)
    matched: set[str] = set()
    by_year = {}
    for year in sorted(repo.list_subdirs(raw["dir"].removesuffix("/{season}"))):
        if not re.fullmatch(r"[0-9]{4}", year) or template.format(season=year) in files:
            continue
        overlap = ids.intersection(list_family(repo, raw, [int(year)])[0])
        if overlap:
            by_year[year] = len(overlap)
            matched.update(overlap)
    return {"raw_without_crosswalk": by_year, "matched_ids": len(matched), "remaining_ids": len(ids - matched)}


def check_completeness(
    cfg: dict[str, Any],
    fam_name: str,
    fam: dict[str, Any],
    sched: pl.DataFrame,
    captured: dict[str, Entry],
    partitioned: bool,
    seasons: list[int],
    as_of: dt.date,
    ahead: list[str] | None = None,
    *,
    repo: RawRepo | None = None,
) -> list[Finding]:
    """Completed, due games without a capture; captures the schedule lacks.

    ``ahead`` holds the captures :func:`captures_ahead` found newer than the whole schedule.
    """
    fid = _fid(fam)
    due_by = as_of - dt.timedelta(days=int(cfg["grace_days"]))
    scoped = sched.filter(pl.col("season").is_in(seasons))
    due = scoped.filter(pl.col("completed") & (pl.col("date") <= due_by) & pl.col(fid).is_not_null())
    cap_ids = pl.Series("cap", list(captured), dtype=pl.String)
    assert due.schema[fid] == cap_ids.dtype, "schedule and capture ids must share a dtype"
    explained = pl.Series("known", list(cfg.get("known_missing", {})), dtype=pl.String)
    due = due.filter(~pl.col(fid).is_in(explained.implode()) | pl.col(fid).is_in(cap_ids.implode()))
    missing = due.filter(~pl.col(fid).is_in(cap_ids.implode())).sort("date", descending=True)
    known = (scoped if partitioned else sched).get_column(fid).drop_nulls().to_list()
    orphans = sorted(set(captured) - set(known), reverse=True)
    ahead = ahead or []
    newer = set(ahead)
    other = [i for i in orphans if i not in newer]
    loc = {"family": fam_name, "dir": fam["dir"], "seasons": seasons}
    n = int(cfg["missing_sample"])
    out: list[Finding] = []
    if missing.height:
        out.append(
            _finding(
                "raw_completeness",
                Severity.ERROR,
                cfg,
                f"{fam_name}: {missing.height}/{due.height} completed games of seasons {seasons} have no capture",
                locator=loc,
                expected=due.height,
                actual=due.height - missing.height,
                metric=float(missing.height),
                sample=[
                    {"id": r[fid], "season": r["season"], "date": str(r["date"])}
                    for r in missing.head(n).iter_rows(named=True)
                ],
            )
        )
    if ahead:
        out.append(
            _finding(
                "raw_completeness",
                Severity.ERROR,
                cfg,
                f"{fam_name}: {len(ahead)} capture(s) newer than every scheduled game: "
                "the schedule fell behind the scraper",
                locator={**loc, "kind": "schedule_behind"},
                metric=float(len(ahead)),
                sample=[{"id": i} for i in ahead[:n]],
            )
        )
    if other:
        scope = _crosswalk_scope(repo, cfg, other) if repo and not partitioned and fam_name == "json" else {}
        out.append(
            _finding(
                "raw_completeness",
                Severity.WARN,
                cfg,
                f"{fam_name}: {len(other)} capture(s) not in the schedule"
                + (f" for seasons {seasons}" if partitioned else ""),
                locator={**loc, "kind": "orphan", "id_ranges": _orphan_ranges(known, other), **scope},
                metric=float(len(other)),
                needs_judgment=True,
                sample=[{"id": i} for i in other[:n]],
            )
        )
    return out


def _feed_coverage(lost: pl.DataFrame) -> dict[str, int]:
    """Count missing links even when the linked source declares no play feed."""
    field = "play_by_play_available"
    if lost.schema.get(field) != pl.Boolean:
        return {"advertised": 0, "unavailable": 0, "unknown": lost.height}
    flags = lost[field]
    return {"advertised": flags.sum(), "unavailable": (~flags).sum(), "unknown": flags.null_count()}


def _ambiguous_links(cfg: dict[str, Any], sched: pl.DataFrame, seasons: list[int]) -> list[Finding]:
    if "ambiguous_link" not in sched.columns:
        return []
    bad = sched.filter(pl.col("ambiguous_link") & pl.col("season").is_in(seasons)).sort("season", "id")
    if not bad.height:
        return []
    return [
        _finding(
            "raw_completeness",
            Severity.ERROR,
            cfg,
            f"{bad.height} contest(s) have ambiguous links. Check the contest and ESPN IDs before matching.",
            locator={"kind": "ambiguous_link", "seasons": seasons},
            actual=bad.height,
            sample=bad.select("id", "season").head(int(cfg["missing_sample"])).to_dicts(),
        )
    ]


def check_unlinked(
    cfg: dict[str, Any], sched: pl.DataFrame, seasons: list[int], as_of: dt.date, *, repo: RawRepo | None = None
) -> list[Finding]:
    """The linked source's completed games that this source has no row for, per scanned season.

    A scraper that misses a day of games never lists them, so :func:`check_completeness` cannot see them; the
    second source can. A few games never match between two sources, so what gates is a lost day
    (:data:`LOST_DAY_GAMES`) or a season total above the source's ``max_unlinked`` share (and
    :data:`UNLINKED_FLOOR`); fewer is a WARN. Only games older than ``freshness_days`` count: a busy weekend
    takes the scraper days to work through, and :func:`check_freshness` covers a full stop.
    """
    link = cfg["schedule"].get("link")
    if not link:
        return []
    due_by = as_of - dt.timedelta(days=int(cfg["freshness_days"]))
    out = _ambiguous_links(cfg, sched, seasons)
    for season in seasons:
        # The linked source's own completed games, once each: a row of ours it does not have is not counted.
        due = sched.filter(
            (pl.col("season") == season) & pl.col("linked_completed") & (pl.col("date") <= due_by)
        ).unique(link["column"])
        lost = due.filter(pl.col("id").is_null()).sort(["date", link["column"]], descending=[True, False])
        if not lost.height:
            continue
        days = (
            due.group_by("date")
            .agg(pl.len().alias("games"), pl.col("id").is_null().sum().alias("lost"))
            .filter((pl.col("games") >= LOST_DAY_GAMES) & (pl.col("lost") * 2 >= pl.col("games")))
            .sort("date", descending=True)
        )
        limit = max(float(UNLINKED_FLOOR), float(cfg["max_unlinked"]) * due.height)
        gated = days.height > 0 or lost.height > limit
        what = f"season {season}: {lost.height}/{due.height} completed games of {link['source']} have no game here"
        if days.height:
            what += (
                f", {days.height} whole day(s) of them ({', '.join(str(d) for d in days.get_column('date').head(5))})"
            )
        out.append(
            _finding(
                "raw_completeness",
                Severity.ERROR if gated else Severity.WARN,
                cfg,
                f"{what} (limit {limit:.0f}): the scraper missed them, or the id crosswalk did not match them",
                locator={
                    "kind": "unlinked",
                    "season": season,
                    "linked_source": link["source"],
                    "play_feeds": _feed_coverage(lost),
                    **(school_scope(repo, cfg["league"], season, lost) if repo else {}),
                    "lost_days": [str(d) for d in days.get_column("date")],
                },
                expected=limit,
                actual=lost.height,
                metric=float(lost.height),
                needs_judgment=not gated,
                sample=[
                    {
                        link["column"]: r[link["column"]],
                        "date": str(r["date"]),
                        "play_by_play_available": r.get("play_by_play_available"),
                    }
                    for r in lost.head(int(cfg["missing_sample"])).iter_rows(named=True)
                ],
            )
        )
    return out


def check_pairing(
    cfg: dict[str, Any],
    sched: pl.DataFrame,
    first: tuple[str, dict[str, Entry]],
    other: tuple[str, dict[str, Entry]],
    fid: str = "id",
) -> list[Finding]:
    """Games captured in one family but not its sibling (same id key and layout).

    A game the schedule lists as not completed is skipped: a pregame capture in
    one family only (a bowl game's raw preview before its final exists) is normal.
    """
    (a, ca), (b, cb) = first, other
    pending = set(sched.filter(~pl.col("completed")).get_column(fid).drop_nulls().to_list())
    out = []
    for x, cx, y, cy in ((a, ca, b, cb), (b, cb, a, ca)):
        only = sorted(set(cx) - set(cy) - pending, reverse=True)
        if only:
            out.append(
                _finding(
                    "raw_completeness",
                    Severity.WARN,
                    cfg,
                    f"{len(only)} game(s) captured in {x} but not in {y}",
                    locator={"family": x, "sibling": y, "kind": "unpaired"},
                    metric=float(len(only)),
                    needs_judgment=True,
                    sample=[{"id": i} for i in only[: int(cfg["missing_sample"])]],
                )
            )
    return out


def check_integrity(
    cfg: dict[str, Any],
    fam_name: str,
    fam: dict[str, Any],
    repo: RawRepo,
    sched: pl.DataFrame,
    captured: dict[str, Entry],
    sample_ids: list[str],
) -> tuple[list[Finding], list[tuple[str, dict]]]:
    """Empty blobs over the whole listing; parse / payload / final-state / id checks over the sample.

    Returns:
        The findings and ``(id, signature)`` for final captures with matching identities, in sample order.
    """
    out: list[Finding] = []
    loc = {"family": fam_name, "dir": fam["dir"]}
    empty = sorted((i for i, e in captured.items() if e.empty), reverse=True)
    if empty:
        out.append(
            _finding(
                "raw_integrity",
                Severity.ERROR,
                cfg,
                f"{fam_name}: {len(empty)} zero-byte capture(s)",
                locator=loc,
                metric=float(len(empty)),
                sample=[{"id": i} for i in empty[:SAMPLE_CAP]],
            )
        )
    inner_col = fam.get("inner_id_column")
    expect_inner: dict[str, str] = {}
    if inner_col:
        pairs = sched.filter(pl.col(_fid(fam)).is_in(sample_ids)).select(_fid(fam), inner_col).iter_rows()
        expect_inner = {a: b for a, b in pairs if b is not None}
    todo = [i for i in sample_ids if not captured[i].empty]
    repo.materialize([captured[i].path for i in todo])
    bad: dict[str, list[dict]] = defaultdict(list)
    sigs: list[tuple[str, dict]] = []
    for gid in todo:
        try:
            payload = repo.read_json(captured[gid].path)
        except (OSError, ValueError, EOFError) as exc:
            bad["unparseable"].append({"id": gid, "error": f"{type(exc).__name__}: {str(exc)[:120]}"})
            continue
        if not payload:
            bad["empty payload"].append({"id": gid})
            continue
        final = fam.get("final")
        state = unfinished(payload, final)
        missing_state = bool(final) and not id_text(_resolve(payload, final["path"]))
        if missing_state:
            # A nested final-state key can disappear below the two levels covered by schema drift.
            bad["missing game state"].append({"id": gid})
        elif state is not None:
            bad["saved before the game was final"].append({"id": gid, "state": state})
        ids = sorted({value for path in fam["id_paths"] if (value := id_text(_resolve(payload, path)))})
        want = expect_inner.get(gid) if inner_col else gid
        if not ids:
            bad["no game id inside"].append({"id": gid})
        elif len(ids) > 1:
            bad["conflicting game ids"].append({"id": gid, "inside": ids})
        elif not want:
            bad["missing schedule game id"].append({"id": gid, "column": inner_col})
        elif ids[0] != want:
            bad["game id mismatch"].append({"id": gid, "expected": want, "inside": ids[0]})
        elif state is None and not missing_state:
            # A renamed capture cannot teach us the schema of the game it replaced.
            sigs.append((gid, signature(payload)))
    for what, rows in bad.items():
        out.append(
            _finding(
                "raw_integrity",
                Severity.ERROR,
                cfg,
                f"{fam_name}: {len(rows)}/{len(todo)} sampled capture(s): {what}",
                locator={**loc, "kind": what},
                metric=float(len(rows)),
                sample=rows[:SAMPLE_CAP],
            )
        )
    return out, sigs


def _compare_level(
    types_seen: dict[str, set[str]],
    always_seen: set[str],
    base: dict[str, dict],
    base_n: int,
    required_field: str,
    gid: str,
    where: str,
    acc: dict[str, dict[tuple[str, ...], list[str]]],
) -> None:
    for key, types in types_seen.items():
        b = base.get(key)
        if b is None:
            acc["new key"][(where + key,)].append(gid)
            continue
        known = set(b["types"]) - _SOFT_TYPES
        for t in sorted(types - _SOFT_TYPES):
            if not known:
                acc["new type"][(where + key, t)].append(gid)
            elif t not in known:
                acc["type change"][(where + key, t, "/".join(sorted(known)))].append(gid)
        never_soft = bool(known) and not (set(b["types"]) & _SOFT_TYPES)
        if base_n >= MIN_REQUIRED_FILES and never_soft and types and types <= _SOFT_TYPES:
            acc["emptied"][(where + key, "/".join(sorted(types)))].append(gid)
    if base_n >= MIN_REQUIRED_FILES:
        for key, b in base.items():
            # In a list section a key can be required of every element ("always"), or only of the list:
            # some element carried it in every baseline file ("present"), as plays carry `details`.
            if (b[required_field] >= 1.0 and key not in always_seen) or (b["present"] >= 1.0 and key not in types_seen):
                acc["missing key"][(where + key,)].append(gid)


def check_schema_drift(
    cfg: dict[str, Any], fam_name: str, sigs: list[tuple[str, dict]], baseline: dict[str, Any] | None
) -> list[Finding]:
    """Sampled key/type signatures against the committed baseline.

    A required key that is missing (one the baseline saw in every file; in a list
    section, missing from any element when every element carried it, or from the
    whole list when only some did), or a non-null value of a type the
    baseline never saw for that key, is an ERROR when it persists: it shows up in
    at least half of the newest ``sample_newest`` sampled captures, which is what
    an upstream API or scraper change looks like, since it hits every capture
    after it. The same miss in older or scattered captures is game-to-game
    payload variance (an ESPN game with no odds has no ``pickcenter`` spread) and
    is a WARN that needs judgment. A key whose every baseline value was concrete
    that now holds only ``null`` / ``{}`` / ``[]`` (a section that emptied out)
    follows the same persisting-ERROR / scattered-WARN rule. A new key, or a
    first concrete type for a key the baseline only saw null or empty, is always
    a WARN: no downstream parser reads it yet.
    """
    loc = {"family": fam_name}
    if baseline is None or fam_name not in baseline.get("families", {}):
        return [
            _finding(
                "raw_schema_drift",
                Severity.ERROR,
                cfg,
                f"{fam_name}: no committed baseline; run `python -m tools.validation.checks.raw_capture "
                f"--refresh {cfg['name']}`",
                locator=loc,
            )
        ]
    base = baseline["families"][fam_name]
    acc: dict[str, dict[tuple[str, ...], list[str]]] = defaultdict(lambda: defaultdict(list))
    for gid, sig in sigs:
        top = {k: {t} for k, t in sig["top"].items()}
        _compare_level(top, set(top), base["top"], base["n_files"], "present", gid, "", acc)
        for parent, sec in sig["second"].items():
            bp = base["second"].get(parent)
            if bp is None:
                if parent.removesuffix("[]") in base["top"]:
                    for ck in sec["types"]:
                        acc["new key"][(f"{parent}.{ck}",)].append(gid)
                continue
            _compare_level(
                sec["types"], set(sec["always"]), bp["keys"], bp["n_files"], "always", gid, parent + ".", acc
            )
    newest = {gid for gid, _ in sigs[: int(cfg["sample_newest"])]}
    persist_at = max(1, (len(newest) + 1) // 2)
    out = []
    for kind in ("missing key", "type change", "emptied", "new key", "new type"):
        groups: dict[Severity, list[tuple[tuple[str, ...], list[str]]]] = defaultdict(list)
        for k, ids in acc.get(kind, {}).items():
            gated = kind in _GATED_KINDS and len(newest.intersection(ids)) >= persist_at
            groups[Severity.ERROR if gated else Severity.WARN].append((k, ids))
        for sev, items in groups.items():
            affected = {gid for _, ids in items for gid in ids}
            ranked = sorted(items, key=lambda kv: (-len(kv[1]), kv[0]))
            rows = [
                {
                    "key": k[0],
                    **({"type": k[1]} if len(k) > 1 else {}),
                    **({"baseline_types": k[2]} if len(k) > 2 else {}),
                    "files": len(ids),
                    "newest_files": len(newest.intersection(ids)),
                    "ids": ids[:5],
                }
                for k, ids in ranked[:SAMPLE_CAP]
            ]
            names = ", ".join(f"{r['key']}" + (f" ({r['type']})" if "type" in r else "") for r in rows[:6])
            how = "persisting in the newest captures" if sev is Severity.ERROR else "in sampled captures"
            out.append(
                _finding(
                    "raw_schema_drift",
                    sev,
                    cfg,
                    f"{fam_name}: {len(items)} {kind}(s) {how} ({len(affected)} of {len(sigs)} files): {names}",
                    locator={**loc, "kind": kind, "affected_files": len(affected)},
                    metric=float(len(items)),
                    needs_judgment=sev is Severity.WARN,
                    sample=rows,
                )
            )
    return out


def check_freshness(
    cfg: dict[str, Any],
    fam_name: str,
    fam: dict[str, Any],
    sched: pl.DataFrame,
    captured: dict[str, Entry],
    as_of: dt.date,
    ahead: list[str] | None = None,
) -> list[Finding]:
    """Capture lag behind the newest completed game, in season only.

    An empty window reads as the off-season, with two exceptions. Captures
    ahead of the schedule (:func:`captures_ahead`) mean the schedule lost the
    current season; ``raw_completeness`` already reports that cause as an
    ERROR, so this reports INFO pointing at it rather than a second ERROR.
    And a quiet spell longer than the league's ``max_offseason_days`` is not an
    off-season: a scraper that builds its game list from the schedule stops
    with it, and both would otherwise read "off-season" forever. ERROR.
    """
    n = int(cfg["freshness_days"])
    fid = _fid(fam)
    due_by = as_of - dt.timedelta(days=int(cfg["grace_days"]))
    window = sched.filter(pl.col("date").is_between(as_of - dt.timedelta(days=n), due_by))
    done = sched.filter(pl.col("completed") & (pl.col("date") <= due_by))
    newest_done = _max_date(done)
    newest_cap = _max_date(done.filter(pl.col(fid).is_in(list(captured))))
    loc = {"family": fam_name, "as_of": str(as_of), "freshness_days": n}
    facts = f"newest completed game {newest_done}, newest captured {newest_cap}"
    if window.height == 0 and ahead:
        return [
            _finding(
                "raw_freshness",
                Severity.INFO,
                cfg,
                f"{fam_name}: no game due in the last {n} days, but {len(ahead)} capture(s) are newer than every "
                f"scheduled game: a stale schedule, not the off-season (the ERROR is raw_completeness "
                f"schedule_behind); {facts}",
                locator={**loc, "kind": "schedule_behind"},
                metric=float(len(ahead)),
            )
        ]
    max_off = int(cfg["max_offseason_days"])
    quiet = None if newest_done is None else (as_of - newest_done).days
    if window.height == 0 and (quiet is None or quiet > max_off):
        shown = "no completed game in the schedule" if quiet is None else f"{quiet} days since the last completed game"
        return [
            _finding(
                "raw_freshness",
                Severity.ERROR,
                cfg,
                f"{fam_name}: {shown}, longer than the {cfg['league']} off-season ({max_off} days): the schedule "
                f"and the scraper stalled; {facts}",
                locator={**loc, "kind": "stalled", "max_offseason_days": max_off},
                expected=max_off,
                actual=quiet,
                metric=None if quiet is None else float(quiet),
            )
        ]
    if window.height == 0:
        return [
            _finding(
                "raw_freshness",
                Severity.INFO,
                cfg,
                f"{fam_name}: off-season as of {as_of} (no game due in the last {n} days); {facts}",
                locator=loc,
            )
        ]
    if not window.get_column("completed").any():
        return [
            _finding(
                "raw_freshness",
                Severity.ERROR,
                cfg,
                f"{fam_name}: schedule stale: none of the {window.height} game(s) dated "
                f"{as_of - dt.timedelta(days=n)}..{due_by} is marked completed; {facts}",
                locator=loc,
                metric=float(window.height),
                sample=[
                    {"id": r[fid] or r.get(cfg["schedule"].get("link", {}).get("column")), "date": str(r["date"])}
                    for r in window.sort("date", descending=True).head(5).iter_rows(named=True)
                ],
            )
        ]
    lag = None if newest_cap is None or newest_done is None else float((newest_done - newest_cap).days)
    if lag is not None and newest_cap is not None and newest_done is not None:
        # Until a season's first capture, the lag runs from its opener, not from last season's final.
        season = done.filter(pl.col("date") == newest_done).get_column("season").max()
        opener = _max_date(done.filter(pl.col("season") == season).sort("date").head(1))
        if opener is not None and newest_cap < opener:
            lag = float((newest_done - opener).days + 1)
    sev = Severity.ERROR if lag is None or lag > n else Severity.INFO
    shown = "no capture of any completed game" if lag is None else f"{lag:g} day(s)"
    return [
        _finding(
            "raw_freshness",
            sev,
            cfg,
            f"{fam_name}: captures lag the newest completed game by {shown} (limit {n}); {facts}",
            locator=loc,
            expected=n,
            actual=lag,
            metric=lag,
        )
    ]


# --------------------------------------------------------------------------- driver


def added_types(old: dict[str, Any], new: dict[str, Any]) -> list[str]:
    """Type leaves a refresh adds under keys the committed baseline already has.

    A key gaining a type loosens the drift check: a mixed-type key that gains a
    type stops flagging that type as a change, and a key that gains ``null`` or
    ``empty`` stops being checked for emptying out. Keys new to the baseline are
    not counted (they only stop the "new key" WARN).

    Returns:
        One ``families/<f>/top/<key>/types/<t>`` (or ``.../second/<section>/keys/<child>/types/<t>``) path per added type.
    """
    out = []
    for fam, nb in new.get("families", {}).items():
        ob = old.get("families", {}).get(fam)
        if ob is None:
            continue
        levels = [("top", ob["top"], nb["top"])]
        for sec, nsec in nb["second"].items():
            osec = ob["second"].get(sec)
            if osec is not None:
                levels.append((f"second/{sec}/keys", osec["keys"], nsec["keys"]))
        for where, okeys, nkeys in levels:
            for key, nk in nkeys.items():
                ok = okeys.get(key)
                if ok is not None:
                    out += [
                        f"families/{fam}/{where}/{key}/types/{t}" for t in sorted(set(nk["types"]) - set(ok["types"]))
                    ]
    return out


def baseline_worse(path: tuple[str, ...], old: float, new: float) -> bool:
    """Refresh-guard comparator: a gated baseline value that a refresh would weaken.

    The drift check gates on shares of exactly 1.0: a key ``present`` in every
    baseline file is required (in a list section, of some element, and of every
    element when its ``always`` share is 1.0), and a key whose
    every baseline value had one concrete type must not change type or empty out.
    A refresh that drops such a share below 1.0 silently stops that key being
    checked, so it is worse. Shares already below 1.0 move with every re-sample
    and gate nothing, so their changes are not. A file count falling below
    :data:`MIN_REQUIRED_FILES` stops every required key of that level being
    checked, so it is worse too. A removed key or type is always
    worse (:func:`~tools.validation.checks._refresh_guard.changes_for_the_worse`).
    """
    if not path:
        return False
    leaf = path[-1]
    if leaf == "n_files":
        return new < MIN_REQUIRED_FILES <= old
    if old < 1.0 or new >= old:
        return False
    is_type = len(path) >= 2 and path[-2] == "types" and leaf not in _SOFT_TYPES
    return leaf in ("present", "always") or is_type


def baseline_path(name: str, baseline_dir: Path | None = None) -> Path:
    """The committed baseline file of a source (under :data:`BASELINE_DIR` by default)."""
    return (baseline_dir or BASELINE_DIR) / f"{name}.json"


def load_baseline(name: str, baseline_dir: Path | None = None) -> dict[str, Any] | None:
    """A source's committed baseline, or None."""
    path = baseline_path(name, baseline_dir)
    return json.loads(path.read_text(encoding="utf-8")) if path.exists() else None


def _prepare(
    name: str, root: str | os.PathLike[str] | None, as_of: dt.date, config: Path | None = None
) -> tuple[dict[str, Any], RawRepo, pl.DataFrame, list[int]]:
    cfg = source_config(name, config)
    repo = RawRepo(checkout_path(cfg, root))
    fams = cfg["families"].values()
    extra = tuple(sorted({c for f in fams for c in (f.get("schedule_id"), f.get("inner_id_column")) if c}))
    linked = None
    if "link" in cfg["schedule"]:
        other = source_config(cfg["schedule"]["link"]["source"], config)
        try:
            linked = load_schedule(RawRepo(checkout_path(other, root)), other["schedule"])
        except (OSError, ValueError, KeyError, RuntimeError, pl.exceptions.PolarsError) as exc:
            raise RuntimeError(f"linked source {other['name']} ({other['repo']}) did not load: {exc}") from exc
    sched = load_schedule(repo, cfg["schedule"], extra, linked)
    return cfg, repo, sched, scanned_seasons(sched, as_of, int(cfg["scan_seasons"]))


def _sample_for(
    cfg: dict[str, Any],
    fam: dict[str, Any],
    sched: pl.DataFrame,
    captured: dict[str, Entry],
    seasons: list[int],
    as_of: dt.date,
    rand: int,
    seed: str,
) -> list[str]:
    """Sample only completed games dated on or before ``as_of``.

    A pregame capture (an upcoming game's preview, with no plays or box score)
    would otherwise sit at the head of the newest-first sample, read as missing
    keys in the drift check and dilute a baseline's "present in every file".
    """
    fid = _fid(fam)
    scoped = sched.filter(
        pl.col("season").is_in(seasons) & pl.col(fid).is_not_null() & pl.col("completed") & (pl.col("date") <= as_of)
    )
    return pick_sample(captured, scoped, fid, int(cfg["sample_newest"]), rand, seed)


def run_source(
    name: str,
    *,
    root: str | os.PathLike[str] | None = None,
    as_of: dt.date | None = None,
    config: Path | None = None,
    baseline_dir: Path | None = None,
) -> list[Finding]:
    """All four checks over one registered source.

    Args:
        name: A key of ``raw_sources.json``'s ``sources``.
        root: Directory holding the checkouts (default ``$SDV_VALIDATION_RAW_ROOT``).
        as_of: The reference date (default: today, UTC).
        config: Sources config file (default :data:`CONFIG_PATH`).
        baseline_dir: Baselines directory (default :data:`BASELINE_DIR`).

    Returns:
        The findings, ending with one INFO coverage summary.

    Raises:
        KeyError: If ``name`` is not registered.
    """
    as_of = as_of or dt.datetime.now(dt.timezone.utc).date()
    cfg = source_config(name, config)
    try:
        cfg, repo, sched, seasons = _prepare(name, root, as_of, config)
        head = repo.head()
    except (OSError, ValueError, KeyError, RuntimeError, pl.exceptions.PolarsError) as exc:
        return [
            _finding(
                "raw_completeness",
                Severity.ERROR,
                cfg,
                f"could not load the checkout or its schedule {cfg['schedule']['path']}: "
                f"{type(exc).__name__}: {str(exc)[:300]}",
                locator={"schedule": cfg["schedule"]["path"]},
            )
        ]
    baseline = load_baseline(name, baseline_dir)
    findings: list[Finding] = []
    coverage: dict[str, Any] = {"commit": head, "seasons": seasons, "as_of": str(as_of), "families": {}}
    listed: dict[str, tuple[dict[str, Entry], bool]] = {}
    behind: list[Finding] = []
    for fam_name, fam in cfg["families"].items():
        captured, partitioned = listed[fam_name] = list_family(repo, fam, seasons)
        ahead = captures_ahead(repo, fam, sched, captured, partitioned)
        for f in check_completeness(cfg, fam_name, fam, sched, captured, partitioned, seasons, as_of, ahead, repo=repo):
            (behind if f.locator.get("kind") == "schedule_behind" else findings).append(f)
        sample = _sample_for(
            cfg, fam, sched, captured, seasons, as_of, int(cfg["sample_random"]), f"{name}:{fam_name}:{as_of}"
        )
        integrity, sigs = check_integrity(cfg, fam_name, fam, repo, sched, captured, sample)
        findings += integrity
        findings += check_schema_drift(cfg, fam_name, sigs, baseline)
        findings += check_freshness(cfg, fam_name, fam, sched, captured, as_of, ahead)
        coverage["families"][fam_name] = {"listed": len(captured), "sampled": len(sample), "parsed": len(sigs)}
    findings += _one_per_cause(cfg, behind)
    findings += check_unlinked(cfg, sched, seasons, as_of, repo=repo)
    fams = list(cfg["families"].items())
    for fam_name, fam in fams[1:]:
        first_name, first = fams[0]
        if _fid(fam) == _fid(first) and ("{season}" in fam["dir"]) == ("{season}" in first["dir"]):
            findings += check_pairing(
                cfg, sched, (first_name, listed[first_name][0]), (fam_name, listed[fam_name][0]), _fid(first)
            )
    findings.append(
        _finding(
            "raw_coverage",
            Severity.INFO,
            cfg,
            f"{cfg['repo']}@{head[:10]} seasons {seasons}: "
            + ", ".join(f"{k} {v['listed']} listed / {v['parsed']} read" for k, v in coverage["families"].items()),
            locator=coverage,
        )
    )
    return findings


def _one_per_cause(cfg: dict[str, Any], behind: list[Finding]) -> list[Finding]:
    """Merge the per-family schedule-behind ERRORs into one: one stale schedule is one cause."""
    if len(behind) <= 1:
        return behind
    fams = [f.locator["family"] for f in behind]
    worst = max(behind, key=lambda f: f.metric or 0.0)
    return [
        _finding(
            "raw_completeness",
            Severity.ERROR,
            cfg,
            f"{int(worst.metric or 0)} capture(s) newer than every scheduled game in "
            f"{', '.join(fams)}: the schedule fell behind the scraper",
            locator={
                "kind": "schedule_behind",
                "families": fams,
                "per_family": {f.locator["family"]: f.metric for f in behind},
            },
            metric=worst.metric,
            sample=worst.sample,
        )
    ]


def refresh(
    name: str,
    *,
    root: str | os.PathLike[str] | None = None,
    accept_worse: bool | tuple[str, ...] = False,
    config: Path | None = None,
    baseline_dir: Path | None = None,
    as_of: dt.date | None = None,
) -> int:
    """Re-measure and write a source's baseline through the refresh guard.

    Args:
        name: A key of ``raw_sources.json``'s ``sources``.
        root: Directory holding the checkouts (default ``$SDV_VALIDATION_RAW_ROOT``).
        accept_worse: Passed to :func:`~tools.validation.checks._refresh_guard.write_guarded`.
        config: Sources config file (default :data:`CONFIG_PATH`).
        baseline_dir: Baselines directory (default :data:`BASELINE_DIR`).
        as_of: The reference date that picks the scanned seasons (default: today, UTC).

    Returns:
        0 when written, 3 when refused: capture integrity failed, a key or type disappeared, a gated share
        fell from 1.0 (:func:`baseline_worse`), or an existing key gained a type
        (:func:`added_types`).
    """
    as_of = as_of or dt.datetime.now(dt.timezone.utc).date()
    cfg, repo, sched, seasons = _prepare(name, root, as_of, config)
    families = {}
    for fam_name, fam in cfg["families"].items():
        captured, _ = list_family(repo, fam, seasons)
        rand = int(cfg["baseline_sample"]) - int(cfg["sample_newest"])
        sample = _sample_for(cfg, fam, sched, captured, seasons, as_of, rand, f"baseline:{name}:{fam_name}")
        integrity, sigs = check_integrity(cfg, fam_name, fam, repo, sched, captured, sample)
        if integrity:
            for issue in integrity:
                print(f"REFUSED: {name}/{fam_name}: {issue.message}")
            return 3
        if not sigs:
            print(f"REFUSED: {name}/{fam_name}: no verified captures")
            return 3
        families[fam_name] = build_baseline([s for _, s in sigs])
        print(f"{name}/{fam_name}: {len(sigs)} captures measured")
    payload = {"source": name, "repo": cfg["repo"], "commit": repo.head(), "seasons": seasons, "families": families}
    path = baseline_path(name, baseline_dir)
    if path.exists():
        added = added_types(json.loads(path.read_text(encoding="utf-8")), payload)
        scopes = None if accept_worse is True else tuple(x.strip("/") for x in accept_worse or () if x.strip("/"))
        refused = [a for a in added if scopes is not None and not _within(a, scopes)]
        for a in added:
            print(f"  {'REFUSED' if a in refused else 'accepted'}: {a}: added")
        if refused:
            print(f"refusing to write {path}: {len(refused)} type(s) added to existing keys (a looser baseline)")
            print("explain each one, then rerun with --accept-worse (all) or --accept-worse=PATH[,PATH]")
            return 3
    return write_guarded(path, payload, baseline_worse, accept_worse=accept_worse)


def main(argv: list[str]) -> int:
    """``--refresh <source|all> [--root DIR] [--accept-worse[=PATHS]]``."""
    args, accept = parse_accept(argv)
    root = None
    if "--root" in args:
        i = args.index("--root")
        root = args[i + 1]
        del args[i : i + 2]
    if len(args) == 2 and args[0] == "--refresh":
        names = source_names() if args[1] == "all" else [args[1]]
        return max(refresh(n, root=root, accept_worse=accept) for n in names)
    print(__doc__)
    return 2


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
