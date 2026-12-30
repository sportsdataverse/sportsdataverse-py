"""Keep the ``cfb_model_artifacts`` release cards equal to the CFB bundle sdv-py ships.

The boosters and cards in ``sportsdataverse/cfb/models/`` are the reference: cfbfastR reads the
same models from the ``cfb_model_artifacts`` tag of ``sportsdataverse/sportsdataverse-data``, so a
card that differs there tells R users something the booster sdv-py serves does not do (in the
2026-12-03 cfbfastR parity audit, 10 of 11 release cards were behind the bundle).

    uv run python tools/cfb_release_cards.py check            # offline, against the pin (CI runs this)
    uv run python tools/cfb_release_cards.py check --live     # against the release as it is now
    uv run python tools/cfb_release_cards.py snapshot         # re-pin from the live release
    uv run python tools/cfb_release_cards.py upload           # dry run: what a re-upload would change
    uv run python tools/cfb_release_cards.py upload --publish # re-upload cards from the bundle (owner only)

``check`` compares every bundled booster against the pinned snapshot of the release
(``tools/cfb_release_cards.pin.json``) and exits 1 on any mismatch, printing one table row per model.
A model fails when:

* it ships no card, or its card lacks ``features``, ``n_features`` or ``objective``;
* its booster is not on the release, or the release MANIFEST records another sha256 for it;
* its card's ``features`` (in order), ``n_features``, ``objective`` or class count disagree with
  the MANIFEST entry the release derived from that booster;
* its card's top-level ``sha256`` / ``booster_sha256`` is not the bundled booster's;
* the release card, or a ``.gate.json`` record, differs from the bundle's in content, or exists on
  only one side.

Any other bundled file the release also carries (``cfb_field_position_ep.parquet``,
``punt_distribution.parquet``) must have the same sha256. Bytes that differ only in layout (CRLF,
indent) are content-equal and pass; the row says so. ``tests/test_cfb_release_cards.py`` runs the
same check as a guard test on every PR, and the nightly live-tests workflow runs ``check --live`` as
its own step, so a release that moves away from the pin is caught too.

``snapshot`` reads the release (network, read only) and rewrites the pin; it refuses a release whose
MANIFEST disagrees with the assets GitHub serves for any file the bundle carries (an inconsistency in
an asset sdv-py does not bundle is printed as a warning). ``upload`` reads the live MANIFEST and asset
digests, refuses when a bundled booster is not the one the release serves (a card must never describe
another booster: boosters publish through cfbfastR-cfb-data's ``cfb_model_publish``), and lists the
cards, gate records and tables whose bytes differ from the MANIFEST's, layout-only differences included. With
``--publish`` it refuses a bundle with uncommitted changes, uploads them with ``--clobber``,
re-reads the MANIFEST (refusing if someone else changed it meanwhile), rewrites their entries and
uploads MANIFEST.json last (saved first to a file it names, so a failed upload can be restored by
hand), stamps the timestamp sidecars, re-verifies the release and re-pins. Uploading changes a public release: only the owner runs
``--publish``, as the last step of a CFB model publish (``docs/docs/architecture/model-lineage.md``,
"Publishing a CFB model").

Card shape guard. cfbfastR builds its inputs from a card's structure, and every cfbfastR that
downloads cards reads the release's card, so a card whose *shape* changes breaks the released
cfbfastR (2026-12-15: a ``wp_ot_reach`` card whose drive-model ``coef`` went from 3 x 7 to 3 x 8 made
every card-downloading cfbfastR fail on overtime games with "non-conformable arguments"). A card's
shape is its key sets at every level, every array's dimensions and every value's type (``number``,
``string``, ``bool``, ``null``); numeric and string values are not part of it, nor are the few
documentation-only paths in :data:`DOC_ONLY_PATHS` that no card reader uses. ``upload`` downloads
the card the release serves for every card it would replace and refuses (exit 1, dry run included)
any shape change, naming the card, the changed paths and the old and new shape. Each card is also
compared with the pinned release card, so a publish that died after its card upload still refuses
on a re-run; a card the MANIFEST lists but GitHub no longer serves is compared with the pin alone. A
card on neither the release nor the pin is new and passes; any other card whose old shape cannot
be read refuses (fail closed). ``--allow-card-shape-change REASON`` lets a shape change
through, with a loud warning, only when REASON names every changed card and the released cfbfastR
version that reads the new shape ("wp_ot_reach: cfbfastR X.Y.Z reads ..."); the version is the
operator's word, not checked against cfbfastR's releases, and the reason is recorded in the MANIFEST
note. ``check`` (and ``check --live``) flags a card whose shape differs from the
release's, and ``snapshot`` reports cards whose shape moved on (or that left) the release since the
last pin. cfbfastR-cfb-data's ``cfb_model_publish``, which uploads a trainer's card, vendors the shape
functions below (``card_shape.py``) and refuses the same way; a test in each repo pins the shared code's
hash, so change both together.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import sys
import tempfile
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
BUNDLE_DIR = ROOT / "sportsdataverse" / "cfb" / "models"
PIN_PATH = Path(__file__).resolve().with_name("cfb_release_cards.pin.json")
TAG = "cfb_model_artifacts"
REPO = "sportsdataverse/sportsdataverse-data"

#: Top-level card keys that state the sha256 of the card's own booster.
_SHA_KEYS = ("sha256", "booster_sha256")
#: Card keys the MANIFEST also derives from the booster; a card without one validates nothing.
_REQUIRED = ("features", "n_features", "objective")
#: Release assets whose bytes the pin records (and ``build_pin`` downloads).
_RECORDS = (".card.json", ".gate.json")
#: Bundle files that are not release assets (the importance artifacts are sdv-py's own).
_BUNDLE_ONLY_SUFFIXES = (".importance.json",)
_GH_ATTEMPTS = 3
_GH_BACKOFF_S = 5.0

Runner = Callable[[list[str]], str]


def sha256_bytes(data: bytes) -> str:
    """Hex sha256 of ``data``."""
    return hashlib.sha256(data).hexdigest()


def canonical_sha256(obj: Any) -> str:
    """sha256 of ``obj`` as sorted-key, compact JSON: equal for equal content whatever the layout."""
    return sha256_bytes(json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8"))


# ---- card shape: what cfbfastR's parser depends on ----------------------------------------------

_KEY = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
#: Changed paths printed per card before the rest are counted.
_SHAPE_LINES = 20
#: Documentation-only card paths, left out of a card's shape (with everything under them): no
#: reader of a served card uses them, and they change on routine refits. Checked on 2026-12-16 with
#: ``git grep`` over cfbfastR's ``R/`` (it reads ``features``, ``era_contract`` and, under ``overtime``,
#: ``spread_slope``, ``p_extra_point``, ``p_two_point``, ``live_bound`` and ``drive_model``'s ``coef`` and
#: ``intercept``) and over the ``sportsdataverse`` package (the same keys). Only sdv-py's own fit, gate
#: and tests read the skipped ones, from the bundled card they ship with. Keep this short; every other
#: path must keep its shape, and a path added here must first be checked against both again, R's partial
#: matching included (``ot$live_bound`` would find the grid below on a card with no ``live_bound``, which
#: the guard never lets go).
DOC_ONLY_PATHS = frozenset(
    {
        "$.caveats",  # prose list (wp_ot_reach)
        "$.holdout_metrics",  # evaluation numbers (wp_ot_reach); cfbfastR reports none of them
        "$.overtime.live_bound_train_logloss",  # the grid the live bound was chosen on (wp_ot_reach)
        "$.overtime.impossible_states",  # prose describing the rule (wp_ot_reach)
        # carried by the served card, written by hand or per season: a plain refit's card lacks or grows them
        "$.feature_semantics",  # prose on what a feature means (wp_spread, wp_naive)
        "$.gate",  # the publish gate's record (fg_model)
        "$.label_rows_by_season",  # label counts, one key per training season (two_pt_model)
    }
)


def _kind(node: Any) -> str:
    """The shape of one JSON node: ``object``, ``array[d1xd2...]``, ``string``, ``number``, ``bool`` or ``null``.

    An array's dimensions run down while every element is an array of the same dimensions, so a
    3 x 7 coefficient matrix is ``array[3x7]`` and a ragged one stops at the ragged level. ``int`` and
    ``float`` are both ``number``: JSON does not tell them apart and R reads both as numeric.
    """
    if isinstance(node, dict):
        return "object"
    if isinstance(node, list):
        return f"array[{'x'.join(map(str, _dims(node)))}]"
    if isinstance(node, bool):
        return "bool"
    if isinstance(node, (int, float)):
        return "number"
    if isinstance(node, str):
        return "string"
    if node is None:
        return "null"
    return type(node).__name__


def _dims(node: list[Any]) -> list[int]:
    """``node``'s length, then the leading dimensions every element shares when all of them are arrays."""
    if not node or not all(isinstance(x, list) for x in node):
        return [len(node)]
    common = _dims(node[0])
    for x in node[1:]:
        d = _dims(x)
        k = 0
        while k < min(len(common), len(d)) and common[k] == d[k]:
            k += 1
        common = common[:k]
    return [len(node), *common]


def _child(path: str, key: str) -> str:
    return f"{path}.{key}" if _KEY.fullmatch(key) else f"{path}[{json.dumps(key, ensure_ascii=False)}]"


def card_shape(card: Any, path: str = "$") -> dict[str, str]:
    """Flatten ``card`` into ``{path: kind}`` for every node: its key sets, array dimensions and value types.

    Numeric (and string) values are left out, so two cards share a shape when a refit changed only
    numbers. Paths look like ``$.overtime.drive_model.coef[0]``; a key that is not an identifier is
    quoted (``$.corrects["wp_spread.ubj"]``). :data:`DOC_ONLY_PATHS` and everything under them are
    left out entirely, so adding, dropping or reshaping one is no shape change.

    Args:
        card: Parsed card JSON (any JSON node).
        path: The path of ``card`` itself.

    Returns:
        Every node's path mapped to its :func:`_kind`.
    """
    if path in DOC_ONLY_PATHS:
        return {}
    out = {path: _kind(card)}
    if isinstance(card, dict):
        for key, value in card.items():
            out.update(card_shape(value, _child(path, str(key))))
    elif isinstance(card, list):
        for i, value in enumerate(card):
            out.update(card_shape(value, f"{path}[{i}]"))
    return out


def _describe(shape: dict[str, str], path: str) -> str:
    """``path``'s kind for a message: ``absent``, an object's keys, or an array's dimensions and element kinds."""
    kind = shape.get(path)
    if kind is None:
        return "absent"
    if kind == "object":
        keys = [p for p in shape if p.startswith((f"{path}.", f"{path}[")) and _parent(p) == path]
        names = [k[len(path) :].lstrip(".") for k in keys]
        shown = ", ".join(names[:8]) + (f", +{len(names) - 8} more" if len(names) > 8 else "")
        return f"object{{{shown}}}"
    if kind.startswith("array["):
        leaf = path + "[0]" * kind.count("x")
        elems = sorted({v for p, v in shape.items() if _parent(p) == leaf}) if f"{leaf}[0]" in shape else []
        return kind + (f" of {'/'.join(elems)}" if elems else "")
    return kind


def _parent(path: str) -> str:
    """The parent path of ``path`` (``$`` for a top-level key)."""
    in_key, escaped, cut = False, False, 0
    for i, ch in enumerate(path):
        if in_key:
            if escaped:
                escaped = False
            elif ch == "\\":
                escaped = True
            elif ch == '"':
                in_key = False
        elif ch == '"':
            in_key = True
        elif ch in ".[" and i:
            cut = i
    return path[:cut]


def shape_changes(old: Any, new: Any) -> list[str]:
    """How ``new``'s shape differs from ``old``'s, one ``path: old -> new`` line per change.

    A change below a path that itself changed is left out (a matrix that gained a column is one
    line, not one per row). Values are ignored: a refit that moves only numbers has no shape change.

    Args:
        old: The card as cfbfastR reads it now (the release's).
        new: The card about to replace it.

    Returns:
        The changed paths, reshaped or retyped first, then removed, then added (each in path order);
        empty when the shapes agree.
    """
    a, b = card_shape(old), card_shape(new)
    changed = {p for p in set(a) | set(b) if a.get(p) != b.get(p)}

    def under_a_change(p: str) -> bool:
        while p := _parent(p):
            if p in changed:
                return True
        return False

    # Reshaped and retyped paths first, then removed ones (both break a parser), then added ones.
    top = sorted(
        (p for p in changed if not under_a_change(p)), key=lambda p: (0 if p in a and p in b else 1 if p in a else 2, p)
    )
    return [f"{p}: {_describe(a, p)} -> {_describe(b, p)}" for p in top]


def _capped(lines: list[str]) -> list[str]:
    """The first :data:`_SHAPE_LINES` of ``lines``, then a count of the rest."""
    extra = len(lines) - _SHAPE_LINES
    return lines[:_SHAPE_LINES] + ([f"... and {extra} more"] if extra > 0 else [])


def format_shape_changes(name: str, lines: list[str], against: str = "the release") -> str:
    """A refusal naming the card, what it was compared with, and its changed paths.

    Args:
        name: The card's asset name (``wp_ot_reach.card.json``).
        lines: :func:`shape_changes`' output (the first :data:`_SHAPE_LINES` are shown).
        against: What the old shape came from.

    Returns:
        A multi-line message: the card and baseline on the first line, one changed path per line after.
    """
    head = f"{name}: card shape changed vs {against} (cfbfastR parses the old shape):"
    return head + "\n    " + "\n    ".join(_capped(lines))


def bundle_stems(bundle_dir: Path = BUNDLE_DIR) -> list[str]:
    """Every bundled booster, by stem (``ep_model``): each must ship a card, which :func:`compare` checks."""
    return sorted(p.stem for p in bundle_dir.glob("*.ubj"))


def _class_count(card: dict[str, Any]) -> int:
    """The class count a card implies: its ``num_class`` (top level or hyperparameters), else 0 (binary / regression)."""
    hp = card.get("hyperparameters") or {}
    return int(card.get("num_class") or hp.get("num_class") or 0)


@dataclass
class Row:
    """One model's comparison: ``problems`` empty means the release agrees with the bundle."""

    model: str
    booster: str = ""
    card: str = ""
    gate: str = ""
    problems: list[str] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        """True when no problem was found."""
        return not self.problems


def _compare_booster(row: Row, rel_bst: dict[str, Any] | None, bst_sha: str, card: dict[str, Any] | None) -> None:
    if rel_bst is None:
        row.booster = f"{bst_sha[:12]} / missing"
        row.problems.append("booster not on the release")
        return
    row.booster = f"{bst_sha[:12]} / {rel_bst['sha256'][:12]}"
    if rel_bst["sha256"] != bst_sha:
        row.problems.append(f"release booster is {rel_bst['sha256'][:12]}, bundle is {bst_sha[:12]}")
    if card is None:
        return
    for key in _REQUIRED:
        if key not in card:
            row.problems.append(f"card lacks {key}")
        elif rel_bst.get(key) != card[key]:
            row.problems.append(
                f"card {key} {json.dumps(card[key])[:60]} != release MANIFEST {json.dumps(rel_bst.get(key))[:60]}"
            )
    if rel_bst.get("num_class") != _class_count(card):
        row.problems.append(f"card num_class {_class_count(card)} != release MANIFEST {rel_bst.get('num_class')}")
    for key in _SHA_KEYS:
        if key in card and card[key] != bst_sha:
            row.problems.append(f"card {key} {str(card[key])[:12]} is not the bundled booster {bst_sha[:12]}")


def _compare_card(row: Row, rel_card: dict[str, Any] | None, path: Path) -> None:
    if not path.exists():
        row.card = "missing in bundle"
        row.problems.append("bundled booster ships no card")
        return
    card = json.loads(path.read_text(encoding="utf-8"))
    if rel_card is None:
        row.card = "missing on release"
        row.problems.append("card not on the release")
    elif canonical_sha256(rel_card["content"]) != canonical_sha256(card):
        rel = rel_card["content"]
        keys = sorted(k for k in set(card) | set(rel) if canonical_sha256(card.get(k)) != canonical_sha256(rel.get(k)))
        row.card = f"differs: {', '.join(keys)}"
        row.problems.append(f"release card differs in {', '.join(keys)}")
        shape = shape_changes(rel, card)
        if shape:
            row.card += " (SHAPE CHANGE)"
            row.problems.append(
                "card SHAPE differs from the release's (cfbfastR reads the release's): " + "; ".join(_capped(shape))
            )
    else:
        row.card = (
            "equal" if rel_card["sha256"] == sha256_bytes(path.read_bytes()) else "equal (bytes differ: layout only)"
        )


def _compare_gate(row: Row, rel_gate: dict[str, Any] | None, path: Path) -> None:
    if not path.exists():
        row.gate = "-"
        if rel_gate is not None:
            row.gate = "release only"
            row.problems.append("release carries a gate record the bundle lacks")
        return
    if rel_gate is None:
        row.gate = "missing on release"
        row.problems.append("gate record not on the release")
    elif rel_gate["content_sha256"] != canonical_sha256(json.loads(path.read_text(encoding="utf-8"))):
        row.gate = "differs"
        row.problems.append("release gate record differs in content")
    else:
        row.gate = (
            "equal" if rel_gate["sha256"] == sha256_bytes(path.read_bytes()) else "equal (bytes differ: layout only)"
        )


def bundle_files(bundle_dir: Path = BUNDLE_DIR) -> list[str]:
    """Every file name in the bundle a release could carry (all but sdv-py's own importance artifacts)."""
    return sorted(p.name for p in bundle_dir.iterdir() if p.is_file() and not p.name.endswith(_BUNDLE_ONLY_SUFFIXES))


def _shared_tables(assets: dict[str, Any], bundle_dir: Path = BUNDLE_DIR) -> list[str]:
    """The bundled files that are neither boosters nor their records, and that the release also carries."""
    return [n for n in bundle_files(bundle_dir) if not n.endswith((".ubj", *_RECORDS)) and n in assets]


def _compare_other(pin_assets: dict[str, Any], bundle_dir: Path) -> list[Row]:
    """A row per bundled non-model file the release also carries: its bytes must be the release's."""
    rows = []
    for name in _shared_tables(pin_assets, bundle_dir):
        row = Row(name, card="-", gate="-")
        sha = sha256_bytes((bundle_dir / name).read_bytes())
        row.booster = f"{sha[:12]} / {pin_assets[name]['sha256'][:12]}"
        if sha != pin_assets[name]["sha256"]:
            row.problems.append(f"release {name} is {pin_assets[name]['sha256'][:12]}, bundle is {sha[:12]}")
        rows.append(row)
    return rows


def compare(pin: dict[str, Any], bundle_dir: Path = BUNDLE_DIR) -> list[Row]:
    """Compare each bundled booster, card and gate record with the release state in ``pin``.

    Args:
        pin: The release snapshot (:func:`build_pin`'s shape: ``assets`` keyed by asset name).
        bundle_dir: The packaged model directory.

    Returns:
        One :class:`Row` per bundled booster, in name order, then one per other bundled file the
        release carries.
    """
    assets = pin["assets"]
    rows = []
    for stem in bundle_stems(bundle_dir):
        row = Row(stem)
        card_path = bundle_dir / f"{stem}.card.json"
        card = json.loads(card_path.read_text(encoding="utf-8")) if card_path.exists() else None
        _compare_booster(row, assets.get(f"{stem}.ubj"), sha256_bytes((bundle_dir / f"{stem}.ubj").read_bytes()), card)
        _compare_card(row, assets.get(card_path.name), card_path)
        _compare_gate(row, assets.get(f"{stem}.gate.json"), bundle_dir / f"{stem}.gate.json")
        rows.append(row)
    return rows + _compare_other(assets, bundle_dir)


def render(rows: list[Row], pin: dict[str, Any]) -> str:
    """Render ``rows`` as a markdown table followed by a one-line verdict.

    Args:
        rows: :func:`compare`'s output.
        pin: The snapshot compared against (its tag, MANIFEST version and capture date head the table).

    Returns:
        The table and the ``CFB RELEASE CARDS: n/m match`` line.
    """
    out = [
        f"Release `{pin['tag']}` MANIFEST {pin.get('model_version', '?')} (pinned {pin.get('captured', '?')}) vs the sdv-py bundle",
        "",
        "| model | booster sha256 (bundle / release) | card | gate | status |",
        "|---|---|---|---|---|",
    ]
    for r in rows:
        out.append(f"| {r.model} | {r.booster} | {r.card} | {r.gate} | {'ok' if r.ok else '; '.join(r.problems)} |")
    bad = [r.model for r in rows if not r.ok]
    out.append("")
    out.append(
        f"CFB RELEASE CARDS: {len(rows) - len(bad)}/{len(rows)} match" + (f"; MISMATCH {', '.join(bad)}" if bad else "")
    )
    return "\n".join(out)


# ---- network: read the release, re-upload cards ------------------------------------------------


def _default_runner(args: list[str]) -> str:
    """``gh <args>`` through sdv-py's release helper, retrying a transient failure (5xx, rate limit, timeout)."""
    from sportsdataverse.release import _gh_permanent, _invoke_gh

    for attempt in range(1, _GH_ATTEMPTS + 1):
        try:
            return _invoke_gh(args)
        except Exception as exc:
            if attempt == _GH_ATTEMPTS or _gh_permanent(exc):
                raise
            time.sleep(_GH_BACKOFF_S * attempt)
    raise AssertionError("unreachable")


def _download(runner: Runner, names: list[str], dest: Path, tag: str = TAG, repo: str = REPO) -> None:
    args = ["release", "download", tag, "-R", repo, "-D", str(dest), "--clobber"]
    for n in names:
        args += ["-p", n]
    runner(args)


def _release_digests(runner: Runner, tag: str = TAG, repo: str = REPO) -> dict[str, str]:
    out = json.loads(runner(["release", "view", tag, "-R", repo, "--json", "assets"]))
    return {a["name"]: (a.get("digest") or "").removeprefix("sha256:") for a in out["assets"]}


def _read_manifest(runner: Runner, tag: str = TAG, repo: str = REPO) -> dict[str, Any]:
    with tempfile.TemporaryDirectory() as tmp:
        _download(runner, ["MANIFEST.json"], Path(tmp), tag, repo)
        return json.loads((Path(tmp) / "MANIFEST.json").read_text(encoding="utf-8"))


def build_pin(
    runner: Runner = _default_runner, tag: str = TAG, repo: str = REPO, bundle_dir: Path = BUNDLE_DIR
) -> dict[str, Any]:
    """Read the release into the pin's shape: every MANIFEST asset entry, with card content and gate hashes.

    Refuses a release that is not self-consistent for a file the bundle carries: a MANIFEST entry
    with no asset or no digest, a digest that is not the MANIFEST's sha256, or card / gate bytes that
    are not the MANIFEST's. Pinning such a tag would hide the drift the pin exists to catch. The same
    faults in an asset sdv-py does not bundle are printed as warnings: they are cfbfastR-cfb-data's.

    Args:
        runner: Runs one ``gh`` argument list and returns its stdout; injectable so tests stay offline.
        tag: Release tag.
        repo: Repository holding the release.
        bundle_dir: The packaged model directory; its file names are the assets held strictly.

    Returns:
        The pin: ``tag``, ``repo``, ``captured``, the MANIFEST's ``model_version`` / ``generated``, and
        ``assets`` keyed by name (card entries carry ``content``, gate entries ``content_sha256``).

    Raises:
        RuntimeError: The release is not self-consistent for a bundled file.
    """
    strict = set(bundle_files(bundle_dir))
    with tempfile.TemporaryDirectory() as tmp:
        d = Path(tmp)
        _download(runner, ["MANIFEST.json"], d, tag, repo)
        manifest = json.loads((d / "MANIFEST.json").read_text(encoding="utf-8"))
        names = sorted(manifest["assets"])
        digests = _release_digests(runner, tag, repo)
        bad = [f"{n}: in the MANIFEST but not on the release" for n in names if n not in digests]
        bad += [f"{n}: the release reports no digest" for n in names if n in digests and not digests[n]]
        bad += [
            f"{n}: MANIFEST {str(manifest['assets'][n].get('sha256'))[:12]} vs asset {digests[n][:12]}"
            for n in names
            if digests.get(n) and digests[n] != manifest["assets"][n].get("sha256")
        ]
        _refuse_or_warn(bad, strict, tag)

        records = [n for n in names if n.endswith(_RECORDS) and n in digests]
        _download(runner, records, d, tag, repo)
        assets = {}
        for name in names:
            entry = dict(manifest["assets"][name])
            if name in records:
                raw = (d / name).read_bytes()
                if sha256_bytes(raw) != entry.get("sha256"):
                    bad.append(f"{name}: downloaded bytes are not the MANIFEST's sha256")
                    if name not in strict:
                        continue
                content = json.loads(raw.decode("utf-8"))
                if name.endswith(".card.json"):
                    entry["content"] = content
                else:
                    entry["content_sha256"] = canonical_sha256(content)
            assets[name] = entry
        _refuse_or_warn(bad, strict, tag, warned=True)
    return {
        "tag": tag,
        "repo": repo,
        "captured": date.today().isoformat(),
        "model_version": manifest.get("model_version"),
        "generated": manifest.get("generated"),
        "assets": assets,
    }


def _refuse_or_warn(bad: list[str], strict: set[str], tag: str, *, warned: bool = False) -> None:
    """Raise on a fault in a bundled asset; print the rest (once: ``warned`` skips the ones already printed)."""
    hard = [b for b in bad if b.split(":")[0] in strict]
    if hard:
        raise RuntimeError(f"release {tag} is not self-consistent; not pinning:\n  " + "\n  ".join(hard))
    for b in bad:
        if not warned or "downloaded bytes" in b:
            print(f"warning: {tag} {b} (not a bundled file; left to cfbfastR-cfb-data)", file=sys.stderr)
    bad.clear()


def pin_shape_changes(old: dict[str, Any], new: dict[str, Any]) -> list[str]:
    """The cards whose shape differs between two pins (``snapshot`` reports the release moving under cfbfastR).

    Args:
        old: The pin as committed.
        new: The pin just read from the release.

    Returns:
        One message per card whose shape changed (:func:`format_shape_changes`) or that the release
        no longer carries.
    """
    before, after = _pin_cards(old), _pin_cards(new)
    out = [
        f"{name}: card removed from the release (cfbfastR reading it breaks)"
        for name in sorted(set(before) - set(after))
    ]
    for name in sorted(set(before) & set(after)):
        lines = shape_changes(before[name], after[name])
        if lines:
            out.append(format_shape_changes(name, lines, "the last pin"))
    return out


def _pin_cards(pin: dict[str, Any]) -> dict[str, Any]:
    """``{card asset name: card content}`` for every card a pin carries."""
    return {n: e["content"] for n, e in pin.get("assets", {}).items() if n.endswith(".card.json") and "content" in e}


def write_pin(pin: dict[str, Any], path: Path = PIN_PATH) -> None:
    """Write ``pin`` to ``path`` as stable, LF-terminated JSON (only ever a :func:`build_pin` result)."""
    path.write_text(json.dumps(pin, indent=2, ensure_ascii=False) + "\n", encoding="utf-8", newline="\n")


def load_pin(path: Path = PIN_PATH) -> dict[str, Any]:
    """Read the pinned release snapshot.

    Args:
        path: The pin file.

    Returns:
        The pin, as :func:`build_pin` wrote it.

    Raises:
        FileNotFoundError: No pin at ``path``.
    """
    return json.loads(path.read_text(encoding="utf-8"))


@dataclass
class UploadPlan:
    """What a re-upload would do: ``refused`` non-empty means nothing may be uploaded."""

    files: list[Path]
    refused: list[str]
    manifest: dict[str, Any]


def plan_upload(
    manifest: dict[str, Any], digests: dict[str, str] | None = None, bundle_dir: Path = BUNDLE_DIR
) -> UploadPlan:
    """Plan the re-upload: the bundled cards, gate records and tables whose bytes are not the live MANIFEST's.

    A card goes up only beside the booster it describes: a bundled booster the release does not serve
    (by its MANIFEST entry and, when ``digests`` is given, by the asset GitHub serves) refuses the whole
    plan; that booster publishes through cfbfastR-cfb-data first. Card and gate digests are not checked,
    so a publish that died before its MANIFEST upload can be re-run.

    Args:
        manifest: The live MANIFEST.json.
        digests: ``{asset: sha256}`` as GitHub reports them; ``None`` skips the served-booster check.
        bundle_dir: The packaged model directory.

    Returns:
        The plan: files to upload in order, refusals, and the MANIFEST it was made against.
    """
    assets = manifest["assets"]
    files, refused = [], []
    for stem in bundle_stems(bundle_dir):
        name = f"{stem}.ubj"
        bst_sha = sha256_bytes((bundle_dir / name).read_bytes())
        served = (assets.get(name) or {}).get("sha256")
        if digests is not None and digests.get(name) != served:
            served = f"MANIFEST {str(served)[:12]} / asset {str(digests.get(name))[:12]}"
        if served != bst_sha:
            refused.append(
                f"{name}: release serves {str(served)[:40]}, bundle is {bst_sha[:12]}; publish the booster first "
                "(cfbfastR-cfb-data cfb_model_publish), then re-run"
            )
            continue
        for path in (bundle_dir / f"{stem}.card.json", bundle_dir / f"{stem}.gate.json"):
            if path.exists() and (assets.get(path.name) or {}).get("sha256") != sha256_bytes(path.read_bytes()):
                files.append(path)
    for name in _shared_tables(assets, bundle_dir):
        if assets[name].get("sha256") != sha256_bytes((bundle_dir / name).read_bytes()):
            files.append(bundle_dir / name)
    return UploadPlan(files, refused, manifest)


def publish(plan: UploadPlan, runner: Runner, *, tag: str = TAG, repo: str = REPO, note: str) -> dict[str, Any]:
    """Upload ``plan.files``, then the MANIFEST rewritten for them (last), then the timestamp sidecars.

    Args:
        plan: A :func:`plan_upload` result with nothing refused.
        runner: Runs one ``gh`` argument list.
        tag: Release tag.
        repo: Repository holding the release.
        note: Prepended to the MANIFEST's ``notes``.

    Returns:
        The MANIFEST as uploaded.

    Raises:
        RuntimeError: The plan was refused, the MANIFEST changed since the plan was made, or an upload
            failed (the message says what landed and how to recover).
    """
    if plan.refused:
        raise RuntimeError("upload refused:\n  " + "\n  ".join(plan.refused))
    manifest = json.loads(json.dumps(plan.manifest))
    done: list[str] = []
    mpath: Path | None = None
    try:
        if canonical_sha256(_read_manifest(runner, tag, repo)) != canonical_sha256(plan.manifest):
            raise RuntimeError("MANIFEST.json changed on the release since the plan was made; re-plan")
        for path in plan.files:
            runner(["release", "upload", tag, str(path), "-R", repo, "--clobber"])
            done.append(path.name)
            data = path.read_bytes()
            manifest["assets"].setdefault(path.name, {}).update(sha256=sha256_bytes(data), bytes=len(data))
        if canonical_sha256(_read_manifest(runner, tag, repo)) != canonical_sha256(plan.manifest):
            raise RuntimeError("MANIFEST.json changed on the release since the plan was made; not overwriting it")
        manifest["generated"] = date.today().isoformat()
        manifest["notes"] = [note, *manifest.get("notes", [])]
        # Kept after the run: --clobber deletes the old asset before uploading, so a failed upload can
        # leave the tag with no MANIFEST.json, and this file is then the only copy of the new one.
        mpath = Path(tempfile.mkdtemp(prefix="cfb_model_artifacts_")) / "MANIFEST.json"
        mpath.write_text(json.dumps(manifest, indent=2, ensure_ascii=False) + "\n", encoding="utf-8", newline="\n")
        runner(["release", "upload", tag, str(mpath), "-R", repo, "--clobber"])
        done.append("MANIFEST.json")
        from sportsdataverse.release import upload_release_sidecars

        upload_release_sidecars(tag, runner=runner, repo=repo)
    except Exception as exc:
        if "MANIFEST.json" in done:
            nxt = "the MANIFEST is up; run `snapshot` and commit the pin (only the timestamp sidecars are missing)"
        elif mpath is not None:
            nxt = (
                "the MANIFEST upload failed and the tag may have no MANIFEST.json: restore it with "
                f"`gh release upload {tag} {mpath} -R {repo} --clobber`, then run `snapshot`"
            )
        else:
            nxt = "re-run `upload --publish` (it re-plans from the MANIFEST, which still lists the old bytes)"
        raise RuntimeError(f"publish stopped after uploading {done or 'nothing'}: {exc}\n  {nxt}") from exc
    return manifest


def read_release_cards(runner: Runner, names: list[str], tag: str = TAG, repo: str = REPO) -> dict[str, Any]:
    """Download the named cards from the release and parse them (network, read only).

    Args:
        runner: Runs one ``gh`` argument list.
        names: Card asset names to download.
        tag: Release tag.
        repo: Repository holding the release.

    Returns:
        ``{name: parsed card or the exception reading it}`` for every name: ``gh`` skips a pattern that
        matches nothing, so an asset that did not arrive is a ``FileNotFoundError`` for that name only.

    Raises:
        Exception: ``gh`` itself failed (as the runner raises it).
    """
    if not names:
        return {}
    out: dict[str, Any] = {}
    with tempfile.TemporaryDirectory() as tmp:
        _download(runner, names, Path(tmp), tag, repo)
        for n in names:
            try:
                out[n] = json.loads((Path(tmp) / n).read_text(encoding="utf-8"))
            except (OSError, ValueError) as exc:
                out[n] = exc
    return out


@dataclass
class ShapeCheck:
    """:func:`card_shape_problems`' verdict on the planned cards."""

    changed: list[str] = field(default_factory=list)
    """One :func:`format_shape_changes` message per card whose shape differs from the release's or the pin's."""
    changed_cards: list[str] = field(default_factory=list)
    """The asset names behind :attr:`changed`."""
    unreadable: list[str] = field(default_factory=list)
    """One refusal per card whose old shape could not be read, or that is not valid JSON itself (fail closed)."""
    new: list[str] = field(default_factory=list)
    """Cards neither the release nor the pin carries yet: no shape to keep."""


def _read_outgoing(path: Path) -> Any:
    """The card about to be uploaded, as strict JSON: Python reads ``NaN`` / ``Infinity``, R's jsonlite fails on them."""

    def refuse(token: str) -> Any:
        raise ValueError(f"{token} is not JSON (cfbfastR cannot parse the card)")

    return json.loads(path.read_text(encoding="utf-8"), parse_constant=refuse)


def card_shape_problems(
    files: list[Path],
    listed: set[str],
    served: set[str],
    runner: Runner,
    pinned: dict[str, Any] | None = None,
    tag: str = TAG,
    repo: str = REPO,
) -> ShapeCheck:
    """Compare the shape of each card about to be uploaded with the card the release serves now.

    cfbfastR builds its inputs from the release card's shape (2026-12-15: a ``wp_ot_reach`` card whose
    drive-model ``coef`` went from 3 x 7 to 3 x 8 broke every card-downloading cfbfastR on overtime
    games with "non-conformable arguments"). Each card is also compared with the pinned release card,
    so a publish that died after its card upload (the new shape already served) still refuses on a
    re-run. A card the MANIFEST lists but GitHub does not serve (a ``--clobber`` upload that died
    after deleting the old asset) is compared with the pinned card, the last one verified as served.
    A card in neither the MANIFEST, the served assets nor the pin is new and has no shape to keep. Any
    other card whose old shape cannot be read fails closed.

    Args:
        files: The planned uploads (:attr:`UploadPlan.files`); only ``.card.json`` files are compared.
        listed: Asset names the live MANIFEST lists.
        served: Asset names GitHub serves on the release.
        runner: Runs one ``gh`` argument list.
        pinned: ``{card name: content}`` from the committed pin (:func:`_pin_cards`); ``None`` for none.
        tag: Release tag.
        repo: Repository holding the release.

    Returns:
        The changed, unreadable and new cards.

    Raises:
        OSError: A planned bundle card cannot be read.
    """
    pinned = pinned or {}
    planned = [p for p in files if p.name.endswith(".card.json")]
    names = [p.name for p in planned if p.name in served]
    try:
        live = read_release_cards(runner, names, tag, repo)
    except Exception as exc:  # noqa: BLE001 - any failure to read the live card fails closed
        live = dict.fromkeys(names, exc)
    out = ShapeCheck()
    for path in planned:
        name = path.name
        try:
            card = _read_outgoing(path)
        except ValueError as exc:
            out.unreadable.append(f"{name}: the card to upload is not valid JSON: {exc}")
            continue
        if isinstance(live.get(name), Exception):
            exc = live[name]
            out.unreadable.append(
                f"{name}: could not read the card the release serves to compare its shape "
                f"({type(exc).__name__}: {exc}); refusing (fail closed): re-run when the release is readable"
            )
            continue
        if name in listed and name not in served and name not in pinned:
            out.unreadable.append(
                f"{name}: the MANIFEST lists it but the release does not serve it, and the pin has no copy to "
                "compare its shape with; refusing (fail closed): restore the asset on the release, then re-run"
            )
            continue
        if name not in live and name not in pinned:
            out.new.append(name)
            continue
        baselines = [
            (live, "the release"),
            (pinned, f"the pinned release card ({PIN_PATH.name})"),
        ]
        for baseline, against in baselines:
            lines = shape_changes(baseline[name], card) if name in baseline else []
            if lines:
                out.changed.append(format_shape_changes(name, lines, against))
                out.changed_cards.append(name)
                break
    return out


#: An override reason must name the cfbfastR version that reads the new shape ("cfbfastR X.Y.Z").
_CFBFASTR_VERSION = re.compile(r"cfbfastR\W{0,3}(?:version\W{0,3})?v?(\d+\.\d+\.\d+(?:\.\d+)?)\b", re.IGNORECASE)


def _shape_override_warning(problems: list[str], reason: str, *, publishing: bool) -> str:
    match = _CFBFASTR_VERSION.search(reason)
    version = match.group(1) if match else "?"
    bar = "!" * 100
    return "\n".join(
        [
            bar,
            f"WARNING: {'PUBLISHING' if publishing else 'this upload would publish'} a card SHAPE CHANGE to {TAG} "
            "(--allow-card-shape-change):",
            *[f"  {p}" for p in problems],
            "Every cfbfastR that downloads cards from the release and parses the old shape breaks on these cards.",
            f"Ship a cfbfastR release that reads the new shape FIRST (the reason names cfbfastR {version}), then publish.",
            f"Reason given: {reason}",
            bar,
        ]
    )


def _git_head() -> str:
    import subprocess

    try:
        return subprocess.run(
            ["git", "rev-parse", "--short=10", "HEAD"], cwd=ROOT, capture_output=True, text=True, check=True
        ).stdout.strip()
    except (OSError, subprocess.CalledProcessError):
        return "unknown"


def _bundle_dirty(bundle_dir: Path = BUNDLE_DIR) -> str:
    """``git status --porcelain`` of the bundle: a release card must come from committed bytes."""
    import subprocess

    out = subprocess.run(
        ["git", "status", "--porcelain", "--", str(bundle_dir)], cwd=ROOT, capture_output=True, text=True, check=True
    )
    return out.stdout.strip()


def _parser() -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser(description=(__doc__ or "").split("\n\n")[0])
    sub = ap.add_subparsers(dest="cmd", required=True)
    c = sub.add_parser("check", help="compare the bundle with the pinned (or --live) release; exit 1 on a mismatch")
    c.add_argument("--live", action="store_true", help="read the release now instead of the pin (network)")
    sub.add_parser("snapshot", help="re-pin tools/cfb_release_cards.pin.json from the live release (network)")
    u = sub.add_parser(
        "upload", help="re-upload the bundle's cards, gate records and tables (dry run unless --publish)"
    )
    u.add_argument("--publish", action="store_true", help="really upload: changes a public release (owner only)")
    u.add_argument(
        "--allow-card-shape-change",
        metavar="REASON",
        help=(
            "upload cards whose shape (keys, array dimensions, value types) differs from the release's; REASON must "
            "name each such card and the released cfbfastR version that reads the new shape (ship that cfbfastR "
            'first), e.g. "wp_ot_reach: cfbfastR X.Y.Z reads the 3x8 drive-model coef"'
        ),
    )
    return ap


_REASON_EXAMPLE = 'e.g. "wp_ot_reach: cfbfastR X.Y.Z reads the 3x8 drive-model coef" (X.Y.Z released)'


def _apply_shape_verdict(plan: UploadPlan, shapes: ShapeCheck, reason: str, *, publishing: bool) -> None:
    """Add the card shape refusals to ``plan``, or print the loud warning when ``reason`` allows the change."""
    for name in shapes.new:
        print(f"new card {name}: not on {TAG} yet, so there is no shape to keep")
    unnamed = [
        n for n in shapes.changed_cards if not re.search(rf"\b{re.escape(n.removesuffix('.card.json'))}\b", reason)
    ]
    plan.refused += shapes.unreadable  # fail closed, override or not
    if shapes.changed and shapes.unreadable:
        plan.refused += shapes.changed
    elif shapes.changed and (not reason or unnamed):
        plan.refused += [
            *shapes.changed,
            "a card shape change breaks every cfbfastR that parses the old shape: ship a cfbfastR that reads the "
            "new shape first, then re-run with --allow-card-shape-change naming each changed card and that "
            f"cfbfastR version, {_REASON_EXAMPLE}" + (f" (not named: {', '.join(unnamed)})" if reason else ""),
        ]
    elif shapes.changed:
        print(_shape_override_warning(shapes.changed, reason, publishing=publishing), file=sys.stderr)
    elif reason:
        print("note: --allow-card-shape-change given, but no planned card changes shape")


def _upload(args: argparse.Namespace, runner: Runner) -> int:
    """The ``upload`` command: plan, refuse or (with ``--publish``) upload, verify and re-pin."""
    reason = (args.allow_card_shape_change or "").strip()
    if args.allow_card_shape_change is not None and not _CFBFASTR_VERSION.search(reason):
        print(
            "REFUSED --allow-card-shape-change needs a reason naming the released cfbfastR version that reads the new "
            f"shape, {_REASON_EXAMPLE}"
        )
        return 1
    manifest, digests = _read_manifest(runner), _release_digests(runner)
    plan = plan_upload(manifest, digests)
    pinned = _pin_cards(load_pin())  # no pin file raises: without it a half-finished publish looks clean
    shapes = card_shape_problems(plan.files, set(manifest["assets"]), set(digests), runner, pinned)
    _apply_shape_verdict(plan, shapes, reason, publishing=args.publish)
    for line in plan.refused:
        print(f"REFUSED {line}")
    for path in plan.files:
        print(f"{'UPLOAD' if args.publish else 'would upload'} {path.relative_to(ROOT).as_posix()}")
    if plan.refused:
        return 1
    if not plan.files:
        print(f"nothing to upload: every bundled card, gate record and table is already on {TAG}")
        return 0
    if not args.publish:
        print("dry run: nothing uploaded (the owner re-runs with --publish)")
        return 0
    dirty = _bundle_dirty()
    if dirty:
        print(f"REFUSED the bundle has uncommitted changes; commit them first:\n{dirty}")
        return 1
    note = (
        f"{date.today().isoformat()}: re-uploaded {', '.join(p.name for p in plan.files)} from the sportsdataverse-py "
        f"bundle ({_git_head()}, tools/cfb_release_cards.py); boosters unchanged."
    )
    if shapes.changed:
        note += f" Card shape changed ({', '.join(shapes.changed_cards)}), allowed: {reason}"
    publish(plan, runner, note=note)
    pin = build_pin(runner)
    rows = compare(pin)
    print(render(rows, pin))
    if not all(r.ok for r in rows):
        print("release still differs after the upload; pin NOT rewritten")
        return 1
    write_pin(pin)
    print(f"re-pinned {PIN_PATH.relative_to(ROOT).as_posix()}: commit it")
    return 0


def main(argv: list[str] | None = None, runner: Runner = _default_runner) -> int:
    """Run the CLI.

    Args:
        argv: Arguments after the program name; ``None`` reads ``sys.argv``.
        runner: Runs one ``gh`` argument list; injectable so tests stay offline.

    Returns:
        The exit code: 0 when the release matches (or the dry run / upload succeeded), 1 otherwise.
    """
    args = _parser().parse_args(argv)

    if args.cmd == "check":
        pin = build_pin(runner) if args.live else load_pin()
        rows = compare(pin)
        print(render(rows, pin))
        return 0 if all(r.ok for r in rows) else 1

    if args.cmd == "snapshot":
        pin = build_pin(runner)
        old = load_pin() if PIN_PATH.exists() else {}
        moved = pin_shape_changes(old, pin)
        for line in moved:
            print(f"SHAPE CHANGE on {TAG} since the last pin (cfbfastR parsing the old shape breaks): {line}")
        write_pin(pin)
        print(
            f"pinned {pin['tag']} MANIFEST {pin['model_version']} ({len(pin['assets'])} assets) -> {PIN_PATH.relative_to(ROOT).as_posix()}"
        )
        return 0

    return _upload(args, runner)


if __name__ == "__main__":
    sys.exit(main())
