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
cards and gate records whose bytes differ from the MANIFEST's, layout-only differences included. With
``--publish`` it refuses a bundle with uncommitted changes, uploads them with ``--clobber``,
re-reads the MANIFEST (refusing if someone else changed it meanwhile), rewrites their entries and
uploads MANIFEST.json last (saved first to a file it names, so a failed upload can be restored by
hand), stamps the timestamp sidecars, re-verifies the release and re-pins. Uploading changes a public release: only the owner runs
``--publish``, as the last step of a CFB model publish (``docs/docs/architecture/model-lineage.md``,
"Publishing a CFB model").
"""

from __future__ import annotations

import argparse
import hashlib
import json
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


def _compare_other(pin_assets: dict[str, Any], bundle_dir: Path) -> list[Row]:
    """A row per bundled non-model file the release also carries: its bytes must be the release's."""
    rows = []
    for name in bundle_files(bundle_dir):
        if name.endswith((".ubj", *_RECORDS)) or name not in pin_assets:
            continue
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
    """Plan the re-upload: the bundled cards and gate records whose bytes are not the live MANIFEST's.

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


def main(argv: list[str] | None = None, runner: Runner = _default_runner) -> int:
    """Run the CLI.

    Args:
        argv: Arguments after the program name; ``None`` reads ``sys.argv``.
        runner: Runs one ``gh`` argument list; injectable so tests stay offline.

    Returns:
        The exit code: 0 when the release matches (or the dry run / upload succeeded), 1 otherwise.
    """
    ap = argparse.ArgumentParser(description=(__doc__ or "").split("\n\n")[0])
    sub = ap.add_subparsers(dest="cmd", required=True)
    c = sub.add_parser("check", help="compare the bundle with the pinned (or --live) release; exit 1 on a mismatch")
    c.add_argument("--live", action="store_true", help="read the release now instead of the pin (network)")
    sub.add_parser("snapshot", help="re-pin tools/cfb_release_cards.pin.json from the live release (network)")
    u = sub.add_parser("upload", help="re-upload the bundle's cards and gate records (dry run unless --publish)")
    u.add_argument("--publish", action="store_true", help="really upload: changes a public release (owner only)")
    args = ap.parse_args(argv)

    if args.cmd == "check":
        pin = build_pin(runner) if args.live else load_pin()
        rows = compare(pin)
        print(render(rows, pin))
        return 0 if all(r.ok for r in rows) else 1

    if args.cmd == "snapshot":
        pin = build_pin(runner)
        write_pin(pin)
        print(
            f"pinned {pin['tag']} MANIFEST {pin['model_version']} ({len(pin['assets'])} assets) -> {PIN_PATH.relative_to(ROOT).as_posix()}"
        )
        return 0

    plan = plan_upload(_read_manifest(runner), _release_digests(runner))
    for line in plan.refused:
        print(f"REFUSED {line}")
    for path in plan.files:
        print(f"{'UPLOAD' if args.publish else 'would upload'} {path.relative_to(ROOT).as_posix()}")
    if plan.refused:
        return 1
    if not plan.files:
        print(f"nothing to upload: every bundled card and gate record is already on {TAG}")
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


if __name__ == "__main__":
    sys.exit(main())
