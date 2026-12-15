"""Keep the ``cfb_model_artifacts`` release cards equal to the CFB bundle sdv-py ships.

The boosters and cards in ``sportsdataverse/cfb/models/`` are the reference: cfbfastR reads the
same models from the ``cfb_model_artifacts`` tag of ``sportsdataverse/sportsdataverse-data``, so a
card that differs there tells R users something the booster sdv-py serves does not do (the cfbfastR
parity audit found 10 of 11 release cards behind the bundle).

    uv run python tools/cfb_release_cards.py check            # offline, against the pin (CI runs this)
    uv run python tools/cfb_release_cards.py check --live     # against the release as it is now
    uv run python tools/cfb_release_cards.py snapshot         # re-pin from the live release
    uv run python tools/cfb_release_cards.py upload           # dry run: what a re-upload would change
    uv run python tools/cfb_release_cards.py upload --publish # re-upload cards from the bundle (owner only)

``check`` compares every bundled booster with a ``.card.json`` against the pinned snapshot of the
release (``tools/cfb_release_cards.pin.json``) and exits 1 on any mismatch, printing one table row
per model. A model fails when:

* its booster is not on the release, or the release MANIFEST records another sha256 for it;
* its card's ``features`` (in order), ``n_features``, ``objective`` or class count disagree with
  the MANIFEST entry the release derived from that booster;
* its card states a ``sha256`` / ``booster_sha256`` that is not the bundled booster's;
* the release card, or a ``.gate.json`` record it ships with, differs from the bundle's in content.

Card bytes that differ only in layout (CRLF, indent) are content-equal and pass; the row says so.
``tests/test_cfb_release_cards.py`` runs the same check as a guard test.

``snapshot`` reads the release (network, read only) and rewrites the pin. ``upload`` downloads the
live MANIFEST, refuses when a bundled booster is not the one the release serves (a card must never
describe another booster: boosters publish through cfbfastR-cfb-data's ``cfb_model_publish``), and
lists the cards and gate records whose bytes differ from the release. With ``--publish`` it uploads
them with ``--clobber``, rewrites their MANIFEST entries and uploads MANIFEST.json last, stamps the
timestamp sidecars, re-verifies the release and re-pins. Uploading changes a public release: only the
owner runs ``--publish``, as the last step of a CFB model publish (``docs/docs/architecture/model-lineage.md``,
"Publishing a CFB model").
"""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
import tempfile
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

#: Card keys that state the sha256 of the card's own booster.
_SHA_KEYS = ("sha256", "booster_sha256")

Runner = Callable[[list[str]], str]


def sha256_bytes(data: bytes) -> str:
    """Hex sha256 of ``data``."""
    return hashlib.sha256(data).hexdigest()


def canonical_sha256(obj: Any) -> str:
    """sha256 of ``obj`` as sorted-key, compact JSON: equal for equal content whatever the layout."""
    return sha256_bytes(json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8"))


def bundle_stems(bundle_dir: Path = BUNDLE_DIR) -> list[str]:
    """Every bundled model that ships a booster and a card, e.g. ``ep_model``."""
    return sorted(
        p.name[: -len(".card.json")]
        for p in bundle_dir.glob("*.card.json")
        if (p.parent / (p.name[: -len(".card.json")] + ".ubj")).exists()
    )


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
        return not self.problems


def compare(pin: dict[str, Any], bundle_dir: Path = BUNDLE_DIR) -> list[Row]:
    """Compare each bundled booster, card and gate record with the release state in ``pin``.

    Args:
        pin: The release snapshot (:func:`build_pin`'s shape: ``assets`` keyed by asset name).
        bundle_dir: The packaged model directory.

    Returns:
        One :class:`Row` per bundled model, in name order.
    """
    assets = pin["assets"]
    rows = []
    for stem in bundle_stems(bundle_dir):
        row = Row(stem)
        bst_sha = sha256_bytes((bundle_dir / f"{stem}.ubj").read_bytes())
        card = json.loads((bundle_dir / f"{stem}.card.json").read_text(encoding="utf-8"))

        rel_bst = assets.get(f"{stem}.ubj")
        if rel_bst is None:
            row.booster = f"{bst_sha[:12]} / missing"
            row.problems.append("booster not on the release")
        else:
            row.booster = f"{bst_sha[:12]} / {rel_bst['sha256'][:12]}"
            if rel_bst["sha256"] != bst_sha:
                row.problems.append(f"release booster is {rel_bst['sha256'][:12]}, bundle is {bst_sha[:12]}")
            for key, want in (
                ("features", card.get("features")),
                ("n_features", card.get("n_features")),
                ("objective", card.get("objective")),
                ("num_class", _class_count(card)),
            ):
                if want is not None and rel_bst.get(key) != want:
                    row.problems.append(
                        f"card {key} {json.dumps(want)[:60]} != release MANIFEST {json.dumps(rel_bst.get(key))[:60]}"
                    )

        for key in _SHA_KEYS:
            if key in card and card[key] != bst_sha:
                row.problems.append(f"card {key} {str(card[key])[:12]} is not the bundled booster {bst_sha[:12]}")

        rel_card = assets.get(f"{stem}.card.json")
        if rel_card is None:
            row.card = "missing on release"
            row.problems.append("card not on the release")
        elif rel_card["content"] != card:
            keys = sorted(k for k in set(card) | set(rel_card["content"]) if card.get(k) != rel_card["content"].get(k))
            row.card = f"differs: {', '.join(keys)}"
            row.problems.append(f"release card differs in {', '.join(keys)}")
        else:
            same_bytes = rel_card["sha256"] == sha256_bytes((bundle_dir / f"{stem}.card.json").read_bytes())
            row.card = "equal" if same_bytes else "equal (bytes differ: layout only)"

        gate_path = bundle_dir / f"{stem}.gate.json"
        if gate_path.exists():
            rel_gate = assets.get(gate_path.name)
            gate = json.loads(gate_path.read_text(encoding="utf-8"))
            if rel_gate is None:
                row.gate = "missing on release"
                row.problems.append("gate record not on the release")
            elif rel_gate["content_sha256"] != canonical_sha256(gate):
                row.gate = "differs"
                row.problems.append("release gate record differs in content")
            else:
                row.gate = (
                    "equal" if rel_gate["sha256"] == sha256_bytes(gate_path.read_bytes()) else "equal (layout only)"
                )
        else:
            row.gate = "-"
        rows.append(row)
    return rows


def render(rows: list[Row], pin: dict[str, Any]) -> str:
    """A markdown table of ``rows`` and a one-line verdict."""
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
    from sportsdataverse.release import _invoke_gh

    return _invoke_gh(args)


def _download(runner: Runner, names: list[str], dest: Path, tag: str = TAG, repo: str = REPO) -> None:
    args = ["release", "download", tag, "-R", repo, "-D", str(dest), "--clobber"]
    for n in names:
        args += ["-p", n]
    runner(args)


def _release_digests(runner: Runner, tag: str = TAG, repo: str = REPO) -> dict[str, str]:
    out = json.loads(runner(["release", "view", tag, "-R", repo, "--json", "assets"]))
    return {a["name"]: (a.get("digest") or "").removeprefix("sha256:") for a in out["assets"]}


def build_pin(runner: Runner = _default_runner, tag: str = TAG, repo: str = REPO) -> dict[str, Any]:
    """Read the release into the pin's shape: every MANIFEST asset entry, with card content and gate hashes.

    Refuses a release whose MANIFEST disagrees with the asset digests GitHub reports, or whose
    card / gate bytes are not the MANIFEST's: pinning an inconsistent tag would hide the drift.

    Raises:
        RuntimeError: The release is not self-consistent.
    """
    with tempfile.TemporaryDirectory() as tmp:
        d = Path(tmp)
        _download(runner, ["MANIFEST.json"], d, tag, repo)
        manifest = json.loads((d / "MANIFEST.json").read_text(encoding="utf-8"))
        names = sorted(manifest["assets"])
        records = [n for n in names if n.endswith((".card.json", ".gate.json"))]
        _download(runner, records, d, tag, repo)
        digests = _release_digests(runner, tag, repo)

        bad, assets = [], {}
        for name in names:
            entry = dict(manifest["assets"][name])
            if digests.get(name) and digests[name] != entry.get("sha256"):
                bad.append(f"{name}: MANIFEST {str(entry.get('sha256'))[:12]} vs asset {digests[name][:12]}")
            if name in records:
                raw = (d / name).read_bytes()
                if sha256_bytes(raw) != entry.get("sha256"):
                    bad.append(f"{name}: downloaded bytes are not the MANIFEST's sha256")
                content = json.loads(raw.decode("utf-8"))
                if name.endswith(".card.json"):
                    entry["content"] = content
                else:
                    entry["content_sha256"] = canonical_sha256(content)
            assets[name] = entry
        if bad:
            raise RuntimeError(f"release {tag} is not self-consistent; not pinning:\n  " + "\n  ".join(bad))
    return {
        "tag": tag,
        "repo": repo,
        "captured": date.today().isoformat(),
        "model_version": manifest.get("model_version"),
        "generated": manifest.get("generated"),
        "assets": assets,
    }


def write_pin(pin: dict[str, Any], path: Path = PIN_PATH) -> None:
    """Write the pin as stable, LF-terminated JSON."""
    path.write_text(json.dumps(pin, indent=2, ensure_ascii=False) + "\n", encoding="utf-8", newline="\n")


def load_pin(path: Path = PIN_PATH) -> dict[str, Any]:
    """Read the pinned release snapshot."""
    return json.loads(path.read_text(encoding="utf-8"))


@dataclass
class UploadPlan:
    """What a re-upload would do: ``refused`` non-empty means nothing may be uploaded."""

    files: list[Path]
    refused: list[str]
    manifest: dict[str, Any]


def plan_upload(manifest: dict[str, Any], bundle_dir: Path = BUNDLE_DIR) -> UploadPlan:
    """The bundled cards and gate records whose bytes are not the live MANIFEST's.

    A card is re-uploaded only beside the booster it describes: a bundled booster the release does
    not serve refuses the whole plan (that booster publishes through cfbfastR-cfb-data first).
    """
    assets = manifest["assets"]
    files, refused = [], []
    for stem in bundle_stems(bundle_dir):
        bst_sha = sha256_bytes((bundle_dir / f"{stem}.ubj").read_bytes())
        rel = (assets.get(f"{stem}.ubj") or {}).get("sha256")
        if rel != bst_sha:
            refused.append(
                f"{stem}.ubj: release serves {str(rel)[:12]}, bundle is {bst_sha[:12]}; publish the booster first "
                "(cfbfastR-cfb-data cfb_model_publish), then re-run"
            )
            continue
        for path in (bundle_dir / f"{stem}.card.json", bundle_dir / f"{stem}.gate.json"):
            if path.exists() and (assets.get(path.name) or {}).get("sha256") != sha256_bytes(path.read_bytes()):
                files.append(path)
    return UploadPlan(files, refused, manifest)


def publish(plan: UploadPlan, runner: Runner, *, tag: str = TAG, repo: str = REPO, note: str) -> dict[str, Any]:
    """Upload ``plan.files``, then the MANIFEST rewritten for them (last), then the timestamp sidecars.

    Returns:
        The MANIFEST as uploaded.

    Raises:
        RuntimeError: The plan was refused.
    """
    if plan.refused:
        raise RuntimeError("upload refused:\n  " + "\n  ".join(plan.refused))
    manifest = json.loads(json.dumps(plan.manifest))
    for path in plan.files:
        runner(["release", "upload", tag, str(path), "-R", repo, "--clobber"])
        data = path.read_bytes()
        manifest["assets"].setdefault(path.name, {}).update(sha256=sha256_bytes(data), bytes=len(data))
    manifest["generated"] = date.today().isoformat()
    manifest["notes"] = [note, *manifest.get("notes", [])]
    with tempfile.TemporaryDirectory() as tmp:
        mpath = Path(tmp) / "MANIFEST.json"
        mpath.write_text(json.dumps(manifest, indent=2, ensure_ascii=False) + "\n", encoding="utf-8", newline="\n")
        runner(["release", "upload", tag, str(mpath), "-R", repo, "--clobber"])
    from sportsdataverse.release import upload_release_sidecars

    upload_release_sidecars(tag, runner=runner, repo=repo)
    return manifest


def _git_head() -> str:
    import subprocess

    try:
        return subprocess.run(
            ["git", "rev-parse", "--short=10", "HEAD"], cwd=ROOT, capture_output=True, text=True, check=True
        ).stdout.strip()
    except (OSError, subprocess.CalledProcessError):
        return "unknown"


def main(argv: list[str] | None = None, runner: Runner = _default_runner) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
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

    with tempfile.TemporaryDirectory() as tmp:
        _download(runner, ["MANIFEST.json"], Path(tmp))
        manifest = json.loads((Path(tmp) / "MANIFEST.json").read_text(encoding="utf-8"))
    plan = plan_upload(manifest)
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
