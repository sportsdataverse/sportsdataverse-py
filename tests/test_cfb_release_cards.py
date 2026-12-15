"""The ``cfb_model_artifacts`` release cards match the CFB bundle sdv-py ships.

``tools/cfb_release_cards.py check`` compares every bundled booster, card and gate record with
``tools/cfb_release_cards.pin.json``, a snapshot of the release's MANIFEST and cards. This guard runs
it offline on every PR, so a bundle change whose card or booster the release does not carry fails
until the cards are re-uploaded (``upload --publish``, owner only) and the pin is refreshed
(``snapshot``). The other tests start from copies of the real bundle files and the real pin and break
one thing each, so the check is seen to fail on every rule it claims.
"""

from __future__ import annotations

import copy
import importlib.util
import json
import shutil
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]

_spec = importlib.util.spec_from_file_location("cfb_release_cards", ROOT / "tools" / "cfb_release_cards.py")
cards = importlib.util.module_from_spec(_spec)
sys.modules[_spec.name] = cards  # dataclasses resolve annotations through sys.modules
_spec.loader.exec_module(cards)

pytestmark = pytest.mark.guard

_FIX = (
    "run `uv run python tools/cfb_release_cards.py upload` (dry run), have the owner re-run it with --publish, "
    "then `uv run python tools/cfb_release_cards.py snapshot` and commit the pin "
    "(docs/docs/architecture/model-lineage.md, 'Publishing a CFB model')"
)


@pytest.fixture(scope="module")
def pin() -> dict:
    return cards.load_pin()


def _bundle(tmp_path: Path, *stems: str) -> Path:
    """Copy the real bundle files of ``stems`` (booster, card, gate record) into a temp model dir."""
    out = tmp_path / "models"
    out.mkdir()
    for stem in stems:
        for suffix in (".ubj", ".card.json", ".gate.json"):
            src = cards.BUNDLE_DIR / f"{stem}{suffix}"
            if src.exists():
                shutil.copyfile(src, out / src.name)
    return out


def _edit_card(bundle: Path, stem: str, **changes) -> None:
    path = bundle / f"{stem}.card.json"
    card = json.loads(path.read_text(encoding="utf-8"))
    card.update(changes)
    path.write_text(json.dumps(card, indent=2) + "\n", encoding="utf-8", newline="\n")


def _row(rows, stem):
    return next(r for r in rows if r.model == stem)


def test_release_cards_match_the_bundle(pin):
    rows = cards.compare(pin)
    assert rows, "no bundled CFB model with a card was found"
    assert all(r.ok for r in rows), f"{cards.render(rows, pin)}\n\nThe release disagrees with the bundle: {_FIX}"


def test_the_pin_covers_every_bundled_model(pin):
    stems = cards.bundle_stems()
    assert len(stems) == 11, stems
    for stem in stems:
        assert f"{stem}.ubj" in pin["assets"] and f"{stem}.card.json" in pin["assets"], stem
        assert "content" in pin["assets"][f"{stem}.card.json"], stem
    assert pin["tag"] == cards.TAG and pin["repo"] == cards.REPO


def test_another_booster_fails(tmp_path, pin):
    bundle = _bundle(tmp_path, "two_pt_model")
    with (bundle / "two_pt_model.ubj").open("ab") as fh:
        fh.write(b"\0")
    row = _row(cards.compare(pin, bundle), "two_pt_model")
    assert any("release booster is" in p for p in row.problems), row.problems


def test_a_booster_missing_from_the_release_fails(tmp_path, pin):
    bundle = _bundle(tmp_path, "two_pt_model")
    pin = copy.deepcopy(pin)
    del pin["assets"]["two_pt_model.ubj"]
    row = _row(cards.compare(pin, bundle), "two_pt_model")
    assert row.problems == ["booster not on the release"]


def test_a_card_field_that_differs_fails_and_is_named(tmp_path, pin):
    bundle = _bundle(tmp_path, "qbr_model")
    card = json.loads((bundle / "qbr_model.card.json").read_text(encoding="utf-8"))
    _edit_card(bundle, "qbr_model", n_training_rows=card["n_training_rows"] + 1)
    row = _row(cards.compare(pin, bundle), "qbr_model")
    assert row.problems == ["release card differs in n_training_rows"]


def test_reordered_features_fail_against_the_manifest(tmp_path, pin):
    """Feature order is load-bearing: the MANIFEST's order was read from the booster itself."""
    bundle = _bundle(tmp_path, "two_pt_model")
    card = json.loads((bundle / "two_pt_model.card.json").read_text(encoding="utf-8"))
    _edit_card(bundle, "two_pt_model", features=list(reversed(card["features"])))
    row = _row(cards.compare(pin, bundle), "two_pt_model")
    assert any(p.startswith("card features") for p in row.problems), row.problems


def test_a_wrong_objective_or_class_count_fails(tmp_path, pin):
    bundle = _bundle(tmp_path, "two_pt_model")
    _edit_card(bundle, "two_pt_model", objective="multi:softprob", num_class=3)
    problems = _row(cards.compare(pin, bundle), "two_pt_model").problems
    assert any(p.startswith("card objective") for p in problems), problems
    assert any(p.startswith("card num_class") for p in problems), problems


def test_a_card_stating_another_boosters_sha_fails(tmp_path, pin):
    """wp_ot_reach's card states its booster's sha256; it must be the bundled one."""
    bundle = _bundle(tmp_path, "wp_ot_reach")
    _edit_card(bundle, "wp_ot_reach", sha256="0" * 64)
    problems = _row(cards.compare(pin, bundle), "wp_ot_reach").problems
    assert any("is not the bundled booster" in p for p in problems), problems


def test_a_card_missing_from_the_release_fails(tmp_path, pin):
    bundle = _bundle(tmp_path, "fg_model")
    pin = copy.deepcopy(pin)
    del pin["assets"]["fg_model.card.json"]
    assert _row(cards.compare(pin, bundle), "fg_model").problems == ["card not on the release"]


def test_a_gate_record_that_differs_fails(tmp_path, pin):
    bundle = _bundle(tmp_path, "qbr_model")
    path = bundle / "qbr_model.gate.json"
    gate = json.loads(path.read_text(encoding="utf-8"))
    gate["edited_by_test"] = True
    path.write_text(json.dumps(gate, indent=2) + "\n", encoding="utf-8")
    assert _row(cards.compare(pin, bundle), "qbr_model").problems == ["release gate record differs in content"]


def test_layout_only_differences_pass(tmp_path, pin):
    """CRLF and indent are not content: the release's two_pt card is CRLF today and must pass."""
    bundle = _bundle(tmp_path, "fg_model")
    path = bundle / "fg_model.card.json"
    card = json.loads(path.read_text(encoding="utf-8"))
    path.write_bytes(json.dumps(card, indent=1).replace("\n", "\r\n").encode("utf-8"))
    row = _row(cards.compare(pin, bundle), "fg_model")
    assert row.ok and row.card == "equal (bytes differ: layout only)"


def _manifest(pin: dict) -> dict:
    """The live MANIFEST the pin was taken from: its entries without the card content the pin adds."""
    strip = ("content", "content_sha256")
    return {"assets": {n: {k: v for k, v in e.items() if k not in strip} for n, e in pin["assets"].items()}}


def test_upload_plans_only_the_records_whose_bytes_differ(pin):
    """Real bundle vs the real release MANIFEST: only the two_pt card and gate record (CRLF on the release)."""
    plan = cards.plan_upload(_manifest(pin))
    assert plan.refused == []
    assert sorted(p.name for p in plan.files) == ["two_pt_model.card.json", "two_pt_model.gate.json"]


def test_upload_is_refused_for_a_booster_the_release_does_not_serve(tmp_path, pin):
    bundle = _bundle(tmp_path, "qbr_model", "two_pt_model")
    _edit_card(bundle, "qbr_model", note="edited")
    with (bundle / "qbr_model.ubj").open("ab") as fh:
        fh.write(b"\0")
    plan = cards.plan_upload(_manifest(pin), bundle)
    assert len(plan.refused) == 1 and plan.refused[0].startswith("qbr_model.ubj")
    with pytest.raises(RuntimeError, match="upload refused"):
        cards.publish(plan, lambda args: "", note="x")


def test_publish_uploads_cards_then_the_manifest_then_the_sidecars(tmp_path, pin):
    calls: list[list[str]] = []
    uploaded: dict[str, dict] = {}

    def runner(args):
        calls.append(args)
        if args[:2] == ["release", "upload"] and Path(args[3]).name == "MANIFEST.json":
            uploaded["MANIFEST.json"] = json.loads(Path(args[3]).read_text(encoding="utf-8"))
        return ""

    plan = cards.plan_upload(_manifest(pin))
    manifest = cards.publish(plan, runner, note="2026-12-15: test")
    names = [Path(a[3]).name for a in calls if a[:2] == ["release", "upload"]]
    assert names[:3] == ["two_pt_model.card.json", "two_pt_model.gate.json", "MANIFEST.json"]
    assert set(names[3:]) >= {"timestamp.json", "timestamp.txt"}
    assert all(
        "--clobber" in a for a in calls if a[:2] == ["release", "upload"] and Path(a[3]).name.startswith("two_pt")
    )
    card = cards.BUNDLE_DIR / "two_pt_model.card.json"
    assert uploaded["MANIFEST.json"]["assets"]["two_pt_model.card.json"]["sha256"] == cards.sha256_bytes(
        card.read_bytes()
    )
    assert manifest["notes"][0] == "2026-12-15: test"


def test_upload_dry_run_uploads_nothing(pin, capsys):
    calls: list[list[str]] = []

    def runner(args):
        calls.append(args)
        if args[:2] == ["release", "download"]:
            dest = Path(args[args.index("-D") + 1])
            (dest / "MANIFEST.json").write_text(json.dumps(_manifest(pin)), encoding="utf-8")
        return ""

    assert cards.main(["upload"], runner=runner) == 0
    assert not [a for a in calls if a[:2] == ["release", "upload"]]
    assert "dry run: nothing uploaded" in capsys.readouterr().out
