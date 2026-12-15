"""The ``cfb_model_artifacts`` release cards match the CFB bundle sdv-py ships.

``tools/cfb_release_cards.py check`` compares every bundled booster, card and gate record with
``tools/cfb_release_cards.pin.json``, a snapshot of the release's MANIFEST and cards. This guard runs
it offline on every PR, so a bundle change whose card or booster the release does not carry fails
until the cards are re-uploaded (``upload --publish``, owner only) and the pin is refreshed
(``snapshot``); the nightly live-tests workflow runs ``check --live`` as its own step, so a release
that moves away from the pin fails there. The other tests start from copies of the real
bundle files and the real pin and break one thing each, so the check is seen to fail on every rule
it claims.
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


def _read_card(bundle: Path, stem: str) -> dict:
    return json.loads((bundle / f"{stem}.card.json").read_text(encoding="utf-8"))


def _write_card(bundle: Path, stem: str, card: dict) -> None:
    (bundle / f"{stem}.card.json").write_text(json.dumps(card, indent=2) + "\n", encoding="utf-8", newline="\n")


def _edit_card(bundle: Path, stem: str, **changes) -> None:
    card = _read_card(bundle, stem)
    card.update(changes)
    _write_card(bundle, stem, card)


def _row(rows, stem):
    return next(r for r in rows if r.model == stem)


# ---- the guard -----------------------------------------------------------------------------------


def test_release_cards_match_the_bundle(pin):
    rows = cards.compare(pin)
    assert rows, "no bundled CFB booster was found"
    assert all(r.ok for r in rows), f"{cards.render(rows, pin)}\n\nThe release disagrees with the bundle: {_FIX}"


def test_the_pin_covers_every_bundled_booster(pin):
    stems = cards.bundle_stems()
    assert len(stems) >= 11, stems
    for stem in stems:
        assert f"{stem}.ubj" in pin["assets"] and "content" in pin["assets"][f"{stem}.card.json"], stem
    assert pin["tag"] == cards.TAG and pin["repo"] == cards.REPO


# ---- each rule fails when it should --------------------------------------------------------------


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
    assert _row(cards.compare(pin, bundle), "two_pt_model").problems == ["booster not on the release"]


def test_a_booster_without_a_card_fails(tmp_path, pin):
    bundle = _bundle(tmp_path, "two_pt_model")
    (bundle / "two_pt_model.card.json").unlink()
    assert _row(cards.compare(pin, bundle), "two_pt_model").problems == ["bundled booster ships no card"]


def test_a_card_field_that_differs_fails_and_is_named(tmp_path, pin):
    bundle = _bundle(tmp_path, "qbr_model")
    _edit_card(bundle, "qbr_model", n_training_rows=_read_card(bundle, "qbr_model")["n_training_rows"] + 1)
    assert _row(cards.compare(pin, bundle), "qbr_model").problems == ["release card differs in n_training_rows"]


def test_a_bool_turned_int_is_a_content_change(tmp_path, pin):
    """``True == 1`` in Python; the comparison is on canonical JSON, where they differ."""
    bundle = _bundle(tmp_path, "ep_model")
    assert _read_card(bundle, "ep_model")["in_sample"] is True
    _edit_card(bundle, "ep_model", in_sample=1)
    assert _row(cards.compare(pin, bundle), "ep_model").problems == ["release card differs in in_sample"]


def test_reordered_features_fail_against_the_manifest(tmp_path, pin):
    """Feature order is load-bearing: the MANIFEST's order was read from the booster itself."""
    bundle = _bundle(tmp_path, "two_pt_model")
    _edit_card(bundle, "two_pt_model", features=list(reversed(_read_card(bundle, "two_pt_model")["features"])))
    problems = _row(cards.compare(pin, bundle), "two_pt_model").problems
    assert any(p.startswith("card features") for p in problems), problems


def test_a_wrong_n_features_fails(tmp_path, pin):
    bundle = _bundle(tmp_path, "two_pt_model")
    _edit_card(bundle, "two_pt_model", n_features=_read_card(bundle, "two_pt_model")["n_features"] + 1)
    problems = _row(cards.compare(pin, bundle), "two_pt_model").problems
    assert any(p.startswith("card n_features") for p in problems), problems


@pytest.mark.parametrize("key", cards._REQUIRED)
def test_a_card_without_a_required_key_fails(tmp_path, pin, key):
    """A card that drops ``features`` must not silently stop being checked against the MANIFEST."""
    bundle = _bundle(tmp_path, "two_pt_model")
    card = _read_card(bundle, "two_pt_model")
    del card[key]
    _write_card(bundle, "two_pt_model", card)
    problems = _row(cards.compare(pin, bundle), "two_pt_model").problems
    assert f"card lacks {key}" in problems, problems


def test_a_wrong_objective_or_class_count_fails(tmp_path, pin):
    bundle = _bundle(tmp_path, "two_pt_model")
    _edit_card(bundle, "two_pt_model", objective="multi:softprob", num_class=3)
    problems = _row(cards.compare(pin, bundle), "two_pt_model").problems
    assert any(p.startswith("card objective") for p in problems), problems
    assert any(p.startswith("card num_class") for p in problems), problems


def test_a_multiclass_card_losing_its_class_count_fails(tmp_path, pin):
    bundle = _bundle(tmp_path, "ep_model")
    card = _read_card(bundle, "ep_model")
    assert card["hyperparameters"].pop("num_class") == 7
    _write_card(bundle, "ep_model", card)
    problems = _row(cards.compare(pin, bundle), "ep_model").problems
    assert "card num_class 0 != release MANIFEST 7" in problems, problems


@pytest.mark.parametrize("key", cards._SHA_KEYS)
def test_a_card_stating_another_boosters_sha_fails(tmp_path, pin, key):
    """wp_ot_reach's card states its booster's sha256; it must be the bundled one."""
    bundle = _bundle(tmp_path, "wp_ot_reach")
    _edit_card(bundle, "wp_ot_reach", **{key: "0" * 64})
    problems = _row(cards.compare(pin, bundle), "wp_ot_reach").problems
    assert any(p.startswith(f"card {key} ") and "is not the bundled booster" in p for p in problems), problems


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


def test_a_gate_record_missing_from_the_release_fails(tmp_path, pin):
    bundle = _bundle(tmp_path, "qbr_model")
    pin = copy.deepcopy(pin)
    del pin["assets"]["qbr_model.gate.json"]
    assert _row(cards.compare(pin, bundle), "qbr_model").problems == ["gate record not on the release"]


def test_a_release_gate_record_the_bundle_lacks_fails(tmp_path, pin):
    bundle = _bundle(tmp_path, "qbr_model")
    (bundle / "qbr_model.gate.json").unlink()
    problems = _row(cards.compare(pin, bundle), "qbr_model").problems
    assert problems == ["release carries a gate record the bundle lacks"]


def test_a_bundled_parquet_the_release_also_carries_must_match(tmp_path, pin):
    bundle = _bundle(tmp_path, "qbr_model")
    shutil.copyfile(cards.BUNDLE_DIR / "punt_distribution.parquet", bundle / "punt_distribution.parquet")
    assert _row(cards.compare(pin, bundle), "punt_distribution.parquet").ok
    with (bundle / "punt_distribution.parquet").open("ab") as fh:
        fh.write(b"\0")
    problems = _row(cards.compare(pin, bundle), "punt_distribution.parquet").problems
    assert len(problems) == 1 and problems[0].startswith("release punt_distribution.parquet is"), problems


def test_a_gate_record_in_another_layout_passes(tmp_path, pin):
    bundle = _bundle(tmp_path, "qbr_model")
    path = bundle / "qbr_model.gate.json"
    path.write_bytes(json.dumps(json.loads(path.read_text(encoding="utf-8")), indent=1).replace("\n", "\r\n").encode())
    row = _row(cards.compare(pin, bundle), "qbr_model")
    assert row.ok and row.gate == "equal (bytes differ: layout only)"


def test_layout_only_differences_pass(tmp_path, pin):
    """CRLF and indent are not content."""
    bundle = _bundle(tmp_path, "fg_model")
    path = bundle / "fg_model.card.json"
    path.write_bytes(json.dumps(_read_card(bundle, "fg_model"), indent=1).replace("\n", "\r\n").encode("utf-8"))
    row = _row(cards.compare(pin, bundle), "fg_model")
    assert row.ok and row.card == "equal (bytes differ: layout only)"


# ---- reading the release (offline, through a fake gh) --------------------------------------------


def _manifest(pin: dict) -> dict:
    """The live MANIFEST the pin was taken from: its entries without the card content the pin adds."""
    strip = ("content", "content_sha256")
    return {"assets": {n: {k: v for k, v in e.items() if k not in strip} for n, e in pin["assets"].items()}}


def _fake_release(tmp_path: Path, stems: tuple[str, ...]):
    """A release holding exactly ``stems``' real bundle files, and a gh runner that serves it."""
    files = {}
    for stem in stems:
        for suffix in (".ubj", ".card.json", ".gate.json"):
            p = cards.BUNDLE_DIR / f"{stem}{suffix}"
            if p.exists():
                files[p.name] = p.read_bytes()
    manifest = {
        "model_version": "test",
        "assets": {n: {"sha256": cards.sha256_bytes(b), "bytes": len(b)} for n, b in files.items()},
    }
    digests = {n: e["sha256"] for n, e in manifest["assets"].items()}
    calls: list[list[str]] = []

    def runner(args):
        calls.append(args)
        if args[:2] == ["release", "view"]:
            return json.dumps({"assets": [{"name": n, "digest": f"sha256:{d}"} for n, d in digests.items()]})
        if args[:2] == ["release", "download"]:
            dest = Path(args[args.index("-D") + 1])
            for name in [args[i + 1] for i, a in enumerate(args) if a == "-p"]:
                data = json.dumps(manifest).encode() if name == "MANIFEST.json" else files[name]
                (dest / name).write_bytes(data)
        return ""

    return manifest, digests, files, runner, calls


def test_build_pin_reads_cards_and_gates_from_the_release(tmp_path):
    manifest, _, _, runner, _ = _fake_release(tmp_path, ("qbr_model",))
    pin = cards.build_pin(runner)
    assert pin["assets"]["qbr_model.card.json"]["content"] == _read_card(cards.BUNDLE_DIR, "qbr_model")
    assert "content_sha256" in pin["assets"]["qbr_model.gate.json"]
    assert pin["model_version"] == "test"


@pytest.mark.parametrize("break_it", ["digest", "absent", "no_digest", "bytes"])
def test_build_pin_refuses_an_inconsistent_release(tmp_path, break_it):
    manifest, digests, files, runner, _ = _fake_release(tmp_path, tuple(cards.bundle_stems()))
    if break_it == "digest":
        digests["qbr_model.ubj"] = "0" * 64
    elif break_it == "absent":
        del digests["qbr_model.ubj"]
    elif break_it == "no_digest":
        digests["qbr_model.ubj"] = ""
    else:
        files["qbr_model.card.json"] += b" "
    with pytest.raises(RuntimeError, match="not self-consistent"):
        cards.build_pin(runner)


def test_build_pin_only_warns_about_an_asset_sdv_py_does_not_bundle(tmp_path, capsys):
    manifest, digests, _, runner, _ = _fake_release(tmp_path, ("qbr_model",))
    manifest["assets"]["pgwp_model.ubj"] = {"sha256": "a" * 64, "bytes": 1}
    digests["pgwp_model.ubj"] = "b" * 64
    pin = cards.build_pin(runner)
    assert "pgwp_model.ubj" in pin["assets"]
    assert "warning: cfb_model_artifacts pgwp_model.ubj" in capsys.readouterr().err


# ---- the re-upload ------------------------------------------------------------------------------


def _stale(manifest: dict, *names: str) -> dict:
    """``manifest`` with ``names`` recorded at another sha256, as a release behind the bundle is."""
    out = copy.deepcopy(manifest)
    for n in names:
        out["assets"][n]["sha256"] = "0" * 64
    return out


def test_upload_plans_only_the_records_whose_bytes_differ(tmp_path):
    manifest = _fake_release(tmp_path, tuple(cards.bundle_stems()))[0]  # a release in step with the bundle
    plan = cards.plan_upload(_stale(manifest, "qbr_model.card.json", "fd_model.gate.json"))
    assert plan.refused == []
    assert sorted(p.name for p in plan.files) == ["fd_model.gate.json", "qbr_model.card.json"]


def test_the_real_release_serves_every_bundled_booster(pin):
    """Whatever the pin lists to re-upload, no bundled booster would refuse it."""
    assert cards.plan_upload(_manifest(pin)).refused == []


def test_upload_is_refused_for_a_booster_the_release_does_not_serve(tmp_path, pin):
    bundle = _bundle(tmp_path, "qbr_model", "two_pt_model")
    _edit_card(bundle, "qbr_model", note="edited")
    with (bundle / "qbr_model.ubj").open("ab") as fh:
        fh.write(b"\0")
    plan = cards.plan_upload(_manifest(pin), bundle_dir=bundle)
    assert len(plan.refused) == 1 and plan.refused[0].startswith("qbr_model.ubj")
    with pytest.raises(RuntimeError, match="upload refused"):
        cards.publish(plan, lambda args: "", note="x")


def test_upload_is_refused_when_the_served_asset_is_not_the_manifests(tmp_path, pin):
    """A MANIFEST that names the bundled booster is not enough: the asset GitHub serves must be it too."""
    manifest = _stale(_manifest(pin), "qbr_model.card.json")
    digests = {n: e["sha256"] for n, e in manifest["assets"].items()}
    digests["qbr_model.ubj"] = "1" * 64
    plan = cards.plan_upload(manifest, digests)
    assert [r.split(":")[0] for r in plan.refused] == ["qbr_model.ubj"]


def test_publish_uploads_cards_then_the_manifest_then_the_sidecars(tmp_path):
    manifest, _, _, runner, calls = _fake_release(tmp_path, ("qbr_model",))
    stale = _stale(manifest, "qbr_model.card.json", "qbr_model.gate.json")
    manifest.clear()
    manifest.update(stale)  # the fake release now serves the stale MANIFEST the plan is made from
    plan = cards.plan_upload(manifest, bundle_dir=_bundle(tmp_path, "qbr_model"))
    uploaded: dict = {}

    def spy(args):
        if args[:2] == ["release", "upload"] and Path(args[3]).name == "MANIFEST.json":
            uploaded["MANIFEST.json"] = json.loads(Path(args[3]).read_text(encoding="utf-8"))
        return runner(args)

    out = cards.publish(plan, spy, note="2026-12-15: test")
    names = [Path(a[3]).name for a in calls if a[:2] == ["release", "upload"]]
    assert names[:3] == ["qbr_model.card.json", "qbr_model.gate.json", "MANIFEST.json"]
    assert set(names[3:]) >= {"timestamp.json", "timestamp.txt"}
    assert all("--clobber" in a for a in calls if a[:2] == ["release", "upload"])
    card = cards.BUNDLE_DIR / "qbr_model.card.json"
    assert uploaded["MANIFEST.json"]["assets"]["qbr_model.card.json"]["sha256"] == cards.sha256_bytes(card.read_bytes())
    assert out["notes"][0] == "2026-12-15: test"


def test_publish_refuses_to_overwrite_a_manifest_that_changed(tmp_path):
    manifest, _, _, runner, calls = _fake_release(tmp_path, ("qbr_model",))
    plan = cards.plan_upload(_stale(manifest, "qbr_model.card.json"), bundle_dir=_bundle(tmp_path, "qbr_model"))
    assert [p.name for p in plan.files] == [
        "qbr_model.card.json"
    ]  # planned against a MANIFEST the release no longer has
    with pytest.raises(RuntimeError, match="re-run|re-plan|changed"):
        cards.publish(plan, runner, note="x")
    assert not [a for a in calls if a[:2] == ["release", "upload"]]


def test_a_failed_upload_says_what_landed_and_how_to_recover(tmp_path):
    manifest, _, _, runner, _ = _fake_release(tmp_path, ("qbr_model",))
    stale = _stale(manifest, "qbr_model.card.json", "qbr_model.gate.json")
    manifest.clear()
    manifest.update(stale)
    plan = cards.plan_upload(manifest, bundle_dir=_bundle(tmp_path, "qbr_model"))

    def flaky(args):
        if args[:2] == ["release", "upload"] and Path(args[3]).name == "qbr_model.gate.json":
            raise RuntimeError("HTTP 502")
        return runner(args)

    with pytest.raises(RuntimeError, match=r"(?s)after uploading \['qbr_model.card.json'\].*re-run `upload --publish`"):
        cards.publish(plan, flaky, note="x")


def test_a_failed_manifest_upload_names_the_file_to_restore(tmp_path):
    manifest, _, _, runner, _ = _fake_release(tmp_path, ("qbr_model",))
    stale = _stale(manifest, "qbr_model.card.json")
    manifest.clear()
    manifest.update(stale)
    plan = cards.plan_upload(manifest, bundle_dir=_bundle(tmp_path, "qbr_model"))

    def flaky(args):
        if args[:2] == ["release", "upload"] and Path(args[3]).name == "MANIFEST.json":
            raise RuntimeError("HTTP 502")
        return runner(args)

    with pytest.raises(RuntimeError, match="restore it with") as err:
        cards.publish(plan, flaky, note="x")
    kept = Path(str(err.value).split("gh release upload cfb_model_artifacts ")[1].split(" -R ")[0])
    assert json.loads(kept.read_text(encoding="utf-8"))["notes"][0] == "x"
    shutil.rmtree(kept.parent)


def test_publish_is_refused_from_a_dirty_bundle(tmp_path, monkeypatch, capsys):
    manifest, _, _, runner, calls = _fake_release(tmp_path, tuple(cards.bundle_stems()))
    stale = _stale(manifest, "qbr_model.card.json")
    manifest.clear()
    manifest.update(stale)
    monkeypatch.setattr(
        cards, "_bundle_dirty", lambda bundle_dir=None: " M sportsdataverse/cfb/models/qbr_model.card.json"
    )
    assert cards.main(["upload", "--publish"], runner=runner) == 1
    assert not [a for a in calls if a[:2] == ["release", "upload"]]
    assert "uncommitted changes" in capsys.readouterr().out


def test_upload_dry_run_uploads_nothing(tmp_path, capsys):
    manifest, _, _, runner, calls = _fake_release(tmp_path, tuple(cards.bundle_stems()))
    stale = _stale(manifest, "qbr_model.card.json")
    manifest.clear()
    manifest.update(stale)
    assert cards.main(["upload"], runner=runner) == 0
    assert not [a for a in calls if a[:2] == ["release", "upload"]]
    out = capsys.readouterr().out
    assert "would upload sportsdataverse/cfb/models/qbr_model.card.json" in out
    assert "dry run: nothing uploaded" in out
