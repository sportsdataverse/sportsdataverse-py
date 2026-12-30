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
import hashlib
import importlib.util
import inspect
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


@pytest.fixture(autouse=True)
def _never_write_the_real_pin(monkeypatch):
    """A test that reaches a re-pin (a guard regression included) must not rewrite the committed pin."""

    def refuse(pin, path=None):
        raise AssertionError("a test tried to write tools/cfb_release_cards.pin.json")

    monkeypatch.setattr(cards, "write_pin", refuse)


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
    assert _row(cards.compare(pin, bundle), "ep_model").problems == [
        "release card differs in in_sample",
        "card SHAPE differs from the release's (cfbfastR reads the release's): $.in_sample: bool -> number",
    ]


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


def test_upload_plans_a_bundled_table_the_release_has_in_another_version(tmp_path, pin):
    bundle = _bundle(tmp_path, "qbr_model")
    table = bundle / "punt_distribution.parquet"
    shutil.copyfile(cards.BUNDLE_DIR / table.name, table)
    (bundle / "not_on_the_release.parquet").write_bytes(b"x")
    manifest = _manifest(pin)
    manifest["assets"][table.name]["sha256"] = cards.sha256_bytes(table.read_bytes())
    assert cards.plan_upload(manifest, bundle_dir=bundle).files == []
    plan = cards.plan_upload(_stale(manifest, table.name), bundle_dir=bundle)
    assert plan.files == [table] and plan.refused == []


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


# ---- the card shape guard ------------------------------------------------------------------------
# 2026-12-15: the refit wp_ot_reach card (drive-model coef 3 x 8) went up over the 3 x 7 one and every
# card-downloading cfbfastR failed on overtime games. The pre-refit card is the real one from sdv-py
# history (tests/fixtures/cfb_release_cards/README.md); the bundle holds the refit card.

_PRE_REFIT = ROOT / "tests" / "fixtures" / "cfb_release_cards" / "wp_ot_reach.card.pre_refit.json"
_OT = "wp_ot_reach.card.json"
_COEF = "$.overtime.drive_model.coef: array[3x7] of number -> array[3x8] of number"
_REASON = "wp_ot_reach: cfbfastR 9.9.9 reads the 3x8 drive-model coef (cfbfastR#248)"


def _pre_refit() -> dict:
    return json.loads(_PRE_REFIT.read_text(encoding="utf-8"))


def _perturb(node):
    """``node`` with every number moved and every string edited: same shape, other values."""
    if isinstance(node, dict):
        return {k: _perturb(v) for k, v in node.items()}
    if isinstance(node, list):
        return [_perturb(v) for v in node]
    if isinstance(node, bool) or node is None:
        return node
    if isinstance(node, (int, float)):
        return node * 1.5 + 1
    return node + " (edited)"


def _release_serving(tmp_path: Path, card_bytes: bytes | None, *, listed: bool = True, served: bool = True):
    """A fake release in step with the whole bundle except the wp_ot_reach card it serves.

    ``card_bytes`` ``None`` leaves the card off the release (MANIFEST and assets); ``listed`` /
    ``served`` drop it from the MANIFEST or from the served assets alone. Downloads skip a pattern that
    matches no asset, as ``gh`` does. Uploads land on the fake release, so a publish can be re-verified
    and re-pinned. Returns ``(manifest, digests, files, runner, calls)``.
    """
    manifest, digests, files, runner, calls = _fake_release(tmp_path, tuple(cards.bundle_stems()))
    real = _manifest(cards.load_pin())["assets"]
    for stem in cards.bundle_stems():  # what the MANIFEST derives from each booster
        derived = {k: v for k, v in real[f"{stem}.ubj"].items() if k not in ("sha256", "bytes")}
        manifest["assets"][f"{stem}.ubj"].update(derived)
    if card_bytes is None:
        del manifest["assets"][_OT], digests[_OT], files[_OT]
    else:
        files[_OT] = card_bytes
        manifest["assets"][_OT] = {"sha256": cards.sha256_bytes(card_bytes), "bytes": len(card_bytes)}
        digests[_OT] = cards.sha256_bytes(card_bytes)
        if not listed:
            del manifest["assets"][_OT]
        if not served:
            del digests[_OT], files[_OT]

    def run(args):
        if args[:2] == ["release", "download"]:
            pats = [args[i + 1] for i, a in enumerate(args) if a == "-p"]
            hits = [n for n in pats if n in files or n == "MANIFEST.json"]
            if not hits:
                raise RuntimeError("no assets match the file pattern")
            return runner(
                [a for i, a in enumerate(args) if not (a == "-p" or (i and args[i - 1] == "-p"))]
                + [x for n in hits for x in ("-p", n)]
            )
        if args[:2] != ["release", "upload"]:
            return runner(args)
        calls.append(args)
        path = Path(args[3])
        data = path.read_bytes()
        if path.name == "MANIFEST.json":
            manifest.clear()
            manifest.update(json.loads(data))
        else:
            files[path.name] = data
        digests[path.name] = cards.sha256_bytes(data)
        return ""

    return manifest, digests, files, run, calls


def _uploads(calls) -> list[str]:
    return [Path(a[3]).name for a in calls if a[:2] == ["release", "upload"]]


DOC_ONLY = sorted(cards.DOC_ONLY_PATHS)
_DRIVE_MODEL_CHANGE = [
    _COEF,
    "$.overtime.drive_model.features: array[7] of string -> array[8] of string",
    "$.overtime.drive_model.spread_column: absent -> object{fit, fit_date, training_rows}",
]


def test_the_refit_card_is_a_shape_change_named_path_by_path():
    """Past the doc-only paths, the refit changed exactly the drive model: its 3 x 7 -> 3 x 8 coef, the
    coef's column names and the record of the new column's fit. Reshaped paths come first (then removed,
    then added), and a matrix that gained a column is one line, not one per row."""
    assert cards.shape_changes(_pre_refit(), _read_card(cards.BUNDLE_DIR, "wp_ot_reach")) == _DRIVE_MODEL_CHANGE


def test_the_refit_differs_only_on_doc_only_paths_and_the_drive_model(monkeypatch):
    """Without the skip list, every other path the refit changed lies under a doc-only path."""
    monkeypatch.setattr(cards, "DOC_ONLY_PATHS", frozenset())
    raw = cards.shape_changes(_pre_refit(), _read_card(cards.BUNDLE_DIR, "wp_ot_reach"))
    paths = [ln.split(": ", 1)[0] for ln in raw]
    doc = [p for p in paths if any(p == d or p.startswith((f"{d}.", f"{d}[")) for d in DOC_ONLY)]
    assert doc, raw  # the refit did touch doc-only paths (caveats, holdout_metrics, the logloss grid, ...)
    assert [ln for ln in raw if ln.split(": ", 1)[0] not in doc] == _DRIVE_MODEL_CHANGE


def _with_doc_only_from(card: dict, donor: dict) -> dict:
    """``card`` with every doc-only path replaced by ``donor``'s (dropped where ``donor`` has none)."""
    out = copy.deepcopy(card)
    for path in DOC_ONLY:
        keys = path.removeprefix("$.").split(".")
        src, dst = donor, out
        for k in keys[:-1]:
            src, dst = (src or {}).get(k), dst.setdefault(k, {})
        if isinstance(src, dict) and keys[-1] in src:
            dst[keys[-1]] = copy.deepcopy(src[keys[-1]])
        else:
            dst.pop(keys[-1], None)
    return out


def test_a_doc_only_difference_passes(tmp_path, capsys):
    """The release serves the refit card with the pre-refit card's doc-only fields: only those differ in
    shape, so the bundle's card may go up."""
    bundle = _read_card(cards.BUNDLE_DIR, "wp_ot_reach")
    served = _with_doc_only_from(bundle, _pre_refit())
    assert served != bundle and cards.shape_changes(served, bundle) == []
    *_, run, calls = _release_serving(tmp_path, json.dumps(served, indent=2).encode())
    assert cards.main(["upload"], runner=run) == 0
    out = capsys.readouterr().out
    assert f"would upload sportsdataverse/cfb/models/{_OT}" in out and "REFUSED" not in out


def test_the_coef_change_is_refused_even_when_every_doc_only_path_matches(tmp_path, capsys):
    served = _with_doc_only_from(_pre_refit(), _read_card(cards.BUNDLE_DIR, "wp_ot_reach"))
    assert cards.shape_changes(served, _read_card(cards.BUNDLE_DIR, "wp_ot_reach")) == _DRIVE_MODEL_CHANGE
    *_, run, calls = _release_serving(tmp_path, json.dumps(served, indent=2).encode())
    assert cards.main(["upload", "--publish"], runner=run) == 1
    assert _uploads(calls) == []
    assert _COEF in capsys.readouterr().out


def test_the_doc_only_list_is_short_and_current(monkeypatch):
    """Every skipped path is one a bundled card carries (no stale entries), and the list stays short."""
    assert len(cards.DOC_ONLY_PATHS) <= 8
    monkeypatch.setattr(cards, "DOC_ONLY_PATHS", frozenset())
    seen = set()
    for path in sorted(cards.BUNDLE_DIR.glob("*.card.json")):
        seen |= set(cards.card_shape(json.loads(path.read_text(encoding="utf-8"))))
    assert set(DOC_ONLY) <= seen, set(DOC_ONLY) - seen


#: cfbfastR-cfb-data tests/cfb_model_publish/test_card_shape.py pins the same value over its vendored card_shape.py.
SHARED_SHAPE_SHA256 = "5d35929358a249c6699b494a85330592c892e04785d5559da62bec4c768a448b"


def test_the_shape_code_matches_cfbfastr_cfb_datas_copy():
    """An edit to the shape code goes red here until this pin moves: make the same edit in the other repo."""
    funcs = (
        cards._kind,
        cards._dims,
        cards._child,
        cards.card_shape,
        cards._describe,
        cards._parent,
        cards.shape_changes,
        cards._capped,
        cards.format_shape_changes,
    )
    text = "\n".join(
        [
            cards._KEY.pattern,
            str(cards._SHAPE_LINES),
            *sorted(cards.DOC_ONLY_PATHS),
            *map(inspect.getsource, funcs),
        ]
    )
    assert hashlib.sha256(text.encode()).hexdigest() == SHARED_SHAPE_SHA256, (
        "tools/cfb_release_cards.py and cfbfastR-cfb-data card_shape.py must hold the same shape code"
    )


def test_values_alone_are_not_a_shape_change():
    old = _pre_refit()
    assert cards.shape_changes(old, _perturb(old)) == []
    assert cards.shape_changes(old, json.loads(json.dumps(old, indent=4))) == []


def test_shape_kinds():
    assert cards.shape_changes({"x": 1}, {"x": 1.5}) == []  # one JSON number type; R reads both as numeric
    assert cards.shape_changes({"x": 1}, {"x": True}) == ["$.x: number -> bool"]
    assert cards.shape_changes({"x": None}, {"x": 0}) == ["$.x: null -> number"]
    assert cards.shape_changes({"x": "a"}, {"x": ["a"]}) == ["$.x: string -> array[1] of string"]
    assert cards.shape_changes({"m": [[1, 2], [3, 4]]}, {"m": [[1, 2, 3], [4, 5, 6]]}) == [
        "$.m: array[2x2] of number -> array[2x3] of number"
    ]
    assert cards.shape_changes({"m": [[1], [2, 3]]}, {"m": [[1], [2]]}) == [
        "$.m: array[2] of array[1]/array[2] -> array[2x1] of number"
    ]
    # dimensions must hold across every slab, not just the first
    assert cards._kind([[[1, 2], [3, 4]], [[5], [6]]]) == "array[2x2]"
    assert cards._kind([[[1, 2], [3, 4]], [[5, 6], [7, 8]]]) == "array[2x2x2]"
    assert cards._kind([[], []]) == "array[2x0]" and cards._kind([]) == "array[0]"
    # a key that is not an identifier is quoted, so "a.b" and a nested a -> b never collide
    assert cards.shape_changes({"a.b": 1}, {"a": {"b": 1}}) == [
        '$["a.b"]: number -> absent',
        "$.a: absent -> object{b}",
    ]


def test_upload_refuses_the_refit_card_over_the_pre_refit_one(tmp_path, capsys):
    """The 2026-12-15 incident, as a dry run and with --publish: refused, exit 1, nothing uploaded."""
    for argv in (["upload"], ["upload", "--publish"]):
        *_, run, calls = _release_serving(tmp_path, _PRE_REFIT.read_bytes())
        assert cards.main(argv, runner=run) == 1, argv
        assert _uploads(calls) == []
        out = capsys.readouterr().out
        assert f"REFUSED {_OT}: card shape changed vs the release" in out
        assert _COEF in out
        assert "ship a cfbfastR that reads the new shape first" in out


def test_upload_allows_a_value_only_change(tmp_path, capsys):
    """The release serves the bundle's card with other values: same shape, so the card may go up."""
    other = json.dumps(_perturb(_read_card(cards.BUNDLE_DIR, "wp_ot_reach")), indent=2).encode()
    *_, run, calls = _release_serving(tmp_path, other)
    assert cards.main(["upload"], runner=run) == 0
    out = capsys.readouterr().out
    assert f"would upload sportsdataverse/cfb/models/{_OT}" in out and "REFUSED" not in out
    assert _uploads(calls) == []


def test_a_new_card_has_no_shape_to_keep(tmp_path, capsys, monkeypatch):
    *_, run, _ = _release_serving(tmp_path, None)
    monkeypatch.setattr(cards, "_pin_cards", lambda pin: {})  # on neither the release nor the pin
    assert cards.main(["upload"], runner=run) == 0
    out = capsys.readouterr().out
    assert f"new card {_OT}" in out and f"would upload sportsdataverse/cfb/models/{_OT}" in out


@pytest.mark.parametrize("override", [None, _REASON])
def test_an_unreadable_release_card_fails_closed(tmp_path, capsys, override):
    *_, run, calls = _release_serving(tmp_path, _PRE_REFIT.read_bytes())

    def broken(args):
        if args[:2] == ["release", "download"] and _OT in args:
            raise RuntimeError("HTTP 502")
        return run(args)

    argv = ["upload", "--publish"] + (["--allow-card-shape-change", override] if override else [])
    assert cards.main(argv, runner=broken) == 1
    assert _uploads(calls) == []
    assert f"REFUSED {_OT}: could not read the card the release serves" in capsys.readouterr().out


def test_a_card_r_cannot_parse_is_refused(tmp_path):
    """Python reads NaN; jsonlite fails on the whole card, even when the key is a skipped one."""
    card = _read_card(cards.BUNDLE_DIR, "wp_ot_reach")
    card["holdout_metrics"] = {"logloss": float("nan")}
    path = tmp_path / _OT
    path.write_text(json.dumps(card), encoding="utf-8")
    for pinned in ({_OT: card}, None):  # a known card, then a new one
        check = cards.card_shape_problems([path], set(), set(), lambda args: "", pinned)
        assert check.unreadable == [
            f"{_OT}: the card to upload is not valid JSON: NaN is not JSON (cfbfastR cannot parse the card)"
        ]
        assert not (check.new or check.changed)


@pytest.mark.parametrize("reason", ["", "   ", "wp_ot_reach: cfbfastR#248 reads it", "wp_ot_reach: sdv-py 1.0.0"])
def test_the_override_must_name_a_cfbfastr_version(tmp_path, capsys, reason):
    *_, run, calls = _release_serving(tmp_path, _PRE_REFIT.read_bytes())
    assert cards.main(["upload", "--publish", "--allow-card-shape-change", reason], runner=run) == 1
    assert _uploads(calls) == []
    assert "needs a reason naming the released cfbfastR version" in capsys.readouterr().out


@pytest.mark.parametrize("reason", ["cfbfastR 9.9.9 reads the 3x8 coef", "wp_ot_reach_v2: cfbfastR 9.9.9"])
def test_the_override_must_name_every_changed_card(tmp_path, capsys, reason):
    """One reason must not wave through a second, unintended shape change in another card."""
    *_, run, calls = _release_serving(tmp_path, _PRE_REFIT.read_bytes())
    assert cards.main(["upload", "--publish", "--allow-card-shape-change", reason], runner=run) == 1
    assert _uploads(calls) == []
    assert f"(not named: {_OT})" in capsys.readouterr().out


def test_a_half_finished_publish_still_refuses(tmp_path, capsys, monkeypatch, pin):
    """The new card already served (a publish died before its MANIFEST upload), the pin still old."""
    manifest, *_, run, calls = _release_serving(tmp_path, (cards.BUNDLE_DIR / _OT).read_bytes())
    manifest["assets"][_OT]["sha256"] = "0" * 64  # the MANIFEST still records the old card
    old = copy.deepcopy(pin)
    old["assets"][_OT]["content"] = _pre_refit()
    monkeypatch.setattr(cards, "load_pin", lambda path=None: old)
    assert cards.main(["upload"], runner=run) == 1
    out = capsys.readouterr().out
    assert f"REFUSED {_OT}: card shape changed vs the pinned release card" in out and _COEF in out


def test_the_override_publishes_with_a_loud_warning_and_records_the_reason(tmp_path, capsys, monkeypatch):
    manifest, *_, run, calls = _release_serving(tmp_path, _PRE_REFIT.read_bytes())
    monkeypatch.setattr(cards, "_bundle_dirty", lambda bundle_dir=None: "")
    pinned: list = []
    monkeypatch.setattr(cards, "write_pin", lambda pin, path=None: pinned.append(pin))  # never the real pin
    reason = _REASON
    assert cards.main(["upload", "--publish", "--allow-card-shape-change", reason], runner=run) == 0
    err = capsys.readouterr().err
    assert "WARNING: PUBLISHING a card SHAPE CHANGE" in err
    assert "Ship a cfbfastR release that reads the new shape FIRST (the reason names cfbfastR 9.9.9)" in err
    assert reason in err
    assert _COEF in err
    assert _uploads(calls)[:2] == [_OT, "MANIFEST.json"]
    assert f"Card shape changed ({_OT}), allowed: {reason}" in manifest["notes"][0]
    assert pinned and pinned[0]["assets"][_OT]["content"] == _read_card(cards.BUNDLE_DIR, "wp_ot_reach")


def test_check_flags_a_card_whose_shape_differs_from_the_release(pin):
    pin = copy.deepcopy(pin)
    pin["assets"][_OT]["content"] = _pre_refit()
    problems = _row(cards.compare(pin), "wp_ot_reach").problems
    shape = [p for p in problems if p.startswith("card SHAPE differs")]
    assert len(shape) == 1 and _COEF in shape[0], problems


def test_check_does_not_flag_a_value_only_difference(pin):
    pin = copy.deepcopy(pin)
    pin["assets"][_OT]["content"] = _perturb(pin["assets"][_OT]["content"])
    problems = _row(cards.compare(pin), "wp_ot_reach").problems
    assert problems and not any("SHAPE" in p for p in problems), problems


def test_snapshot_reports_a_card_whose_shape_moved_on_the_release(pin):
    old = copy.deepcopy(pin)
    old["assets"][_OT]["content"] = _pre_refit()
    moved = cards.pin_shape_changes(old, pin)
    assert len(moved) == 1 and moved[0].startswith(f"{_OT}: card shape changed vs the last pin"), moved
    assert _COEF in moved[0]
    assert cards.pin_shape_changes(pin, pin) == []
    dropped = copy.deepcopy(pin)
    del dropped["assets"][_OT]
    assert cards.pin_shape_changes(pin, dropped) == [
        f"{_OT}: card removed from the release (cfbfastR reading it breaks)"
    ]


def test_a_served_card_the_manifest_omits_is_still_compared(tmp_path, capsys):
    *_, run, calls = _release_serving(tmp_path, _PRE_REFIT.read_bytes(), listed=False)
    assert cards.main(["upload"], runner=run) == 1
    assert f"REFUSED {_OT}: card shape changed vs the release" in capsys.readouterr().out


def test_a_listed_card_github_no_longer_serves_is_compared_with_the_pin(tmp_path, capsys, monkeypatch, pin):
    """A --clobber upload that died after deleting the old asset: the pin holds the last served card."""
    *_, run, calls = _release_serving(tmp_path, _PRE_REFIT.read_bytes(), served=False)
    old = copy.deepcopy(pin)
    old["assets"][_OT]["content"] = _pre_refit()
    monkeypatch.setattr(cards, "load_pin", lambda path=None: old)
    assert cards.main(["upload"], runner=run) == 1
    assert f"REFUSED {_OT}: card shape changed vs the pinned release card" in capsys.readouterr().out
    monkeypatch.setattr(cards, "_pin_cards", lambda pin: {})  # and with no pinned copy it fails closed
    assert cards.main(["upload"], runner=run) == 1
    assert f"REFUSED {_OT}: the MANIFEST lists it but the release does not serve it" in capsys.readouterr().out


def test_an_asset_gh_skips_fails_closed_for_that_card(tmp_path, capsys):
    """The digest says served, but the download brings nothing (gh skips a pattern that matches nothing)."""
    manifest, _, files, run, calls = _release_serving(tmp_path, _PRE_REFIT.read_bytes())
    manifest["assets"]["qbr_model.card.json"]["sha256"] = "0" * 64  # a second planned card, served intact
    del files[_OT]
    assert cards.main(["upload", "--allow-card-shape-change", _REASON], runner=run) == 1
    out = capsys.readouterr().out
    assert f"REFUSED {_OT}: could not read the card the release serves to compare its shape (FileNotFoundError" in out
    assert "REFUSED qbr_model.card.json" not in out  # the card that did arrive is judged on its own


@pytest.mark.parametrize(
    ("reason", "ok"),
    [
        ("wp_ot_reach: cfbfastR 9.9.9", True),
        ("wp_ot_reach: cfbfastR v9.9.9", True),
        ("wp_ot_reach: cfbfastR version 9.9.9", True),
        ("wp_ot_reach: CFBFASTR 9.9.9.1", True),
        ("wp_ot_reach: sdv-py 9.9.9", False),
        ("wp_ot_reach: cfbfastR X.Y.Z", False),
    ],
)
def test_the_cfbfastr_version_pattern(reason, ok):
    assert bool(cards._CFBFASTR_VERSION.search(reason)) is ok
