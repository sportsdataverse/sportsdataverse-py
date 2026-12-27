"""Full-resolution comparisons of two recorded versions of 2024 NFL plays."""

import hashlib
import json
from pathlib import Path

import polars as pl
import pytest

from tools.validation import nfl_rebuild
from tools.validation.nfl_rebuild import _stamp, compare, play_differences

FIXTURES = Path(__file__).parents[1] / "fixtures" / "nfl_producer_twins"
RELEASE = FIXTURES / "rebuild_2024_slice.parquet"
STAMP = "0.2.0+37cdc64c.16"
KEYS = ["game_id", "play_id"]


def test_every_changed_play_and_metric_from_the_two_captures() -> None:
    after = pl.read_parquet(RELEASE).sort(KEYS)
    before = (
        pl.read_parquet(FIXTURES / "nfl_model_pbp_2024.parquet", columns=after.columns)
        .join(after.select(KEYS), on=KEYS, how="semi")
        .sort(KEYS)
    )
    assert before.height == after.height == 6
    changes = play_differences(before, after)
    assert [(r["game_id"], r["play_id"], list(r["changes"])) for r in changes] == [
        ("2024_01_ARI_BUF", 61, ["epa"]),
        ("2024_01_HOU_IND", 3367, ["wp"]),
        ("2024_02_NO_DAL", 215, ["xpass"]),
        ("2024_17_DEN_CIN", 1373, ["cpoe"]),
    ]
    assert changes[1]["changes"]["wp"] == ["0.7233540415763855", "0.7233539819717407"]


def test_reordered_added_and_missing_plays_keep_their_keys() -> None:
    frame = pl.read_parquet(RELEASE)
    moved = play_differences(frame, frame.reverse())
    assert len(moved) == 6
    assert all(r["before"] + r["after"] == 5 and r["changes"] == {} for r in moved)
    only_left = play_differences(frame, frame.head(5))
    only_right = play_differences(frame.head(5), frame)
    assert only_left == [{"game_id": "2024_17_DEN_CIN", "play_id": 1373, "before": 5, "after": None}]
    assert only_right == [{"game_id": "2024_17_DEN_CIN", "play_id": 1373, "before": None, "after": 5}]


def test_ambiguous_keys_and_schema_drift_fail_before_comparison() -> None:
    frame = pl.read_parquet(RELEASE)
    with pytest.raises(ValueError, match="repeated"):
        play_differences(frame, frame.vstack(frame.head(1)))
    with pytest.raises(ValueError, match="Column order"):
        play_differences(frame, frame.drop("epa"))


def test_stamped_parquet_must_match_the_recorded_pin() -> None:
    report = compare(RELEASE, RELEASE, STAMP)
    assert report["row_counts"] == [6, 6]
    assert report["before_sha256"] == report["after_sha256"]
    assert report["plays"] == []
    with pytest.raises(ValueError, match="Candidate"):
        compare(RELEASE, RELEASE, "0.2.0+beda69f5.16")
    with pytest.raises(ValueError, match="stamped"):
        compare(FIXTURES / "nfl_model_pbp_2024.parquet", RELEASE, STAMP)


def test_local_git_build_record_reconstructs_stamp_and_pins_punt_exception() -> None:
    # Captured from a Git wheel at the reviewed base and local nfl-data and nfl-raw
    # checkouts. This is a reproducibility check, not evidence of a published run.
    pins = {
        "sdv_py": "3984a1be3f6ff9e7844c5d839ba878ee4c18b1e6",
        "version": "0.2.0",
        "schema_rev": 16,
        "producer": "918d100af98c1ddbc8a96add5073f4eaaf501d04",
        "raw": "0b7c99bd9cac864b6466b80a3a2400cf14f91a04",
        "punt_sha256": "1325157d400287936768171243565cbf4d00aa084511e5ad17f1c3248d75bb3c",
    }
    assert _stamp(pins) == "0.2.0+3984a1be.16"
    with pytest.raises(ValueError, match="full Git revision"):
        _stamp({**pins, "sdv_py": "3984a1be"})
    with pytest.raises(ValueError, match="606-play"):
        _stamp({key: value for key, value in pins.items() if key != "punt_sha256"})


@pytest.mark.parametrize(
    ("before", "after"),
    [
        (None, 1),
        (2, None),
        (None, 0.0),
        (0.0, None),
        (float("nan"), None),
        (-0.0, 0.0),
        (0.1, 0.10000000000000002),
        ([0] * 30, [0] * 15 + [1] + [0] * 14),
    ],
)
def test_no_changed_value_is_called_the_same(before, after) -> None:
    kind = type(after if before is None else before)
    dtype = {list: pl.List(pl.Int64), int: pl.Int64, float: pl.Float64}[kind]
    left, right = (
        pl.DataFrame({"game_id": ["g"], "play_id": [1], "x": pl.Series([v], dtype=dtype)}) for v in (before, after)
    )
    assert play_differences(left, left) == []
    (row,) = play_differences(left, right)
    assert row["changes"] == {"x": [repr(before), repr(after)]}


@pytest.mark.parametrize("change", ["order", "dtype"])
def test_reordered_or_retyped_columns_are_not_compared(change) -> None:
    plays = pl.read_parquet(RELEASE)
    other = plays.select(reversed(plays.columns)) if change == "order" else plays.cast({"epa": pl.Float32})
    with pytest.raises(ValueError, match="Column order, names or types differ"):
        play_differences(plays, other)


@pytest.mark.parametrize(
    ("metadata", "season", "message"),
    [
        ({"season": "2023"}, 2024, "same season"),
        ({"processing_version": ""}, 2024, "same season"),
        ({}, 2023, "inconsistent with the metadata"),
    ],
)
def test_predecessor_must_be_a_stamped_file_of_the_season(tmp_path, metadata, season, message) -> None:
    before = tmp_path / "before.parquet"
    plays = pl.read_parquet(RELEASE).with_columns(
        pl.lit(season).cast(pl.read_parquet_schema(RELEASE)["season"]).alias("season")
    )
    plays.write_parquet(before, metadata={**pl.read_parquet_metadata(RELEASE), **metadata})
    with pytest.raises(ValueError, match=message):
        compare(before, RELEASE, STAMP)


def test_boolean_schema_revision_is_refused(monkeypatch) -> None:
    monkeypatch.setattr(nfl_rebuild.metadata, "distribution", lambda _: _Installed(_REPO))
    with pytest.raises(ValueError, match="positive schema revision"):
        nfl_rebuild.capture("a" * 40, "b" * 40, True)


def test_report_describes_one_read_of_a_candidate_replaced_meanwhile(tmp_path, monkeypatch) -> None:
    original = RELEASE.read_bytes()
    other = (FIXTURES / "nfl_model_pbp_2024.parquet").read_bytes()
    candidate = tmp_path / RELEASE.name
    candidate.write_bytes(original)
    want = compare(RELEASE, candidate, STAMP)
    read_metadata, read_parquet = pl.read_parquet_metadata, pl.read_parquet

    def replace_after_metadata(source):
        found = read_metadata(source)
        candidate.write_bytes(other)
        return found

    def restore_after_rows(source):
        rows = read_parquet(source)
        candidate.write_bytes(original)
        return rows

    monkeypatch.setattr(pl, "read_parquet_metadata", replace_after_metadata)
    monkeypatch.setattr(pl, "read_parquet", restore_after_rows)
    assert compare(RELEASE, candidate, STAMP) == want
    assert want["after_sha256"] == hashlib.sha256(original).hexdigest()


class _Installed:
    version = "0.2.0"

    def __init__(self, url: str) -> None:
        self.url = url

    def read_text(self, name: str) -> str:
        assert name == "direct_url.json"
        return json.dumps({"url": self.url, "vcs_info": {"vcs": "git", "commit_id": "37cdc64c" + "0" * 32}})

    def locate_file(self, name: str) -> Path:
        return Path(__file__).parents[2] / name


_REPO = "https://github.com/sportsdataverse/sportsdataverse-py"
_PIN = ["nfl_rebuild", "pin", "--producer", "a" * 40, "--raw", "b" * 40, "--schema-rev", "16"]


@pytest.mark.parametrize("url", [_REPO, f"{_REPO}.git"])
def test_pin_records_the_installed_revision_and_the_packaged_punt_table(monkeypatch, capsys, url) -> None:
    monkeypatch.setattr(nfl_rebuild.metadata, "distribution", lambda _: _Installed(url))
    monkeypatch.setattr("sys.argv", _PIN)
    assert nfl_rebuild.main() == 0
    pins = json.loads(capsys.readouterr().out)
    assert pins["processing_version"] == STAMP
    assert (pins["producer"], pins["raw"]) == ("a" * 40, "b" * 40)


def test_pin_from_another_source_exits_two(monkeypatch, capsys) -> None:
    monkeypatch.setattr(nfl_rebuild.metadata, "distribution", lambda _: _Installed("https://github.com/fork/sdv-py"))
    monkeypatch.setattr("sys.argv", _PIN)
    with pytest.raises(SystemExit) as stopped:
        nfl_rebuild.main()
    assert stopped.value.code == 2
    assert capsys.readouterr().out == ""


def test_compare_exits_by_result(monkeypatch, capsys, tmp_path) -> None:
    monkeypatch.setattr(nfl_rebuild.metadata, "distribution", lambda _: _Installed(_REPO))
    pins = tmp_path / "pins.json"
    record = nfl_rebuild.capture("a" * 40, "b" * 40, 16)

    def run(before: Path) -> int:
        monkeypatch.setattr("sys.argv", ["nfl_rebuild", "compare", str(pins), str(before), str(RELEASE)])
        return nfl_rebuild.main()

    pins.write_text(json.dumps(record), encoding="utf-8-sig")  # as a shell redirection on Windows can write it
    assert run(RELEASE) == 0
    assert json.loads(capsys.readouterr().out)["plays"] == []
    shorter = tmp_path / "shorter.parquet"
    pl.read_parquet(RELEASE).head(5).write_parquet(shorter, metadata=pl.read_parquet_metadata(RELEASE))
    assert run(shorter) == 1
    pins.write_text(json.dumps({**record, "processing_version": "0.2.0+37cdc64c.17"}), encoding="utf-8")
    with pytest.raises(SystemExit) as stopped:
        run(RELEASE)
    assert stopped.value.code == 2


@pytest.mark.parametrize(
    ("pins", "season"),
    [
        (None, "good"),
        ("[]", "good"),
        ("null", "good"),
        ("{", "good"),
        ("good", None),
        ("good", b""),
        ("good", b"PAR1 cut off"),
    ],
)
def test_input_that_cannot_be_read_exits_two_without_a_report(monkeypatch, capsys, tmp_path, pins, season) -> None:
    monkeypatch.setattr(nfl_rebuild.metadata, "distribution", lambda _: _Installed(_REPO))
    record, before = tmp_path / "pins.json", tmp_path / "before.parquet"
    if pins is not None:
        good = json.dumps(nfl_rebuild.capture("a" * 40, "b" * 40, 16))
        record.write_text(good if pins == "good" else pins, encoding="utf-8")
    if season is not None:
        before.write_bytes(RELEASE.read_bytes() if season == "good" else season)
    monkeypatch.setattr("sys.argv", ["nfl_rebuild", "compare", str(record), str(before), str(RELEASE)])
    with pytest.raises(SystemExit) as stopped:
        nfl_rebuild.main()
    assert stopped.value.code == 2
    assert capsys.readouterr().out == ""


def test_a_file_that_makes_polars_panic_exits_two(monkeypatch, capsys, tmp_path) -> None:
    monkeypatch.setattr(nfl_rebuild.metadata, "distribution", lambda _: _Installed(_REPO))
    record = tmp_path / "pins.json"
    record.write_text(json.dumps(nfl_rebuild.capture("a" * 40, "b" * 40, 16)), encoding="utf-8")

    def panic(_):
        raise pl.exceptions.PanicException("damaged file")

    monkeypatch.setattr(pl, "read_parquet", panic)
    monkeypatch.setattr("sys.argv", ["nfl_rebuild", "compare", str(record), str(RELEASE), str(RELEASE)])
    with pytest.raises(SystemExit) as stopped:
        nfl_rebuild.main()
    assert stopped.value.code == 2
    assert capsys.readouterr().out == ""
