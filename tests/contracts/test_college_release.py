"""Exercise the published rates and coaches with the committed release slices."""

import hashlib
from pathlib import Path

import polars as pl
import pytest

from tools.validation import college_release as college

DATA = Path(__file__).parents[1] / "fixtures" / "tag_release_loaders"


def _asset(path: Path) -> dict:
    raw = path.read_bytes()
    return dict(tag=path.parent.name, name=path.name, size=len(raw), digest="sha256:" + hashlib.sha256(raw).hexdigest())


@pytest.mark.parametrize("tag", college.START)
def test_capture_and_corrupt_inventory(tag, monkeypatch):
    path = next((DATA / tag).glob("*.parquet"))
    asset = _asset(path)
    year = pl.read_parquet(path)["season"][0]
    # Each committed slice covers just one season.
    monkeypatch.setattr(college, "START", {tag: year})
    report = college.assess([asset], DATA, year)
    assert report["failures"] == {}
    assert report["verified"][tag]["rows"] == 3
    for bad in (
        [],
        [asset, asset],
        [dict(asset, size=0)],
        [dict(asset, digest="")],
        [dict(asset, name="../" + path.name)],
    ):
        assert tag in college.assess(bad, DATA, year)["failures"]
    assert tag in college.assess([asset], DATA, year + 1)["failures"]


def test_assistant_attribution_and_key():
    path = DATA / "mbb_assistant_coaches" / "mbb_assistant_coaches.parquet"
    frame = pl.read_parquet(path)
    for bad in (frame.with_columns(pl.lit(" ").alias("license")), pl.concat([frame, frame]), frame.clear()):
        with pytest.raises(ValueError):
            college._check_rows(path.parent.name, bad, 2013, 2013)


def _slice(tag: str) -> pl.DataFrame:
    return pl.read_parquet(next((DATA / tag).glob("*.parquet")))


def _damage(tag: str, frame: pl.DataFrame, message: str, **changes: object) -> None:
    year = frame["season"][0]
    damaged = frame.with_columns([pl.lit(v, dtype=frame.schema[k]).alias(k) for k, v in changes.items()])
    with pytest.raises(ValueError, match=message):
        college._check_rows(tag, damaged, year, year)


@pytest.mark.parametrize("league", ["mbb", "wbb"])
def test_rate_domains_and_relative_rank_on_captured_slices(league):
    tag = league + "_adjusted_breakdowns"
    sample = _slice(tag)
    year = sample["season"][0]
    # The first three teams in the release do not constitute a league-wide ranking.
    college._check_rows(tag, sample.reverse(), year, year)
    _damage(tag, sample, "raw rate", efg_off_raw=150.1)
    _damage(tag, sample, "raw rate", orb_def_raw=-0.1)
    _damage(tag, sample, "raw rate", three_share_def_raw=100.1)
    _damage(tag, sample, "release rank", efg_off_rank=1)
    _damage(tag, sample, "release rank", efg_def_shrunk=sample["efg_def_shrunk"][0])
    for metric in ("efg_off", "efg_def"):
        rank = metric + "_rank"
        inverted = sample.with_columns((pl.col(rank).max() + 1 - pl.col(rank)).alias(rank))
        with pytest.raises(ValueError, match="release rank"):
            college._check_rows(tag, inverted, year, year)


@pytest.mark.parametrize("league", ["mbb", "wbb"])
def test_individual_head_coach_records_and_stint_boundaries(league):
    tag = league + "_head_coaches"
    sample = _slice(tag).head(1)
    _damage(tag, sample, "coach record", games=None)
    _damage(tag, sample, "coach record", wins=sample["wins"][0] + 1)
    _damage(tag, sample, "coach record", wins=-1, losses=sample["games"][0] + 1)
    _damage(tag, sample, "coach stint", basis="unresolved")
    _damage(tag, sample, "coach stint", basis=None)
    _damage(tag, sample, "coach stint", end_date=None)
    _damage(tag, sample, "coach stint", start_date=sample["end_date"][0], end_date=sample["start_date"][0])
    _damage(tag, sample, "coach stint", first_game_id=0)
    _damage(tag, sample, "coach stint", games=1, wins=1, losses=0, last_game_id=sample["first_game_id"][0])
    _damage(tag, sample, "coach stint", last_game_id=sample["first_game_id"][0])


@pytest.mark.parametrize("league", ["mbb", "wbb"])
def test_assistant_article_requires_revision_and_license(league):
    tag = league + "_assistant_coaches"
    sample = _slice(tag)
    _damage(tag, sample, "revision or license", license="CC BY 4.0")
    link = sample["source_url"][0]
    for bad in (
        link.split("?")[0],
        link + "?",
        link.replace("oldid=", "oldid=0"),
        link.replace("org/", "org.example/"),
    ):
        _damage(tag, sample, "revision or license", source_url=bad)
