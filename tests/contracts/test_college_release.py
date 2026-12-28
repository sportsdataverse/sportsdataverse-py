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
