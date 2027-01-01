"""Write tests/fixtures/cbb_daily_rating/ from published releases: what the daily rating reads beyond the other two sets.

The games are those of ``tests/fixtures/cbb_blended_rating``: ten teams of one conference, 2018 to 2020. Captured
here: made shots by kind in those box scores, and the players' class, height, school and lasting id.

Run: ``uv run python -m tools.models.cbb_daily_rating.capture_fixtures ROOT`` (``ROOT`` as in ``run``).
"""

from __future__ import annotations

import sys
from pathlib import Path

import polars as pl

from tools.models.cbb_blended_rating.capture_fixtures import OUT as BLEND
from tools.models.cbb_blended_rating.data import BOX, _read
from tools.models.cbb_daily_rating.run import BOX_COLUMNS, read_people

OUT = BLEND.parent / "cbb_daily_rating"
YEARS = (2018, 2019, 2020)
KEY = ["contest_id", "team", "player"]
PEOPLE = ["season", "player_id", "person_id", "player", "class", "ht_inches", "gp", "ncaa_org_id"]


def main(root: Path) -> None:
    OUT.mkdir(parents=True, exist_ok=True)
    made = [c for c in BOX_COLUMNS if c not in BOX]
    for y in YEARS:
        box = pl.read_parquet(BLEND / f"player_box_{y}.parquet").select(KEY)
        rows = box.join(_read(root, "mens", "player_box", y).select(*KEY, *made), on=KEY, how="left")
        rows.write_parquet(OUT / f"made_{y}.parquet", compression_level=19)
    careers = pl.read_parquet(BLEND.parent / "cbb_rating_remodel/careers.parquet").select("season", "player_id")
    people = read_people(root, "mens", list(YEARS)).select(PEOPLE).join(careers, on=["season", "player_id"], how="semi")
    people.sort("season", "player_id").write_parquet(OUT / "people.parquet")


if __name__ == "__main__":
    main(Path(sys.argv[1]))
