"""Build ``sportsdataverse/nba/data/nba_bbref_player_ids.csv``: nba.com player id -> Basketball-Reference player id.

The source is ``mapping_nba_ids/mapping_nba_ids.csv`` of https://github.com/shufinskiy/sport_analytics_tools
(Apache-2.0), read at the commit in :data:`COMMIT` and checked against :data:`SHA256`. Only the ids and the
nba.com name are kept. Nothing is requested from Basketball-Reference or stats.nba.com.

The source pairs players by name, so some of its pairs are wrong. :data:`UNRESOLVED` lists every id this build
removes, with the reason. The build fails when a removed pair is no longer what the source says, or when an id is
still given to two players: a new source commit has to be read by a person first.

Run (``--source`` reads a local copy instead of downloading)::

    uv run python tools/build_nba_bbref_player_ids.py
    uv run python tools/build_nba_bbref_player_ids.py --source mapping_nba_ids/mapping_nba_ids.csv --check
"""

from __future__ import annotations

import argparse
import hashlib
import io
import sys
import urllib.request
from pathlib import Path

import polars as pl

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "sportsdataverse" / "nba" / "data" / "nba_bbref_player_ids.csv"
COMMIT = "80ffe5021b269f568544eeadb4e0a8e84a25289f"
SHA256 = "e5646ddcc6ac1067e682bbb02e3a5dd9dd81821da54555e895fca1b27f1ab05d"
URL = f"https://raw.githubusercontent.com/shufinskiy/sport_analytics_tools/{COMMIT}/mapping_nba_ids/mapping_nba_ids.csv"

_SHARED = "The source gives {} to two players of this name, and no published file here tells them apart."
_WRONG = "The source pairs this player with {}, a different player."
#: nba.com player id -> (the id the source gives, why it is left empty). Seasons and birth dates are those of the
#: published nba_stats rosters, drafts and player game logs (1996-97 on).
UNRESOLVED: dict[int, tuple[str | None, str]] = {
    76518: ("davisch01", _SHARED.format("davisch01")),
    76519: ("davisch01", _SHARED.format("davisch01")),
    77202: ("joneswi01", _SHARED.format("joneswi01")),
    77203: ("joneswi01", _SHARED.format("joneswi01")),
    78207: ("smithbi01", _SHARED.format("smithbi01")),
    78209: ("smithbi01", _SHARED.format("smithbi01")),
    77139: ("johnsda08", "johnsda08 is the David Johnson who played in 2021-22 (1630525)."),
    203318: ("ricegl01", "ricegl01 is the Glen Rice born in 1967 (779); this one was born in 1991."),
    120: ("smithst03", "smithst03 is the Steven Smith who played in 2006-07 (200848)."),
    1626122: ("ndiayma01", "ndiayma01 is 1823, who played in 1998-99; this second id has no game."),
    1631466: ("willina01", "willina01 is an earlier Nate Williams (78561); this one first played in 2022-23."),
    76522: ("davisdw01", "davisdw01 is Dwight 'Double D' Davis (76521)."),
    1641740: ("clarkri01", _WRONG.format("Dick Clark")),
    201195: ("hillsi01", _WRONG.format("Simmie Hill")),
    1641817: ("watsobo01", _WRONG.format("Bobby Watson")),
    202364: ("butlemi01", _WRONG.format("Mike Butler")),
    1631171: ("lewismi01", _WRONG.format("Mike Lewis")),
    1642357: (None, "The source has no id for this player."),
}


def read_source(path: Path | None) -> pl.DataFrame:
    """The source CSV, from ``path`` or GitHub, after the checksum."""
    if path is None:
        with urllib.request.urlopen(URL, timeout=60) as resp:  # noqa: S310 - fixed https URL
            raw = resp.read()
    else:
        raw = path.read_bytes()
    digest = hashlib.sha256(raw).hexdigest()
    if digest != SHA256:
        raise SystemExit(f"source sha256 is {digest}, expected {SHA256}: read the new file before changing the pin")
    return pl.read_csv(io.BytesIO(raw), infer_schema=False)


def build(source: pl.DataFrame) -> pl.DataFrame:
    """One row per nba.com player id, with the ids in :data:`UNRESOLVED` left empty."""
    df = source.select(
        pl.col("PERSON_ID").cast(pl.Int64).alias("player_id"),
        pl.col("DISPLAY_FIRST_LAST").alias("player_name"),
        pl.col("bbref_id"),
        # No Basketball-Reference name beside the id: the source's author typed the id in by hand.
        pl.when(pl.col("name").is_null()).then(pl.lit("by_hand")).otherwise(pl.lit("by_name")).alias("match_method"),
    )
    given = dict(df.select("player_id", "bbref_id").iter_rows())
    stale = [i for i, (bbref_id, _) in UNRESOLVED.items() if i not in given or given[i] != bbref_id]
    if stale:
        raise SystemExit(f"the source no longer gives the removed id for {stale}")
    gap = pl.col("player_id").is_in(list(UNRESOLVED))
    reasons = {i: why for i, (_, why) in UNRESOLVED.items()}
    out = df.select(
        "player_id",
        "player_name",
        pl.when(gap).then(None).otherwise(pl.col("bbref_id")).alias("bbref_player_id"),
        pl.when(gap).then(pl.lit("unresolved")).otherwise(pl.col("match_method")).alias("match_method"),
        pl.col("player_id").replace_strict(reasons, default=None, return_dtype=pl.Utf8).alias("note"),
    ).sort("player_id")
    ids = out["bbref_player_id"].drop_nulls()
    if not out["player_id"].is_unique().all() or not ids.is_unique().all():
        raise SystemExit(f"an id is given twice: {ids.filter(ids.is_duplicated()).unique().to_list()}")
    if ids.len() + len(UNRESOLVED) != out.height:
        raise SystemExit("a player without an id is not in UNRESOLVED")
    return out


def main(argv: list[str] | None = None) -> int:
    """Write the CSV, or with ``--check`` compare it with the committed one."""
    ap = argparse.ArgumentParser(description=(__doc__ or "").split("\n", 1)[0])
    ap.add_argument("--source", type=Path, help="local copy of the source CSV")
    ap.add_argument("--check", action="store_true", help="exit 1 when the committed file differs")
    args = ap.parse_args(argv)
    text = build(read_source(args.source)).write_csv(line_terminator="\n")
    if args.check:
        same = OUT.read_text(encoding="utf-8") == text
        print("up to date" if same else f"{OUT.name} differs from a fresh build")
        return 0 if same else 1
    OUT.write_text(text, encoding="utf-8", newline="\n")
    print(f"wrote {OUT.relative_to(ROOT)}: {text.count(chr(10)) - 1} players")
    return 0


if __name__ == "__main__":
    sys.exit(main())
