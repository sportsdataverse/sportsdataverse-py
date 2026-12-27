"""MBB parity: ``parse_ncaa_bb_game_pbp`` vs the bigballR R oracle.

Exact-equality parity against oracle CSVs produced by running bigballR's
``scrape_game`` (``bigballR/R/all_functions.R:51-1090``, ``convert_events``
``:3179-3238``) on the committed HTML fixtures. All 35 contract columns are
compared cell-for-cell, plus row count and row order, per game.

Fixture games (see ``tests/fixtures/ncaa/bigballr/README.md``):

* 6470186 — blowout / garbage-time path
* 6479639 — close regulation game
* 6479592 — 1 OT
* 1613299 — 2019-era markup (older event vocabulary, same V2 comma grammar)

Parity runs in FAITHFUL mode (``fix_technicals=False``): the shipped default
fixes bigballR's missing technical/flagrant possession rules (BUG-3), which
moves ``poss_num`` / ``poss_team`` on 1613299 (a coach technical) and 6479639
(a flagrant). The fixed-mode behavior is pinned by
``tests/mbb/test_mbb_ncaa_technical_possessions.py``. It also passes
``fix_transition=False``: R's foul-drawn transition branch never fires and
reads each row's own team; ``test_fix_transition_flags_whole_foul_opened_possessions``
pins the fix.
"""

from __future__ import annotations

import polars as pl
import pytest

from sportsdataverse.mbb.mbb_ncaa_game_pbp import (
    _BIGBALLR_SCHEMA,
    PBP_SCHEMA,
    ncaa_mbb_play_by_play,
    parse_ncaa_bb_game_pbp,
)
from tests.mbb._bigballr_oracle import GAMES, HTML_DIR, load_oracle_pbp


@pytest.fixture(scope="module")
def oracle() -> pl.DataFrame:
    return load_oracle_pbp("mbb")


def _fixture_html(game_id: str) -> str:
    return (HTML_DIR / f"pbp_{game_id}.html").read_text(encoding="utf-8")


@pytest.mark.parametrize("game_id", GAMES["mbb"])
def test_mbb_pbp_parity(game_id: str, oracle: pl.DataFrame) -> None:
    got = parse_ncaa_bb_game_pbp(
        _fixture_html(game_id),
        game_id,
        fix_technicals=False,
        event_lineups=False,
        fix_transition=False,
        fix_assists=False,
        fix_ft_trips=False,
        fix_own_goals=False,
        fix_score_order=False,
    )
    exp = oracle.filter(pl.col("game_id") == game_id)

    assert got.columns == list(PBP_SCHEMA)
    assert got.schema == pl.Schema(PBP_SCHEMA)
    assert got.height == exp.height, f"row count {got.height} != oracle {exp.height}"
    for col in _BIGBALLR_SCHEMA:  # the oracle carries the bigballR columns only
        assert got[col].to_list() == exp[col].to_list(), f"column {col!r} diverges"


# (league, game_id, poss_num) -> fixed is_transition, one real possession per rule branch. The gap is the first
# event's time since the previous event (``poss_length`` on the first row), which the rule caps at 10 s.
_TRANSITION_PINS = {
    ("mbb", "6470186", 16): True,  # Illinois draws the foul that opens its own possession (gap 9 s)
    ("mbb", "6470186", 8): True,  # Jackson St. commits the foul that opens Illinois' possession (gap 9 s)
    ("mbb", "6470186", 79): False,  # foul drawn by the offense, gap 14 s: over the cap
    ("mbb", "6470186", 92): False,  # foul drawn by the offense, gap 6 s, but the previous possession is invalid
    ("mbb", "6479639", 19): True,  # foul drawn by the offense, gap exactly 10 s
    ("mbb", "6479639", 96): False,  # foul drawn by the offense, gap 11 s
    ("wbb", "5732292", 121): False,  # Michigan's own offensive foul: faithful mode flags 6 defense rows
}
_PERIOD_MODEL = {"mbb": {}, "wbb": {"period_model": (4, 600, 300)}}


@pytest.mark.parametrize("league", ["mbb", "wbb"])
def test_fix_transition_flags_whole_foul_opened_possessions(league: str) -> None:
    """The fixed rule: a possession is transition on every row or on none, and only foul-opened ones move."""
    moved: set[str] = set()
    for game_id in GAMES[league]:
        html = _fixture_html(game_id)
        fixed = parse_ncaa_bb_game_pbp(html, game_id, **_PERIOD_MODEL[league])
        faithful = parse_ncaa_bb_game_pbp(html, game_id, fix_transition=False, **_PERIOD_MODEL[league])
        assert fixed.drop("is_transition").equals(faithful.drop("is_transition"))
        per_poss = fixed.group_by("poss_num").agg(pl.col("is_transition").n_unique().alias("n"))
        assert (per_poss["n"] == 1).all()  # a possession property, never split across its rows
        first = fixed.group_by("poss_num", maintain_order=True).agg(pl.col("event_type").first().alias("first_type"))
        diff = fixed.join(first, on="poss_num", how="left").filter(fixed["is_transition"] != faithful["is_transition"])
        assert diff["first_type"].is_in(["Draw Foul", "Commits Foul"]).all()  # only the two foul branches change
        moved.update(diff["first_type"].to_list())
        for (lg, gid, poss), want in _TRANSITION_PINS.items():
            if (lg, gid) == (league, game_id):
                got = fixed.filter(pl.col("poss_num") == poss)["is_transition"]
                assert got.len() > 0 and (got == want).all(), f"{gid} poss {poss}: {got.to_list()} != {want}"
    assert moved == {"Draw Foul", "Commits Foul"}  # the fixtures exercise both quirks


def test_empty_html_returns_contract_schema() -> None:
    got = parse_ncaa_bb_game_pbp("<html><body></body></html>", "0")
    assert got.height == 0
    assert got.schema == pl.Schema(PBP_SCHEMA)


class _FixtureFetcher:
    """Offline stand-in for ``NcaaFetcher`` reading the committed captures."""

    def __init__(self) -> None:
        self.calls: list[str] = []

    def fetch_game_pbp(self, contest_id: object, *, force: bool = False) -> str:
        self.calls.append(str(contest_id))
        path = HTML_DIR / f"pbp_{contest_id}.html"
        if not path.exists():
            return "<html></html>"
        return path.read_text(encoding="utf-8")


def test_multi_game_driver_offline(oracle: pl.DataFrame) -> None:
    """``get_play_by_play`` port (all_functions.R:1857-1897): drop NA ids,
    retry a failed game once, row-bind the survivors, drop the failures."""
    fetcher = _FixtureFetcher()
    ids: list[object] = [GAMES["mbb"][0], None, "999999999", GAMES["mbb"][1]]
    got = ncaa_mbb_play_by_play(ids, fetcher=fetcher)

    keep = [GAMES["mbb"][0], GAMES["mbb"][1]]
    exp_n = oracle.filter(pl.col("game_id").is_in(keep)).height
    assert got.height == exp_n
    assert got["game_id"].unique().sort().to_list() == sorted(keep)
    # the bogus id was fetched twice (R retries a NULL/empty scrape once) ...
    assert fetcher.calls.count("999999999") == 2
    # ... and the NA id was dropped before any fetch
    assert "None" not in fetcher.calls
