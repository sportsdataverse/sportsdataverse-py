"""Tests for the official WNBA injury report (:mod:`sportsdataverse.wnba.wnba_official_injury`).

Fixtures are four real league PDFs (see their README). The WNBA's reports have no ruled grid, so the oracle
is a second PDF engine: PDFium's plain text, which knows nothing of rows or columns, must hold exactly the
characters the parsed rows print. On 2026-12-22 that held for all 439 reports of the 13:00, 17:00 and 22:15
slots of the 2026 season, and none of the 203 (player, team) pairs with a 2026 box score named another team.
"""

from __future__ import annotations

import datetime as dt
import re
from collections import Counter
from pathlib import Path
from typing import Any

import polars as pl
import pytest

from sportsdataverse.errors import AssetFetchError, NoDataError
from sportsdataverse.nba import nba_official_injury as shared
from sportsdataverse.wnba import wnba_official_injury as ir
from tests.conftest import skip_if_no_live

pytest.importorskip("pdfplumber")

FIX = Path(__file__).parent / "fixtures" / "wnba_injury_report"
SLOTS = ["2026-05-09_08_00PM", "2026-05-18_05_00PM", "2026-07-04_01_00PM", "2026-08-28_09_15PM"]
COLUMNS = [
    "report_datetime", "game_date", "game_time", "matchup", "away_team_abbr", "home_team_abbr",
    "team", "player_name", "current_status", "reason",
]  # fmt: skip
_S3_403 = b"<Error><Code>AccessDenied</Code><Message>Access Denied</Message></Error>"


def _pdf(slot: str) -> Path:
    return FIX / f"Injury-Report_{slot}.pdf"


class _Resp:
    def __init__(self, status: int, content: bytes = b"") -> None:
        self.status_code, self.content = status, content


def _printed(df: pl.DataFrame) -> str:
    """The rows as the PDF prints them: a date, time, matchup or team once, until it changes."""
    out: list[str] = []
    last: dict[str, Any] = {}
    for r in df.iter_rows(named=True):
        day = r["game_date"].strftime("%m/%d/%Y")
        keys = {
            day: day,
            r["game_time"]: r["game_time"],
            r["matchup"]: (day, r["matchup"]),
            r["team"]: (day, r["matchup"], r["team"]),
        }
        for name, (text, key) in zip(("date", "time", "matchup", "team"), keys.items()):
            if last.get(name) != key:
                out.append(text)
                last[name] = key
        out += [r["player_name"] or "", r["current_status"] or "", r["reason"]]
    return "".join(out)


@pytest.mark.parametrize("slot", SLOTS)
def test_every_printed_character_is_in_a_row(slot: str) -> None:
    pdfium = pytest.importorskip("pypdfium2")
    doc = pdfium.PdfDocument(_pdf(slot))
    text = "\n".join(doc[i].get_textpage().get_text_bounded() for i in range(len(doc)))
    labels = r"Injury Report: \S+ \S+ [AP]M|Page \d+ of \d+|Game Date|Game Time|Matchup|Team(?= )|Player Name"
    body = re.sub(labels + r"|Current Status|Reason(?=\s)", "", text)
    df = shared.parse_nba_injury_report(_pdf(slot))  # before the Summer League rows are dropped
    assert Counter("".join(body.split())) == Counter("".join(_printed(df).split()))


@pytest.mark.parametrize("slot", SLOTS)
def test_every_row_is_well_formed(slot: str) -> None:
    df = ir.parse_wnba_injury_report(_pdf(slot))
    assert df.columns == COLUMNS
    assert set(df["report_datetime"].dt.strftime("%Y-%m-%d_%I_%M%p")) == {slot}
    keys = ["game_date", "game_time", "matchup", "away_team_abbr", "home_team_abbr", "team", "reason"]
    assert df.select(pl.col(keys).null_count()).row(0) == (0,) * len(keys)
    unfiled = df["reason"] == "NOT YET SUBMITTED"
    assert (df["player_name"].is_null() == unfiled).all() and (df["current_status"].is_null() == unfiled).all()
    assert set(df["current_status"].drop_nulls()) <= {"Out", "Doubtful", "Questionable", "Probable", "Available"}
    assert df["player_name"].drop_nulls().str.contains(r"^\S.*, \S").all()


# the season's own map: each of the 15 teams kept one abbreviation over all 439 reports
_ABBR = {
    "Atlanta Dream": "ATL", "Chicago Sky": "CHI", "Connecticut Sun": "CON", "Dallas Wings": "DAL",
    "Golden State Valkyries": "GSV", "Indiana Fever": "IND", "Las Vegas Aces": "LVA", "Los Angeles Sparks": "LAS",
    "Minnesota Lynx": "MIN", "New York Liberty": "NYL", "Phoenix Mercury": "PHX", "Portland Fire": "PDX",
    "Seattle Storm": "SEA", "Toronto Tempo": "TOR", "Washington Mystics": "WAS",
}  # fmt: skip


@pytest.mark.parametrize("slot", SLOTS)
def test_each_team_plays_in_its_matchup(slot: str) -> None:
    df = ir.parse_wnba_injury_report(_pdf(slot))
    for team, away, home in df.select("team", "away_team_abbr", "home_team_abbr").iter_rows():
        assert _ABBR[team] in (away, home), (team, away, home)


def test_rows_read_as_printed() -> None:
    """Read off the PDFs by eye: a wrapped reason, a bare dash, a time the page leaves blank."""
    may = ir.parse_wnba_injury_report(_pdf("2026-05-18_05_00PM"))
    row = may.row(0, named=True)
    assert (row["player_name"], row["team"], row["current_status"]) == (
        "Onyenwere, Michaela",
        "Washington Mystics",
        "Out",
    )
    assert row["reason"] == "Injury/Illness - Left Knee; Injury Management"
    # TOR@PHX tips at 10:00 like the game above it, and the PDF prints no time for it
    toronto = may.filter(pl.col("team") == "Toronto Tempo").row(0, named=True)
    assert (toronto["game_date"], toronto["game_time"]) == (dt.date(2026, 5, 19), "10:00 (ET)")
    august = ir.parse_wnba_injury_report(_pdf("2026-08-28_09_15PM"))
    assert dict(august.select("player_name", "reason").iter_rows())["Clark, Caitlin"] == "-"


def test_nba_summer_league_rows_are_dropped() -> None:
    raw = shared.parse_nba_injury_report(_pdf("2026-07-04_01_00PM"))
    df = ir.parse_wnba_injury_report(_pdf("2026-07-04_01_00PM"))
    dropped = raw.filter(~pl.col("team").is_in(list(_ABBR)))
    assert sorted(dropped["team"]) == ["Atlanta Hawks", "Memphis Grizzlies", "Oklahoma City Thunder", "Utah Jazz"]
    assert df.height == raw.height - 4
    assert set(df.filter(pl.col("home_team_abbr") == "ATL")["matchup"]) == {"GSV@ATL"}


def test_slots_and_urls() -> None:
    assert ir.wnba_injury_report_slots(dt.date(2026, 5, 6)) == []
    first = ir.wnba_injury_report_slots(dt.date(2026, 5, 7))
    assert first[0] == dt.datetime(2026, 5, 7, 9, 45) and len(first) == 57  # all 57 were published
    assert len(ir.wnba_injury_report_slots(dt.date(2026, 6, 24))) == 96
    base = "https://ak-static.cms.nba.com/referee/wnba_injury/Injury-Report_"
    assert ir.wnba_injury_report_url(dt.datetime(2026, 6, 24, 17)) == f"{base}2026-06-24_05_00PM.pdf"
    assert ir.wnba_injury_report_url(dt.datetime(2026, 6, 24, 0, 15)) == f"{base}2026-06-24_12_15AM.pdf"


def test_latest_slot_probes_backwards_on_the_wnba_archive(monkeypatch: pytest.MonkeyPatch) -> None:
    seen: list[str] = []

    def fake(url: str, **kwargs: Any) -> _Resp:
        seen.append(url)
        found = url.endswith("_09_15PM.pdf")
        return _Resp(200, _pdf("2026-08-28_09_15PM").read_bytes()) if found else _Resp(403, _S3_403)

    monkeypatch.setattr(shared, "download", fake)
    df = ir.wnba_injury_report(dt.date(2026, 8, 28))
    assert df.equals(ir.parse_wnba_injury_report(_pdf("2026-08-28_09_15PM")))
    assert len(seen) == 11 and all("/referee/wnba_injury/" in u for u in seen)  # 23:45 back to 21:15
    assert list(ir.wnba_injury_report(dt.date(2026, 8, 28), return_as_pandas=True).columns) == COLUMNS


def test_missing_report_and_failed_fetch_stay_apart(monkeypatch: pytest.MonkeyPatch) -> None:
    when = dt.datetime(2026, 7, 25, 17)
    monkeypatch.setattr(shared, "download", lambda url, **kw: _Resp(403, _S3_403))
    with pytest.raises(NoDataError, match="no WNBA injury report"):
        ir.wnba_injury_report(report_time=when)
    monkeypatch.setattr(shared, "download", lambda url, **kw: _Resp(403, b"<HTML>Access Denied</HTML>"))
    with pytest.raises(AssetFetchError, match="HTTP 403"):
        ir.wnba_injury_report(report_time=when)


def test_a_malformed_payload_gives_the_empty_schema() -> None:
    df = ir.parse_wnba_injury_report(b"<html>not a pdf</html>")
    assert df.height == 0 and df.columns == COLUMNS


@skip_if_no_live
def test_live_archive_slot() -> None:
    df = ir.wnba_injury_report(report_time=dt.datetime(2026, 6, 24, 17))
    assert df.height == 24 and df["current_status"].is_not_null().sum() == 20
