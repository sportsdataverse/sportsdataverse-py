"""``follow_links=True``: the details behind an ESPN list of links, against real captures (fixtures/espn_links)."""

from __future__ import annotations

import inspect
import json
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse import _codegen_runtime
from sportsdataverse._common_espn_parsers import parse_items
from sportsdataverse.errors import AssetFetchError
from sportsdataverse.mlb import mlb_espn_ext
from sportsdataverse.nba import nba_espn_ext
from sportsdataverse.soccer import soccer_espn_ext

FIXTURES = Path(__file__).parent / "fixtures" / "espn_links"


class _Answer:
    def __init__(self, body: object, status: int = 200) -> None:
        self.status_code = status
        self.content = json.dumps(body).encode()
        self.text = self.content.decode()
        self.headers = {"content-type": "application/json"}

    def json(self) -> object:
        return json.loads(self.content)


@pytest.fixture
def espn(monkeypatch):
    """Serve one captured list and its links; ``broken`` maps a link to the status it answers instead."""

    def serve(name: str, broken: dict[str, int] | None = None) -> tuple[dict, list[str]]:
        capture = json.loads((FIXTURES / f"{name}.json").read_text(encoding="utf-8"))
        https = {link.replace("http://", "https://"): body for link, body in capture["links"].items()}
        status = {link.replace("http://", "https://"): code for link, code in (broken or {}).items()}
        asked: list[str] = []

        def download(url: str, **kwargs: object) -> _Answer:
            asked.append(url)
            if url in status:
                return _Answer({}, status[url])
            return _Answer(https[url] if url in https else capture["list"])

        monkeypatch.setattr(_codegen_runtime, "download", download)
        return capture, asked

    return serve


def test_the_default_is_unchanged_and_makes_one_request(espn):
    capture, asked = espn("nba_venues")
    df = nba_espn_ext.espn_nba_venues()
    assert df.columns == ["$ref", "count", "page_count"]
    assert df["$ref"].to_list() == [i["$ref"] for i in capture["list"]["items"]]
    assert len(asked) == 1


def test_venues_carry_the_fields_behind_each_link(espn):
    capture, asked = espn("nba_venues")
    df = nba_espn_ext.espn_nba_venues(follow_links=True)
    details = list(capture["links"].values())
    assert df["$ref"].to_list() == [i["$ref"] for i in capture["list"]["items"]]
    assert df["id"].to_list() == [int(d["id"]) for d in details]
    assert df["full_name"].to_list() == [d["fullName"] for d in details]
    assert df["address_city"].to_list() == [d["address"]["city"] for d in details]
    assert df["count"].unique().to_list() == [capture["list"]["count"]]
    assert len(asked) == 1 + len(details)
    assert all(url.startswith("https://") for url in asked)


def test_coaches_carry_their_team_id(espn):
    capture, _ = espn("nba_coaches")
    df = nba_espn_ext.espn_nba_season_coaches(season=2025, follow_links=True)
    details = list(capture["links"].values())
    assert df["last_name"].to_list() == ["Snyder", "Mazzulla", "Mosley"]
    teams = [int(d["team"]["$ref"].split("/teams/")[1].split("?")[0]) if "team" in d else None for d in details]
    assert teams[:2] == [1, 2]  # Atlanta, Boston
    assert df["team_id"].to_list() == teams
    assert df.schema["team_id"] == pl.Int64
    pdf = nba_espn_ext.espn_nba_season_coaches(season=2025, follow_links=True, return_as_pandas=True)
    assert str(pdf["team_id"].dtype) == "Int64"


def test_two_keys_with_one_snake_case_name_are_one_column(espn):
    capture, _ = espn("mlb_players")
    assert all("debutYear" in d and "year" in d["debut"] for d in capture["links"].values())
    with pytest.warns(UserWarning, match="page 1 of 378"):  # the capture is one page of the season
        df = mlb_espn_ext.espn_mlb_season_players(season=2024, follow_links=True)
    assert df["debut_year"].to_list() == [1975, 2014]
    # the first value present wins, whichever key holds it
    rows = {"items": [{"debutYear": 1975}, {"debut": {"year": 2014}}, {"name": "x"}]}
    assert parse_items(rows)["debut_year"].to_list() == [1975, 2014, None]


def test_the_raw_payload_holds_the_details_too(espn):
    capture, _ = espn("nba_venues")
    raw = nba_espn_ext.espn_nba_venues(follow_links=True, return_parsed=False)
    assert [i["fullName"] for i in raw["items"]] == [d["fullName"] for d in capture["links"].values()]
    assert raw["count"] == capture["list"]["count"]


@pytest.mark.parametrize("status", [404, 403])
@pytest.mark.parametrize("pandas", [False, True])
def test_a_link_that_fails_keeps_its_row_and_warns(espn, status, pandas):
    capture = json.loads((FIXTURES / "nba_venues.json").read_text(encoding="utf-8"))
    broken = capture["list"]["items"][1]["$ref"]
    _, asked = espn("nba_venues", {broken: status})
    with pytest.warns(UserWarning, match=f"1 of 3 links could not be read.*{status}"):
        df = nba_espn_ext.espn_nba_venues(follow_links=True, return_as_pandas=pandas)
    assert len(asked) == 1 + len(capture["links"])
    if pandas:
        assert str(df["id"].dtype) == "Int64"
        df = pl.from_pandas(df)
    assert df.schema["id"] == pl.Int64
    assert df["$ref"].to_list() == [i["$ref"] for i in capture["list"]["items"]]
    assert [v is None for v in df["full_name"].to_list()] == [False, True, False]


def test_a_list_whose_every_link_fails_raises(espn):
    capture = json.loads((FIXTURES / "nba_venues.json").read_text(encoding="utf-8"))
    espn("nba_venues", {i["$ref"]: 503 for i in capture["list"]["items"]})
    with pytest.raises(AssetFetchError, match="none of the 3 links"):
        nba_espn_ext.espn_nba_venues(follow_links=True)


def test_items_that_are_not_bare_links_are_left_alone(monkeypatch):
    monkeypatch.setattr(_codegen_runtime, "download", lambda url, **kwargs: pytest.fail(f"requested {url}"))
    for payload in ({"items": [{"$ref": "http://x/1", "id": "1"}]}, {"items": []}, {"events": []}, {}, None):
        assert _codegen_runtime._follow_links(payload) == payload


def test_only_lists_of_links_take_follow_links():
    def takes(fn) -> bool:
        return "follow_links" in inspect.signature(fn).parameters

    assert takes(nba_espn_ext.espn_nba_venues) and takes(soccer_espn_ext.espn_soccer_venues)
    assert inspect.signature(nba_espn_ext.espn_nba_venues).parameters["follow_links"].default is False
    assert not takes(nba_espn_ext.espn_nba_scoreboard) and not takes(nba_espn_ext.espn_nba_venue)
