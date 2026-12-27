"""``compare_nhl_projection`` on real skater seasons. The public projection itself is not kept here, so last season's
real totals stand in for it: they come in the spreadsheet's layout, through the same reader, matcher and scorer."""

from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.nhl.nhl_player_projection import ages, project_skaters
from tools import compare_nhl_projection as compare

FIXTURES = Path(__file__).parents[1] / "fixtures" / "nhl_player_projection"


@pytest.fixture(scope="module")
def seasons() -> pl.DataFrame:
    return pl.read_parquet(FIXTURES / "skater_seasons_2010_2027.parquet").with_columns(pl.col("season").cast(pl.Int64))


@pytest.fixture(scope="module")
def births(seasons) -> pl.DataFrame:
    known = seasons.select("player_id", "age_2010").unique()
    return known.select("player_id", birth_date=pl.date(2009 - pl.col("age_2010"), 10, 1))


@pytest.fixture(scope="module")
def names(seasons) -> pl.DataFrame:
    return pl.DataFrame({"player_id": seasons["player_id"].unique().sort()}).with_columns(
        name=pl.col("player_id").map_elements(_name, pl.String), position_group=pl.lit("F")
    )


def _name(player_id: int) -> str:
    """A name of letters only for an id: the seasons fixture has ids, not names."""
    return "Skater " + "".join(chr(97 + int(digit)) for digit in str(player_id))


@pytest.fixture(scope="module")
def last_season(seasons, names) -> pl.DataFrame:
    """2024-25 as a spreadsheet tab of a 2025-26 projection."""
    rows = seasons.filter(season=2025).join(names, on="player_id")
    columns = {**compare.COLUMNS, **compare.FANTASY_COLUMNS}
    totals = rows.with_columns(points=pl.col("goals") + pl.col("assists"), games="gp")
    tab = totals.select(PLAYER="name", POS=pl.lit("LW"), **{old: new for old, new in columns.items()})
    header = pl.DataFrame({c: [c] for c in tab.columns})  # the sheets repeat their header above each position
    text = pl.concat([tab.cast(pl.String), header]).write_csv()
    his = compare.read_tab(text, columns)
    assert his.height == tab.height
    return his.rename({c: f"{c}_his" for c in columns.values()})


def test_the_scorer_gives_the_projections_own_errors(seasons, names, births, last_season, capsys):
    rows = compare.paired(seasons, names, last_season, births, 2026)
    scores = {row["stat"]: row for row in compare.scores(rows).iter_rows(named=True)}
    assert scores["goals"]["rmse_his"] == pytest.approx(scores["goals"]["rmse_last_season"])
    ours = project_skaters(seasons, 2026, ages(births, 2026), season_games=82).join(
        seasons.filter(season=2026).select("player_id", real="goals"), on="player_id", how="left"
    )
    ours = ours.join(rows.select("player_id"), on="player_id", how="semi").with_columns(pl.col("real").fill_null(0))
    assert scores["goals"]["n"] == ours.height
    assert scores["goals"]["rmse_ours"] == pytest.approx(((ours["goals"] - ours["real"]) ** 2).mean() ** 0.5)
    assert scores["points a game"]["better"] == "ours"  # repeating last season is the mark it was built to beat
    assert rows["top"].sum() == compare.TOP_SCORERS
    assert "250 of last season's 250 top scorers" in capsys.readouterr().out


def test_names_match_by_spelling_then_by_initial():
    """Real spellings: the spreadsheets on the left, the NHL's bios report on the right."""
    his = pl.DataFrame({"name": ["J.J. Peterka", "Tim Stutzle", "Matthew Boldy", "Elias Pettersson", "Nobody Here"]})
    nhl = {8482175: "JJ Peterka", 8482116: "Tim Stützle", 8481557: "Matt Boldy", 8480012: "Elias Pettersson"}
    names = pl.DataFrame({"player_id": [*nhl, 8483678], "name": [*nhl.values(), "Elias Pettersson"]})
    found = compare.match(
        his.with_columns(position_group=pl.lit("F")),
        names.with_columns(position_group=pl.Series(["F"] * 4 + ["D"])),  # Vancouver has two
    )
    assert dict(found.select("name", "player_id").iter_rows()) == dict(zip(his["name"], nhl, strict=False))


def test_a_wrong_tab_is_an_error():
    with pytest.raises(ValueError, match="has no .*SOG"):
        compare.read_tab("PLAYER,POS,GP\nConnor McDavid,C,82\n", compare.FANTASY_COLUMNS)
