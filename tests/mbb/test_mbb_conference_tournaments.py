"""Conference champions and automatic bids on real ESPN schedule rows (fixtures/bb_conference_tournaments)."""

import datetime as dt
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.mbb import mbb_college_season as mcs

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "bb_conference_tournaments"
RAW = pl.read_csv(FIXTURES / "games.csv", infer_schema=False)


def games(league: str, season: int) -> pl.DataFrame:
    booleans = ["neutral_site", "conference_competition", "status_type_completed"]
    raw = RAW.filter((pl.col("league") == league) & (pl.col("season") == str(season))).with_columns(
        pl.col(c) == "true" for c in booleans
    )
    return mcs.normalize_college_schedule(raw.with_columns(pl.col("game_date").str.to_date()))


def status(league: str, season: int) -> pl.DataFrame:
    """sdv-py's conference table with team and conference names in place of ids."""
    sched = games(league, season)
    teams = mcs.college_teams(sched)
    name = dict(teams.select("team_id", "team").iter_rows())
    conf = dict(teams.select("conference_id", "conference").unique().iter_rows())
    st = mcs._conference_status(mcs.split_season(sched)[0], teams)
    return pl.DataFrame(
        {
            "conference": [conf[c] for c in st["conference_id"]],
            "champion": [name.get(t) for t in st["winner_id"]],
            "alive": [sorted(name[t] for t in a) for a in st["alive"]],
            "members": [sorted(name[t] for t in a) for a in st["members"]],
        }
    )


def champions(league: str, season: int) -> dict:
    return dict(status(league, season).select("conference", "champion").iter_rows())


# The champions, as played.
CHAMPIONS = {
    ("mbb", 2019): {"American": "Cincinnati"},
    ("wbb", 2019): {"American": "UConn"},
    ("mbb", 2023): {"ACC": "Duke", "American": "Memphis", "Big 12": "Texas", "SEC": "Alabama"},
    ("wbb", 2023): {
        "ACC": "Virginia Tech",
        "American": "East Carolina",
        "Big 12": "Iowa State",
        "SEC": "South Carolina",
    },
}


@pytest.mark.parametrize(("league", "season"), CHAMPIONS)
def test_champions_found_whatever_espn_typed_the_games(league, season):
    assert champions(league, season) == CHAMPIONS[league, season]


@pytest.mark.parametrize(("league", "season"), CHAMPIONS)
def test_only_the_champion_is_alive_after_the_final(league, season):
    for conf, champ, alive, members in status(league, season).iter_rows():
        # members come from this slice, so everyone listed played in the tournament
        assert alive == [champ], conf
        assert len(members) > 1


def test_early_season_event_eliminates_nobody():
    st = status("mbb", 2027)
    assert st["champion"].null_count() == st.height == 2  # Big 12, Big Ten
    assert st["alive"].to_list() == st["members"].to_list()


def test_scheduled_early_season_event_stays_on_the_schedule():
    sched = games("wbb", 2027)
    assert mcs.split_season(sched, dt.date(2026, 12, 22))[1].height == 1
