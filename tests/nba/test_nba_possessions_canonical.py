"""``nba_possessions_canonical`` on the ``nba_pbp_canonical`` fixture games and a WNBA fixture (fixture READMEs)."""

from __future__ import annotations

from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.nba.nba_pbp_canonical import (
    _PC_ADDED,
    _PC_FILL,
    _PC_LINEUP,
    nba_pbp_canonical,
    nba_possessions_canonical,
)

FIX = Path(__file__).parents[1] / "fixtures"


@pytest.fixture(scope="module", params=["nba", "wnba"])
def case(request: pytest.FixtureRequest) -> tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame]:
    if request.param == "nba":
        pbp = pl.read_parquet(FIX / "nba_pbp_canonical" / "nba_pbp_canonical.parquet")
        poss = pl.read_parquet(FIX / "nba_pbp_canonical" / "nba_possessions.parquet")
    else:
        pbp = pl.read_parquet(FIX / "nba_pbp_canonical" / "wnba_pbp_one_game.parquet")
        poss = pl.read_parquet(FIX / "nba_pbp_canonical" / "wnba_possessions_one_game.parquet")
    return poss, pbp, nba_possessions_canonical(poss, pbp)


def test_appends_columns_keeps_rows_and_runs_twice(case: tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame]) -> None:
    poss, pbp, out = case
    fill = [c for c in _PC_FILL if c not in poss.columns]  # an older WNBA release lacks these: typed nulls
    assert out.columns == poss.columns + fill + list(_PC_ADDED) + list(_PC_LINEUP)
    assert all(out[c].null_count() == out.height and out.schema[c] == _PC_FILL[c] for c in fill)
    assert out.select(poss.columns).equals(poss)
    assert nba_possessions_canonical(out, pbp).equals(out)
    key = ["game_id", "start_order_index"]
    shuffled = nba_possessions_canonical(poss.sample(fraction=1.0, shuffle=True, seed=2), pbp)
    assert shuffled.sort(key).equals(out.sort(key))


def test_a_many_chunk_season_concat_gives_the_same_frames(
    case: tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame],
) -> None:
    """A producer's season concat is one chunk per game; polars 2.0 (the Python 3.10 lock) panicked on it."""
    poss, pbp, out = case

    def chunked(df: pl.DataFrame) -> pl.DataFrame:
        step = max(1, df.height // 20)
        return pl.concat([df.slice(i, step) for i in range(0, df.height, step)], rechunk=False)

    cpbp, cposs = chunked(pbp), chunked(poss)
    assert cpbp.n_chunks() > 1 and cposs.n_chunks() > 1
    assert nba_pbp_canonical(cpbp).equals(nba_pbp_canonical(pbp))
    assert nba_possessions_canonical(cposs, cpbp).equals(out)


def test_sides_and_ids(case: tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame]) -> None:
    _, pbp, out = case
    assert out["is_home_offense"].null_count() == 0 and 0.45 < out["is_home_offense"].mean() < 0.55
    home = out.filter(pl.col("is_home_offense") == True)
    assert (home["offense_team_id"] == home["home_team_id"]).all()
    away = out.filter(pl.col("is_home_offense") == False)
    assert (away["offense_team_id"] == away["away_team_id"]).all()
    assert (out["off_player_1_id"] == out["off_player_1"]).all() and out.schema["def_player_5_id"] == pl.Int64
    teams = nba_pbp_canonical(pbp).select("game_id", "home_team_id", "away_team_id").unique()
    assert out.select("game_id", "home_team_id", "away_team_id").unique().join(teams, on=teams.columns).height == (
        out["game_id"].n_unique()
    )


def test_start_scores_step_by_the_points(case: tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame]) -> None:
    _, pbp, out = case
    s = out.sort("game_id", "start_order_index").with_columns(
        (pl.col("start_score_off") + pl.col("start_score_def")).alias("tot")
    )
    s = s.with_columns(pl.col("tot").shift(-1).over("game_id").alias("nx"))
    steps = s.filter(pl.col("nx").is_not_null())
    assert steps.select((pl.col("nx") - pl.col("tot") == pl.col("points")).mean()).item() > 0.99
    assert out["start_score_off"].null_count() == 0 and out["start_score_def"].null_count() == 0
    first = s.group_by("game_id").agg(pl.col("tot").first())
    assert (first["tot"] == 0).all()  # nobody has scored before a game's first possession
    # the offense's score before its possession, as the pbp's running score has it before that row
    rows = nba_pbp_canonical(pbp)
    one = out.filter(pl.col("start_score_off") > 0).row(0, named=True)
    before = rows.filter(
        (pl.col("game_id") == one["game_id"]) & (pl.col("order_index") < one["start_order_index"])
    ).sort("order_index")
    side = "home_score" if one["is_home_offense"] else "away_score"
    assert before[side][-1] == one["start_score_off"]


def test_duration_and_assists(case: tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame]) -> None:
    _, pbp, out = case
    # from the change of possession: a period's possessions run from its start to its last end, back to back
    assert (out["duration_seconds"] >= 0).all()
    per = out.group_by("game_id", "period").agg(
        pl.col("duration_seconds").sum().round(6).alias("total"),
        (pl.col("start_seconds_remaining").max() - pl.col("end_seconds_remaining").min()).round(6).alias("span"),
    )
    assert (per["total"] == per["span"]).all()
    # the first shot comes inside the possession (not before its first row's clock)
    shot = out.filter(pl.col("seconds_to_first_shot").is_not_null())
    assert (shot["seconds_to_first_shot"] <= shot["duration_seconds"] + 1e-9).mean() > 0.99
    rows = nba_pbp_canonical(pbp)
    assisted = rows.filter(
        (pl.col("action_type").str.strip_chars() == "Made Shot") & pl.col("assist_player_name").is_not_null()
    )
    assert 0 < out["is_assisted"].sum() <= assisted.height
    # a possession with no made field goal is never assisted (0020000376 is the padded 2001 game, whose release
    # possessions are one per period and count no shots)
    rest = out.filter(pl.col("game_id") != "0020000376")
    assert rest.filter((pl.col("fg2m") + pl.col("fg3m")) == 0)["is_assisted"].sum() == 0


def test_without_slots_and_errors(case: tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame]) -> None:
    poss, pbp, _ = case
    bare = poss.drop([c for c in poss.columns if c.startswith(("off_player_", "def_player_"))])
    got = nba_possessions_canonical(bare, pbp)
    assert got.columns == bare.columns + list(_PC_ADDED)
    with pytest.raises(ValueError, match="missing"):
        nba_possessions_canonical(poss.drop("start_order_index"), pbp)
    with pytest.raises(ValueError, match="game_id dtypes differ"):
        nba_possessions_canonical(poss, pbp.with_columns(pl.col("game_id").cast(pl.Categorical)))
    assert nba_possessions_canonical(poss.head(0), pbp).height == 0


def test_shuffled_pbp_gives_the_same_possessions(case: tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame]) -> None:
    poss, pbp, out = case
    got = nba_possessions_canonical(poss, pbp.sample(fraction=1.0, shuffle=True, seed=9))
    assert got.equals(out)  # the running score is read in game order (order_index), not row order


def test_only_the_offenses_assisted_basket_counts(case: tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame]) -> None:
    poss, pbp, out = case
    # a possession with no made basket: make one of its rows an assisted basket by the defense
    quiet = out.filter(
        ((pl.col("fg2m") + pl.col("fg3m")) == 0)
        & (pl.col("end_order_index") > pl.col("start_order_index"))
        & (pl.col("is_assisted") == False)
        & (pl.col("game_id") != "0020000376")  # the padded 2001 game's release counts no shots at all
    ).row(0, named=True)
    hit = (pl.col("game_id") == quiet["game_id"]) & (pl.col("order_index") == quiet["start_order_index"] + 1)
    faked = pbp.with_columns(
        pl.when(hit).then(pl.lit("Made Shot")).otherwise(pl.col("action_type")).alias("action_type"),
        pl.when(hit).then(pl.lit(quiet["defense_team_id"])).otherwise(pl.col("team_id")).alias("team_id"),
        pl.when(hit)
        .then(pl.lit("Somebody 2' Layup (2 PTS) (Helper 1 AST)"))
        .otherwise(pl.col("description"))
        .alias("description"),
    )
    got = nba_possessions_canonical(poss, faked).filter(
        (pl.col("game_id") == quiet["game_id"]) & (pl.col("start_order_index") == quiet["start_order_index"])
    )
    assert got["is_assisted"].to_list() == [False]


def test_an_unknown_side_gets_null_scores_and_bad_input_raises(
    case: tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame],
) -> None:
    poss, pbp, out = case
    game = out["game_id"][0]
    blind = pbp.with_columns(
        pl.when(pl.col("game_id") == game).then(None).otherwise(pl.col("location")).alias("location")
    )
    got = nba_possessions_canonical(poss, blind).filter(pl.col("game_id") == game)
    assert got["is_home_offense"].null_count() == got.height
    assert got["start_score_off"].null_count() == got.height  # never the other side's score
    # an input column named like a helper column changes nothing
    assert nba_possessions_canonical(poss.with_columns(pl.lit(99).alias("__h0")), pbp).drop("__h0").equals(out)
    with pytest.raises(ValueError, match="pbp is missing"):
        nba_possessions_canonical(poss, pbp.drop("game_id"))
    first = poss.row(0, named=True)
    overlap = poss.with_columns(
        pl.when((pl.col("game_id") == first["game_id"]) & (pl.col("start_order_index") == first["start_order_index"]))
        .then(pl.col("end_order_index") + 3)
        .otherwise(pl.col("end_order_index"))
        .alias("end_order_index")
    )
    with pytest.raises(ValueError, match="cover the same order_index"):
        nba_possessions_canonical(overlap, pbp)


def test_the_side_the_away_id_decides_and_a_late_first_row(
    case: tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame],
) -> None:
    poss, pbp, out = case
    game = out["game_id"][0]
    # the home location rows blanked: the home id is unknown, but the away id still decides the away offense
    no_home = pbp.with_columns(
        pl.when((pl.col("game_id") == game) & (pl.col("location") == "h"))
        .then(None)
        .otherwise(pl.col("location"))
        .alias("location")
    )
    got = nba_possessions_canonical(poss, no_home).filter(pl.col("game_id") == game)
    away = got.filter(pl.col("offense_team_id") == got["away_team_id"].drop_nulls()[0])
    assert away.height > 0 and (away["is_home_offense"] == False).all() and away["start_score_off"].null_count() == 0
    # a period's first possession whose first row comes late still runs from the period's opening clock
    first = out.sort("start_order_index").filter(pl.col("game_id") == game).row(0, named=True)
    late = poss.with_columns(
        pl.when((pl.col("game_id") == game) & (pl.col("start_order_index") == first["start_order_index"]))
        .then(pl.col("start_seconds_remaining") - 10)
        .otherwise(pl.col("start_seconds_remaining"))
        .alias("start_seconds_remaining")
    )
    again = nba_possessions_canonical(late, pbp).filter(
        (pl.col("game_id") == game) & (pl.col("start_order_index") == first["start_order_index"])
    )
    assert again["duration_seconds"][0] == first["duration_seconds"]
    with pytest.raises(ValueError, match="pbp is missing"):
        nba_possessions_canonical(poss, pbp.drop("score_home"))


def _null_last_of_two_periods(poss: pl.DataFrame) -> tuple[pl.DataFrame, pl.Expr]:
    """``poss`` with the order range of two periods' last possessions nulled: they have no successor in the period."""
    last = poss.group_by("game_id", "period").agg(pl.col("start_order_index").max()).sort("game_id", "period").head(2)
    hit = pl.struct("game_id", "period", "start_order_index").is_in(last.to_struct().implode())
    nulled = poss.with_columns(
        *(pl.when(hit).then(None).otherwise(pl.col(c)).alias(c) for c in ("start_order_index", "end_order_index"))
    )
    return nulled, hit


def test_a_possession_without_an_order_range(case: tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame]) -> None:
    # two such possessions used to explode to two null order_index rows and raise "cover the same order_index"
    poss, pbp, out = case
    nulled, hit = _null_last_of_two_periods(poss)
    got = nba_possessions_canonical(nulled, pbp)
    was = poss.select(hit.alias("__hit"))["__hit"]
    assert was.sum() == 2
    assert got.filter(was)["duration_seconds"].null_count() == 2
    assert got.filter(was)["is_assisted"].null_count() == 2
    assert (
        got.filter(was == False)
        .drop("start_order_index", "end_order_index")
        .equals(out.filter(was == False).drop("start_order_index", "end_order_index"))
    )


_EXPECTED_CLASS = {
    **dict.fromkeys(
        (
            "alley oop dunk shot",
            "alley oop layup shot",
            "cutting dunk shot",
            "driving dunk shot",
            "dunk shot",
            "putback dunk shot",
            "reverse dunk shot",
            "running alley oop dunk shot",
            "running dunk shot",
            "slam dunk shot",
            "tip dunk shot",
        ),
        "Dunk",
    ),
    **dict.fromkeys(
        (
            "cutting finger roll layup shot",
            "cutting layup shot",
            "driving finger roll layup shot",
            "driving finger roll shot",
            "driving layup shot",
            "driving reverse layup shot",
            "finger roll layup shot",
            "finger roll shot",
            "layup shot",
            "putback layup shot",
            "reverse layup shot",
            "running finger roll layup shot",
            "running finger roll shot",
            "running layup shot",
            "running reverse layup shot",
            "tip layup shot",
            "tip shot",
        ),
        "Layup",
    ),
    **dict.fromkeys(
        (
            "driving bank hook shot",
            "driving hook shot",
            "hook shot",
            "jump bank hook shot",
            "jump hook shot",
            "running hook shot",
            "turnaround hook shot",
        ),
        "Hook",
    ),
    **dict.fromkeys(
        (
            "driving bank shot",
            "driving floating bank jump shot",
            "driving floating jump shot",
            "fadeaway jump shot",
            "floating jump shot",
            "jump bank shot",
            "jump shot",
            "pullup jump shot",
            "running jump shot",
            "running pull-up jump shot",
            "step back jump shot",
            "turnaround bank shot",
            "turnaround fadeaway bank jump shot",
            "turnaround fadeaway shot",
            "turnaround jump shot",
        ),
        "jumper",
    ),
}


def test_first_shot_type(case: tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame]) -> None:
    poss, pbp, out = case
    classes = {"Three Point Jumper", "Two Point Jumper", "Layup", "Dunk", "Hook"}  # the current NCAA format's
    assert set(out["first_shot_type"].drop_nulls().unique()) <= classes
    if "seconds_to_first_shot" in poss.columns:  # the NBA release's own timing of the first shot agrees
        # (0020000376 is the padded 2001 game of an older build: whole-period possessions with an empty box)
        disagree = out.filter(
            (pl.col("game_id") != "0020000376")
            & (pl.col("first_shot_type").is_null() != pl.col("seconds_to_first_shot").is_null())
        )
        assert disagree.height == 0
    # each possession's first offense attempt, read back from the pbp
    shots = pbp.filter(pl.col("action_type").str.strip_chars().is_in(["Made Shot", "Missed Shot"])).select(
        "game_id", pl.col("order_index").cast(pl.Int64), pl.col("team_id").cast(pl.Int64), "sub_type", "shot_value"
    )
    first = (
        out.select("game_id", "start_order_index", "end_order_index", "offense_team_id", "first_shot_type")
        .join(shots, on="game_id")
        .filter(
            pl.col("order_index").is_between("start_order_index", "end_order_index")
            & (pl.col("team_id") == pl.col("offense_team_id"))
        )
        .sort("order_index")
        .group_by("game_id", "start_order_index", maintain_order=True)
        .first()
    )
    # every sub_type of the fixtures, written out (not the code's own rules): "jumper" goes by shot_value
    kind = first["sub_type"].str.strip_chars().str.to_lowercase()
    unknown = set(kind.to_list()) - set(_EXPECTED_CLASS)
    assert not unknown, unknown
    want = [
        ("Three Point Jumper" if v == 3 else "Two Point Jumper")
        if _EXPECTED_CLASS[k] == "jumper"
        else _EXPECTED_CLASS[k]
        for k, v in zip(kind.to_list(), first["shot_value"].cast(pl.Float64).to_list())
    ]
    assert first["first_shot_type"].to_list() == want


def test_only_the_offenses_attempt_is_the_first_shot(case: tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame]) -> None:
    # every attempt of one possession credited to the defense: it has no first shot of its own any more
    poss, pbp, out = case
    row = out.filter(pl.col("first_shot_type").is_not_null() & (pl.col("game_id") != "0020000376")).row(0, named=True)
    inside = (
        (pl.col("game_id") == row["game_id"])
        & pl.col("order_index").cast(pl.Int64).is_between(row["start_order_index"], row["end_order_index"])
        & pl.col("action_type").str.strip_chars().is_in(["Made Shot", "Missed Shot"])
    )
    moved = pbp.with_columns(
        pl.when(inside)
        .then(pl.lit(row["defense_team_id"]))
        .otherwise(pl.col("team_id"))
        .cast(pbp.schema["team_id"])
        .alias("team_id")
    )
    got = nba_possessions_canonical(poss, moved)
    hit = (pl.col("game_id") == row["game_id"]) & (pl.col("start_order_index") == row["start_order_index"])
    assert got.filter(hit)["first_shot_type"].item() is None


@pytest.mark.parametrize(
    ("sub_type", "want"),
    [
        ("Tip Dunk Shot", "Dunk"),  # dunk before tip
        ("Alley Oop Layup shot", "Dunk"),  # the NCAA's alleyoop is a dunk
        ("Tip Layup Shot", "Layup"),  # its tip-in layup a layup
        ("Putback Layup Shot", "Layup"),
        ("Tip Shot", "Layup"),  # the tip-in before 2016
        ("Driving Finger Roll Layup Shot", "Layup"),
        ("Running Finger Roll Shot", "Layup"),  # a finger roll without "layup" in its name
        ("Driving Bank Hook Shot", "Hook"),
        ("Driving Floating Jump Shot", "Two Point Jumper"),
    ],
)
def test_first_shot_classes(case: tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame], sub_type: str, want: str) -> None:
    # one possession's first offense attempt relabelled: its class follows
    poss, pbp, out = case
    row = out.filter(pl.col("first_shot_type").is_not_null() & (pl.col("game_id") != "0020000376")).row(0, named=True)
    first = (
        pbp.filter(
            (pl.col("game_id") == row["game_id"])
            & pl.col("order_index").cast(pl.Int64).is_between(row["start_order_index"], row["end_order_index"])
            & pl.col("action_type").str.strip_chars().is_in(["Made Shot", "Missed Shot"])
            & (pl.col("team_id").cast(pl.Int64) == row["offense_team_id"])
        )
        .sort("order_index")["order_index"]
        .first()
    )
    hit = (pl.col("game_id") == row["game_id"]) & (pl.col("order_index") == first)
    relabelled = pbp.with_columns(
        pl.when(hit).then(pl.lit(sub_type)).otherwise("sub_type").alias("sub_type"),
        pl.when(hit).then(pl.lit(2)).otherwise(pl.col("shot_value")).cast(pbp.schema["shot_value"]).alias("shot_value"),
    )
    got = nba_possessions_canonical(poss, relabelled)
    mine = (pl.col("game_id") == row["game_id"]) & (pl.col("start_order_index") == row["start_order_index"])
    assert got.filter(mine)["first_shot_type"].item() == want


def test_a_null_action_type_is_no_attempt(case: tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame]) -> None:
    # every attempt of one possession with a null action_type: it has no first shot any more
    poss, pbp, out = case
    row = out.filter(pl.col("first_shot_type").is_not_null() & (pl.col("game_id") != "0020000376")).row(0, named=True)
    hit = (
        (pl.col("game_id") == row["game_id"])
        & pl.col("order_index").cast(pl.Int64).is_between(row["start_order_index"], row["end_order_index"])
        & pl.col("action_type").str.strip_chars().is_in(["Made Shot", "Missed Shot"])
    )
    got = nba_possessions_canonical(
        poss, pbp.with_columns(pl.when(hit).then(None).otherwise("action_type").alias("action_type"))
    )
    mine = (pl.col("game_id") == row["game_id"]) & (pl.col("start_order_index") == row["start_order_index"])
    assert got.filter(mine)["first_shot_type"].item() is None
