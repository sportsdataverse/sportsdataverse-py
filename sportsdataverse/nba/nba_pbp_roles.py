"""The assister, blocker and stealer of each play of a stats.nba.com / stats.wnba.com ``playbyplayv3`` payload.

A v3 action names one person. The feed gives the other one in two places:

* an assist is text in the made shot's description (``"Young 10' Driving Floating Jump Shot (2 PTS) (Collins 1 AST)"``);
* a block or a steal is its own row, with a blank ``actionType``, that carries the missed shot's or the turnover's
  ``actionNumber`` and the blocker's or the stealer's ``personId``.

:func:`play_roles` puts both on the shot's or the turnover's row, under the names the live feed's
``playbyplay`` columns have. On 38 whole games of the NBA, WNBA and G League from 1996-97 to 2026-27, 1,753 of 1,753
assists, 420 of 420 blocks and 674 of 674 steals get a name, and all but seven assists an id. Every id is the box
score's player, apart from the rows in four games that the feed itself files under a second id of the same player, which
the role columns repeat so that they join to ``person_id`` (``tests/nba/test_nba_pbp_roles.py`` holds the numbers).
"""

from __future__ import annotations

from typing import Any

import polars as pl

#: The role columns, in the feed's camelCase, with their dtypes. The parser snake_cases them.
ROLE_COLUMNS: dict[str, type[pl.DataType]] = {
    "assistPersonId": pl.Int64,
    "assistPlayerName": pl.Utf8,
    "blockPersonId": pl.Int64,
    "blockPlayerName": pl.Utf8,
    "stealPersonId": pl.Int64,
    "stealPlayerName": pl.Utf8,
}
#: The action keys read, with the column names the shared play-by-play helpers use.
_READ: dict[str, tuple[str, type[pl.DataType]]] = {
    "actionNumber": ("action_number", pl.Int64),
    "actionType": ("action_type", pl.Utf8),
    "teamId": ("team_id", pl.Int64),
    "personId": ("person_id", pl.Int64),
    "playerName": ("player_name", pl.Utf8),
    "playerNameI": ("player_name_i", pl.Utf8),
    "description": ("description", pl.Utf8),
}

#: The assister's name in a made shot's description. After the points the whole bracket is read, since a few 1998
#: names hold a bracket of their own ("(McCray, Nikki ( 1 AST)").
_ASSIST = (r"\(\d+ PTS\) \((.+) \d+ AST\)", r"\(([^()]+?) \d+ AST\)")

#: What follows the player's name on his own row of a common event: a shot's distance, a rebound, a free throw.
_EVENT = r"^ (?:\d+' |REBOUND |BLOCK |STEAL |Free Throw )"


def _cell(value: Any, dtype: type[pl.DataType]) -> int | str | None:
    """The value as the column's type, null where the feed sent something else (a malformed row never raises)."""
    if dtype == pl.Utf8:
        return value if isinstance(value, str) else None
    if isinstance(value, str) and len(value) < 20 and value.isdecimal():
        value = int(value)
    whole = isinstance(value, int) and not isinstance(value, bool)
    return value if whole and -(2**63) <= value < 2**63 else None


def _paired(df: pl.DataFrame, word: str, targets: tuple[str, ...]) -> pl.DataFrame:
    """Each row's (person, name) from the one ``word`` row that shares its ``action_number``, null elsewhere.

    A number that two ``word`` rows or two target rows share points to no single play, so it pairs nothing.
    """
    kind = pl.col("action_type").fill_null("").str.strip_chars()
    text = pl.col("description").str.extract(rf"^(.+) {word} \(")
    # a team's row carries the team's id as its person: that is nobody, but the text still names a player
    person = pl.when((pl.col("person_id") > 0) & pl.col("person_id").ne_missing(pl.col("team_id"))).then("person_id")
    given = pl.when(pl.col("player_name").fill_null("") != "").then("player_name")
    credits = (
        df.filter(kind == "", text.is_not_null(), pl.col("action_number").is_not_null())
        .select("action_number", _person=person, _name=pl.coalesce(given, text))
        .filter(pl.len().over("action_number") == 1)
    )
    plays = (
        df.filter(kind.is_in(targets))
        .select("action_number", "_row")
        .filter(pl.len().over("action_number") == 1)
        .join(credits, on="action_number", how="inner")
        .select("_row", "_person", "_name")
    )
    return df.select("_row").join(plays, on="_row", how="left", maintain_order="left").select("_person", "_name")


def _by_own_rows(df: pl.DataFrame, name: pl.Series, person: pl.Series) -> pl.Series:
    """``person`` with its gaps filled by the one teammate whose own rows open with the assister's name.

    ``player_name`` is the name of today, the description the name of the day: Enes Freedom's 2018 rows read
    "Kanter REBOUND (Off:1 Def:0)". Only rows with the event straight after the name count, since "Smith Jr." and
    "Smith Davis" are not "Smith". A name that opens two teammates' rows stays null, and so does one the feed lists
    for another teammate, whichever rows he has: two Smiths, one with nothing but a foul, are still two.
    """
    asked = df.select("_row", "team_id", _name=name, _known=person).filter(
        pl.col("_known").is_null(), pl.col("_name").is_not_null()
    )
    own = df.filter(pl.col("person_id") > 0, pl.col("person_id") != pl.col("team_id")).select(
        "team_id", "person_id", "player_name", _text=pl.col("description").str.strip_prefix("MISS ")
    )
    opens = (pl.col("_rest") != pl.col("_text")) & pl.col("_rest").str.contains(_EVENT)
    found = (
        asked.join(own, on="team_id")
        .with_columns(_rest=pl.col("_text").str.strip_prefix(pl.col("_name")))
        .filter(opens | (pl.col("player_name") == pl.col("_name")))
        .group_by("_row")
        .agg(pl.col("person_id").unique())
        .filter(pl.col("person_id").list.len() == 1)
        .select("_row", _found=pl.col("person_id").list.first())
    )
    filled = df.select("_row").join(found, on="_row", how="left", maintain_order="left")["_found"]
    return person.fill_null(filled)


def play_roles(actions: list[dict[str, Any]]) -> pl.DataFrame:
    """The assister, blocker and stealer of each action of one ``playbyplayv3`` game.

    An id is given only where the payload settles it. The assister is the one teammate of the shooter whom the
    description's name points to; two teammates who write their names the same way give a null id and keep the
    name. The blocker and the stealer are the paired row's own person. Where that row has none (a block on a team
    heave, since 2025-26), it is the one player of the game listed under the name in the text, else a null id.

    Args:
        actions: The payload's ``game.actions``, one game's.

    Returns:
        One row per action, in the order given.

        |column            |type |description                                                                    |
        |:-----------------|:----|:------------------------------------------------------------------------------|
        |assistPersonId    |int  |Id of the player who assisted the made shot; null when none or not settled.    |
        |assistPlayerName  |str  |The assister's name as the description writes it.                              |
        |blockPersonId     |int  |Id of the player who blocked the missed shot.                                  |
        |blockPlayerName   |str  |The blocker's name.                                                            |
        |stealPersonId     |int  |Id of the player whose steal made the turnover.                                |
        |stealPlayerName   |str  |The stealer's name.                                                            |

    Example:
        From a payload already fetched::

            from sportsdataverse.nba import nba_stats
            from sportsdataverse.nba.nba_pbp_roles import play_roles

            raw = nba_stats.nba_stats_playbyplayv3(game_id="0022200001", return_parsed=False)
            play_roles(raw["game"]["actions"])
    """
    from sportsdataverse.nba.nba_enhanced_pbp import _name_heave_blockers
    from sportsdataverse.nba.nba_pbp_canonical import _assister_ids

    df = pl.DataFrame(
        {
            name: pl.Series(name, [_cell(a.get(key), dtype) for a in actions], dtype=dtype)
            for key, (name, dtype) in _READ.items()
        }
    ).with_columns(pl.lit("").alias("game_id"), pl.int_range(pl.len()).alias("_row"))
    assister = df.select(
        pl.when(pl.col("action_type").str.strip_chars() == "Made Shot").then(
            pl.coalesce(pl.col("description").str.extract(p, 1) for p in _ASSIST)
        )
    ).to_series()
    assister_id = _by_own_rows(df, assister, _assister_ids(df, assister))
    # nobody assists himself: the name is then a teammate's who has no row of his own
    assister_id = assister_id.set(assister_id == df["person_id"], None)
    named = _name_heave_blockers(df)
    block, steal = _paired(named, "BLOCK", ("Missed Shot", "Heave")), _paired(named, "STEAL", ("Turnover",))
    values = (assister_id, assister, *block.get_columns(), *steal.get_columns())
    return pl.DataFrame(
        [s.cast(dtype).alias(name) for s, (name, dtype) in zip(values, ROLE_COLUMNS.items(), strict=True)]
    )
