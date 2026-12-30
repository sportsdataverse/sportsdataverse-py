"""ESPN soccer parsers — tidy polars frames for the soccer endpoint family.

Contract (shared with the universal parsers): return a polars.DataFrame by default,
pandas when return_as_pandas=True; empty/malformed payloads return a zero-row frame
(never raise); columns are snake_cased.
"""

from __future__ import annotations

import re
import unicodedata
import warnings
from typing import Any

import pandas as pd
import polars as pl

from sportsdataverse._codegen_runtime import _documented_empty, _pandas_ids
from sportsdataverse._common_espn_parsers import _ids_int64
from sportsdataverse.dl_utils import underscore
from sportsdataverse.errors import _SHAPE_ERRORS, _object_rows, _warn_schema_drift

# One malformed section can be empty while the rest of the summary remains
# usable. Operational failures must reach the caller for retry or diagnosis.
_SECTION_ERRORS = (*_SHAPE_ERRORS, pl.exceptions.PolarsError, OverflowError)


def _out(df: pl.DataFrame, return_as_pandas: bool) -> pl.DataFrame | pd.DataFrame:
    """``df`` with every ``id`` / ``*_id`` column as ``Int64``, as polars or pandas (nullable ``Int64``)."""
    df = _ids_int64(df)
    return _pandas_ids(df) if return_as_pandas else df


def _competitor(comp: dict, home_away: str) -> dict:
    for competitor in comp.get("competitors", []) or []:
        if isinstance(competitor, dict) and competitor.get("homeAway") == home_away:
            return competitor
    return {}


def parse_soccer_standings(payload: Any, *, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Parse an ESPN soccer standings payload into a tidy flat DataFrame.

    Each row is one team in one group/conference. The ``group`` column holds
    the child (group/conference) name so multi-group leagues (MLS, World Cup
    groups) can be filtered directly.

    Args:
        payload: Raw dict from an ESPN ``standings`` endpoint response.
        return_as_pandas: When True, return a :class:`pandas.DataFrame` instead.

    Returns:
        pl.DataFrame or pd.DataFrame — zero rows when payload is empty/malformed.

    Example:
        Quick start::

            from sportsdataverse.soccer import espn_soccer_standings
            df = espn_soccer_standings(league="eng.1", return_parsed=True)
            print(df.shape)
    """
    children = (payload or {}).get("children") if isinstance(payload, dict) else None
    rows: list[dict] = []
    for child in children or []:
        group = child.get("name")
        standings_block = child.get("standings", {})
        entries = standings_block.get("entries") or []
        for entry in entries:
            team = entry.get("team") or {}
            note = entry.get("note") or {}
            row: dict = {
                "group": group,
                "team": team.get("displayName"),
                "team_id": team.get("id"),
                "team_abbreviation": team.get("abbreviation"),
                "note": note.get("description") if isinstance(note, dict) else None,
            }
            for stat in entry.get("stats") or []:
                col = underscore(stat["name"])
                val = stat.get("value")
                if val is None:
                    val = stat.get("displayValue")
                row[col] = val
            rows.append(row)
    if not rows:
        return _out(pl.DataFrame(), return_as_pandas)
    return _out(pl.DataFrame(rows, infer_schema_length=None), return_as_pandas)


def _tournament(season_label: str | None) -> str | None:
    """``"apertura"`` / ``"clausura"`` from an ESPN season-type slug or name, else None.

    Liga MX (and other split-season leagues) crown two champions per ESPN season id;
    the season ``types`` list is ESPN's only discriminator (``torneo-apertura``,
    ``apertura-2024-quarterfinals``, ``Clausura 2025 - Finals``), see
    rules/ligamx.yaml#ligamx-1996-two-short-tournaments-per-season. Single-tournament
    leagues carry neither word and get null.
    """
    label = (season_label or "").lower()
    # ponytail: the 1996-2002 Invierno/Verano names are not mapped; ESPN mex.1 data starts 2000-01
    # and no season-type slug with them has been captured.
    for name in ("apertura", "clausura"):
        if name in label:
            return name
    return None


@_documented_empty("scoreboard")
def parse_soccer_scoreboard(payload: Any, *, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    events = (payload or {}).get("events") if isinstance(payload, dict) else None
    rows = []
    for ev in events or []:
        if not ev.get("id"):  # an empty board can be [{}], not []
            continue
        comp = (ev.get("competitions") or [{}])[0]
        home, away = _competitor(comp, "home"), _competitor(comp, "away")
        season = ev.get("season") or {}
        rows.append(
            {
                "event_id": ev.get("id"),
                "date": ev.get("date"),
                "name": ev.get("name"),
                "short_name": ev.get("shortName"),
                "season_type": season.get("type"),
                "season_slug": season.get("slug"),
                "tournament": _tournament(season.get("slug")),
                "home_team": (home.get("team") or {}).get("displayName"),
                "home_team_id": (home.get("team") or {}).get("id"),
                "home_score": home.get("score"),
                "away_team": (away.get("team") or {}).get("displayName"),
                "away_team_id": (away.get("team") or {}).get("id"),
                "away_score": away.get("score"),
                "status": ((ev.get("status") or {}).get("type") or {}).get("name"),
                "venue": (comp.get("venue") or {}).get("fullName"),
            }
        )
    if not rows:
        return _out(pl.DataFrame(), return_as_pandas)
    return _out(pl.DataFrame(rows), return_as_pandas)


# ---------------------------------------------------------------------------
# Soccer summary dispatcher
# ---------------------------------------------------------------------------


def _stringify_lists(rows: list[dict]) -> list[dict]:
    """Stringify any list-valued cells so polars accepts the frame."""
    out = []
    for row in rows:
        out.append({k: str(v) if isinstance(v, list) else v for k, v in row.items()})
    return out


def _build_header(payload: dict) -> pl.DataFrame:
    try:
        hd = payload.get("header") or {}
        if not hd:
            return pl.DataFrame()
        row: dict = {
            "id": hd.get("id"),
            "uid": hd.get("uid"),
            "time_valid": hd.get("timeValid"),
        }
        season = hd.get("season") or {}
        row["season_year"] = season.get("year")
        row["season_type"] = season.get("type")
        row["season_slug"] = season.get("slug")
        # the summary header carries the season-type NAME ("2024-25 Liga BBVA MX, Torneo Apertura"), not the slug
        row["tournament"] = _tournament(season.get("name") or season.get("slug"))
        league = hd.get("league") or {}
        row["league_id"] = league.get("id")
        row["league_name"] = league.get("name")
        row["league_abbreviation"] = league.get("abbreviation")
        comps = hd.get("competitions") or []
        if comps:
            comp = comps[0]
            row["competition_id"] = comp.get("id")
            row["competition_date"] = comp.get("date")
            row["neutral_site"] = comp.get("neutralSite")
            status = comp.get("status") or {}
            status_type = status.get("type") or {}
            row["status_name"] = status_type.get("name")
            row["status_description"] = status_type.get("description")
            row["status_state"] = status_type.get("state")
            row["status_completed"] = status_type.get("completed")
            row["is_final"] = comp.get("isFinal")  # "is this the competition's final", not "is it over"
        return pl.DataFrame([row])
    except _SECTION_ERRORS as exc:
        _warn_schema_drift("soccer.header", exc)
        return pl.DataFrame()


# the player box ESPN carries on each roster entry (``roster[].stats[]``)
_PLAYER_STATS = {
    "appearances": "appearances",
    "sub_ins": "subIns",
    "total_goals": "totalGoals",
    "goal_assists": "goalAssists",
    "own_goals": "ownGoals",
    "total_shots": "totalShots",
    "shots_on_target": "shotsOnTarget",
    "offsides": "offsides",
    "fouls_committed": "foulsCommitted",
    "fouls_suffered": "foulsSuffered",
    "yellow_cards": "yellowCards",
    "red_cards": "redCards",
    "saves": "saves",
    "shots_faced": "shotsFaced",
    "goals_conceded": "goalsConceded",
}


def _build_lineups(payload: dict) -> pl.DataFrame:
    try:
        rosters = payload.get("rosters") or []
        rows = []
        for entry in rosters:
            team = entry.get("team") or {}
            team_id = team.get("id")
            home_away = entry.get("homeAway")
            for player in entry.get("roster") or []:
                athlete = player.get("athlete") or {}
                pos = player.get("position") or {}
                stats = {st.get("name"): st.get("value") for st in _dicts(player.get("stats"))}
                rows.append(
                    {
                        "team_id": team_id,
                        "home_away": home_away,
                        "athlete": athlete.get("displayName"),
                        "athlete_id": athlete.get("id"),
                        "position": pos.get("abbreviation"),
                        "starter": player.get("starter"),
                        "jersey": player.get("jersey"),
                        "formation_place": player.get("formationPlace"),
                        "subbed_in": player.get("subbedIn"),
                        "subbed_out": player.get("subbedOut"),
                        **{col: _stat_count(stats.get(name)) for col, name in _PLAYER_STATS.items()},
                    }
                )
        if not rows:
            return pl.DataFrame()
        return pl.DataFrame(_stringify_lists(rows), infer_schema_length=None).with_columns(
            pl.col(list(_PLAYER_STATS)).cast(pl.Int64)
        )
    except _SECTION_ERRORS as exc:
        _warn_schema_drift("soccer.lineups", exc)
        return pl.DataFrame()


_COORD_KEYS = {
    "field_position_x": "fieldPositionX",
    "field_position_y": "fieldPositionY",
    "field_position2_x": "fieldPosition2X",
    "field_position2_y": "fieldPosition2Y",
    "goal_position_x": "goalPositionX",
    "goal_position_y": "goalPositionY",
}


def _coords(block: dict) -> dict:
    """Six ESPN pitch-coordinate fields from an event/play block (None stays None)."""
    return {col: block.get(key) for col, key in _COORD_KEYS.items()}


_COORD_PAIRS = (
    ("field_position_x", "field_position_y"),
    ("field_position2_x", "field_position2_y"),
    ("goal_position_x", "goal_position_y"),
)


def _float_coords(df: pl.DataFrame) -> pl.DataFrame:
    # All-null columns would otherwise infer the Null dtype. ESPN emits (0.0, 0.0) for an
    # UNLOCATED event (every commentary row before a competition's located era, and single
    # unlocated rows after it); a real event at the exact corner origin does not occur, so the
    # pair is nulled rather than passed through as a position
    # (rule epl-2009-espn-commentary-coverage-start).
    out = df.with_columns(pl.col(list(_COORD_KEYS)).cast(pl.Float64))
    unlocated = [(pl.col(x) == 0.0) & (pl.col(y) == 0.0) for x, y in _COORD_PAIRS]
    return out.with_columns(
        [
            pl.when(mask).then(None).otherwise(pl.col(c)).alias(c)
            for mask, (x, y) in zip(unlocated, _COORD_PAIRS, strict=False)
            for c in (x, y)
        ]
    )


def _strip_strings(df: pl.DataFrame) -> pl.DataFrame:
    # ESPN athlete / team displayNames carry trailing spaces in some seasons ("Caiuby ", "Adrián ");
    # a join or group-by on the raw value silently splits one player in two
    # (rules/epl.yaml#epl-2002-espn-athlete-names-trailing-space).
    if df.height == 0 or not any(dt == pl.Utf8 for dt in df.schema.values()):
        return df
    return df.with_columns(pl.col(pl.Utf8).str.strip_chars())


def _build_key_events(payload: dict) -> pl.DataFrame:
    try:
        events = payload.get("keyEvents") or []
        rows = []
        for ev in events:
            type_block = ev.get("type") or {}
            clock_block = ev.get("clock") or {}
            team_block = ev.get("team") or {}
            participants = ev.get("participants") or []
            primary, second = _participant(participants, 0), _participant(participants, 1)
            rows.append(
                {
                    "id": ev.get("id"),
                    "type": type_block.get("text"),
                    "type_id": type_block.get("id"),
                    "type_slug": type_block.get("type"),
                    "text": ev.get("text"),
                    "short_text": ev.get("shortText"),
                    "clock": clock_block.get("displayValue"),
                    "clock_value": clock_block.get("value"),
                    "period": (ev.get("period") or {}).get("number"),
                    "team_id": team_block.get("id"),
                    "team_name": team_block.get("displayName"),
                    "scoring_play": ev.get("scoringPlay"),
                    **_coords(ev),
                    "source_id": (ev.get("source") or {}).get("id"),
                    "source_description": (ev.get("source") or {}).get("description"),
                    "athlete_id": primary.get("id"),
                    "athlete_name": primary.get("displayName"),
                    "athlete2_id": second.get("id"),
                    "athlete2_name": second.get("displayName"),
                    "wallclock": ev.get("wallclock"),
                }
            )
        if not rows:
            return pl.DataFrame()
        return _float_coords(pl.DataFrame(_stringify_lists(rows), infer_schema_length=None)).with_columns(
            pl.col("athlete2_id", "athlete2_name").cast(pl.Utf8)
        )
    except _SECTION_ERRORS as exc:
        _warn_schema_drift("soccer.key_events", exc)
        return pl.DataFrame()


def _build_team_stats(payload: dict) -> pl.DataFrame:
    try:
        bx = payload.get("boxscore") or {}
        teams = bx.get("teams") or []
        rows = []
        for t in teams:
            team = t.get("team") or {}
            row: dict = {
                "team_id": team.get("id"),
                "team_name": team.get("displayName"),
                "team_abbreviation": team.get("abbreviation"),
                "home_away": t.get("homeAway"),
            }
            for stat in t.get("statistics") or []:
                col = underscore(stat["name"])
                val = stat.get("displayValue")
                if val is None:
                    val = stat.get("value")
                row[col] = val
            rows.append(row)
        if not rows:
            return pl.DataFrame()
        return pl.DataFrame(_stringify_lists(rows), infer_schema_length=None)
    except _SECTION_ERRORS as exc:
        _warn_schema_drift("soccer.team_stats", exc)
        return pl.DataFrame()


def _dict(value: Any) -> dict:
    return value if isinstance(value, dict) else {}


def _dicts(value: Any) -> list[dict]:
    """The dict entries of a list; one broken entry does not cost the section its other rows."""
    return [v for v in value if isinstance(v, dict)] if isinstance(value, list) else []


def _participant(participants: Any, i: int) -> dict:
    """The athlete ESPN lists at position ``i`` of a play, ``{}`` when there is none."""
    entry = participants[i] if isinstance(participants, list) and len(participants) > i else None
    return _dict(_dict(entry).get("athlete"))


_WHO = r"(?P<p>[^()]+?) \((?P<t>.+?)\)"  # "Player (Club)"; club names hold dots and digits ("1. FC Köln")
# a club before a full stop, dots of its own included: "1. FC Köln", "St. Louis CITY SC", "D.C. United"
_CLUB = r"(?P<t>(?:[^.]*?\b(?:1|St|(?:\w\.)+\w)\. )?.+?)"
_FROM = r"(?:.*?Assisted by (?P<p2>[^()]+?)(?= with an? | following | after | from |(?<!\b\w)\.|$))?"  # "K. Su Gyong"
_SCORE = (
    r".*?, .*? \d+(?: ?\(\d+\))?\. +"  # " Lyon 1, FC Schalke 04 0. ": past the comma, up to the second club's goals
)
# ESPN's commentary wording (2002 on) -> (slug, which participant is the row's player, which its second player).
# Slugs are ESPN's own play-type slugs; ``free-kick-won`` is ours, for the row that shares its play with the foul.
# The text of a foul or free kick names one player, so the other one comes from the play.
# A participant index of None means ESPN does not list that player: an offside play lists only the passer.
_COMMENTARY_FORMS = [
    (re.compile(rx), slug, first, second)
    for rx, slug, first, second in [
        (rf"^Goal!{_SCORE}{_WHO} converts the penalty", "penalty---scored", 0, None),
        (rf"^Goal!{_SCORE}{_WHO}{_FROM}", "goal", 0, 1),
        (rf"^Own Goal by (?P<p>[^()]+?), {_CLUB}\. ", "own-goal", 0, None),
        (rf"^Penalty saved[!.] +{_WHO}", "penalty---saved", 0, None),
        (rf"^Penalty missed[!.]? +(?:Bad penalty by |Still .*?! +|Still{_SCORE})?{_WHO}", "penalty---missed", 0, None),
        (rf"^Penalty conceded by {_WHO}", "foul", 0, 1),
        (rf"^Penalty {_CLUB}\. +(?P<p>[^()]+?) draws a foul", "free-kick-won", 1, 0),
        (rf"^Attempt saved\. +{_WHO}{_FROM}", "shot-on-target", 0, 1),
        (rf"^Attempt missed\. +{_WHO}{_FROM}", "shot-off-target", 0, 1),
        (rf"^Attempt blocked\. +{_WHO}{_FROM}", "shot-blocked", 0, 1),
        (rf"^{_WHO} hits the {_FROM}", "shot-hit-woodwork", 0, 1),
        (rf"^(?:Foul|Dangerous play) by {_WHO}", "foul", 0, 1),
        (rf"^Hand ?ball by {_WHO}", "handball", 0, None),
        (rf"^{_WHO} wins a free kick", "free-kick-won", 1, 0),
        (r"^\((?P<t>[^()]+)\) wins a free kick", "free-kick-won", None, 0),  # a few rows name only the club
        (
            rf"^Corner, *{_CLUB}\.(?: +Conceded by (?P<p>[^()]+?)\.?)?$",
            "corner-awarded",
            None,
            None,
        ),
        (
            rf"^Offside, *{_CLUB}\. +(?P<p2>[^()]+?) tries a through ball, but (?P<p>[^()]+?) is caught",
            "offside",
            None,
            0,
        ),
        (rf"^Offside, *{_CLUB}\. +(?P<p>[^()]+?) is caught", "offside", None, None),
        (
            rf"^Substitution, *{_CLUB}\. +(?P<p>[^()]+?)(?: (?:goalkeeper|defender|midfielder|forward|substitute))?"
            r" replaces (?P<p2>[^()]+?)(?: because of an injury)?\.?$",
            "substitution",
            0,
            1,
        ),
        (rf"^Second yellow card to {_WHO}", "red-card", 0, None),
        (rf"^{_WHO} is shown the yellow card", "yellow-card", 0, None),
        (rf"^{_WHO} is shown the red card", "red-card", 0, None),
        (rf"^Delay in match (?:because of an injury )?(?!because ){_WHO}", "start-delay", 0, None),
    ]
]


# Play types, besides the wording's own, that ESPN hangs a row on: a free kick won shares the foul's play.
_SHARED_PLAYS = {"free-kick-won": ("foul",), "shot-off-target": ("free-kick",)}
# lines about the match that name no player
_MATCH_LINE = re.compile(r"^(?:Delay |Match |Penalty Shootout |(?:First|Second) Half|Lineups |Fourth official|Game )")
_PARTICLES = frozenset("da das de del den der di do dos du el la le van von".split())


# letters NFKD leaves whole: ESPN writes "Bodø/Glimt" in the text and "Bodo/Glimt" in the header
_NAME_FOLD = str.maketrans({"đ": "d", "ð": "d", "ø": "o", "ł": "l", "æ": "ae", "œ": "oe", "\u0131": "i"})


def _name_key(name: Any) -> str:
    """Letters and digits only, no case or accents: ``"Özil "`` and ``"Ozil"`` are one player."""
    folded = unicodedata.normalize("NFKD", str(name or "")).casefold().translate(_NAME_FOLD)
    return "".join(c for c in folded if c.isalnum())


def _shares_name(a: Any, b: Any) -> bool:
    """One player spelled two ways: "Chris Durkin" and "Christopher Durkin", but not "Luis Suárez" and "Luis García"."""
    one, two = (
        [w for w in map(_name_key, re.split(r"[\s-]+", str(n or ""))) if w and w not in _PARTICLES] for n in (a, b)
    )
    common = set(one) & set(two)
    return bool(common) and (min(len(one), len(two)) == 1 or common != {one[0]} or common != {two[0]})


def _stat_count(value: Any) -> int | None:
    """A box score count as an int; None for "-" and other text."""
    try:
        return int(float(value))
    except (TypeError, ValueError, OverflowError):
        return None


def _read_form(text: Any) -> tuple:
    """``(names, slug, i, j)`` of the first ``_COMMENTARY_FORMS`` wording the text fits; names None when none does."""
    line = " ".join(str(text or "").split())
    for rx, form, i, j in _COMMENTARY_FORMS:
        m = rx.search(line)
        if m:
            return m.groupdict(), form, i, j
    return None, None, None, None


def _summary_teams(payload: dict, items: list[dict]) -> list[tuple[dict, set[str]]]:
    comps = _dicts(_dict(payload.get("header")).get("competitions"))
    teams = [_dict(c.get("team")) for c in _dicts(comps[0].get("competitors"))] if comps else []
    names = ("displayName", "shortDisplayName", "name", "location", "nickname")
    known = [(t, {_name_key(t.get(k)) for k in names} - {""}) for t in teams]
    # The text can spell a club its own way ("Los Angeles Football Club" for LAFC, "1. FC Köln" for FC Cologne).
    # When it names one club we know and one we do not, the second is the other side.
    said = {(_read_form(item.get("text"))[0] or {}).get("t") for item in items} - {None}
    matched = [t for t, _ in known if any(_match_team(n, known) is t for n in said)]
    unknown = {_name_key(n) for n in said if not _match_team(n, known)}
    if len(known) == 2 and len(matched) == len(unknown) == 1:
        next(keys for t, keys in known if t is not matched[0]).update(unknown)
    return known


def _match_team(name: Any, teams: list[tuple[dict, set[str]]]) -> dict:
    """The one of the two clubs a commentary row names; ``{}`` when that is not clear."""
    key = _name_key(name)
    if not key:
        return {}
    for same in (lambda n: n == key, lambda n: n in key or key in n):
        hit = [t for t, names in teams if any(same(n) for n in names)]
        if len(hit) == 1:
            return hit[0]
    return {}


def _same_athlete(a: dict, b: dict) -> bool:
    return bool(a) and (a == b or (a.get("id") is not None and a.get("id") == b.get("id")))


class _Lineups:
    """Player ids of one match by name and club, from the lineups and from what its own rows have settled."""

    def __init__(self, payload: dict) -> None:
        self._club: dict[Any, Any] = {}
        self._by_name: dict[str, dict[Any, dict]] = {}
        self._spelled: dict[tuple, dict[Any, dict]] = {}
        for entry in _dicts(payload.get("rosters")):
            club = _dict(entry.get("team")).get("id")
            for p in _dicts(entry.get("roster")):
                athlete = _dict(p.get("athlete"))
                if isinstance(athlete.get("id"), (str, int)):  # by id: ESPN lists some players twice
                    self._club[athlete["id"]] = club
                    self._by_name.setdefault(_name_key(athlete.get("displayName")), {})[athlete["id"]] = athlete

    def may_play_for(self, athlete: dict, club: Any) -> bool:
        """False when the lineups have the player in the other club."""
        theirs = self._club.get(athlete["id"]) if isinstance(athlete.get("id"), (str, int)) else None
        return club is None or theirs is None or theirs == club

    def find(self, name: Any, club: Any = None) -> dict:
        """The one player of that name, in ``club`` when it is known; ``{}`` when there is none or more than one."""
        found = [a for a in (self._by_name.get(_name_key(name)) or {}).values() if self.may_play_for(a, club)]
        return found[0] if len(found) == 1 else {}

    def learn(self, name: Any, club: Any, athlete: dict) -> None:
        """Remember that this match spells ``athlete`` as ``name``."""
        if club is not None and isinstance(athlete.get("id"), (str, int)):
            self._spelled.setdefault((_name_key(name), club), {})[athlete["id"]] = athlete

    def recall(self, name: Any, club: Any) -> dict:
        found = self._spelled.get((_name_key(name), club)) or {}
        return next(iter(found.values())) if len(found) == 1 else {}

    def known(self, athlete: dict) -> dict:
        """The athlete of a play with an id: most plays list a player by name only, and the lineup has the id."""
        return athlete if athlete.get("id") else self.find(athlete.get("displayName")) or athlete

    def player(self, name: Any, club: Any, listed: list[dict], expected: dict) -> dict:
        """Who a row means by ``name``: a player its play lists, else one of the lineups, else the bare name.

        ``expected`` is the play's player at the place the row's wording gives ``name``, ``{}`` when the play is
        not of the row's kind.
        """
        key = _name_key(name)
        named = [a for a in listed if _name_key(a.get("displayName")) == key and self.may_play_for(a, club)]
        if named and all(_same_athlete(a, named[0]) for a in named):
            return named[0] if named[0].get("id") else self.find(name, club) or named[0]
        if named:  # two players of one name in one play: their order tells them apart
            return expected if expected in named else {"displayName": name}
        if self.find(name, club):
            return self.find(name, club)
        if _shares_name(name, expected.get("displayName")) and self.may_play_for(expected, club):
            self.learn(name, club, expected)
            return expected
        return self.recall(name, club) or {"displayName": name}


# the wording of the row that names the other player of a foul
_PAIRED_FORMS = {"foul": ("free-kick-won",), "handball": ("free-kick-won",), "free-kick-won": ("foul", "handball")}


def _other_halves(items: list[dict], n: int) -> list[int]:
    """The rows next to row ``n`` that can be the other half of its foul: same second, other club.

    A shared play is weaker evidence than the time: many matches of 2012 and 2013 hang every foul of a minute on
    one play, or number the plays one row off. It only joins rows a few seconds apart.
    """

    def moment(m: int) -> tuple:
        return _dict(items[m].get("play")).get("id"), _dict(items[m].get("time")).get("value")

    said, form, _, _ = _read_form(items[n].get("text"))
    play_id, when = moment(n)
    if play_id is None or form not in _PAIRED_FORMS or not isinstance(when, (int, float)):
        return []
    halves = []
    for m in (n - 1, n + 1):
        if not 0 <= m < len(items):
            continue
        other_play, then = moment(m)
        if other_play is None or not isinstance(then, (int, float)):
            continue
        if then != when and (other_play != play_id or abs(then - when) > 3):
            continue
        other, other_form, _, _ = _read_form(items[m].get("text"))
        if other_form in _PAIRED_FORMS[form] and _name_key(other["t"]) != _name_key(said["t"]):
            halves.append(m)
    return halves


def _paired_row(items: list[dict], n: int) -> str | None:
    """Who the other half of a foul names, when the two rows can only belong to each other."""
    halves = _other_halves(items, n)
    if _read_form(items[n].get("text"))[1] == "handball":  # nobody was fouled
        return None
    if len(halves) == 1 and _other_halves(items, halves[0]) == [n]:
        fields = _read_form(items[halves[0]].get("text"))[0]
        player = fields.get("p") if fields else None
        return player if isinstance(player, str) else None
    return None


def _read_people(
    said: dict, form: str, listed: list, places: tuple, teams: list, lineups: _Lineups, paired: str | None
) -> tuple[dict, dict, dict]:
    """Team, first and second player of a row whose wording we know.

    ``places`` are the positions of the row's two players in ``listed``, the play's players; both None when the
    play is not of the row's kind.
    """
    at_first, at_second = (listed[i] if i is not None and i < len(listed) else {} for i in places)
    team = _match_team(said["t"], teams) or {"displayName": said["t"]}
    other: dict = next((t for t, _ in teams if t.get("id") != team.get("id")), {}) if team.get("id") else {}
    # a corner names the player who conceded it, of the other club than the one that takes it
    club = (other if form == "corner-awarded" else team).get("id")
    first = lineups.player(said["p"], club, listed, at_first) if said.get("p") else {}
    second: dict = {}
    if "p2" in said:
        second = lineups.player(said["p2"], team.get("id"), listed, at_second) if said["p2"] else {}
    elif paired:
        second = lineups.player(paired, other.get("id"), listed, at_second)
    elif _same_athlete(first, at_first) and not _same_athlete(first, at_second):
        # a foul row's text names one player; the play lists both, if it is this row's play
        second = at_second if lineups.may_play_for(at_second, other.get("id")) else {}
    # the text of an own goal names the scorer's club; ESPN credits the other one, as key_events does
    return (other if form == "own-goal" else team), first, second


def _read_commentary(text: Any, play: dict, teams: list, lineups: _Lineups, paired: str | None = None) -> dict:
    """Event, team and players of one commentary row, as its text states them.

    ESPN's ``play`` block is not enough: a foul and the free kick it gives share one play, whose
    first participant is the fouler; a corner play is as often the conceding side's; an offside play
    lists the passer, not the player caught; and rows of the older seasons have no play at all.
    In many matches of 2012 and 2013 the play belongs to another event altogether.

    Ids come from the player of that name in the play or the match lineups. The play's player of another
    spelling counts only when the play is of the row's kind; otherwise the name stands without an id.
    ``paired`` is the other player of a foul, when a neighboring row names one (:func:`_paired_row`).
    A row in wording we do not know takes its play's event and players, but a line about the match (a half, a
    delay) never takes a player from it.
    """
    participants = play.get("participants")
    count = len(participants) if isinstance(participants, list) else 0
    listed = [lineups.known(_participant(participants, i)) for i in range(count)]
    kind = _dict(play.get("type")).get("type")
    slug = kind if isinstance(kind, str) else None
    said, form, i, j = _read_form(text)
    if said:
        fits = (slug or "").startswith((form.split("---")[0], *_SHARED_PLAYS.get(form, ())))
        team, first, second = _read_people(said, form, listed, (i, j) if fits else (None, None), teams, lineups, paired)
        slug = slug if (slug or "").startswith(form) else form  # keep ESPN's finer "goal---header"
    elif any(listed) and _MATCH_LINE.match(str(text or "").strip()):
        first, second, team, slug = {}, {}, {}, None  # "Second Half begins", on the play of a foul
    else:
        first, second = (*listed, {}, {})[:2]
        team = _dict(play.get("team"))
        team = team if team.get("id") else _match_team(team.get("displayName"), teams) or team
    return {
        "event_slug": slug,
        "team_id": team.get("id"),
        "team_name": team.get("displayName"),
        "athlete_id": first.get("id"),
        "athlete_name": first.get("displayName"),
        "athlete2_id": second.get("id"),
        "athlete2_name": second.get("displayName"),
    }


_COMMENTARY_TEXT_COLS = [
    "event_slug",
    "team_id",
    "team_name",
    "athlete_id",
    "athlete_name",
    "athlete2_id",
    "athlete2_name",
]


def _build_commentary(payload: dict) -> pl.DataFrame:
    try:
        items = _dicts(payload.get("commentary"))
        rows = []
        teams, lineups = _summary_teams(payload, items), _Lineups(payload)
        # Foul pairs depend only on the original sequence, independent of the lineup lookup.
        pairs = [_paired_row(items, n) for n in range(len(items))]

        # twice: a spelling the lineup lacks gets its id from any row of the match whose play settles it
        def decode(n: int, item: dict) -> dict:
            return _read_commentary(item.get("text"), _dict(item.get("play")), teams, lineups, pairs[n])

        for n, item in enumerate(items):
            decode(n, item)
        for n, item in enumerate(items):
            said = decode(n, item)
            time_block, play = _dict(item.get("time")), _dict(item.get("play"))
            type_block, clock_block = _dict(play.get("type")), _dict(play.get("clock"))
            rows.append(
                {
                    "sequence": item.get("sequence"),
                    "time_display": time_block.get("displayValue"),
                    "time_value": time_block.get("value"),
                    "text": item.get("text"),
                    "play_id": play.get("id"),
                    "play_type": type_block.get("text"),
                    "play_type_id": type_block.get("id"),
                    "play_type_slug": type_block.get("type"),
                    "play_text": play.get("text"),
                    "play_short_text": play.get("shortText"),
                    "period": _dict(play.get("period")).get("number"),
                    "clock": clock_block.get("displayValue"),
                    "clock_value": clock_block.get("value"),
                    "scoring_play": play.get("scoringPlay"),
                    **said,
                    **_coords(play),
                    "wallclock": play.get("wallclock"),
                }
            )
        if not rows:
            return pl.DataFrame()
        return _float_coords(pl.DataFrame(_stringify_lists(rows), infer_schema_length=None)).with_columns(
            pl.col("scoring_play").cast(pl.Boolean), pl.col(_COMMENTARY_TEXT_COLS).cast(pl.Utf8)
        )
    except _SECTION_ERRORS as exc:
        _warn_schema_drift("soccer.commentary", exc)
        return pl.DataFrame()


def _build_leaders(payload: dict) -> pl.DataFrame:
    """Flatten payload["leaders"] — a 2-element list (one per team).

    Each element: {team: {...}, leaders: [{name, displayName, leaders: [athlete entries]}]}.
    Emits one row per (team, category, athlete) triple.
    """
    try:
        team_leaders = payload.get("leaders") or []
        rows = []
        for team_entry in team_leaders:
            team_block = team_entry.get("team") or {}
            team_id = team_block.get("id")
            team_name = team_block.get("displayName")
            for category in team_entry.get("leaders") or []:
                cat_name = category.get("displayName")
                cat_slug = category.get("name")
                for leader in category.get("leaders") or []:
                    athlete = leader.get("athlete") or {}
                    main_stat = leader.get("mainStat") or {}
                    rows.append(
                        {
                            "team_id": team_id,
                            "team_name": team_name,
                            "category": cat_name,
                            "category_slug": cat_slug,
                            "athlete_id": athlete.get("id"),
                            "athlete": athlete.get("displayName"),
                            "athlete_position": (athlete.get("position") or {}).get("abbreviation"),
                            "value": leader.get("displayValue"),
                            "main_stat_label": main_stat.get("label"),
                            "main_stat_value": main_stat.get("value"),
                            "summary": leader.get("summary"),
                        }
                    )
        if not rows:
            return pl.DataFrame()
        return pl.DataFrame(_stringify_lists(rows))
    except _SECTION_ERRORS as exc:
        _warn_schema_drift("soccer.leaders", exc)
        return pl.DataFrame()


def _build_standings_summary(payload: dict) -> pl.DataFrame:
    """Flatten the ``standings`` block embedded in a summary payload.

    The summary standings shape differs from the standalone endpoint:
    it has ``{fullViewLink, header, groups}`` where each group has
    ``{standings: {entries: [...]}, header, href}``.
    Each entry: ``{team (str), link, id, uid, stats [...], logo}``.
    """
    try:
        st = payload.get("standings") or {}
        groups = st.get("groups") or []
        rows = []
        for group in groups:
            group_header = group.get("header")
            entries = (group.get("standings") or {}).get("entries") or []
            for entry in entries:
                row: dict = {
                    "group": group_header,
                    "team": entry.get("team"),
                    "team_id": entry.get("id"),
                    "team_uid": entry.get("uid"),
                }
                for stat in entry.get("stats") or []:
                    col = underscore(stat.get("name", ""))
                    val = stat.get("value")
                    if val is None:
                        val = stat.get("displayValue")
                    row[col] = val
                rows.append(row)
        if not rows:
            return pl.DataFrame()
        return pl.DataFrame(_stringify_lists(rows), infer_schema_length=None)
    except _SECTION_ERRORS as exc:
        _warn_schema_drift("soccer.standings_summary", exc)
        return pl.DataFrame()


def _build_head_to_head(payload: dict) -> pl.DataFrame:
    """Flatten payload["headToHeadGames"] — list of {team, events[]} per team perspective."""
    try:
        h2h = payload.get("headToHeadGames") or []
        rows = []
        seen: set = set()
        for team_entry in h2h:
            team_block = team_entry.get("team") or {}
            team_id = team_block.get("id")
            for ev in team_entry.get("events") or []:
                ev_id = ev.get("id")
                # deduplicate — same event appears once per team perspective
                if ev_id in seen:
                    continue
                seen.add(ev_id)
                rows.append(
                    {
                        "event_id": ev_id,
                        "game_date": ev.get("gameDate"),
                        "at_vs": ev.get("atVs"),
                        "score": ev.get("score"),
                        "home_team_id": ev.get("homeTeamId"),
                        "away_team_id": ev.get("awayTeamId"),
                        "home_team_score": ev.get("homeTeamScore"),
                        "away_team_score": ev.get("awayTeamScore"),
                        "home_aggregate_score": ev.get("homeAggregateScore"),
                        "away_aggregate_score": ev.get("awayAggregateScore"),
                        "home_shootout_score": ev.get("homeShootoutScore"),
                        "away_shootout_score": ev.get("awayShootoutScore"),
                        "game_result": ev.get("gameResult"),
                        "match_note": ev.get("matchNote"),
                        "competition_name": ev.get("competitionName"),
                        "round_name": ev.get("roundName"),
                        "league_name": ev.get("leagueName"),
                        "league_abbreviation": ev.get("leagueAbbreviation"),
                        "opponent": ev.get("opponent"),
                        "perspective_team_id": team_id,
                    }
                )
        if not rows:
            return pl.DataFrame()
        return pl.DataFrame(_stringify_lists(rows))
    except _SECTION_ERRORS as exc:
        _warn_schema_drift("soccer.head_to_head", exc)
        return pl.DataFrame()


def _build_last_five(payload: dict) -> pl.DataFrame:
    """Flatten payload["lastFiveGames"] — list of {team, events[]} per team."""
    try:
        l5 = payload.get("lastFiveGames") or []
        rows = []
        for team_entry in l5:
            team_block = team_entry.get("team") or {}
            team_id = team_block.get("id")
            team_name = team_block.get("displayName")
            display_order = team_entry.get("displayOrder")
            for ev in team_entry.get("events") or []:
                rows.append(
                    {
                        "team_id": team_id,
                        "team_name": team_name,
                        "display_order": display_order,
                        "event_id": ev.get("id"),
                        "game_date": ev.get("gameDate"),
                        "at_vs": ev.get("atVs"),
                        "score": ev.get("score"),
                        "home_team_id": ev.get("homeTeamId"),
                        "away_team_id": ev.get("awayTeamId"),
                        "home_team_score": ev.get("homeTeamScore"),
                        "away_team_score": ev.get("awayTeamScore"),
                        "game_result": ev.get("gameResult"),
                        "competition_name": ev.get("competitionName"),
                        "league_name": ev.get("leagueName"),
                        "league_abbreviation": ev.get("leagueAbbreviation"),
                        "opponent": ev.get("opponent"),
                    }
                )
        if not rows:
            return pl.DataFrame()
        return pl.DataFrame(_stringify_lists(rows))
    except _SECTION_ERRORS as exc:
        _warn_schema_drift("soccer.last_five", exc)
        return pl.DataFrame()


def _build_game_info(payload: dict) -> pl.DataFrame:
    """Flatten payload["gameInfo"] into a single-row frame.

    Shape: {venue: {id, fullName, shortName, address, images}, attendance, officials: [...]}.
    Officials list is stringified (may be multiple referees).
    """
    try:
        gi = payload.get("gameInfo")
        if not gi or not isinstance(gi, dict):
            return pl.DataFrame()
        venue = gi.get("venue") or {}
        address = venue.get("address") or {}
        officials = gi.get("officials") or []
        # stringify officials list
        officials_str = str(officials) if officials else None
        row: dict = {
            "venue_id": venue.get("id"),
            "venue_full_name": venue.get("fullName"),
            "venue_short_name": venue.get("shortName"),
            "venue_city": address.get("city"),
            "venue_country": address.get("country"),
            "attendance": gi.get("attendance"),
            "officials": officials_str,
        }
        return pl.DataFrame([row])
    except _SECTION_ERRORS as exc:
        _warn_schema_drift("soccer.game_info", exc)
        return pl.DataFrame()


def _build_shootout(payload: dict) -> pl.DataFrame:
    """Flatten payload["shootout"] — list of {id, team, shots[]}.

    One row per shot across both teams. Present only for knockout games
    that go to penalties; returns zero-row frame when absent.
    """
    try:
        # Preserve ESPN's team order and the order within each team, even across null rows.
        rows = [
            {
                "team_entry_id": team.get("id"),
                "team_name": team.get("team"),
                "shot_id": shot.get("id"),
                "player_id": shot.get("playerId"),
                "player": shot.get("player"),
                "shot_number": shot.get("shotNumber"),
                "did_score": shot.get("didScore"),
            }
            for team in _object_rows(payload.get("shootout"))
            for shot in _object_rows(team.get("shots"))
        ]
        if not rows:
            return pl.DataFrame()
        return pl.DataFrame(_stringify_lists(rows))
    except _SECTION_ERRORS as exc:
        _warn_schema_drift("soccer.shootout", exc)
        return pl.DataFrame()


def parse_soccer_teams(payload: Any, *, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Parse an ESPN soccer teams payload into a tidy flat DataFrame.

    Each row is one team in the league. The ``team_id``, ``display_name``,
    and ``abbreviation`` columns are always present; additional metadata
    columns (``location``, ``name``, ``short_display_name``, ``is_active``)
    are included when available.

    Args:
        payload: Raw dict from an ESPN ``teams`` endpoint response.
        return_as_pandas: When True, return a :class:`pandas.DataFrame` instead.

    Returns:
        pl.DataFrame or pd.DataFrame — zero rows when payload is empty/malformed.

    Example:
        Quick start::

            from sportsdataverse.soccer import espn_soccer_teams_site
            df = espn_soccer_teams_site(league="eng.1", return_parsed=True)
            print(df.shape)
    """
    try:
        sports = (payload or {}).get("sports") if isinstance(payload, dict) else None
        if not sports:
            return _out(pl.DataFrame(), return_as_pandas)
        leagues = (sports[0] or {}).get("leagues") or []
        if not leagues:
            return _out(pl.DataFrame(), return_as_pandas)
        teams_list = (leagues[0] or {}).get("teams") or []
        rows = []
        for item in teams_list:
            team = item.get("team") or {}
            rows.append(
                {
                    "team_id": team.get("id"),
                    "display_name": team.get("displayName"),
                    "abbreviation": team.get("abbreviation"),
                    "location": team.get("location"),
                    "name": team.get("name"),
                    "short_display_name": team.get("shortDisplayName"),
                    "nickname": team.get("nickname"),
                    "slug": team.get("slug"),
                    "uid": team.get("uid"),
                    "color": team.get("color"),
                    "alternate_color": team.get("alternateColor"),
                    "is_active": team.get("isActive"),
                    "is_all_star": team.get("isAllStar"),
                }
            )
        if not rows:
            return _out(pl.DataFrame(), return_as_pandas)
        return _out(pl.DataFrame(_stringify_lists(rows)), return_as_pandas)
    except _SECTION_ERRORS as exc:
        _warn_schema_drift("soccer.parse_soccer_teams", exc)
        return _out(pl.DataFrame(), return_as_pandas)


def parse_soccer_team_roster(payload: Any, *, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Parse an ESPN soccer team roster payload into a tidy flat DataFrame.

    Each row is one athlete on the roster. The ``athlete_id`` and
    ``display_name`` columns are always present; position, jersey, age,
    and birth metadata are included when available.

    Args:
        payload: Raw dict from an ESPN ``team_roster`` endpoint response.
        return_as_pandas: When True, return a :class:`pandas.DataFrame` instead.

    Returns:
        pl.DataFrame or pd.DataFrame — zero rows when payload is empty/malformed.

    Example:
        Quick start::

            from sportsdataverse.soccer import espn_soccer_team_roster
            df = espn_soccer_team_roster(league="eng.1", team_id=364, return_parsed=True)
            print(df.shape)
    """
    try:
        athletes = (payload or {}).get("athletes") if isinstance(payload, dict) else None
        if not athletes or not isinstance(athletes, list):
            return _out(pl.DataFrame(), return_as_pandas)
        rows = []
        for a in athletes:
            pos = a.get("position") or {}
            birth_place = a.get("birthPlace") or {}
            status = a.get("status") or {}
            rows.append(
                {
                    "athlete_id": a.get("id"),
                    "uid": a.get("uid"),
                    "first_name": a.get("firstName"),
                    "last_name": a.get("lastName"),
                    "display_name": a.get("displayName"),
                    "short_name": a.get("shortName"),
                    "jersey": a.get("jersey"),
                    "age": a.get("age"),
                    "date_of_birth": a.get("dateOfBirth"),
                    "height": a.get("height"),
                    "display_height": a.get("displayHeight"),
                    "weight": a.get("weight"),
                    "display_weight": a.get("displayWeight"),
                    "position": pos.get("abbreviation"),
                    "position_name": pos.get("name"),
                    "birth_city": birth_place.get("city"),
                    "birth_country": birth_place.get("country"),
                    "citizenship": a.get("citizenship"),
                    "gender": a.get("gender"),
                    "slug": a.get("slug"),
                    "status": status.get("name") if isinstance(status, dict) else status,
                }
            )
        if not rows:
            return _out(pl.DataFrame(), return_as_pandas)
        return _out(pl.DataFrame(_stringify_lists(rows)), return_as_pandas)
    except _SECTION_ERRORS as exc:
        _warn_schema_drift("soccer.parse_soccer_team_roster", exc)
        return _out(pl.DataFrame(), return_as_pandas)


_SOCCER_SUMMARY_BUILDERS: dict[str, Any] = {
    "header": _build_header,
    "lineups": _build_lineups,
    "key_events": _build_key_events,
    "team_stats": _build_team_stats,
    "commentary": _build_commentary,
    "leaders": _build_leaders,
    "standings": _build_standings_summary,
    "head_to_head": _build_head_to_head,
    "last_five": _build_last_five,
    "game_info": _build_game_info,
    "shootout": _build_shootout,
}


def parse_soccer_summary(
    payload: Any,
    section: str | None = None,
    *,
    return_as_pandas: bool = False,
) -> dict[str, pl.DataFrame] | dict[str, pd.DataFrame] | pl.DataFrame | pd.DataFrame:
    """Parse an ESPN soccer summary payload into tidy frames (polars, or pandas with ``return_as_pandas``).

    With ``section=None`` (default), returns a dict of all four section
    DataFrames keyed by section name. With ``section="<name>"``, returns
    just that one frame. Unknown section names return a zero-row frame
    (never raise).

    Sections: ``header``, ``lineups``, ``key_events``, ``team_stats``,
    ``commentary``, ``leaders``, ``standings``, ``head_to_head``,
    ``last_five``, ``game_info``, ``shootout``.

    Args:
        payload: Raw dict from an ESPN ``summary`` endpoint response.
        section: Optional section name.
        return_as_pandas: When True, return :class:`pandas.DataFrame` instead
            of polars, for one section or for every frame of the dict.

    Returns:
        ``Dict[str, pl.DataFrame]`` (``pd.DataFrame`` values with ``return_as_pandas``)
        when ``section`` is None; a single DataFrame when a section name is provided.

    Warns:
        UserWarning: With ``section=None``, when the payload has a match header
            but ``key_events``, ``commentary`` and ``lineups`` are all empty --
            ESPN lists seasons it has no event data for (usa.nwsl 2014-2018),
            so the zero-row frames are a coverage gap, not a parse failure.

    Example:
        Quick start::

            from sportsdataverse.soccer import espn_soccer_summary
            raw = espn_soccer_summary(league="eng.1", event_id=740966, return_parsed=False)
            from sportsdataverse.soccer.soccer_espn_parsers import parse_soccer_summary
            frames = parse_soccer_summary(raw)
            print(frames["key_events"].shape)

        Single section::

            ke = parse_soccer_summary(raw, section="key_events")
            print(ke.head())
    """
    p = payload if isinstance(payload, dict) else {}
    if section is not None:
        builder = _SOCCER_SUMMARY_BUILDERS.get(section)
        if builder is None:
            return _out(pl.DataFrame(), return_as_pandas)
        return _out(_strip_strings(builder(p)), return_as_pandas)
    frames = {name: _strip_strings(fn(p)) for name, fn in _SOCCER_SUMMARY_BUILDERS.items()}
    _warn_if_detail_empty(p, frames)
    return {name: _out(frame, return_as_pandas) for name, frame in frames.items()}


#: The sections that hold match DETAIL (events, narrative, rosters). ESPN serves a header for
#: every match it lists, but for whole seasons -- usa.nwsl 2014-2018 -- ships none of these
#: (rules/nwsl.yaml#nwsl-2013-espn-season-coverage-start); the zero-row frames used to be silent.
_SOCCER_SUMMARY_DETAIL_SECTIONS = ("key_events", "commentary", "lineups")


def _warn_if_detail_empty(payload: dict, frames: dict[str, pl.DataFrame]) -> None:
    if frames["header"].height == 0:
        return  # not a match payload at all (empty / malformed input) -- the zero-row contract covers it
    empty = [s for s in _SOCCER_SUMMARY_DETAIL_SECTIONS if frames[s].height == 0]
    if len(empty) < len(_SOCCER_SUMMARY_DETAIL_SECTIONS):
        return
    event_id = (payload.get("header") or {}).get("id")
    warnings.warn(
        f"ESPN soccer summary for event {event_id} carries a header but no match detail: "
        f"{', '.join(empty)} are all empty. ESPN has no event data for some seasons it lists "
        "(e.g. usa.nwsl 2014-2018); the zero-row frames are the provider's coverage gap, not a parse failure.",
        UserWarning,
        stacklevel=3,
    )
