"""nflverse-named CFB player slots (tackles, penalty, touchdown, two-point, XP kicker) from ESPN participants.

ESPN's CFB participants carry the tackle, penalty and scoring roles that the play-by-play used to drop. They go
through the shared football slot layer (:mod:`sportsdataverse.football.player_slots`) with CFB's own rules,
measured on 2014-2026 participants against ESPN box scores:

* a shared tackle is two ``assistedBy`` with no ``tackler``: ``assist_tackle_1/2``, ``tackle_with_assist_1`` null;
* one ``tackler`` with ``assistedBy`` (2025 on) is NFL's shape: the tackler is ``tackle_with_assist_1``, the other
  assistants ``assist_tackle_1/2`` (ESPN mostly lists the tackler under ``assistedBy`` too; he is dropped there);
* the sacker is in ``sackedBy`` only: a lone sacker gets ``solo_tackle_1`` and ``tackle_for_loss_1``, a split sack
  ``assist_tackle_1/2`` and ``tackle_for_loss_1/2``;
* at most one ``penalized`` per play, so ``penalty`` is a single slot;
* the PAT rides on the touchdown row: the XP kicker and the two-point rusher / receiver are ``patScorer``, the
  two-point passer ``patPasser``. A ``patScorer`` who is the other team's kicker gives way to the kicker the text
  names (:func:`_other_teams_xp_kickers`).

Where ESPN names no one, the play text fills the name and the id stays null (``cfb_text_features``): the penalized
player from ``text_penalty_player_name``, and, on a play with no tackle participant, the tackle slots from
``text_tackler_1/2_player_name`` (one name is the solo tackler, two the assisting pair; the text does not say which
of two made the tackle). Seasons before 2014 have no participants, so their ids are null and their names come from
the text alone.

The fumble roles keep cfbfastR's columns: ``fumble_player_*`` takes ESPN's ``fumbler`` (2025 on) over the text
(:func:`_add_cfb_fumbler`), and :func:`_trusted_fumble_parts` drops the 2025-26 ``fumbler`` / ``recoverer`` ESPN
files wrong before ``fumble_recovered_player_*`` reads the recoverer.
"""

from __future__ import annotations

import re

import polars as pl

from sportsdataverse.cfb._yardage import ball_yards
from sportsdataverse.football.play_participants import _LATERAL_RE
from sportsdataverse.football.player_slots import _player_slots, _role_count, _role_id, _role_lists
from sportsdataverse.football.usage_box import xp_kick_team

#: The slots CFB gets ``{slot}_player_id`` and ``{slot}_player_name`` for (``xp_kicker`` gets the id only).
CFB_SLOTS = (
    "solo_tackle_1",
    "tackle_with_assist_1",
    "assist_tackle_1",
    "assist_tackle_2",
    "tackle_for_loss_1",
    "tackle_for_loss_2",
    "penalty",
    "td",
    "two_point_passer",
    "two_point_rusher",
    "two_point_receiver",
    "xp_kicker",
)
#: The slot columns and their dtypes, as the processor emits them.
_SLOT_COLUMNS: dict[str, pl.DataType] = {
    c: t
    for s in CFB_SLOTS
    for c, t in ((f"{s}_player_id", pl.Int64()), (f"{s}_player_name", pl.String()))
    if c != "xp_kicker_player_name"  # an existing text column, not a slot
}


def _flag(c: str, df: pl.DataFrame) -> pl.Expr:
    """A boolean play flag (null and absent are False)."""
    return (pl.col(c) == True).fill_null(False) if c in df.columns else pl.lit(False)


def _run_loss(df: pl.DataFrame) -> pl.Expr:
    """A rush or reception that lost yards: its tacklers made a tackle for loss."""
    loss = (ball_yards(df.columns) < 0).fill_null(False) if "statYardage" in df.columns else pl.lit(False)
    return (_flag("rush", df) | _flag("completion", df)) & loss


def _no_play(df: pl.DataFrame) -> pl.Expr:
    """A play a penalty wiped out; a touchdown that stood is not one (its "NO PLAY" is on the try)."""
    return _flag("penalty_no_play", df) & ~_flag("td_play", df)


def _cfb_rules(df: pl.DataFrame) -> dict[str, pl.Expr]:
    """CFB's slot -> ESPN athlete id rules, over the ``_r_<role>`` lists (see the module docstring)."""
    r, n = _role_id, _role_count
    lone_sack, split_sack = n("sacked_by") == 1, n("sacked_by") == 2
    # a tackle for loss off a sack is the sacker's; otherwise the ball carrier was brought down behind the line
    run_loss = _run_loss(df) & (n("sacked_by") == 0)
    pat = pl.col("pointAfterAttempt.text") if "pointAfterAttempt.text" in df.columns else pl.lit(None, pl.Utf8)
    return {
        "solo_tackle_1": pl.when((n("tackler") > 0) & (n("assisted_by") == 0))
        .then(r("tackler"))
        .when(lone_sack & (n("tackler") == 0))
        .then(r("sacked_by")),
        "tackle_with_assist_1": pl.when(n("assisted_by") > 0).then(r("tackler")),
        "assist_tackle_1": pl.coalesce(r("assisted_by"), pl.when(split_sack).then(r("sacked_by"))),
        "assist_tackle_2": pl.coalesce(r("assisted_by", 1), pl.when(split_sack).then(r("sacked_by", 1))),
        # a shared tackle for loss is half each: the first two of the tackler and the assistants
        "tackle_for_loss_1": pl.when(n("sacked_by") > 0).then(r("sacked_by")).when(run_loss).then(r("tacklers")),
        "tackle_for_loss_2": pl.when(split_sack).then(r("sacked_by", 1)).when(run_loss).then(r("tacklers", 1)),
        "penalty": r("penalized"),
        "td": pl.when(_flag("td_play", df)).then(r("scorer")),
        "two_point_passer": pl.when(pat == "Two Point Pass").then(r("pat_passer")),
        "two_point_rusher": pl.when(pat == "Two Point Rush").then(r("pat_scorer")),
        "two_point_receiver": pl.when(pat == "Two Point Pass").then(r("pat_scorer")),
        "xp_kicker": pl.when(pat.str.starts_with("Extra Point").fill_null(False)).then(r("pat_scorer")),
    }


def _tackler_lists() -> list[pl.Expr]:
    """``_r_assisted_by`` without the tackler, and ``_r_tacklers``: the tackler, then those assistants.

    From 2025 ESPN often lists the tackler again under ``assistedBy`` ("(#22 P.Bowen; #0 D.Stone)" is one
    ``tackler`` and two ``assistedBy``, Bowen among them): 162 of the 171 ``tackler`` + 2 ``assistedBy`` plays in
    the 2025-26 sample. Left in, he would be both ``tackle_with_assist_1`` and ``assist_tackle_1`` of one tackle.
    """
    tk, a = pl.col("_r_tackler").list.first(), pl.col("_r_assisted_by")
    firsts = [a.list.get(i, null_on_oob=True) for i in (0, 1)]
    others = pl.concat_list(*[pl.when(x.ne_missing(tk)).then(x) for x in firsts], a.list.slice(2)).list.drop_nulls()
    return [
        pl.when(a.is_null()).then(a).otherwise(others).alias("_r_assisted_by"),
        pl.concat_list(pl.col("_r_tackler").fill_null([]), others.fill_null([])).alias("_r_tacklers"),
    ]


def _as_lists(parts: pl.DataFrame) -> pl.DataFrame:
    """``parts`` with every text ``{role}_player_ids`` / ``_player_names`` column as a list of strings.

    The release stores them as text: JSON (``'["4717725","5163075"]'``) or numpy's repr (``"['4717725' '5163075']"``,
    no commas), and a single value bare. A caller may hand that frame to ``CFBPlayProcess(participants=...)``.
    """

    def names(text: str) -> list[str]:
        text = text.strip()
        if not text.startswith("["):
            return [text] if text else []
        return [a or b for a, b in re.findall(r"'([^']*)'|\"([^\"]*)\"", text)]  # "O'Neal" comes double-quoted

    def text_list(c: str) -> pl.Expr:
        if c.endswith("_ids"):
            items = pl.col(c).str.extract_all(r"\d+")
        else:  # ponytail: a Python call per row, only for a release-form frame (a game is a few hundred rows)
            items = pl.col(c).map_elements(names, return_dtype=pl.List(pl.Utf8))
        return items.fill_null(pl.lit([], pl.List(pl.Utf8))).alias(c)

    text = [c for c, t in parts.schema.items() if c.endswith(("_player_ids", "_player_names")) and t == pl.Utf8]
    return parts.with_columns(text_list(c) for c in text) if text else parts


def _id_names(parts: pl.DataFrame) -> dict[str, str]:
    """ESPN athlete id -> display name, from every ``{role}_player_ids`` / ``_player_names`` pair of ``parts``."""
    pairs = [
        parts.select(pl.col(c).alias("i"), pl.col(c.replace("_ids", "_names")).alias("n"))
        for c in parts.columns
        if c.endswith("_player_ids")
        and isinstance(parts.schema[c], pl.List)
        and isinstance(parts.schema.get(c.replace("_ids", "_names")), pl.List)
    ]
    if not pairs:
        return {}
    long = pl.concat(pairs).filter(pl.col("i").list.len() == pl.col("n").list.len())  # never pair across a gap
    long = long.explode("i", "n", empty_as_null=False).drop_nulls()
    return dict(long.unique("i", keep="first", maintain_order=True).iter_rows())


def _text_names(df: pl.DataFrame) -> dict[str, pl.Expr]:
    """Slot -> name from the play text, where ESPN's participants leave the slot to it (``cfb_text_features``).

    The penalized player where the flag has no participant (beside a participant's id the text can name another
    flag's player). The tackle slots on a play with no tackle participant that a penalty did not wipe out: one
    text tackler is the solo tackler, two the assisting pair, and on a run that lost yards they share the tackle
    for loss. A sack's text names no tackler, so a sacker never comes from here.
    """
    out: dict[str, pl.Expr] = {}
    if "text_penalty_player_name" in df.columns:
        flagged = _flag("penalty_flag", df) & pl.col("_s_penalty").is_null()
        out["penalty"] = pl.when(flagged).then(pl.col("text_penalty_player_name"))
    if "text_tackler_1_player_name" in df.columns:
        one, two = pl.col("text_tackler_1_player_name"), pl.col("text_tackler_2_player_name")
        tackled = [pl.col(f"_s_{s}").is_null() for s in ("solo_tackle_1", "tackle_with_assist_1", "assist_tackle_1")]
        free = pl.all_horizontal(*tackled) & ~_no_play(df)
        pair = free & two.is_not_null()
        out |= {
            "solo_tackle_1": pl.when(free & two.is_null()).then(one),
            "assist_tackle_1": pl.when(pair).then(one),
            "assist_tackle_2": pl.when(pair).then(two),
            "tackle_for_loss_1": pl.when(free & _run_loss(df)).then(one),
            "tackle_for_loss_2": pl.when(free & _run_loss(df)).then(two),
        }
    return out


def _initial(name: pl.Expr) -> pl.Expr:
    """The first letter of a name, lower case."""
    return name.str.slice(0, 1).str.to_lowercase()


def _other_teams_xp_kickers(plays: pl.DataFrame, parts: pl.DataFrame, names: dict[str, str]) -> dict[int, str | None]:
    """Play id -> the right XP kicker id, for the tries whose ``patScorer`` is the other team's kicker.

    ESPN's 2026 feed files a few tries under the opponent's kicker: "Ty Clark III run for 6 yds, for a TD
    (C. Calvert KICK) (C. Hilbert KICK)" is Wake Forest's and carries Louisville's Hilbert. That is 10 of the 73,366
    tries of 2014-2026 with a ``patScorer``, all in 2026, and ESPN's own box score credits the kicker the text names.

    A name that differs from the text's is not enough. On 20 other tries the text has a teammate, a garbled name or
    the wrong team's kicker, and ESPN's id is kept. So an id is replaced only where the text names someone else AND
    the game's other tries, those where text and id agree, put ESPN's kicker on the other team only.

    Args:
        plays: The plays, with ESPN's id in ``_s_xp_kicker`` and the text's name in ``xp_kicker_player_name``.
        parts: The game's wide participants frame (list form).
        names: ESPN athlete id -> display name (:func:`_id_names`).

    Returns:
        The replacements only: the one kicker of the game with the text's initial and surname, or None (the id is
        then null) where no kicker or more than one has them.
    """
    need = {"xp_kicker_player_name", "type.text", "touchdown", "defense_score_play", "pos_score_pts"}
    if not (need | {"pos_team", "def_pos_team"}) <= set(plays.columns):
        return {}
    text = pl.col("xp_kicker_player_name")
    espn = pl.col("_s_xp_kicker").replace_strict(names, default=None, return_dtype=pl.Utf8)
    tries = (
        plays.filter(pl.col("_s_xp_kicker").is_not_null())
        .select(
            "id",
            pl.col("_s_xp_kicker").alias("kicker"),
            xp_kick_team().alias("team"),
            _initial(text).alias("initial"),
            _surname(text).alias("text"),
            _surname(espn).alias("espn"),
        )
        .drop_nulls()
    )
    teams = dict(tries.filter(pl.col("text") == pl.col("espn")).group_by("kicker").agg("team").iter_rows())
    wrong = [
        r
        for r in tries.filter(pl.col("text") != pl.col("espn")).to_dicts()
        if r["kicker"] in teams and r["team"] not in teams[r["kicker"]]
    ]
    roles = [c for c in ("kicker_player_ids", "pat_scorer_player_ids") if c in parts.columns]
    if not wrong or not roles:
        return {}
    ids = pl.concat([parts[c].cast(pl.List(pl.Utf8)).explode(empty_as_null=False).rename("i") for c in roles])
    kickers = pl.DataFrame({"i": ids.drop_nulls().unique()}).with_columns(
        n=pl.col("i").replace_strict(names, default=None, return_dtype=pl.Utf8)
    )
    kickers = kickers.select("i", _initial(pl.col("n")).alias("initial"), _surname(pl.col("n")))
    named: dict[tuple[str, str], list[str]] = {}
    for i, initial, last in kickers.drop_nulls().iter_rows():
        named.setdefault((initial, last), []).append(i)
    matches = {r["id"]: named.get((r["initial"], r["text"]), []) for r in wrong}
    return {pid: m[0] if len(m) == 1 else None for pid, m in matches.items()}


def _add_cfb_player_slots(play_df: pl.DataFrame, parts: pl.DataFrame | None = None) -> pl.DataFrame:
    """Add the CFB player slots (``{slot}_player_id`` Int64, ``{slot}_player_name``) to a processed plays frame.

    Args:
        play_df: The ``CFBPlayProcess`` plays frame (``id`` is the ESPN play id).
        parts: The wide ESPN participants frame for the game (``{role}_player_ids`` lists), or None.

    Returns:
        ``play_df`` with one id and one name column per slot in :data:`CFB_SLOTS` (``xp_kicker``: the id only).
        Without ``parts`` every id is null; the names the play text gives (``cfb_text_features``) still come.

    Raises:
        TypeError: ``play_df``'s ``id`` is not Int64 (the participants' play id is).
    """
    slots = [s for s in CFB_SLOTS if s != "xp_kicker"]
    if parts is None or parts.height == 0 or "id" not in play_df.columns:
        ids = {s: pl.lit(None, dtype=pl.Utf8) for s in CFB_SLOTS}
        names: dict[str, str] = {}
        view = play_df
    else:
        if "game_id" in parts.columns and "game_id" in play_df.columns:
            # Reject roles filed against another game before the first-row
            # choice in _role_lists can replace a matching participant.
            keys = play_df.select(pl.col("game_id").cast(pl.String).alias("_slot_game"), pl.col("id").alias("play_id"))
            if parts.schema["play_id"] == play_df.schema["id"]:
                parts = (
                    parts.with_columns(pl.col("game_id").cast(pl.String).alias("_slot_game"))
                    .join(keys, on=["_slot_game", "play_id"], how="semi", maintain_order="left")
                    .drop("_slot_game")
                )
        parts = _as_lists(parts)
        lists = _role_lists(parts, "play_id", participants=True)
        if play_df.schema["id"] != lists.schema["_key"]:
            raise TypeError(
                f"_add_cfb_player_slots: play id is {play_df.schema['id']}, participants' {lists.schema['_key']}"
            )
        view = play_df.join(lists, how="left", left_on="id", right_on="_key").with_columns(_tackler_lists())
        if "play_type" not in view.columns:
            # the shared layer nulls every slot but ``penalty`` on a no-play (nflverse's play_type), which ESPN's
            # box score agrees with: SOLO and TOT match more athletes with a no-play's tacklers left out. A touchdown
            # that stood is not one: its "NO PLAY" is a penalty on the try, and the scorer and PAT slots stay
            view = view.with_columns(pl.when(_no_play(view)).then(pl.lit("no_play")).alias("play_type"))
        ids = {s: e for s, e in _player_slots(view, _cfb_rules(view)).items() if s in CFB_SLOTS}
        names = _id_names(parts)
    out = view.with_columns(ids[s].alias(f"_s_{s}") for s in CFB_SLOTS)
    if names and parts is not None and (moved := _other_teams_xp_kickers(out, parts, names)):
        kicker = pl.col("id").replace_strict(moved, default=None, return_dtype=pl.Utf8)
        out = out.with_columns(
            pl.when(pl.col("id").is_in(list(moved)))
            .then(kicker)
            .otherwise(pl.col("_s_xp_kicker"))
            .alias("_s_xp_kicker")
        )
    name_of = {s: pl.col(f"_s_{s}").replace_strict(names, default=None, return_dtype=pl.Utf8) for s in slots}
    for s, text in _text_names(out).items():  # participants first: the text fills only a slot they left empty
        name_of[s] = pl.coalesce(name_of[s], text)
    out = out.with_columns(
        *[pl.col(f"_s_{s}").cast(pl.Int64).alias(f"{s}_player_id") for s in CFB_SLOTS],
        *[name_of[s].alias(f"{s}_player_name") for s in slots],
    )
    return out.select(
        *play_df.columns,
        *[
            c
            for s in CFB_SLOTS
            for c in (f"{s}_player_id", f"{s}_player_name")
            if c in out.columns and c not in play_df.columns
        ],
    )


def _sid(parts: pl.DataFrame, c: str) -> pl.Expr:
    """``parts``' scalar id column ``c`` as text, null where absent or blank (the release's text form)."""
    if c not in parts.columns:
        return pl.lit(None, dtype=pl.Utf8)
    x = pl.col(c).cast(pl.Utf8).str.strip_chars()
    return pl.when(x != "").then(x)


#: "recovered by <team, 1-3 tokens> #NN <name, 1-3 tokens>": the recoverer the play text names, anchored on the
#: jersey so a two-token team ("recovered by NC St. #90 J.Victor") is never read as the player and a full name
#: ("#25 Jalen Timmons") is never cut to one token. ``cfb_pbp``'s recovered-name capture tries it first.
_RECOVERED_BY_JERSEY_RE = (
    r"(?i)recovered by\s+\S+(?:\s\S+){0,2}?\s+#\d+\s+((?-i:[A-Z][\w'.\-]*(?:\s[A-Z][\w'.\-]*){0,2}))"
)


def _surname(name: pl.Expr) -> pl.Expr:
    """Lower-cased last name of a player name (\"Rayshawn Pleasant\", \"R.Pleasant\", \"D.J. Smith Jr.\" -> pleasant, smith)."""
    return (
        name.cast(pl.Utf8)
        .str.strip_chars()
        .str.replace(r"(?i)\s+(?:jr\.?|sr\.?|ii|iii|iv|v)$", "")
        .str.extract(r"([A-Za-z'\-]+)\s*$", 1)
        .str.to_lowercase()
    )


def _trusted_fumble_parts(parts: pl.DataFrame, play_df: pl.DataFrame | None = None) -> pl.DataFrame:
    """``parts`` with the 2025-26 fumbler and recoverer participants ESPN files wrong nulled (the scalars only).

    ESPN sends ``fumbler`` from 2025 (``forcedBy`` and ``recoverer`` from 2014). Measured on the cfb-raw finals
    against the play text's surname:

    * a ``recoverer`` that is the play's ``fumbler`` is ESPN copying the fumbler (2025: 659 of 703 plays with
      both; 2026: 1,378 of 1,469), and the text names someone else on 370 and 719 of them; the other recoverers
      agree on 63 of 64 and 88 of 90. The copy is dropped where the play (``play_df``, joined on ``play_id``)
      shows it is wrong -- the first recoverer the text names after "recovered by ... #NN" lacks the fumbler's
      surname; only where the text names none, the rest of the text or a ``Fumble Recovery (Opponent)`` type
      decides -- so the text's recoverer stands. A real self-recovery (the text names the fumbler) keeps ESPN's
      id, and so does a correct recoverer whose fumbler is ESPN's copy ("fumble by #2 T.Roberson recovered by
      BUF #78 T.Doty" with Doty as both);
    * a ``fumbler`` who is the passer on a completed pass is 2025's feed naming the passer for the receiver's
      fumble (121 of 127 disagree with the text); dropped. The other fumblers agree on 452 of 457 and 1,167 of
      1,173.

    Without ``play_df`` nothing can be checked, so nothing is dropped.

    ``forcedBy`` agrees on 99.3-100% of every season 2014-2026 and is kept as sent.
    """
    if "fumbler_player_id" not in parts.columns or play_df is None or "id" not in play_df.columns:
        return parts
    ctx_cols = [c for c in ("text", "type.text", "completion") if c in play_df.columns]
    ctx = play_df.select(pl.col("id").alias("_tf_key"), *[pl.col(c).alias(f"_tf_{c}") for c in ctx_cols]).unique(
        "_tf_key", keep="first"
    )
    work = parts.with_columns(pl.col("play_id").cast(play_df.schema["id"], strict=False).alias("_tf_key")).join(
        ctx, on="_tf_key", how="left", maintain_order="left"
    )
    text = pl.col("_tf_text") if "text" in ctx_cols else pl.lit(None, pl.Utf8)
    rec_seg = text.str.extract(r"(?i)recovered by\s+(.*)$", 1).str.to_lowercase()
    surname = (
        _surname(pl.col("fumbler_player_name")) if "fumbler_player_name" in parts.columns else pl.lit(None, pl.Utf8)
    )
    # the first recoverer the text names (after the jersey) decides; only without one does the rest of the text,
    # or an opponent recovery, (a review or injury note can name the fumbler later in the text)
    rec_name = text.str.extract(_RECOVERED_BY_JERSEY_RE, 1).str.to_lowercase()
    # whole surnames only: "recovered by J.Blakely" must not match a fumbler named Blake
    seg_other = rec_seg.is_not_null() & (
        rec_seg.str.extract_all(r"[a-z'\-]+").list.contains(surname).fill_null(False) == False
    )
    name_other = (_surname(rec_name) == surname).fill_null(False) == False
    opponent = (
        (pl.col("_tf_type.text") == "Fumble Recovery (Opponent)").fill_null(False)
        if "type.text" in ctx_cols
        else pl.lit(False)
    )
    completed = (pl.col("_tf_completion") == True).fill_null(False) if "completion" in ctx_cols else pl.lit(False)
    fum = _sid(parts, "fumbler_player_id")
    wrong = pl.when(rec_name.is_not_null()).then(name_other).otherwise(seg_other | opponent).fill_null(False)
    copied = (_sid(parts, "recoverer_player_id") == fum).fill_null(False) & wrong
    passer = (fum == _sid(parts, "passer_player_id")).fill_null(False) & completed
    nulled = [(c, copied) for c in ("recoverer_player_id", "recoverer_player_name")]
    nulled += [(c, passer) for c in ("fumbler_player_id", "fumbler_player_name")]
    return work.with_columns(
        pl.when(cond).then(None).otherwise(pl.col(c)).alias(c) for c, cond in nulled if c in parts.columns
    ).select(parts.columns)


def _add_cfb_fumbler(play_df: pl.DataFrame, parts: pl.DataFrame, raw_parts: pl.DataFrame | None = None) -> pl.DataFrame:
    """``fumble_player_id`` (and a missing ``fumble_player_name``) from ESPN's ``fumbler``, where the text agrees.

    ESPN sends ``fumbler`` from 2025, and when its ``fumbler`` equals its ``recoverer`` either one can be the copy
    (2025: the fumbler is the copy on 139 such plays, 2026: 323 -- "fumble by #2 T.Roberson recovered by BUF #78
    T.Doty" carries Doty as both). So ESPN's fumbler is used only where the play text agrees:

    * the text names a fumbler with the same surname: ESPN's id is taken, the text's name kept (the abbreviated
      form every season before 2025 publishes);
    * the text names no fumbler: ESPN's id and name fill the gap, unless ESPN's fumbler is also its recoverer
      (``raw_parts``, before :func:`_trusted_fumble_parts`), which could be the copy;
    * the text names someone else: the text stands.

    Only where the ruling that stands has a fumble (``fumble_vec``), the play is not typed "Penalty" and is not a
    lateral. ``parts`` is :func:`_trusted_fumble_parts`' output; without a ``fumbler`` (every season before 2025)
    ``play_df`` is unchanged.
    """
    if "fumbler_player_id" not in parts.columns or "fumbler_player_name" not in parts.columns:
        return play_df
    if "id" not in play_df.columns or "fumble_vec" not in play_df.columns:
        return play_df
    key = pl.col("play_id").cast(play_df.schema["id"], strict=False).alias("_fum_key")
    fum = parts.select(
        key,
        _sid(parts, "fumbler_player_id").cast(pl.Int64, strict=False).alias("_fum_id"),
        pl.col("fumbler_player_name").cast(pl.Utf8).str.strip_chars().alias("_fum_name"),
    ).unique("_fum_key", keep="first")
    raw = raw_parts if raw_parts is not None else parts
    eq = raw.select(
        key,
        (_sid(raw, "recoverer_player_id") == _sid(raw, "fumbler_player_id")).fill_null(False).alias("_fum_eq_rec"),
    ).unique("_fum_key", keep="first")
    out = play_df.join(fum.join(eq, on="_fum_key", how="left"), how="left", left_on="id", right_on="_fum_key")
    base = _flag("fumble_vec", out) & pl.col("_fum_id").is_not_null() & pl.col("_fum_name").is_not_null()
    if "type.text" in out.columns:
        base = base & (pl.col("type.text") != "Penalty").fill_null(True)
    if "text" in out.columns:
        base = base & (pl.col("text").fill_null("").str.contains(_LATERAL_RE) == False)
    old_name = pl.col("fumble_player_name") if "fumble_player_name" in out.columns else pl.lit(None, pl.Utf8)
    old_id = (
        pl.col("fumble_player_id").cast(pl.Int64, strict=False)
        if "fumble_player_id" in out.columns
        else pl.lit(None, pl.Int64)
    )
    text_sur = _surname(old_name)
    agree = text_sur.is_not_null() & (_surname(pl.col("_fum_name")) == text_sur).fill_null(False)
    gap = text_sur.is_null() & (pl.col("_fum_eq_rec").fill_null(False) == False)
    return out.with_columns(
        pl.when(base & gap).then(pl.col("_fum_name")).otherwise(old_name).alias("fumble_player_name"),
        pl.when(base & (agree | gap)).then(pl.col("_fum_id")).otherwise(old_id).alias("fumble_player_id"),
    ).drop("_fum_id", "_fum_name", "_fum_eq_rec")


#: Columns added to the processed pbp after some seasons were built (#1544's text flags, the possession flags, the
#: fixed drives and series, the lateral / qb_epa / two-point columns):
#: each comes back in its documented dtype, null in a season built before it. lateral_player_name is an all-null
#: (Null-typed) column in the 2017-20 assets, whose texts never name a lateral.
_LATE_COLUMNS: dict[str, type[pl.DataType]] = {
    "yds_penalty": pl.Int64,
    "qb_spike": pl.Int64,
    "xp_blocked": pl.Int64,
    "xp_block_player_name": pl.String,
    "drive_start_transition": pl.String,
    "short_field": pl.Int64,
    "after_timeout": pl.Int64,
    "secs_since_prev_snap": pl.Float64,
    "two_minute_drill": pl.Int64,
    "hurry_up": pl.Int64,
    "garbage_time": pl.Int64,
    "success_yards": pl.Int64,
    "explosive_yards": pl.Int64,
    "fake_punt": pl.Int64,
    "fake_fg": pl.Int64,
    "fixed_drive": pl.Int64,
    "fixed_drive_result": pl.String,
    "series": pl.Int64,
    "series_success": pl.Int64,
    "series_result": pl.String,
    "lateral_play": pl.Boolean,
    "lateral_player_name": pl.String,
    "lateral_player_id": pl.Int64,
    "qb_epa": pl.Float64,
    "two_point_attempt": pl.Boolean,
    "two_point_pass": pl.Boolean,
    "two_point_rush": pl.Boolean,
}


def _load_cfb_pbp_post_hook(df: pl.DataFrame) -> pl.DataFrame:
    """``load_cfb_pbp``'s post hook: every slot column in its documented dtype (null where a season's asset
    predates it), then the season type.

    An asset published before the slots existed has none of them, and ``diagonal_relaxed`` fills a gap only when
    another season carries the column; this keeps the documented columns on every result.
    """
    from sportsdataverse.cfb._season_type import _attach_season_type  # deferred: it loads the schedule module

    # a column an asset ships is cast to its documented dtype (strict: a value that is not an id raises)
    df = df.with_columns(
        pl.col(c).cast(t) if c in df.columns else pl.lit(None, t).alias(c) for c, t in _SLOT_COLUMNS.items()
    )
    # #1544's columns in their documented dtypes on every load: yds_penalty is an integer string in a season built
    # before it (all 2004-26 values cast cleanly), and a season that predates the text flags has none of them
    df = df.with_columns(
        pl.col(c).cast(t, strict=False) if c in df.columns else pl.lit(None, t).alias(c)
        for c, t in _LATE_COLUMNS.items()
    )
    # the play and team ids are Int64 as documented: the 2006-09, 2011, 2012, 2014 and 2016 assets publish id,
    # sequenceNumber, start.team.id and end.team.id as integer strings (every value numeric), and diagonal_relaxed
    # would turn a multi-season load String
    ids = ("id", "sequenceNumber", "start.team.id", "end.team.id")
    df = df.with_columns(pl.col(c).cast(pl.Int64) for c in ids if c in df.columns)
    return _attach_season_type(df)
