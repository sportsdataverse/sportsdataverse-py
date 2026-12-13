"""Regression tests for play-text player-name extraction in ``__add_player_cols``.

These guard the multi-alternative ``str.extract`` group-index fix: polars
``str.extract`` defaults to capture group 1, but ESPN play text matches
non-first alternatives of the extraction patterns (e.g. "rush" is the 3rd
alternative of the rusher pattern, so its name lands in group 3). The default
group-1 extract therefore returned ``None`` for every ESPN "rush for" play --
masked for 2014+ games (``__join_participants`` overwrites with structured
participant names) but null for pre-2014 games, which have no participant array.

The fix coalesces across every capture group so the matched alternative's name
is returned regardless of its position. See ``_extract_player_name`` in
``cfb_pbp.py``.
"""

from __future__ import annotations

import polars as pl

from sportsdataverse.cfb.cfb_pbp import CFBPlayProcess


def _run_player_cols(rows: list[dict]) -> pl.DataFrame:
    """Drive the (name-mangled) private ``__add_player_cols`` on synthetic rows."""
    proc = CFBPlayProcess(gameId=1)
    df = pl.DataFrame(rows)
    return proc._CFBPlayProcess__add_player_cols(df)


def _row(
    text: str, *, rush=False, pass_=False, sack_vec=False, sack=False, fumble_vec=False, type_text="Rush"
) -> dict[str, str | bool]:
    return {
        "text": text,
        "rush": rush,
        "pass": pass_,
        "sack_vec": sack_vec,
        "sack": sack,
        "fumble_vec": fumble_vec,
        "type.text": type_text,
    }


def test_rusher_extracted_from_espn_rush_text():
    """ESPN uses '{Name} rush for {N} yards' (3rd pattern alternative). The
    group-index bug returned None here; the fix must extract the rusher."""
    out = _run_player_cols(
        [
            _row("Bryant Moniz rush for 22 yards to the Hawa 39 for a 1ST down.", rush=True, type_text="Rush"),
            _row("Joey Iosefa rush for 1 yard to the Hawa 17.", rush=True, type_text="Rush"),
            _row("John Smith run for 5 yards", rush=True, type_text="Rush"),  # CFBD-style 'run' (group 1)
        ]
    )
    assert out["rusher_player_name"].to_list() == ["Bryant Moniz", "Joey Iosefa", "John Smith"]


def test_passer_and_receiver_extracted():
    out = _run_player_cols(
        [
            _row(
                "Tom Brady pass complete to Randy Moss for 15 yards to the NE 40.",
                pass_=True,
                type_text="Pass Reception",
            )
        ]
    )
    assert out["passer_player_name"][0] == "Tom Brady"
    assert out["receiver_player_name"][0] == "Randy Moss"


def test_punter_extracted_from_both_phrasings():
    """'{Name} punt' (group 1) AND 'Punt by {Name}' (group 2) must both resolve."""
    out = _run_player_cols(
        [
            _row("Scott Harding punt for 41 yards, John Doe returns for 5 yards.", type_text="Punt"),
            _row("Punt by Scott Harding for 41 yards", type_text="Punt"),
        ]
    )
    assert out["punter_player_name"].to_list() == ["Scott Harding", "Scott Harding"]


def test_kickoff_specialist_extracted():
    out = _run_player_cols(
        [
            _row("Joe Kicker kickoff for 65 yards", type_text="Kickoff"),
            _row("Joe Kicker on-side kick to the 45", type_text="Kickoff"),  # 'on-side' = group 2
        ]
    )
    assert out["kickoff_player_name"].to_list() == ["Joe Kicker", "Joe Kicker"]


def test_punt_returner_extracted_from_returns_and_returned_by():
    """'..., {Name} returns' (group 1) AND '..., returned by {Name}' (group 3)."""
    out = _run_player_cols(
        [
            _row("Scott Harding punt for 41 yards, John Doe returns for 5 yards to the 30.", type_text="Punt"),
            _row("Scott Harding punt for 41 yards, returned by John Doe for 5 yards.", type_text="Punt"),
        ]
    )
    assert out["punt_return_player_name"].to_list() == ["John Doe", "John Doe"]


def test_fg_kicker_extracted_after_digit_escape_fix():
    """The fg-kicker pattern used ``\\\\d`` (literal backslash) instead of ``\\d``,
    so it matched nothing. Fixing the escape lets the kicker name extract."""
    out = _run_player_cols([_row("Brett Baer 47 Yd Field Goal Good", type_text="Field Goal Good")])
    assert out["fg_kicker_player_name"][0] == "Brett Baer"


def test_kickoff_returner_extracted_without_yardage_tail():
    """'returned by {Name} for N yards' must not leak the yardage tail into the name."""
    out = _run_player_cols(
        [
            _row(
                "Tyler Hadden kickoff for 64 yards returned by Arthur Jaffee for 4 yards to the 30.",
                type_text="Kickoff Return",
            ),
            _row("Joe Kicker kickoff, John Doe return for 22 yards.", type_text="Kickoff Return"),
        ]
    )
    assert out["kickoff_return_player_name"].to_list() == ["Arthur Jaffee", "John Doe"]


def test_fumble_player_not_blanked_by_yardage_digits():
    """Regression: after the ``\\d`` escape fix, the greedy ``(.+)(\\d{1,2})`` cleanup
    erased the whole fumbler capture whenever a yardage digit remained. It was
    removed -- the name must survive."""
    out = _run_player_cols(
        [_row("John Doe fumbled at the 25, recovered by Smith.", rush=True, fumble_vec=True, type_text="Rush")]
    )
    fp = out["fumble_player_name"][0]
    assert fp not in (None, ""), f"fumble_player blanked: {fp!r}"


def test_fumble_forced_player_extracted():
    out = _run_player_cols(
        [
            _row(
                "Joe Back rush for 5 yards, fumbled, forced by Bill Smith, recovered by Tom Jones at the 40.",
                rush=True,
                fumble_vec=True,
                type_text="Rush",
            )
        ]
    )
    assert out["fumble_forced_player_name"][0] == "Bill Smith"


def test_roster_player_id_attach_team_aware():
    """__attach_player_ids resolves {type}_player_id from the game roster, keyed by
    the player's team so an identical name on opposing rosters doesn't collide."""
    proc = CFBPlayProcess(gameId=1)
    proc.join_participants = False
    proc.game_roster = [
        {"athlete_id": 100, "full_name": "Joe Back", "team_id": 10},
        {"athlete_id": 200, "full_name": "Sam Sack", "team_id": 20},
        {"athlete_id": 300, "full_name": "Joe Back", "team_id": 20},  # same name, other team
    ]
    df = pl.DataFrame(
        [{"rusher_player_name": "Joe Back", "sack_player_name": "Sam Sack", "pos_team": 10, "def_pos_team": 20}]
    )
    out = proc._CFBPlayProcess__attach_player_ids(df)
    # team-aware: pos_team=10 -> Joe Back@10 (not the @20 namesake); def_pos_team=20 -> Sam Sack@20
    assert out["rusher_player_id"][0] == 100
    assert out["sack_player_id"][0] == 200


def test_garbage_player_name_nulled():
    """Obvious play-text artifacts ('... loss ...') are nulled before the id-join."""
    proc = CFBPlayProcess(gameId=1)
    proc.join_participants = False
    df = pl.DataFrame([{"rusher_player_name": "bea loss of", "pos_team": 10}])
    out = proc._CFBPlayProcess__attach_player_ids(df)
    assert out["rusher_player_name"][0] is None


def test_pre2014_team_abbrev_suffix_stripped_and_id_resolved():
    """2004-era text renders "Player Name (TEAM)"; the passer capture keeps the
    parenthetical. It must be shed so the name column is clean AND the roster
    id-join lands (previously "matt leinart usc" never matched "matt leinart").

    Real strings from cfb-raw game 242410259 (2004 VT/USC).
    """
    proc = CFBPlayProcess(gameId=1)
    proc.join_participants = False
    proc.game_roster = [
        {"athlete_id": 100, "full_name": "Matt Leinart", "team_id": 30},
        {"athlete_id": 200, "full_name": "Bryan Randall", "team_id": 40},
        {"athlete_id": 300, "full_name": "Reggie Bush", "team_id": 30},
    ]
    df = pl.DataFrame(
        [
            {"passer_player_name": "Matt Leinart (USC)", "pos_team": 30, "return_team": 30},
            {"passer_player_name": "Bryan Randall (VT)", "pos_team": 40, "return_team": 30},
            {"passer_player_name": "Reggie Bush (USC)", "pos_team": 30, "return_team": 30},
        ]
    )
    out = proc._CFBPlayProcess__attach_player_ids(df)
    assert out["passer_player_name"].to_list() == ["Matt Leinart", "Bryan Randall", "Reggie Bush"]
    assert out["passer_player_id"].to_list() == [100, 200, 300]


def test_narrative_tail_stripped_from_captured_name():
    """Pass-direction words and ESPN's missing-space concatenations bleed into the
    capture on 2005-2013 text. Real strings sampled from cfb-raw 2010-2013.
    """
    proc = CFBPlayProcess(gameId=1)
    proc.join_participants = False
    proc.game_roster = [
        {"athlete_id": 11, "full_name": "Russell Wilson", "team_id": 50},
        {"athlete_id": 22, "full_name": "Dominique Davis", "team_id": 50},
        {"athlete_id": 33, "full_name": "Raynard Horne", "team_id": 50},
    ]
    df = pl.DataFrame(
        [
            {"passer_player_name": "Russell Wilson sideline", "pos_team": 50},
            {"passer_player_name": "Russell Wilson deep out", "pos_team": 50},
            {"passer_player_name": "Dominique Davis screen", "pos_team": 50},
            {"passer_player_name": "Dominique Davis crossing", "pos_team": 50},
            {"passer_player_name": "Raynard Hornetackled by", "pos_team": 50},
        ]
    )
    out = proc._CFBPlayProcess__attach_player_ids(df)
    assert out["passer_player_name"].to_list() == [
        "Russell Wilson",
        "Russell Wilson",
        "Dominique Davis",
        "Dominique Davis",
        "Raynard Horne",
    ]
    assert out["passer_player_id"].to_list() == [11, 11, 22, 22, 33]


def test_fallback_join_tiers_are_team_scoped_and_uniqueness_gated():
    """Below exact match: first-initial+last, then bare surname -- both scoped to
    the fielding team and only when unique within it. An ambiguous surname must
    stay null rather than guess.
    """
    proc = CFBPlayProcess(gameId=1)
    proc.join_participants = False
    proc.game_roster = [
        {"athlete_id": 1, "full_name": "Anthony Smith", "team_id": 60},
        {"athlete_id": 2, "full_name": "Cornell Brockington", "team_id": 60},
        {"athlete_id": 3, "full_name": "Devon Jones", "team_id": 60},
        {"athlete_id": 4, "full_name": "Marcus Jones", "team_id": 60},  # surname collision
    ]
    df = pl.DataFrame(
        [
            {"rusher_player_name": "A. Smith", "pos_team": 60},  # initial tier
            {"rusher_player_name": "Brockington", "pos_team": 60},  # unique-surname tier
            {"rusher_player_name": "Jones", "pos_team": 60},  # ambiguous -> null
        ]
    )
    out = proc._CFBPlayProcess__attach_player_ids(df)
    assert out["rusher_player_id"].to_list() == [1, 2, None]


def _box(team_id, athletes):
    """Minimal ESPN summary boxscore shaped for _parse_espn_player_box."""
    return {
        "boxscore": {
            "players": [
                {
                    "team": {"id": team_id, "abbreviation": "AAA"},
                    "statistics": [
                        {
                            "name": "passing",
                            "keys": ["completions"],
                            "athletes": [
                                {"athlete": {"id": aid, "displayName": nm}, "stats": ["1"]} for aid, nm in athletes
                            ],
                        }
                    ],
                }
            ]
        }
    }


def test_boxscore_resolves_ids_when_roster_is_empty():
    """ESPN 404s the roster resource on a large minority of games (376 of 898 in
    2018). The per-player box score carries the same athlete-id namespace and is
    already in the summary, so it must still resolve ids with no roster at all.
    """
    proc = CFBPlayProcess(gameId=1)
    proc.join_participants = False
    proc.game_roster = None  # the 2018 failure mode
    proc.json = _box(60, [("777", "Sam Hartman"), ("888", "Gardner Minshew II")])
    df = pl.DataFrame(
        [
            {"passer_player_name": "Sam Hartman", "pos_team": 60},
            {"passer_player_name": "Gardner Minshew II", "pos_team": 60},
        ]
    )
    out = proc._CFBPlayProcess__attach_player_ids(df)
    assert out["passer_player_id"].to_list() == [777, 888]


def test_boxscore_supplements_a_partial_roster_without_displacing_it():
    """The box score is additive: roster-resolved ids stay, box-only players get
    resolved, and the two sources agreeing on a name keeps it unambiguous."""
    proc = CFBPlayProcess(gameId=1)
    proc.join_participants = False
    proc.game_roster = [{"athlete_id": 111, "full_name": "Rostered Passer", "team_id": 60}]
    proc.json = _box(
        60,
        [
            ("111", "Rostered Passer"),  # same id in both sources -> still unique
            ("222", "Box Only Passer"),  # absent from the roster
        ],
    )
    df = pl.DataFrame(
        [
            {"passer_player_name": "Rostered Passer", "pos_team": 60},
            {"passer_player_name": "Box Only Passer", "pos_team": 60},
        ]
    )
    out = proc._CFBPlayProcess__attach_player_ids(df)
    assert out["passer_player_id"].to_list() == [111, 222]


def test_conflicting_ids_across_sources_stay_null():
    """If roster and box disagree on a name's id, the name is ambiguous and must
    resolve to null rather than silently picking one."""
    proc = CFBPlayProcess(gameId=1)
    proc.join_participants = False
    proc.game_roster = [{"athlete_id": 111, "full_name": "Disputed Name", "team_id": 60}]
    proc.json = _box(60, [("999", "Disputed Name")])
    df = pl.DataFrame([{"passer_player_name": "Disputed Name", "pos_team": 60}])
    out = proc._CFBPlayProcess__attach_player_ids(df)
    assert out["passer_player_id"][0] is None


def test_local_player_known_only_by_initial_beats_an_opponents_full_name():
    """A current game's roster carries short names ("B. Glenn"). When the box score
    has only the opponent's same-named player in full, the full-name match must not
    take the play from the local "B. Glenn" the team-aware lookup would have found."""
    proc = CFBPlayProcess(gameId=1)
    proc.join_participants = False
    proc.game_roster = [
        {"athlete_id": 301, "full_name": "B. Glenn", "team_id": 60},
        {"athlete_id": 302, "full_name": "B. Glenn", "team_id": 70},
    ]
    proc.json = _box(70, [("302", "Brandon Glenn")])
    df = pl.DataFrame(
        [
            {"passer_player_name": "Brandon Glenn", "pos_team": 60},
            {"passer_player_name": "Brandon Glenn", "pos_team": 70},
        ]
    )
    out = proc._CFBPlayProcess__attach_player_ids(df)
    assert out["passer_player_id"].to_list() == [301, 302]


def test_fumbler_keeps_the_full_name_match_when_pos_team_is_only_a_guess():
    """``fumble_player_name`` maps to ``pos_team``, the kicking team on a punt, though
    the returner fumbles. The local initial-only preference must not apply there."""
    proc = CFBPlayProcess(gameId=1)
    proc.join_participants = False
    proc.game_roster = [
        {"athlete_id": 401, "full_name": "B. Glenn", "team_id": 60},
        {"athlete_id": 402, "full_name": "B. Glenn", "team_id": 70},
    ]
    proc.json = _box(70, [("402", "Brandon Glenn")])
    df = pl.DataFrame([{"fumble_player_name": "Brandon Glenn", "pos_team": 60}])
    out = proc._CFBPlayProcess__attach_player_ids(df)
    assert out["fumble_player_id"].to_list() == [402]


def test_legitimate_surname_colliding_with_a_stopword_is_preserved():
    """A real surname that IS one of the tail stopwords must survive.

    Blanket tail-stripping would turn "John Middle" into "John", and the surname
    fallback could then resolve it to a different athlete entirely. The strip is
    therefore only applied when the roster confirms the trimmed form.
    """
    proc = CFBPlayProcess(gameId=1)
    proc.join_participants = False
    proc.game_roster = [
        {"athlete_id": 501, "full_name": "John Middle", "team_id": 80},
        {"athlete_id": 502, "full_name": "Alex Screen", "team_id": 80},
        {"athlete_id": 503, "full_name": "John Passer", "team_id": 80},
    ]
    df = pl.DataFrame(
        [
            {"rusher_player_name": "John Middle", "pos_team": 80},
            {"rusher_player_name": "Alex Screen", "pos_team": 80},
        ]
    )
    out = proc._CFBPlayProcess__attach_player_ids(df)
    assert out["rusher_player_name"].to_list() == ["John Middle", "Alex Screen"]
    assert out["rusher_player_id"].to_list() == [501, 502]


def test_tail_word_does_not_resolve_via_the_surname_fallback():
    """A narrative tail word is itself a plausible surname, so the fuzzy tiers
    must not run until the tail is stripped.

    With "Russell Wilson" and "Alex Screen" both rostered, the captured text
    "Russell Wilson screen" hit the surname tier on the UNTRIMMED name and
    resolved to Alex Screen -- silent misattribution to the wrong player.
    """
    proc = CFBPlayProcess(gameId=1)
    proc.join_participants = False
    proc.game_roster = [
        {"athlete_id": 701, "full_name": "Russell Wilson", "team_id": 70},
        {"athlete_id": 702, "full_name": "Alex Screen", "team_id": 70},
    ]
    df = pl.DataFrame(
        [
            {"passer_player_name": "Russell Wilson screen", "pos_team": 70},
            {"passer_player_name": "Alex Screen", "pos_team": 70},  # exact still wins
        ]
    )
    out = proc._CFBPlayProcess__attach_player_ids(df)
    assert out["passer_player_name"].to_list() == ["Russell Wilson", "Alex Screen"]
    assert out["passer_player_id"].to_list() == [701, 702]


def test_name_that_is_entirely_a_tail_word_resolves_to_null():
    """If stripping the tail leaves nothing, there is no name to match -- the
    surname tier must not rescue it into a real athlete."""
    proc = CFBPlayProcess(gameId=1)
    proc.join_participants = False
    proc.game_roster = [{"athlete_id": 801, "full_name": "Alex Screen", "team_id": 70}]
    df = pl.DataFrame([{"passer_player_name": "screen", "pos_team": 70}])
    out = proc._CFBPlayProcess__attach_player_ids(df)
    assert out["passer_player_id"][0] is None


def test_unmatched_name_keeps_its_tail_rather_than_guessing():
    """With no roster evidence that a tail is narrative bleed, trimming would be a
    guess -- so the captured name is left as-is and the id stays null."""
    proc = CFBPlayProcess(gameId=1)
    proc.join_participants = False
    proc.game_roster = [{"athlete_id": 601, "full_name": "Someone Else", "team_id": 90}]
    df = pl.DataFrame([{"rusher_player_name": "Unknown Guy sideline", "pos_team": 90}])
    out = proc._CFBPlayProcess__attach_player_ids(df)
    assert out["rusher_player_name"][0] == "Unknown Guy sideline"
    assert out["rusher_player_id"][0] is None


def test_real_surname_not_damaged_by_tail_stripper():
    """The tail stripper is end-anchored on a closed stopword list; ordinary names
    (including a legitimate parenthetical-free name) must pass through intact."""
    proc = CFBPlayProcess(gameId=1)
    proc.join_participants = False
    df = pl.DataFrame(
        [
            {"rusher_player_name": "Middleton Banks", "pos_team": 70},
            {"rusher_player_name": "Deep Patel", "pos_team": 70},
            {"rusher_player_name": "LenDale White", "pos_team": 70},
        ]
    )
    out = proc._CFBPlayProcess__attach_player_ids(df)
    assert out["rusher_player_name"].to_list() == ["Middleton Banks", "Deep Patel", "LenDale White"]


# --- Interceptor extraction -------------------------------------------------
#
# The pre-fix pattern was `intercepted (.+)` gated on type.text in
# ("Interception Return", "Interception Return Touchdown") AND pass == True.
# Measured against 22 published seasons it missed 99.2% of interception
# returns and, where it did fire, captured the whole narrative tail
# ("by Hosea Wheeler at the WKU 47") instead of the name. These tests lock in
# the era-shaped replacement: an optional "by", an optional "#NN" jersey
# prefix, and case-toggle termination so the lowercase narrative tail
# (return/at/broken) cannot be folded into the captured name.


def _int_row(text: str) -> dict[str, str | bool]:
    return _row(text, pass_=True, type_text="Interception Return")


def test_interceptor_extracted_old_era_by_clause():
    out = _run_player_cols(
        [
            _int_row(
                "Bryan Randall (VT) pass across the middle intercepted by Lofa Tatupu (USC). Returned for 32 yards."
            ),
            _int_row("Paul Peterson (BC) pass right side intercepted by David Gater (BALL). Returned for 29 yards."),
        ]
    )
    assert out["interception_player_name"].to_list() == ["Lofa Tatupu", "David Gater"]


def test_interceptor_extracted_modern_spot_clause_not_narrative_tail():
    """Regression: the old pattern returned 'by Hosea Wheeler at the WKU 47'."""
    out = _run_player_cols(
        [
            _int_row("Devin Brown pass intercepted by Hosea Wheeler at the WKU 47"),
            _int_row("Caleb Williams pass intercepted by Xavier Watts at USC 50, returned 38 yds to USC 12"),
        ]
    )
    assert out["interception_player_name"].to_list() == ["Hosea Wheeler", "Xavier Watts"]


def test_interceptor_extracted_without_by_clause():
    """Newer ESPN texts drop the 'by': '<QB> pass intercepted <Name> return ...'."""
    out = _run_player_cols([_int_row("Diego Pavia pass intercepted Michael Oppong return for 8 yds to the NMSU 35")])
    assert out["interception_player_name"][0] == "Michael Oppong"


def test_interceptor_extracted_with_jersey_prefix_and_initial():
    """NCAA-style '#NN F.Last' and bare-initial names must both extract."""
    out = _run_player_cols(
        [
            _int_row("(01:30) Shotgun #4 B.Davenport pass intercepted by #3 J.Dugger at UL 38, End Of Play"),
            _int_row(
                "Travis Cox (USU) pass across the middle intercepted by S Castille (ALA). Returned for a 31 yard touchdown."
            ),
        ]
    )
    assert out["interception_player_name"].to_list() == ["J.Dugger", "S Castille"]


def test_interceptor_null_when_text_names_nobody():
    """Texts that never name the interceptor stay null -- the participants
    endpoint (pass_defender routing) is what fills these, not a guess."""
    out = _run_player_cols(
        [
            _int_row("Grayson James pass intercepted, touchback."),
            _int_row("Mike Diliello pass intercepted"),
        ]
    )
    assert out["interception_player_name"].to_list() == [None, None]


def _cleaned(col: str, names: list) -> list:
    proc = CFBPlayProcess(gameId=1)
    proc.join_participants = False
    df = pl.DataFrame({col: names, "pos_team": [10] * len(names), "return_team": [10] * len(names)})
    return proc._CFBPlayProcess__attach_player_ids(df)[col].to_list()


def test_regex_name_clause_runons_are_cut():
    """Regex-fallback names that ran into the next clause (real published strings, 2004-2026).
    The 25-character capture cuts mid-clause, so the tail is a fragment no tail rule matched."""
    assert _cleaned(
        "kickoff_return_player_name",
        ["Tommylee Lewistackled b", "Daryl Jonestackled by -", "Tyler Allenfumbled at t"],
    ) == ["Tommylee Lewis", "Daryl Jones", "Tyler Allen"]
    assert _cleaned(
        "punt_return_player_name", ["Kevonte Martin-Manley for", "Cordarrelle Patterson at", "Nathanael Hasselbeck  to"]
    ) == ["Kevonte Martin-Manley", "Cordarrelle Patterson", "Nathanael Hasselbeck"]
    assert _cleaned(
        "receiver_player_name",
        ["Logan Hall, clock:32", "Brett Bartolone, forced by Caleb Saulo, recovered by OrgSt Caleb Saulo at"],
    ) == ["Logan Hall", "Brett Bartolone"]
    assert _cleaned("fg_block_player_name", ["L.Webb (H: #19 S.Ashb"]) == ["L.Webb"]
    assert _cleaned("punt_block_player_name", ["J.Charles recovered by NEB #33 J.Jones at UMD19"]) == ["J.Charles"]
    assert _cleaned("punter_player_name", ["Tom Malone  by"]) == ["Tom Malone"]
    assert _cleaned("rusher_player_name", ["RJ Harvey 1 Yd"]) == ["RJ Harvey"]


def test_regex_name_that_is_not_a_name_is_nulled():
    """A spot, a clause, or ESPN's N/A placeholder read as the fumbler / receiver."""
    assert (
        _cleaned(
            "fumble_player_name", ["WAS30", "to the MiaOh 21", "by Darrell Taylor", "up the middle", "p the middle"]
        )
        == [None] * 5
    )
    assert _cleaned("receiver_player_name", ["N/A", "the"]) == [None, None]


def test_valid_names_are_untouched_by_the_clause_cut():
    names = [
        "Jaxon Smith-Njigba",
        "C.J. Moore",
        "Smith, John",
        "Armando Allen Jr.",
        "Le'Vander Liggins",
        "D'Andre Swift",
        "Chris Van de Water",
        "john Gibbs",  # a lowercase typo in ESPN's feed is still the player
        "Robert Griffin III",
        "Henry To'oto'o",
        "henry to'oto'o",  # a lowercase typo of an apostrophe name: "to" + "'" is no connective
        "Byron Ford",
    ]
    assert _cleaned("rusher_player_name", names) == names


def test_live_roster_is_the_team_pages_and_is_kept_for_the_usage_box(monkeypatch):
    """With no roster passed in, the pipeline reads the two team-roster pages once (not one request
    per athlete) and keeps them on the instance, where the usage box reads positions and teams."""
    import pytest

    from sportsdataverse.cfb import cfb_game_rosters as cgr

    roster = pl.DataFrame(
        {"athlete_id": [100], "team_id": [10], "full_name": ["J. Back"], "position_href": ["http://core/positions/9"]}
    )
    calls = []
    monkeypatch.setattr(cgr, "_game_roster_entries", lambda gid, **k: calls.append(gid) or roster)
    monkeypatch.setattr(cgr, "espn_cfb_game_rosters", lambda *a, **k: pytest.fail("per-athlete roster fetched"))
    proc = CFBPlayProcess(gameId=7)
    out = proc._CFBPlayProcess__attach_player_ids(pl.DataFrame([{"rusher_player_name": "J. Back", "pos_team": 10}]))
    assert calls == [7] and proc.game_roster is roster
    assert out["rusher_player_id"][0] == 100


def test_participants_fetch_honours_resolve_missing(monkeypatch):
    from sportsdataverse.cfb import cfb_play_participants as cpp

    seen = []
    monkeypatch.setattr(cpp, "espn_cfb_play_participants", lambda gid, **k: seen.append(k) or pl.DataFrame())
    CFBPlayProcess(gameId=7, resolve_missing=False)._CFBPlayProcess__join_participants(pl.DataFrame([{"id": 1}]))
    CFBPlayProcess(gameId=7)._CFBPlayProcess__join_participants(pl.DataFrame([{"id": 1}]))
    assert seen == [{"resolve_missing": False}, {"resolve_missing": True}]


def test_a_fumble_after_a_return_maps_to_the_returners_roster():
    """40185684643 (2026): ESPN files a punt's fumble under the kicking team (``pos_team``), but
    "#8 B.White return 2 yards ... fumbled by #8 B.White" is the returner's; the kicking team's own
    B. White must not take the id. A scrimmage fumble still maps to ``pos_team``."""
    proc = CFBPlayProcess(gameId=1)
    proc.join_participants = False
    proc.game_roster = [
        {"athlete_id": 401, "full_name": "Bo White", "team_id": 60},
        {"athlete_id": 402, "full_name": "Ben White", "team_id": 70},
    ]
    proc.json = _box(70, [])
    df = pl.DataFrame(
        [
            {
                "text": "#30 K.Punter punt 40 yards to the X20, #8 B.White return 2 yards to the X22 "
                "fumbled by #8 B.White at X22 recovered by X #5 A.Cover",
                "fumble_player_name": "B.White",
                "pos_team": 60,
                "def_pos_team": 70,
            },
            {
                "text": "#8 B.White rush middle for 3 yards fumbled by #8 B.White recovered by Y #9 C.Dee",
                "fumble_player_name": "B.White",
                "pos_team": 60,
                "def_pos_team": 70,
            },
        ]
    )
    out = proc._CFBPlayProcess__attach_player_ids(df)
    assert out["fumble_player_id"].to_list() == [402, 401]
    assert "__fumbler_team" not in out.columns
