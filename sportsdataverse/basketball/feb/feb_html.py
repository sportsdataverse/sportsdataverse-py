"""The FEB site's pages: a small HTML tree (stdlib ``html.parser``) and the readers that turn a page into a record."""

from __future__ import annotations

import re
from datetime import date
from html.parser import HTMLParser
from typing import Any, Dict, Iterator, List, Optional, Sequence, Tuple, Union

__all__: List[str] = []

_VOID = frozenset(
    {"area", "base", "br", "col", "embed", "hr", "img", "input", "link", "meta", "param", "source", "track", "wbr"}
)


class _Node:
    """One element: tag, attributes, children (``_Node`` or text) and parent."""

    __slots__ = ("attrs", "children", "parent", "tag")

    def __init__(self, tag: str, attrs: Sequence[Tuple[str, Optional[str]]], parent: Optional["_Node"]) -> None:
        self.tag = tag
        self.attrs: Dict[str, Optional[str]] = dict(attrs)
        self.children: List[Union["_Node", str]] = []
        self.parent = parent

    def iter(self) -> Iterator["_Node"]:
        """Descendants in document order through an explicit stack (deep pages cannot recurse)."""
        stack: List[Union["_Node", str]] = list(reversed(self.children))
        while stack:
            node = stack.pop()
            if isinstance(node, _Node):
                yield node
                stack.extend(reversed(node.children))

    def text(self) -> str:
        """Collapsed text of the subtree; ``<br>`` separates words (``SABADO<br/>17/10/2026``)."""
        parts: List[str] = []
        stack: List[Union["_Node", str]] = list(reversed(self.children))
        while stack:
            node = stack.pop()
            if isinstance(node, _Node):
                if node.tag == "br":
                    parts.append(" ")
                stack.extend(reversed(node.children))
            else:
                parts.append(node)
        return re.sub(r"\s+", " ", "".join(parts)).strip()

    def classes(self) -> set:
        """The element's CSS classes."""
        return set((self.attrs.get("class") or "").split())

    def find(
        self,
        tag: Optional[str] = None,
        cls: Optional[str] = None,
        id_end: Optional[str] = None,
        name_end: Optional[str] = None,
    ) -> Optional["_Node"]:
        """First descendant matching every given criterion, else ``None``."""
        return next(self.findall(tag, cls, id_end, name_end), None)

    def findall(
        self,
        tag: Optional[str] = None,
        cls: Optional[str] = None,
        id_end: Optional[str] = None,
        name_end: Optional[str] = None,
    ) -> Iterator["_Node"]:
        """Descendants matching every given criterion (tag, class, id suffix, name suffix)."""
        for n in self.iter():
            if tag and n.tag != tag:
                continue
            if cls and cls not in n.classes():
                continue
            if id_end and not (n.attrs.get("id") or "").endswith(id_end):
                continue
            if name_end and not (n.attrs.get("name") or "").endswith(name_end):
                continue
            yield n


class _Builder(HTMLParser):
    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.root = self.cur = _Node("#root", (), None)

    def handle_starttag(self, tag: str, attrs: Any) -> None:
        node = _Node(tag, attrs, self.cur)
        self.cur.children.append(node)
        if tag not in _VOID:
            self.cur = node

    def handle_startendtag(self, tag: str, attrs: Any) -> None:
        self.cur.children.append(_Node(tag, attrs, self.cur))

    def handle_endtag(self, tag: str) -> None:
        n: Optional[_Node] = self.cur
        while n is not None and n.tag != tag:
            n = n.parent
        if n is not None and n.parent is not None:  # unmatched end tags are ignored
            self.cur = n.parent

    def handle_data(self, data: str) -> None:
        self.cur.children.append(data)


def _dom(html: str) -> _Node:
    b = _Builder()
    b.feed(html)
    b.close()
    return b.root


class _NotParsed(Exception):
    """The page is not the data asked for: a missing selector or table, header drift, a row of the
    wrong width, or another scope (group, season).

    ``empty`` marks a page that is the right one but holds no games or results; the runtime raises
    it as ``NoDataError``. Every other refusal is an ``AssetFetchError``.
    """

    def __init__(self, msg: str, *, empty: bool = False) -> None:
        super().__init__(msg)
        self.empty = empty


def _same(a: Any, b: Any) -> bool:
    """Type-strict equality: ``1`` is not ``True`` and ``"1"`` is not ``1``; tuples compare element-wise."""
    if isinstance(a, (tuple, list)) and isinstance(b, (tuple, list)):
        return type(a) is type(b) and len(a) == len(b) and all(_same(x, y) for x, y in zip(a, b))
    return type(a) is type(b) and a == b


def _int_text(s: str | None) -> int | None:
    s = (s or "").strip().replace(".", "")
    return int(s) if re.fullmatch(r"[+-]?\d+", s) else None


def _qint(href: str | None, key: str) -> int | None:
    m = re.search(rf"[?&]{key}=(-?\d+)", href or "")
    return int(m.group(1)) if m else None


def _iso(dmy: str | None) -> str | None:
    m = re.fullmatch(r"(\d{2})/(\d{2})/(\d{4})", (dmy or "").strip())
    if not m:
        return None
    try:
        return date(int(m.group(3)), int(m.group(2)), int(m.group(1))).isoformat()
    except ValueError:
        return None


def _options(select: _Node | None) -> list[dict[str, Any]]:
    if select is None:
        return []
    return [
        {"value": _int_text(o.attrs.get("value")), "label": o.text(), "selected": "selected" in o.attrs}
        for o in select.findall("option")
    ]


def _choice(html: str, menu: str, value: int) -> dict[str, str] | None:
    """The form that a schedule page sends when ``value`` is picked in ``menu``; ``None`` when it is picked already.

    The page's bearer token is a field of the form too. It is left out: the page does not need it.

    Raises:
        _NotParsed: the page has no such menu, or (``empty``) the menu has no such entry.
    """
    root = _dom(html)
    select = root.find("select", name_end=menu)
    options = _options(select)
    if select is None:
        raise _NotParsed(f"no {menu} menu")
    if value not in [o["value"] for o in options]:  # also a menu that is still empty
        listed = ", ".join(f"{o['value']} {o['label']}" for o in options)
        raise _NotParsed(f"{menu} has no {value}, only {listed}", empty=True)
    if [o["value"] for o in options if o["selected"]] == [value]:
        return None
    form = {
        str(n.attrs["name"]): n.attrs.get("value") or ""
        for n in root.findall("input")
        if (n.attrs.get("name") or "").startswith("__")
    }
    for other in root.findall("select"):
        chosen = next((o["value"] for o in _options(other) if o["selected"]), None)
        if other.attrs.get("name") and chosen is not None:
            form[str(other.attrs["name"])] = str(chosen)
    name = str(select.attrs["name"])
    return {**form, name: str(value), "__EVENTTARGET": name, "__EVENTARGUMENT": ""}


def _cells(tr: _Node) -> list[_Node]:
    return [c for c in tr.children if isinstance(c, _Node) and c.tag in ("td", "th")]


def _header_texts(table: _Node) -> list[str]:
    first = next(iter(table.findall("tr")), None)
    return [] if first is None else [c.text() for c in _cells(first)]


def _rows(table: _Node, header: list[str], what: str) -> list[list[_Node]]:
    trs = list(table.findall("tr"))
    if not trs:
        raise _NotParsed(f"{what}: no rows")
    got = _header_texts(table)
    if got != header:
        raise _NotParsed(f"{what}: header drift {got} != {header}")
    body = [_cells(tr) for tr in trs[1:]]
    for cells in body:
        if len(cells) != len(header):
            raise _NotParsed(f"{what}: row width {len(cells)} != {len(header)}")
    return body


def _team(cell: _Node, which: int = 0) -> tuple[int | None, str]:
    links = [a for a in cell.findall("a") if "Equipo.aspx" in (a.attrs.get("href") or "")]
    if len(links) <= which:
        raise _NotParsed("team link missing")
    a = links[which]
    return _qint(a.attrs.get("href"), "i"), a.text()


def _game(cell: _Node) -> tuple[int | None, str]:
    a = next((a for a in cell.findall("a") if "Partido.aspx" in (a.attrs.get("href") or "")), None)
    if a is None:
        raise _NotParsed("game link missing")
    return _qint(a.attrs.get("href"), "p"), a.text()


_WEEKDAYS = {
    "LUNES": "Monday",
    "MARTES": "Tuesday",
    "MIÉRCOLES": "Wednesday",
    "JUEVES": "Thursday",
    "VIERNES": "Friday",
    "SÁBADO": "Saturday",
    "DOMINGO": "Sunday",
}


def _when(text: str) -> dict[str, str | None]:
    """A scheduled calendar cell (``SÁBADO 17/10/2026 19:30``) -> English weekday, ISO date, time."""
    m = re.fullmatch(r"(\S+)\s+(\d{2}/\d{2}/\d{4})(?:\s+(\d{1,2}:\d{2}))?", text.strip())
    if not m or m.group(1).upper() not in _WEEKDAYS:
        return {"weekday": None, "date": None, "time": None}
    return {"weekday": _WEEKDAYS[m.group(1).upper()], "date": _iso(m.group(2)), "time": m.group(3)}


def _score(text: str) -> tuple[int | None, int | None, str]:
    m = re.fullmatch(r"(\d+)-(\d+)", text.strip())
    return (int(m.group(1)), int(m.group(2)), "played") if m else (None, None, "scheduled")


def _header(root: _Node, g: int, t: int) -> dict[str, Any]:
    """Page title block + season select, checked against the request (type-strict, fails closed)."""
    logo = root.find("img", id_end="logoCategoriaImage")
    src = (logo.attrs.get("src") or "") if logo else ""
    wrap = root.find("div", cls="wrapper-text")
    liga = wrap.find("span", cls="liga") if wrap else None
    temporada = wrap.find("span", cls="temporada") if wrap else None
    seasons = _options(root.find("select", name_end="temporadasDropDownList"))
    selected = [o["value"] for o in seasons if o["selected"]]
    if not (logo and liga and temporada and seasons):
        raise _NotParsed("page header (logo, liga, temporada, season select) missing")
    if not _same((_qint(src, "g"), _qint(src, "t")), (g, t)):
        raise _NotParsed(f"out of scope: logo g/t {(_qint(src, 'g'), _qint(src, 't'))}, asked for {(g, t)}")
    if not _same(selected, [t]) or not _same(temporada.text(), f"{t}/{t + 1}"):
        raise _NotParsed(f"out of scope: season {selected} / {temporada.text()!r}, asked for {t}")
    return {
        "group": g,
        "season_start": t,
        "season_label": temporada.text(),
        "competition": liga.text(),
        "seasons": [{"season_start": o["value"], "label": o["label"]} for o in seasons],
        "phases": [
            {"phase_id": o["value"], "label": o["label"], "selected": o["selected"]}
            for o in _options(root.find("select", name_end="gruposDropDownList"))
        ],
    }


def _calendar_record(html: str, g: int, t: int) -> dict[str, Any]:
    root = _dom(html)
    rec = _header(root, g, t)
    page = root.find("div", id_end="page-calendario") or root
    rec["playoff_series_ids"] = sorted(
        {_qint(a.attrs.get("href"), "f") for a in page.findall("a") if "Series.aspx?f=" in (a.attrs.get("href") or "")}
    )
    games: list[dict[str, Any]] = []
    rnd: dict[str, Any] | None = None
    for n in page.iter():
        if n.tag == "h1" and "titulo-modulo" in n.classes():
            m = re.fullmatch(r"Jornada\s+(\d+)\s*(.*)", n.text())
            if not m:
                raise _NotParsed(f"round header drift: {n.text()!r}")
            rnd = {"round": int(m.group(1)), "round_label": n.text(), "round_date": _iso(m.group(2))}
        elif n.tag == "table" and (n.attrs.get("id") or "").endswith("DataGrid3"):
            if rnd is None:
                raise _NotParsed("game table before any round header")
            for cells in _rows(n, ["Local", "Resultado", "Visitante"], "calendar"):
                hid, hname = _team(cells[0])
                aid, aname = _team(cells[2])
                gid, result = _game(cells[1])
                hs, as_, status = _score(result)
                games.append(
                    {
                        **rnd,
                        "game_id": gid,
                        "home_team_id": hid,
                        "home_team": hname,
                        "away_team_id": aid,
                        "away_team": aname,
                        "result_text": result,
                        "home_score": hs,
                        "away_score": as_,
                        "status": status,
                        **_when(result),
                    }
                )
    if not games:
        raise _NotParsed("calendar has zero games", empty=True)
    rec["games"] = games
    return rec


_RESULT_HEADER = ["Equipos", "Resultado", "Fecha", "Hora"]
_STANDINGS_HEADER = ["Po", "Equipo", "PJ", "PG", "PP", "PF", "PC", "DIF", "%", "R"]
# Finished seasons print league points instead: every table with statistics saved from 2020-21 to 2025-26 does, and
# Primera FEB 2019-20. Only 2026-27, in progress in December 2026, has DIF and %.
_STANDINGS_HEADER_PT = ["Po", "Equipo", "PJ", "PG", "PP", "PF", "PC", "PT", "R"]
# With a sanctioned club in the table, a last column without a name marks it "S". PT has the deduction already.
_STANDINGS_HEADER_PT_S = [*_STANDINGS_HEADER_PT, ""]
_FINAL_HEADER = ["Po", "Equipo"]


def _round_games(table: _Node | None, what: str) -> list[dict[str, Any]]:
    if table is None:
        return []
    out: list[dict[str, Any]] = []
    for cells in _rows(table, _RESULT_HEADER, what):
        hid, hname = _team(cells[0], 0)
        aid, aname = _team(cells[0], 1)
        gid, result = _game(cells[1])
        hs, as_, status = _score(result)
        out.append(
            {
                "game_id": gid,
                "home_team_id": hid,
                "home_team": hname,
                "away_team_id": aid,
                "away_team": aname,
                "result_text": result,
                "home_score": hs,
                "away_score": as_,
                "status": status,
                "date": _iso(cells[2].text()),
                "time": cells[3].text() or None,
            }
        )
    return out


def _pct_text(s: str | None) -> float | None:
    m = re.fullmatch(r"(\d+(?:,\d+)?)%", (s or "").strip())
    return float(m.group(1).replace(",", ".")) if m else None


def _results_record(html: str, g: int, t: int) -> dict[str, Any]:
    root = _dom(html)
    rec = _header(root, g, t)
    comp = root.find("input", id_end="CodCategoriaHiddenField")
    rec["comp_id"] = comp.attrs.get("value") if comp else None
    if not (isinstance(rec["comp_id"], str) and rec["comp_id"].isdigit()):
        raise _NotParsed("CodCategoriaHiddenField (CompID) missing")
    rec["rounds"] = [
        {"round_id": o["value"], "label": o["label"], "selected": o["selected"]}
        for o in _options(root.find("select", name_end="jornadasDropDownList"))
    ]
    titles = [h.text() for h in root.findall("h1", cls="titulo-modulo")]
    rec["results_title"] = next((x for x in titles if x.startswith("Resultados")), None)
    rec["next_round_title"] = next((x for x in titles if x.startswith("Próxima")), None)
    rec["results"] = _round_games(root.find("table", id_end="_jornadaDataGrid"), "results")
    rec["next_round"] = _round_games(root.find("table", id_end="_proximaJornadaDataGrid"), "next round")
    st = root.find("table", id_end="_clasificacionDataGrid")
    rec["standings"] = []
    if st is not None:
        header = _header_texts(st)
        by_points = header in (_STANDINGS_HEADER_PT, _STANDINGS_HEADER_PT_S)
        for c in _rows(st, header if by_points else _STANDINGS_HEADER, "standings"):
            if header == _STANDINGS_HEADER_PT_S and (mark := c.pop().text()) not in ("", "S"):
                raise _NotParsed(f"standings: unknown mark {mark!r} in the last column")
            tid, name = _team(c[1])
            streak = c[-1].text()
            scored, conceded = _int_text(c[5].text()), _int_text(c[6].text())
            diff = None if scored is None or conceded is None else scored - conceded
            rec["standings"].append(
                {
                    "position": _int_text(c[0].text()),
                    "team_id": tid,
                    "team": name,
                    "played": _int_text(c[2].text()),
                    "won": _int_text(c[3].text()),
                    "lost": _int_text(c[4].text()),
                    "points_for": scored,
                    "points_against": conceded,
                    "point_diff": diff if by_points else _int_text(c[7].text()),
                    "win_pct": None if by_points else _pct_text(c[8].text()),
                    "league_points": _int_text(c[7].text()) if by_points else None,
                    "streak": _int_text(streak),
                    "streak_text": streak or None,
                }
            )
    fin = root.find("table", id_end="_clasificacionFinalDataGrid")
    rec["final_standings"] = []
    if fin is not None:
        for c in _rows(fin, _FINAL_HEADER, "final standings"):
            tid, name = _team(c[1])
            rec["final_standings"].append({"position": _int_text(c[0].text()), "team_id": tid, "team": name})
    if not rec["results"]:
        raise _NotParsed("results page has zero result rows", empty=True)
    return rec


def _page_record(kind: str, html: str, g: int, t: int) -> dict[str, Any]:
    """Parse a schedule page (``kind`` ``calendar`` or ``results``) for group ``g`` and season START year ``t``.

    Raises:
        _NotParsed: not the page asked for (see the class); ``empty`` when it holds no games.
    """
    build = {"calendar": _calendar_record, "results": _results_record}[kind]
    try:
        return build(html, g, t)
    except _NotParsed:
        raise
    except Exception as exc:  # an odd page is a refusal, never a crash (RecursionError is a RuntimeError)
        raise _NotParsed(f"parser error: {type(exc).__name__}") from None


def _shown_games(kind: str, html: str, g: int, t: int) -> set[int]:
    """The ids of the games in the page's own table; none on a page without games.

    Raises:
        _NotParsed: not a page of group ``g`` and season START year ``t``.
    """
    try:
        rec = _page_record(kind, html, g, t)
    except _NotParsed as exc:
        if exc.empty:
            return set()
        raise
    return {x["game_id"] for x in rec["games" if kind == "calendar" else "results"] if x["game_id"] is not None}


_ROSTER_HEADER = [
    "", "Nombre", "Puesto", "Dorsal", "Nacimiento", "Nacionalidad", "Formación", "Altura", "Peso",
]  # fmt: skip


def _roster_row(cells: list[_Node], team_id: int) -> dict[str, Any]:
    link = next(iter(cells[1].findall("a")), None)
    href = link.attrs.get("href") if link is not None else None
    if link is None or _qint(href, "c") is None or not _same(_qint(href, "i"), team_id):
        raise _NotParsed("squad: a player link is missing or names another team")
    # an empty cell is a dash; the birth cell is a date and, on some rows, a place after it
    text = [None if c.text() in ("", "-") else c.text() for c in cells]
    born, _, place = (text[4] or "").partition(" ")
    if born and _iso(born) is None:
        raise _NotParsed("squad: a birth date is not a date")
    if text[6] not in (None, "SI", "NO") or any(t and not re.fullmatch(r"\d+", t) for t in text[7:9]):
        raise _NotParsed("squad: a training, height or weight cell in another format")
    return {
        "player_id": _qint(href, "c"),
        "player": link.text(),
        "position": text[2],
        "jersey": text[3],
        "birth_date": _iso(born),
        "birth_place": place.strip() or None,
        "nationality": text[5],
        "trained_in_spain": text[6],
        "height_cm": _int_text(text[7]),
        "weight_kg": _int_text(text[8]),
    }


def _team_record(html: str, team_id: int) -> dict[str, Any]:
    """Parse the squad of a team page (``/equipo/{team_id}``). The page's club office (phone, mail, address, president)
    and coach are left out on purpose: they are contact and personal data.

    Raises:
        _NotParsed: not the page of ``team_id`` or not its layout; ``empty`` when it lists no player.
    """
    try:
        root = _dom(html)
        actions = [(f.attrs.get("action") or "").rstrip("/") for f in root.findall("form")]
        if f"/equipo/{team_id}" not in actions:
            raise _NotParsed(f"out of scope: the page is not team {team_id}")
        box = root.find("div", "wrapper-text")
        name, title = box.find("span", "titulo") if box else None, root.find("div", "tituloSeccion")
        if name is None or title is None:
            raise _NotParsed("team page: no title")
        # "<club> <competition> 2025/2026"
        scope = re.fullmatch(re.escape(name.text()) + r" (.+) (\d{4})/(\d{4})", title.text())
        if not scope or int(scope.group(3)) != int(scope.group(2)) + 1:
            raise _NotParsed(f"team page: the title {title.text()!r} names no season")
        table = next((t for t in root.findall("table") if "Nacimiento" in _header_texts(t)), None)
        if table is None:
            raise _NotParsed("team page: no squad table")
        rows = [_roster_row(cells, team_id) for cells in _rows(table, _ROSTER_HEADER, "squad")]
    except _NotParsed:
        raise
    except Exception as exc:  # an odd page is a refusal, never a crash (RecursionError is a RuntimeError)
        raise _NotParsed(f"parser error: {type(exc).__name__}") from None
    if not rows:
        raise _NotParsed(f"team {team_id} lists no player", empty=True)
    return {
        "team_id": team_id,
        "team": name.text(),
        "competition": scope.group(1),
        "season": int(scope.group(3)),
        "players": rows,
    }
