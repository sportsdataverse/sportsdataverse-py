"""Callable metadata shared by reference page rendering and the offline docs index.

Return plain text cells. Escape Markdown table delimiters only in the page renderer.
"""

from __future__ import annotations

import enum
import inspect
import re
from typing import TYPE_CHECKING, TypedDict

if TYPE_CHECKING:
    from docstring_parser import DocstringReturns


class ParameterDoc(TypedDict):
    name: str
    type: str
    default: str
    description: str


class CallableDoc(TypedDict):
    signature: str | None
    short: str
    long: str
    params: list[ParameterDoc]
    returns: str
    raises: list[dict[str, str]]
    example: str
    methods: list[MethodDoc]


class MethodDoc(CallableDoc):
    name: str


class _Fallback(TypedDict):
    params: list[dict[str, str]]
    returns: str
    example: str


VOCAB_RAISES = (
    (
        ("NoDataError", "NoESPNDataError"),
        "NoDataError: The host answered 404 -- the requested resource does not exist.",
    ),
    (
        ("ValueError",),
        "ValueError: The host answered 400 / 422 -- the request is wrong; retrying cannot help.",
    ),
    (
        ("AssetFetchError",),
        "AssetFetchError: The fetch failed (a non-2xx answer or a connection failure after "
        "retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer "
        "is unknown, not empty.",
    ),
)


# A sentence break: end punctuation, then a capital / code span / paren (``e.g. 401`` stays whole).
_SENTENCE_BREAK = re.compile(r"(?<=[.!?])\s+(?=[A-Z`(])")


#: Alias class name -> the class it is (``errors.NoESPNDataError is errors.NoDataError``), from ``VOCAB_RAISES``.
_RAISES_ALIAS = {alias: names[0] for names, _line in VOCAB_RAISES for alias in names[1:]}


def _merge_raises(rows: list[dict]) -> list[dict]:
    """One row per exception (keyed on the bare class name, an alias on its class), texts joined, repeats dropped.

    Each text gets a leading capital; a ``None`` entry (a docstring saying what happens
    instead of raising) is not an exception and is skipped."""
    merged: dict[str, dict] = {}
    for r in rows:
        exc = r["exc"].strip()
        if not exc or exc == "None":
            continue
        desc = r["description"].strip()
        bare = exc.rsplit(".", 1)[-1]
        key = _RAISES_ALIAS.get(bare, bare)
        row = merged.setdefault(key, {"exc": exc, "parts": []})
        if bare != key:  # an alias (NoESPNDataError) names the class more specifically than the vocabulary line
            row["exc"] = exc
        parts = row["parts"]
        for s in _SENTENCE_BREAK.split(desc[:1].upper() + desc[1:]):
            if s and s not in parts:
                parts.append(s)
    out = []
    for m in merged.values():
        text = m["parts"][0] if m["parts"] else ""
        for s in m["parts"][1:]:
            text += ("" if text[-1] in ".!?" else ".") + " " + s
        out.append({"exc": m["exc"], "description": text})
    return out


def _stable_signature(obj: object) -> inspect.Signature:
    """``inspect.signature(obj)``, the same on every supported Python (PRE-1008 gate sweep).

    An ``Enum`` subclass's signature is ``EnumMeta.__call__``'s, which Python 3.12 changed from
    ``(value, names=None, *, module=None, ...)`` to ``(*values)``, so the rendered pages differed between the
    3.10 floor and 3.13. Every Enum renders the 3.12+ form.
    """

    if isinstance(obj, type) and issubclass(obj, enum.Enum):
        return inspect.Signature([inspect.Parameter("values", inspect.Parameter.VAR_POSITIONAL)])
    if not callable(obj):
        raise TypeError("Expected a callable")
    return inspect.signature(obj)


def _ann_str(annotation: object) -> str:
    """Stringify a signature annotation cleanly for the autodoc Parameters table.

    Annotations may be live types (``int``, ``pl.DataFrame``) or strings (PEP 563
    ``from __future__ import annotations`` makes every annotation a string). Strip
    surrounding quotes and module qualifiers (``pl.DataFrame`` -> ``DataFrame``,
    ``sportsdataverse.errors.NoEspnDataError`` -> ``NoEspnDataError``) so the table
    stays readable. Subscripted generics (``list[int]``) and unions keep their
    bracketed/`|`-joined form but with each component qualifier stripped."""
    import re as _re

    if isinstance(annotation, str):
        text = annotation.strip().strip("'\"")
    else:
        # Prefer a __name__ for plain classes; fall back to repr for typing forms.
        text = getattr(annotation, "__name__", None) or str(annotation)
        # ``typing.Optional[int]`` etc. render with a ``typing.`` prefix via str().
        text = text.replace("typing.", "")
    # Drop dotted module qualifiers on each identifier-ish token, keeping the final
    # component (e.g. ``pl.DataFrame`` -> ``DataFrame``). Leaves brackets, commas,
    # ``|`` and spaces intact so generics/unions survive.
    text = _re.sub(r"\b(?:[A-Za-z_][\w]*\.)+([A-Za-z_]\w*)", r"\1", text)
    return text.strip()


_PROSE_SECTION_RE = re.compile(
    r"^(See Also|Notes?|Returns?|Raises?|Warnings?|Warning|Todo|References?)\s*:?\s*$",
    re.IGNORECASE,
)
_RST_DIRECTIVE_RE = re.compile(r"^\.\.\s+\S")

# Any docstring SECTION HEADER -- a line that is JUST the header word (optionally
# followed by ``:``). Used by :func:`_clean_long` to truncate the prose wall the
# moment a section starts, and by :func:`_fallback_doc_sections` to split the
# raw docstring into sections. Kept broad (every Google/NumPy/reST heading we
# know) so no section body ever leaks into the rendered prose.
_DOC_SECTION_NAMES = (
    "Args",
    "Arguments",
    "Parameters",
    "Param",
    "Returns",
    "Return",
    "Yields",
    "Yield",
    "Raises",
    "Example",
    "Examples",
    "See Also",
    "Note",
    "Notes",
    "References",
    "Reference",
    "Warning",
    "Warnings",
    "Attributes",
    "Todo",
)
_DOC_SECTION_HEADER_RE = re.compile(
    r"^\s*(?:" + "|".join(re.escape(n) for n in _DOC_SECTION_NAMES) + r")\s*:?\s*$",
    re.IGNORECASE,
)
# Section header that may carry trailing content on the same line (``Args: foo``).
# Only the subset of headers we actively extract in the lenient fallback.
_FALLBACK_HEADER_RE = re.compile(
    r"^\s*(Args|Arguments|Parameters|Param|Returns|Return|Yields|Yield|Raises"
    r"|Examples?|See Also|Notes?)\s*:\s*(.*)$",
    re.IGNORECASE,
)
# A Google-style ``name (type): desc`` or ``name: desc`` arg-line OPENER. The
# name must be a bare identifier (no spaces), which is what distinguishes a new
# entry from a wrapped continuation line.
_ARG_LINE_RE = re.compile(
    r"^(?P<name>\*{0,2}[A-Za-z_]\w*)\s*(?:\((?P<type>[^)]*)\))?\s*:\s*(?P<desc>.*)$",
)
# reST inline link: ``text <url>``_  -> capture text + url.
_RST_LINK_RE = re.compile(r"`([^`<]+?)\s*<([^>]+)>`_+")
# Bare reST trailing-underscore / role artifacts left after link stripping, e.g.
# a dangling `` `_ `` or `` ` ``-wrapped fragment with no target.
# Not the opening of a literal that starts with an underscore (``` ``_request`` ```).
_RST_BACKTICK_ARTIFACT_RE = re.compile(r"(?<!`)`_+(?!\w)")
# Sphinx cross-reference roles: :func:`X`, :class:`X`, etc. -> `X`
_RST_ROLE_RE = re.compile(r":(?:func|class|mod|meth|attr|data|ref|obj|exc):`([^`]+)`")
# reST double-backtick literals: ``X`` -> `X`
_RST_DBL_BACKTICK_RE = re.compile(r"``([^`]+)``")


def _strip_rst_links(text: str) -> str:
    """Convert reST inline links to plain markdown and drop stray reST artifacts.

    * `` `text <url>`_ `` -> ``[text](url)`` (markdown link).
    * Any remaining bare `` `_ `` / `` `__ `` trailing-underscore artifacts are
      removed so they do not render as literal backtick+underscore noise.

    Safe on text with no reST links (returns it unchanged); never raises."""
    if not text:
        return text
    out = _RST_LINK_RE.sub(lambda m: f"[{m.group(1).strip()}]({m.group(2).strip()})", text)
    out = _RST_BACKTICK_ARTIFACT_RE.sub("", out)
    return out


def _normalize_rst(text: str) -> str:
    """Normalize reST markup in docstring prose to standard markdown inline code.

    Applies in order (idempotent — running twice yields the same result):
    1. Sphinx cross-reference roles: ``:func:`X``` / ``:class:`X``` / etc.
       -> `` `X` `` (drop the ``:role:`` prefix, keep the backticked target).
    2. Double-backtick literals: ````X```` -> `` `X` ``.
    3. reST inline links: `` `text <url>`_ `` -> ``[text](url)``.
    4. Bare trailing-underscore artifacts: `` `_ `` -> removed.

    Safe on ``None`` / empty strings and on text that has already been
    normalized; never raises."""
    if not text:
        return text
    out = _RST_ROLE_RE.sub(r"`\1`", text)
    out = _RST_DBL_BACKTICK_RE.sub(r"`\1`", out)
    out = _RST_LINK_RE.sub(lambda m: f"[{m.group(1).strip()}]({m.group(2).strip()})", out)
    out = _RST_BACKTICK_ARTIFACT_RE.sub("", out)
    return out


def _returns_prose(ds_returns: DocstringReturns | None) -> str:
    """Reconstruct Returns prose from a ``docstring_parser`` DocstringReturns.

    ``docstring_parser`` splits a Google-style ``Returns:`` body on the first
    colon into ``(type_name, description)``. When the body is an inline code
    span like ``col: dtype, ...``, the colon INSIDE the span is mistaken for
    the type/description separator — leaving ``type_name`` a dangling ``col``
    fragment (with an unbalanced backtick) and ``description`` the remainder,
    which :func:`_normalize_rst` then cannot pair (emitting a stray trailing
    ``\\`\\``). Legit Google return types (``pl.DataFrame``, ``dict[str, X]``)
    never contain a backtick, so recombine ONLY in that mis-split case, then
    normalize reST -> markdown. Empty / ``None`` input yields ``""``.
    """
    if ds_returns is None or not ds_returns.description:
        return ""
    desc = ds_returns.description
    tname = (getattr(ds_returns, "type_name", None) or "").strip()
    if "`" in tname:
        desc = f"{tname}: {desc}"
    return _normalize_rst(" ".join(desc.split()))


def _clean_long(text: str) -> str:
    """Defensive truncation of a docstring's long-description prose.

    ``docstring_parser`` occasionally fails to split a Google-style docstring
    (e.g. wrapped multi-line ``Args`` descriptions defeat the parser) and dumps
    the ENTIRE docstring -- Args/Returns/Example/See Also -- into
    ``long_description``. This helper truncates at the first line that is a
    section HEADER (:data:`_DOC_SECTION_HEADER_RE`) or a reST literal-block
    intro (a line ending in ``::``), so no section body ever leaks into the
    rendered prose wall. Returns the dedented, stripped prose before that point;
    reST links are normalized. Never raises."""
    if not text:
        return ""
    lines = text.splitlines()
    collected: list[str] = []
    for ln in lines:
        s = ln.strip()
        if _DOC_SECTION_HEADER_RE.match(ln):
            break
        if s.endswith("::"):  # reST literal-block intro (e.g. ``Quick start::``)
            break
        collected.append(ln)
    import textwrap

    block = textwrap.dedent("\n".join(collected)).strip()
    return _normalize_rst(block)


def _fallback_doc_sections(raw: str) -> _Fallback:
    """Lenient Google-section extractor for docstrings the strict parser drops.

    When ``docstring_parser`` yields no params/returns/example but the raw
    docstring clearly has ``Args:``/``Returns:``/``Example(s):`` headers (the
    classic failure: a wrapped multi-line Arg description such as ``4 for
    all-star, 5 for off-season`` makes the strict Google parser raise), this
    recovers them by hand.

    Returns ``{"params": [...], "returns": str, "example": str}`` where each
    param is ``{"arg_name", "type_name", "description"}``. Continuation lines
    (lines that do NOT open a new ``name (...):`` / ``name:`` entry) are
    space-joined onto the previous param's description. Returns empty pieces when
    it finds no section; it is plain string work, so an exception here is a bug and
    propagates (A-L11) instead of silently dropping a page's Args/Returns."""
    out: _Fallback = {"params": [], "returns": "", "example": ""}
    if not raw:
        return out
    lines = raw.splitlines()
    # Group lines into sections keyed by header name. Anything before the
    # first header is preamble (short/long description) and ignored here.
    sections: dict[str, list[str]] = {}
    current: str | None = None
    for ln in lines:
        m = _FALLBACK_HEADER_RE.match(ln)
        if m:
            current = m.group(1).strip().lower()
            sections.setdefault(current, [])
            trailing = m.group(2).strip()
            if trailing:
                sections[current].append("    " + trailing)
            continue
        if current is not None:
            sections[current].append(ln)

    def section(*keys: str) -> list[str]:
        for k in keys:
            if k in sections:
                return sections[k]
        return []

    # --- Args / Parameters ---------------------------------------------
    arg_lines = section("args", "arguments", "parameters", "param")
    params: list[dict[str, str]] = []
    for raw_line in arg_lines:
        s = raw_line.strip()
        if not s:
            continue
        am = _ARG_LINE_RE.match(s)
        if am and (am.group("type") is not None or " " not in am.group("name")):
            # New entry. Guard: a continuation line like "4 for all-star: x"
            # would falsely match name="4"? No -- name must be an identifier
            # (\w starting with a letter/underscore), so leading-digit
            # continuations are treated as continuations below.
            params.append(
                {
                    "arg_name": am.group("name"),
                    "type_name": (am.group("type") or "").strip(),
                    "description": am.group("desc").strip(),
                },
            )
        elif params:
            # Continuation of the previous param's description.
            joined = (params[-1]["description"] + " " + s).strip()
            params[-1]["description"] = joined
        # else: stray line before any param -- ignore.
    for p in params:
        p["description"] = _normalize_rst(" ".join(p["description"].split()))
    out["params"] = params

    # --- Returns / Yields ----------------------------------------------
    ret_lines = section("returns", "return", "yields", "yield")
    if ret_lines:
        ret = textwrap_dedent_join(ret_lines)
        ret = " ".join(ret.split())
        # Strip a leading ``pl.DataFrame:`` / ``type:`` prefix if present.
        rm = re.match(r"^[A-Za-z_][\w.\[\], |]*\s*:\s*(.*)$", ret)
        if rm and rm.group(1):
            ret = rm.group(1).strip()
        out["returns"] = _normalize_rst(ret)

    # --- Example / Examples --------------------------------------------
    ex_lines = section("examples", "example")
    if ex_lines:
        out["example"] = textwrap_dedent_join(ex_lines).strip()
    return out


def textwrap_dedent_join(lines: list[str]) -> str:
    """Dedent a block of section lines and join into a single string."""
    import textwrap

    return textwrap.dedent("\n".join(lines))


def _clean_example(text: str) -> str:
    """Strip reST intro lines and trailing prose sections from a parsed example block.

    docstring_parser folds the entire ``Examples:`` section body into
    ``ds.examples[0].description``, which means the rendered text may contain:

    * A leading reST literal-block intro line (e.g. ``Quick start::``).
    * Trailing prose sections that docstring_parser did not split off
      (``See Also:``, ``Notes:``, RST ``.. _ref:`` footnotes, etc.).

    This helper:

    1. Skips leading blank lines then strips exactly ONE leading line whose
       stripped form ends with ``::`` (the reST literal-block marker).  Only
       a *single* intro is removed; if the first real content is already code
       it is kept intact.
    2. Collects lines until the first trailing-prose sentinel: a line whose
       stripped form matches a known prose section header (``See Also``,
       ``Notes``, ``Returns``, ``Raises``, ``Warnings``, ``Todo``,
       ``References`` -- optionally followed by ``:``) OR a bare RST
       ``.. directive`` line (``.. _ref:``, ``.. note::``, etc.).
    3. ``textwrap.dedent``-strips the collected block and ``.strip()``s it.
    4. Returns ``""`` when nothing real remains.
    """
    lines = text.splitlines()
    i = 0
    n = len(lines)

    # Step 1 — skip leading blank lines.
    while i < n and not lines[i].strip():
        i += 1

    # Step 2 — skip exactly ONE leading reST intro line (ends with "::").
    # A line is a "pure intro" when it is non-empty, ends with "::", and is
    # not itself indented code (indented lines are kept regardless).
    if i < n:
        stripped = lines[i].strip()
        if stripped.endswith("::") and stripped != "::":
            # Only skip when the line looks like prose, not code.  We treat a
            # line as prose when it has no leading whitespace (or very little)
            # AND it does not look like a Python statement.
            leading_spaces = len(lines[i]) - len(lines[i].lstrip())
            looks_like_code = leading_spaces >= 4 or stripped.startswith(("from ", "import ", ">>>"))
            if not looks_like_code:
                i += 1  # consume the intro line
                # Also skip the blank line(s) that follow the reST intro
                # so they don't defeat textwrap.dedent (blank lines have
                # zero leading spaces and would anchor the common indent to 0).
                while i < n and not lines[i].strip():
                    i += 1

    # Step 3 — collect lines until a prose-section sentinel.  Mid-block reST
    # literal-block intro lines (a prose line ending in ``::``, e.g.
    # ``Pull a specific date::``) are not code; left verbatim they render as a
    # broken statement inside the ```python``` fence.  Convert each to a ``# ``
    # comment so the example stays valid Python and reads as a labeled step.
    collected: list[str] = []
    for j in range(i, n):
        s = lines[j].strip()
        if _PROSE_SECTION_RE.match(s):
            break
        if _RST_DIRECTIVE_RE.match(lines[j]):
            break
        if s.endswith("::") and s != "::":
            leading_spaces = len(lines[j]) - len(lines[j].lstrip())
            looks_like_code = leading_spaces >= 4 or s.startswith(("from ", "import ", ">>>"))
            if not looks_like_code:
                # A reST literal-block intro can wrap across several prose lines,
                # only the LAST of which carries the ``::`` (e.g. "Construct a
                # fresh instance directly (rarely needed -- prefer\n``update_config``)::").
                # Absorb the preceding contiguous prose lines of that intro into
                # the label so they don't leak into the code fence as a broken
                # statement. Stop at a blank line, indented code (>=4), an
                # import/>>> line, or an already-emitted ``# `` label.
                parts = [s[:-2].rstrip().rstrip(":").strip()]
                while collected:
                    prev = collected[-1]
                    prev_s = prev.strip()
                    if not prev_s:
                        break
                    prev_indent = len(prev) - len(prev.lstrip())
                    if prev_indent >= 4 or prev_s.startswith(("from ", "import ", ">>>", "#")):
                        break
                    parts.insert(0, collected.pop().strip())
                label = " ".join(p for p in parts if p)
                pad = " " * leading_spaces
                collected.append(f"{pad}# {label}" if label else "")
                continue
        collected.append(_strip_rst_links(lines[j]))

    # Step 4 — dedent and strip.
    # textwrap.dedent uses the minimum common leading whitespace across ALL
    # non-blank lines.  When a collected block mixes 4-space-indented code with
    # 0-space section-header lines (``Section label::``), the common indent is
    # 0 and dedent is a no-op.  We instead compute the indent from the FIRST
    # non-blank collected line and strip that prefix from every line, which
    # matches what a human reader expects when the block starts with indented
    # code (after the intro was removed) but also contains 0-indent headers.
    stripped_lines = [ln for ln in collected if ln.strip()]
    if not stripped_lines:
        return ""
    first_indent = len(stripped_lines[0]) - len(stripped_lines[0].lstrip())
    if first_indent > 0:
        prefix = " " * first_indent
        collected = [ln[first_indent:] if ln.startswith(prefix) else ln for ln in collected]
    result = "\n".join(collected).strip()
    return result


# Default object.__init__ docstring -- carries no real constructor docs, so a
# class whose __init__ shows only this is treated as having no __init__ docstring.
_INIT_DOC_BOILERPLATE = "Initialize self."


def _parse_doc_params(raw: str) -> dict:
    """``{arg_name: {"description","type_name"}}`` parsed from a raw docstring.

    Strict ``docstring_parser`` first; the lenient ``_fallback_doc_sections``
    recovery only when the strict parse yields no params (wrapped multi-line
    Google ``Args`` defeat the strict parser)."""
    from docstring_parser import ParseError, parse

    raw = raw or ""
    try:
        ds = parse(raw)
    except ParseError:  # a malformed section: _fallback_doc_sections recovers it below
        ds = None
    out: dict[str, dict] = {}
    ds_params = list(ds.params) if ds is not None else []
    for p in ds_params:
        if p.arg_name:
            out[p.arg_name] = {"description": p.description or "", "type_name": p.type_name or ""}
    if not ds_params:
        for p in _fallback_doc_sections(raw)["params"]:
            out.setdefault(p["arg_name"], {"description": p["description"], "type_name": p["type_name"]})
    return out


def _method_signature(method: object) -> str:
    """``inspect.signature(method)`` as a call string with ``self``/``cls`` dropped."""

    if not callable(method):
        return "(...)"
    try:
        sig = inspect.signature(method)
    except (ValueError, TypeError):
        return "(...)"
    params = [p for n, p in sig.parameters.items() if n not in ("self", "cls")]
    try:
        return str(sig.replace(parameters=params))
    except (ValueError, TypeError):
        return "(...)"


def _augment_class_view(cls: type, view: CallableDoc) -> None:
    """In-place: enrich a class autodoc ``view`` with constructor-doc backfill +
    a per-method doc-view list.

    A class commonly documents its constructor arguments on ``__init__`` rather
    than on the class object that ``inspect.getdoc`` reads (e.g. CFBPlayProcess),
    so blank constructor param cells are backfilled from ``__init__``. Each public
    (non-underscore) method gets its own :func:`describe_callable` so the template can
    render the method's signature, description, parameters, returns, and example."""

    init_raw = inspect.getdoc(getattr(cls, "__init__", None)) or ""
    if init_raw.startswith(_INIT_DOC_BOILERPLATE):
        init_raw = ""
    if init_raw:
        init_params = _parse_doc_params(init_raw)
        for p in view["params"]:
            if p["description"]:
                continue
            ip = init_params.get(p["name"])
            if ip and ip["description"]:
                p["description"] = _normalize_rst(" ".join(ip["description"].split()))
                if not p["type"] and ip["type_name"]:
                    p["type"] = ip["type_name"]

    methods: list[MethodDoc] = []
    for name, member in inspect.getmembers(cls, predicate=lambda m: inspect.isfunction(m) or inspect.ismethod(m)):
        if name.startswith("_"):
            continue
        method: MethodDoc = {**describe_callable(member), "name": name}
        method["signature"] = _method_signature(member)
        methods.append(method)
    methods.sort(key=lambda m: m["name"])
    view["methods"] = methods


def describe_callable(obj: object) -> CallableDoc:
    """Parsed docstring + signature for rich autodoc rendering of ``obj``.

    Robust to missing docstrings, classes, builtins, and un-introspectable
    callables: every field falls back to an empty value rather than raising. Param
    descriptions and explicit types come from the docstring. Missing types
    fall back to the live annotation. ``self``/``cls`` and ``*args``/``**kwargs`` are dropped from the table.

    For a class, ``inspect.signature``/``getdoc`` resolve the constructor; the
    returned view is then enriched by :func:`_augment_class_view` with a
    ``methods`` list (one doc-view per public method). Non-class objects carry an
    empty ``methods`` list."""

    from docstring_parser import ParseError, parse

    raw = inspect.getdoc(obj) or ""
    try:
        ds = parse(raw)
    except ParseError:  # a malformed section: _fallback_doc_sections recovers it below
        ds = None

    # Lenient recovery for docstrings the strict parser drops (wrapped multi-line
    # Google ``Args`` defeat it: 0 params, whole body dumped into long_description).
    ds_params = list(ds.params) if ds is not None else []
    ds_returns = ds.returns if ds is not None else None
    ds_examples = ds.examples if ds is not None else []
    ds_short = ds.short_description if ds is not None else ""
    ds_long = ds.long_description if ds is not None else ""

    need_fallback = (
        not ds_params
        and (ds_returns is None or not ds_returns.description)
        and not (ds_examples and ds_examples[0].description)
    )
    fb: _Fallback = _fallback_doc_sections(raw) if need_fallback else {"params": [], "returns": "", "example": ""}

    # Param descriptions: prefer the strict parser; fall back to the lenient one.
    doc_params = {p.arg_name: p for p in ds_params}
    fb_params = {p["arg_name"]: p for p in fb["params"]}

    try:
        sig = _stable_signature(obj)
    except (ValueError, TypeError):
        sig = None
    params: list[ParameterDoc] = []
    if sig is not None:
        for name, sp in sig.parameters.items():
            if name in ("self", "cls") or sp.kind in (sp.VAR_POSITIONAL, sp.VAR_KEYWORD):
                continue
            dp = doc_params.get(name)
            fbp = fb_params.get(name)
            ann = "" if sp.annotation is sp.empty else _ann_str(sp.annotation)
            default = "" if sp.default is sp.empty else repr(sp.default)
            desc = ""
            if dp is not None and dp.description:
                desc = " ".join((dp.description or "").split())
            elif fbp is not None and fbp["description"]:
                desc = " ".join(fbp["description"].split())
            doc_type = (dp.type_name if dp is not None and dp.type_name else "") or (
                fbp["type_name"] if fbp is not None and fbp["type_name"] else ""
            )
            params.append(
                {
                    "name": name,
                    "type": (doc_type or ann),
                    "default": default,
                    "description": _normalize_rst(desc),
                },
            )

    long = _clean_long(ds_long or "")
    returns = ""
    if ds_returns is not None and ds_returns.description:
        returns = _returns_prose(ds_returns)
    elif fb["returns"]:
        returns = fb["returns"]
    raw_example = ds_examples[0].description if ds_examples and ds_examples[0].description else ""
    if not raw_example and fb["example"]:
        raw_example = fb["example"]
    example = _clean_example(raw_example)
    # ponytail: strict-parser Raises only; a docstring the strict parser drops renders none
    raises = _merge_raises(
        [
            {"exc": r.type_name, "description": _normalize_rst(" ".join((r.description or "").split()))}
            for r in (ds.raises if ds is not None else [])
            if r.type_name
        ]
    )
    result: CallableDoc = {
        "signature": str(sig) if sig is not None else None,
        "short": _normalize_rst((ds_short or "").strip()),
        "long": long,
        "params": params,
        "returns": returns,
        "raises": raises,
        "example": example,
        "methods": [],
    }
    if inspect.isclass(obj):
        _augment_class_view(obj, result)
    return result
