"""Deterministic splitting of multi-ingredient drug-name fields.

ASSUMPTION: the supported separators indicate ingredient boundaries. Ingredient spelling,
salts, and qualifiers are preserved. Validate separator behavior against M1 samples.

Two cases look like separators but sit inside ONE ingredient name, so they are not split:
- slashes inside a virus strain name, e.g. ``INFLUENZA A VIRUS A/CALIFORNIA/7/2009 (H1N1)``
- the word AND between two single letters, e.g. ``SENNOSIDES A AND B``
"""

from __future__ import annotations

import re

_INGREDIENT_SEPARATOR_RE = re.compile(r"[\\/;+]|\bAND\b", re.IGNORECASE)

# Strain name: one letter, two or three "/segment" parts, then "/" and a 2-4 digit year
# (A/California/7/2009, A/Hong Kong/4801/2014, A/swine/Iowa/15/1930).
_STRAIN_NAME_RE = re.compile(r"\b[A-Z](?:/[^/\\;+()]+){2,3}/\d{2,4}\b", re.IGNORECASE)
_SINGLE_LETTER_RE = re.compile(r"[A-Z]", re.IGNORECASE)


def _is_separator(text: str, match: re.Match[str], strain_spans: list[tuple[int, int]]) -> bool:
    start, end = match.span()
    if any(lo <= start < hi for lo, hi in strain_spans):
        return False  # slash inside a strain name
    if match.group().upper() == "AND":
        before = text[:start].split()
        after = text[end:].split()
        if (
            before
            and after
            and _SINGLE_LETTER_RE.fullmatch(before[-1])
            and _SINGLE_LETTER_RE.fullmatch(after[0])
        ):
            return False  # "SENNOSIDES A AND B"
    return True


def split_ingredients(text: str | None) -> list[str]:
    """Split ingredient text, preserving first-seen order and spelling.

    Supported separators are backslash, slash, semicolon, plus, and the standalone
    word AND (not inside a strain name or between two single letters, see module
    docstring). Empty pieces are ignored. Duplicate pieces are removed case-insensitively.
    """
    if text is None:
        return []

    strain_spans = [m.span() for m in _STRAIN_NAME_RE.finditer(text)]
    pieces: list[str] = []
    last = 0
    for match in _INGREDIENT_SEPARATOR_RE.finditer(text):
        if _is_separator(text, match, strain_spans):
            pieces.append(text[last : match.start()])
            last = match.end()
    pieces.append(text[last:])

    seen: set[str] = set()
    ingredients: list[str] = []

    for piece in pieces:
        ingredient = piece.strip()
        if not ingredient:
            continue

        key = ingredient.casefold()
        if key in seen:
            continue

        seen.add(key)
        ingredients.append(ingredient)

    return ingredients
