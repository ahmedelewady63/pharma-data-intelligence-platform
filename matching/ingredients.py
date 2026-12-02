"""Deterministic splitting of multi-ingredient drug-name fields.

ASSUMPTION: the supported separators indicate ingredient boundaries. Ingredient spelling,
salts, and qualifiers are preserved. Validate separator behavior against M1 samples.
"""

from __future__ import annotations

import re

_INGREDIENT_SEPARATOR_RE = re.compile(r"[\\/;+]", re.IGNORECASE)
_INFLUENZA_STRAIN_RE = re.compile(r"\bINFLUENZA\s+[A-Z]\s+VIRUS\b", re.IGNORECASE)


def split_ingredients(text: str | None) -> list[str]:
    """Split ingredient text, preserving first-seen order and spelling.

    Supported separators are backslash, slash, semicolon, and plus. Slash characters
    in influenza strain names are preserved, and the word AND is retained because it
    can be part of a single ingredient name (for example, SENNOSIDES A AND B).
    Empty pieces are ignored. Duplicates are removed case-insensitively.
    """
    if text is None:
        return []

    seen: set[str] = set()
    ingredients: list[str] = []

    separator_re = _INGREDIENT_SEPARATOR_RE
    if _INFLUENZA_STRAIN_RE.search(text):
        separator_re = re.compile(r"[\\;+]")

    for piece in separator_re.split(text):
        ingredient = piece.strip()
        if not ingredient:
            continue

        key = ingredient.casefold()
        if key in seen:
            continue

        seen.add(key)
        ingredients.append(ingredient)

    return ingredients
