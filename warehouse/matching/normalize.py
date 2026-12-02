"""Small, reusable helpers for cleaning drug names before matching."""

from __future__ import annotations

import re
import unicodedata

# Examples removed by this pattern: 500 MG, 0.5 g, and 500 mg/5 ml.
_UNIT = r"MCG|UG|MG|KG|GRAMS?|G|ML|L|IU|MEQ|MMOL|UNITS?|%"
_STRENGTH_RE = re.compile(
    rf"\b(?P<value>\d+(?:[.,]\d+)?)\s*[- ]?\s*(?P<unit>{_UNIT})"
    rf"(?:\s*/\s*(?P<per_value>\d+(?:[.,]\d+)?)\s*[- ]?\s*(?P<per_unit>{_UNIT}))?"
    r"(?![A-Z0-9])",
    re.IGNORECASE,
)

_FORM_WORDS = {
    "TABLET": "TABLET",
    "TABLETS": "TABLET",
    "TAB": "TABLET",
    "TABS": "TABLET",
    "CAPSULE": "CAPSULE",
    "CAPSULES": "CAPSULE",
    "CAP": "CAPSULE",
    "CAPS": "CAPSULE",
    "SOFTGEL": "SOFTGEL",
    "SUSPENSION": "SUSPENSION",
    "SUSP": "SUSPENSION",
    "SOLUTION": "SOLUTION",
    "SYRUP": "SYRUP",
    "INJECTION": "INJECTION",
    "INJECTABLE": "INJECTION",
    "CREAM": "CREAM",
    "OINTMENT": "OINTMENT",
    "GEL": "GEL",
    "DROPS": "DROPS",
    "SUPPOSITORY": "SUPPOSITORY",
    "PATCH": "PATCH",
}

_ROUTE_WORDS = {
    "ORAL": "ORAL",
    "PO": "ORAL",
    "INTRAVENOUS": "INTRAVENOUS",
    "IV": "INTRAVENOUS",
    "INTRAMUSCULAR": "INTRAMUSCULAR",
    "IM": "INTRAMUSCULAR",
    "TOPICAL": "TOPICAL",
    "SUBCUTANEOUS": "SUBCUTANEOUS",
    "SC": "SUBCUTANEOUS",
    "OPHTHALMIC": "OPHTHALMIC",
    "OTIC": "OTIC",
    "NASAL": "NASAL",
    "INHALATION": "INHALATION",
    "RECTAL": "RECTAL",
    "VAGINAL": "VAGINAL",
}

_WORDS_TO_REMOVE = set(_FORM_WORDS) | set(_ROUTE_WORDS) | {"USP"}
_PLACEHOLDERS = {
    "UNKNOWN",
    "UNK",
    "NOT SPECIFIED",
    "NOT REPORTED",
    "NOT AVAILABLE",
    "UNSPECIFIED",
    "N A",
    "NA",
    "NONE",
    "NULL",
    "NO NAME",
    "NO NAME AVAILABLE",
}


def fold_unicode(value: str | None) -> str:
    """Convert text to uppercase ASCII; for example, Café becomes CAFE."""
    if value is None:
        return ""
    text = unicodedata.normalize("NFKD", str(value))
    return text.encode("ascii", errors="ignore").decode("ascii").upper()


def extract_strength(value: str | None) -> list[tuple[str, str]]:
    """Return dose numbers and units found in a name."""
    text = fold_unicode(value)
    found: list[tuple[str, str]] = []

    for match in _STRENGTH_RE.finditer(text):
        amount = match.group("value").replace(",", ".")
        unit = match.group("unit").upper()
        per_amount = match.group("per_value")
        per_unit = match.group("per_unit")

        if per_amount and per_unit:
            unit = f"{unit}/{per_amount.replace(',', '.')}{per_unit.upper()}"

        found.append((amount, unit))

    return found


def strip_dose(value: str | None) -> str:
    """Remove dose values but keep other words such as route and dosage form."""
    text = fold_unicode(value)
    text = _STRENGTH_RE.sub(" ", text)
    text = re.sub(r"(?<![A-Z0-9])[./-]+(?![A-Z0-9])", " ", text)
    return " ".join(text.split())


def extract_form_route_hints(value: str | None) -> dict[str, str | None]:
    """Find a familiar dosage form and route if they are written in the name."""
    words = set(re.findall(r"[A-Z0-9]+", fold_unicode(value)))
    form = next((name for word, name in _FORM_WORDS.items() if word in words), None)
    route = next((name for word, name in _ROUTE_WORDS.items() if word in words), None)
    return {"dosage_form": form, "route": route}


def normalize_name(value: str | None) -> str:
    """Make a simple matching key: uppercase, remove dose/noise, tidy punctuation."""
    text = strip_dose(value)
    text = re.sub(r"[^A-Z0-9]+", " ", text)
    words = text.split()
    words = [word for word in words if word not in _WORDS_TO_REMOVE]
    return " ".join(words)


def split_parenthetical(value: str | None) -> tuple[str, str] | None:
    """Split a name like ``TYLENOL (ACETAMINOPHEN)`` into its two parts."""
    text = strip_dose(value)
    open_paren = text.find("(")
    close_paren = text.rfind(")")
    if open_paren < 0 or close_paren < open_paren:
        return None

    left = normalize_name(text[:open_paren])
    inside = normalize_name(text[open_paren + 1 : close_paren])
    if not left or not inside or "(" in inside or ")" in inside:
        return None
    return left, inside


def is_noninformative(value: str | None) -> bool:
    """Return True for empty placeholders or vaccine lot numbers."""
    text = fold_unicode(value).strip()
    if not text:
        return True
    if re.match(r"^(?:VACCINE\s+)?LOT\b", text):
        return True
    return normalize_name(text) in _PLACEHOLDERS
