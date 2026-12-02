"""RxNorm-backed matching rules used by the batch pipeline and interfaces."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from common.interfaces import Evidence, MatchResult, MatchStatus, record_id
from matching.candidates import (
    ExactCandidate,
    generate_brand_candidates,
    generate_exact_candidates,
)
from matching.fuzzy import generate_fuzzy_candidates
from matching.index import RxNormConcept, RxNormIndex
from matching.ingredients import split_ingredients
from matching.normalize import extract_strength, is_noninformative, normalize_name, strip_dose
from matching.scoring import (
    EXACT_INGREDIENT_SCORE,
    LEVEL_PRIORITY,
    TTY_LEVEL,
    TTY_PRIORITY,
    exact_score,
)

_INGREDIENT_TTYS = frozenset({"IN", "PIN", "MIN"})
_PRODUCT_TTYS = frozenset({"SCD", "SBD"})


@dataclass(frozen=True, slots=True)
class MatchChoice:
    rxcui: str | None
    method: str
    score: float
    evidence: tuple[dict[str, object], ...] = ()
    tty: str | None = None
    conflict: bool = False


def _candidate_key(candidate: ExactCandidate) -> tuple[object, ...]:
    return (
        -candidate.score,
        LEVEL_PRIORITY[candidate.match_level],
        TTY_PRIORITY[candidate.tty],
        candidate.rxcui,
        candidate.str_text.casefold(),
    )


def _choice(candidates: list[ExactCandidate]) -> MatchChoice | None:
    if not candidates:
        return None
    best = min(candidates, key=_candidate_key)
    conflict = any(
        item.rxcui != best.rxcui
        and item.score == best.score
        and item.match_level == best.match_level
        for item in candidates
    )
    return MatchChoice(
        rxcui=best.rxcui,
        method=best.match_method,
        score=best.score,
        evidence=best.evidence,
        tty=best.tty,
        conflict=conflict,
    )


class RxNormMatcher:
    """Deterministic exact, brand-to-ingredient, and blocked fuzzy matcher."""

    def __init__(self, concepts, relations=(), *, enable_fuzzy: bool = True) -> None:
        self.index = RxNormIndex(concepts, relations)
        self.enable_fuzzy = enable_fuzzy
        normalized: dict[str, list[RxNormConcept]] = {}
        ingredient_sets: dict[tuple[str, ...], list[RxNormConcept]] = {}
        self.rxcui_to_tty: dict[str, str] = {}

        for concept in self.index.concepts:
            self.rxcui_to_tty.setdefault(concept.rxcui, concept.tty)
            key = normalize_name(concept.str_text)
            if key:
                normalized.setdefault(key, []).append(concept)
            if concept.tty == "MIN":
                parts = self._ingredient_key(concept.str_text)
                if len(parts) > 1:
                    ingredient_sets.setdefault(parts, []).append(concept)

        self.normalized_names = {
            key: tuple(
                sorted(
                    values,
                    key=lambda item: (
                        TTY_PRIORITY[item.tty],
                        item.rxcui,
                        item.str_text.casefold(),
                    ),
                )
            )
            for key, values in normalized.items()
        }
        self.ingredient_sets = {
            key: tuple(sorted(values, key=lambda item: (item.rxcui, item.str_text.casefold())))
            for key, values in ingredient_sets.items()
        }
        self._fuzzy_cache: dict[str, tuple[ExactCandidate, ...]] = {}

    @staticmethod
    def _ingredient_key(value: str | None) -> tuple[str, ...]:
        parts = {normalize_name(part) for part in split_ingredients(value)}
        return tuple(sorted(part for part in parts if part))

    def _exact(self, value: str | None) -> list[ExactCandidate]:
        if is_noninformative(value):
            return []

        candidates = generate_exact_candidates(value, self.index)
        key = normalize_name(value)
        if key:
            present = {(item.rxcui, item.tty) for item in candidates}
            for concept in self.normalized_names.get(key, ()):
                source_strength = extract_strength(value)
                concept_strength = extract_strength(concept.str_text)
                if concept.tty in _PRODUCT_TTYS and source_strength and concept_strength:
                    if source_strength != concept_strength:
                        continue
                if (concept.rxcui, concept.tty) in present:
                    continue
                score = exact_score(concept.tty)
                candidates.append(
                    ExactCandidate(
                        rxcui=concept.rxcui,
                        tty=concept.tty,
                        str_text=concept.str_text,
                        match_method="exact",
                        match_level=TTY_LEVEL[concept.tty],
                        score=score,
                        evidence=(
                            {
                                "step": 1,
                                "rule": "normalized_name",
                                "detail": (
                                    f"normalized key {key!r} matches RxNorm STR "
                                    f"{concept.str_text!r} (TTY={concept.tty})"
                                ),
                                "score": score,
                                "rxcui": concept.rxcui,
                                "level": TTY_LEVEL[concept.tty],
                            },
                        ),
                    )
                )
        return candidates

    def _ingredient_candidates(self, value: str | None) -> list[ExactCandidate]:
        parts = self._ingredient_key(value)
        if not parts:
            return []
        if len(parts) > 1:
            return [
                ExactCandidate(
                    rxcui=concept.rxcui,
                    tty=concept.tty,
                    str_text=concept.str_text,
                    match_method="exact",
                    match_level="ingredient",
                    score=EXACT_INGREDIENT_SCORE,
                    evidence=(
                        {
                            "step": 1,
                            "rule": "exact_ingredient_set",
                            "detail": (
                                f"ingredient set {parts!r} matches RxNorm MIN {concept.str_text!r}"
                            ),
                            "score": EXACT_INGREDIENT_SCORE,
                            "rxcui": concept.rxcui,
                            "level": "ingredient",
                        },
                    ),
                )
                for concept in self.ingredient_sets.get(parts, ())
            ]
        return [item for item in self._exact(value) if item.tty in _INGREDIENT_TTYS]

    def _brand_ingredient_candidates(self, value: str | None) -> list[ExactCandidate]:
        candidates = generate_brand_candidates(value, self.index)
        if candidates:
            return candidates

        # A strength or dosage-form suffix can prevent a strict brand lookup. Retry
        # against the normalized brand key while retaining the RxNorm relation evidence.
        candidates = []
        for brand in self._exact(value):
            if brand.tty != "BN":
                continue
            for link in self.index.brand_to_ingredients.get(brand.rxcui, ()):
                orientation = (
                    f"RXCUI1={link.rxcui1} -> RXCUI2={link.rxcui2}; "
                    f"RELA={link.rela or 'unspecified'}, REL={link.rel or 'unspecified'}"
                )
                candidates.append(
                    ExactCandidate(
                        rxcui=link.ingredient.rxcui,
                        tty=link.ingredient.tty,
                        str_text=link.ingredient.str_text,
                        match_method="brand_to_ingredient",
                        match_level="ingredient",
                        score=0.90,
                        evidence=(
                            {
                                "step": 1,
                                "rule": "normalized_brand_name",
                                "detail": f"normalized input matches RxNorm BN {brand.str_text!r}",
                                "score": 0.90,
                                "rxcui": brand.rxcui,
                                "level": "brand",
                            },
                            {
                                "step": 2,
                                "rule": "brand_to_ingredient_relation",
                                "detail": f"{orientation}; ingredient={link.ingredient.str_text!r}",
                                "score": 0.90,
                                "rxcui": link.ingredient.rxcui,
                                "level": "ingredient",
                            },
                        ),
                    )
                )
        return candidates

    def _fuzzy(self, value: str | None) -> list[ExactCandidate]:
        if is_noninformative(value):
            return []
        cache_key = str(value)
        if cache_key in self._fuzzy_cache:
            return list(self._fuzzy_cache[cache_key])
        if len(normalize_name(value)) < 4:
            self._fuzzy_cache[cache_key] = ()
            return []

        # Fuzzy lookup is only for active ingredient terms, never branded or
        # dose-specific products which could introduce unsafe guesses.
        raw = generate_fuzzy_candidates(
            normalize_name(value), self.index, allowed_ttys=_INGREDIENT_TTYS
        )
        if raw:
            self._fuzzy_cache[cache_key] = tuple(raw)
            return raw
        simplified = normalize_name(value)
        if simplified and simplified != value:
            raw = generate_fuzzy_candidates(
                simplified, self.index, allowed_ttys=_INGREDIENT_TTYS
            )
        self._fuzzy_cache[cache_key] = tuple(raw)
        return []

    def match_faers_pair(
        self,
        drugname: str | None,
        prod_ai: str | None,
        *,
        enable_fuzzy: bool | None = None,
    ) -> MatchChoice:
        product_and_ingredient: list[ExactCandidate] = []
        product_and_ingredient.extend(
            item for item in self._exact(drugname) if item.tty in _PRODUCT_TTYS | _INGREDIENT_TTYS
        )
        product_and_ingredient.extend(self._ingredient_candidates(prod_ai))
        exact_choice = _choice(product_and_ingredient)
        if exact_choice:
            return exact_choice

        brand_choice = _choice(self._brand_ingredient_candidates(drugname))
        if brand_choice:
            return brand_choice

        # If RxNorm has a brand term but no ingredient relation, preserve that exact
        # term rather than guessing an ingredient.
        brand_exact = [item for item in self._exact(drugname) if item.tty == "BN"]
        exact_brand_choice = _choice(brand_exact)
        if exact_brand_choice:
            return exact_brand_choice

        use_fuzzy = self.enable_fuzzy if enable_fuzzy is None else enable_fuzzy
        if not use_fuzzy:
            return MatchChoice(None, "none", 0.0)

        # prod_ai is the stronger ingredient signal and usually has far fewer unique
        # values than free-text drugname. Fuzzy name lookup is reserved for rows with
        # no usable active ingredient to keep the full FAERS batch tractable.
        fuzzy = self._fuzzy(prod_ai)
        if not fuzzy and is_noninformative(prod_ai):
            fuzzy = self._fuzzy(strip_dose(drugname))
        selected = _choice(fuzzy)
        return selected or MatchChoice(None, "none", 0.0)

    def match_product_ingredient(self, value: str | None) -> MatchChoice | None:
        candidates = self._ingredient_candidates(value)
        selected = _choice(candidates)
        if selected:
            return MatchChoice(
                selected.rxcui,
                "substance",
                EXACT_INGREDIENT_SCORE,
                selected.evidence,
                selected.tty,
            )
        return None

    def match_egypt(
        self,
        commercial_name: str,
        scientific_name: str | None,
        *,
        enable_fuzzy: bool | None = None,
    ) -> MatchChoice:
        parts = self._ingredient_key(scientific_name)
        candidates = self._ingredient_candidates(scientific_name)
        selected = _choice(candidates)
        if selected:
            method = "ingredient_set" if len(parts) > 1 else "ingredient"
            return MatchChoice(
                selected.rxcui, method, selected.score, selected.evidence, selected.tty
            )

        brand = _choice(self._brand_ingredient_candidates(commercial_name))
        if brand:
            return MatchChoice(brand.rxcui, "ingredient", brand.score, brand.evidence, brand.tty)

        use_fuzzy = self.enable_fuzzy if enable_fuzzy is None else enable_fuzzy
        if not use_fuzzy:
            return MatchChoice(None, "none", 0.0)

        # Don't fuzzy match a brand name or a multi-ingredient blend. A wrong
        # RxCUI is more harmful than leaving these rows for manual review.
        if len(parts) > 1 or not scientific_name or is_noninformative(scientific_name):
            return MatchChoice(None, "none", 0.0)
        fuzzy = _choice(self._fuzzy(scientific_name))
        if fuzzy:
            return MatchChoice(fuzzy.rxcui, "fuzzy", fuzzy.score, fuzzy.evidence, fuzzy.tty)
        return MatchChoice(None, "none", 0.0)

    def match(self, record: dict[str, Any]) -> MatchResult:
        drugname = record.get("drugname")
        prod_ai = record.get("prod_ai")
        choice = self.match_faers_pair(drugname, prod_ai)
        if choice.conflict:
            status = MatchStatus.CONFLICT
        elif choice.rxcui is None:
            status = MatchStatus.UNMATCHED
        elif choice.method == "fuzzy":
            status = MatchStatus.NEEDS_REVIEW
        else:
            status = MatchStatus.MATCHED

        evidence = tuple(
            Evidence(
                rule=str(item.get("rule", "matching_rule")),
                detail=str(item.get("detail", "")),
                score=float(item["score"]) if item.get("score") is not None else None,
            )
            for item in choice.evidence
        )
        return MatchResult(
            original_record_id=record_id(record),
            original_drug_name=str(drugname) if drugname is not None else None,
            matched_drug_id=None if choice.conflict else choice.rxcui,
            match_status=status,
            confidence_score=choice.score,
            matching_evidence=evidence,
            reference_source="RXNORM" if choice.rxcui else None,
        )

    def match_batch(self, records) -> list[MatchResult]:
        return [self.match(record) for record in records]
