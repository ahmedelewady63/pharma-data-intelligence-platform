"""Observation metrics from the contract's dataguard_seed_checks.

These are numbers to WATCH between quarters, not pass/fail rules, so they are written to a
quality_observations table instead of the rejected records. Each metric keeps its numerator
and denominator so a reviewer can see what the percentage is made of.
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping, Sequence
from typing import Any

from dataguard.profiling import is_missing

OBSERVATION_COLUMNS = ("run_id", "metric", "numerator", "denominator", "value", "note")


def _row(metric: str, num: int, den: int, note: str = "") -> dict[str, Any]:
    value = round(num / den, 6) if den else None
    return {"metric": metric, "numerator": num, "denominator": den, "value": value, "note": note}


def report_count_difference(
    drug_rows: Iterable[Mapping[str, Any]], reac_rows: Iterable[Mapping[str, Any]]
) -> list[dict[str, Any]]:
    """Distinct primaryid in drug vs reac. The first check found a difference of 3 reports."""
    drug = {str(r["primaryid"]) for r in drug_rows if not is_missing(r.get("primaryid"))}
    reac = {str(r["primaryid"]) for r in reac_rows if not is_missing(r.get("primaryid"))}
    return [
        {
            "metric": "faers.reports_drug_minus_reac",
            "numerator": len(drug) - len(reac),
            "denominator": len(drug),
            "value": float(len(drug) - len(reac)),
            "note": f"drug={len(drug)} reac={len(reac)} only_in_drug={len(drug - reac)} "
            f"only_in_reac={len(reac - drug)}",
        }
    ]


def outcome_coverage(
    drug_rows: Iterable[Mapping[str, Any]], outc_rows: Iterable[Mapping[str, Any]]
) -> list[dict[str, Any]]:
    """Share of reports (primaryid in drug) with at least one outcome row (about 58% before)."""
    drug = {str(r["primaryid"]) for r in drug_rows if not is_missing(r.get("primaryid"))}
    outc = {str(r["primaryid"]) for r in outc_rows if not is_missing(r.get("primaryid"))}
    return [_row("faers.reports_with_outcome", len(drug & outc), len(drug))]


def multi_ingredient_rate(
    drug_rows: Iterable[Mapping[str, Any]], separator: str
) -> list[dict[str, Any]]:
    """Share of drug rows whose prod_ai holds several ingredients (about 6.6% before).

    The contract says the raw separator is kept but does not name it, so the caller must
    say which one to count; there is no default on purpose.
    """
    if not separator:
        raise ValueError("separator is required (the contract does not name it)")
    num = den = 0
    for row in drug_rows:
        value = row.get("prod_ai")
        if is_missing(value):
            continue
        den += 1
        if separator in str(value):
            num += 1
    return [_row("faers.prod_ai_multi_ingredient", num, den, f"separator={separator!r}")]


def drugname_separator_rate(
    drug_rows: Iterable[Mapping[str, Any]], separator: str = "/"
) -> list[dict[str, Any]]:
    """Share of drugname values containing "/" (about 1.0%; an upper estimate because a slash
    can be part of a real name)."""
    num = den = 0
    for row in drug_rows:
        value = row.get("drugname")
        if is_missing(value):
            continue
        den += 1
        if separator in str(value):
            num += 1
    return [_row("faers.drugname_has_separator", num, den, f"separator={separator!r}")]


def normalize_ndc11(code: Any) -> str | None:
    """11-digit NDC from a 10-digit dashed code (4-4-2, 5-3-2, 5-4-1) or an 11-digit one."""
    if code is None:
        return None
    text = str(code).strip()
    if re.fullmatch(r"\d{11}", text):
        return text
    parts = text.split("-")
    if len(parts) != 3 or not all(p.isdigit() for p in parts):
        return None
    labeler, product, package = parts
    sizes = (len(labeler), len(product), len(package))
    if sizes not in {(4, 4, 2), (5, 3, 2), (5, 4, 1)}:
        return None
    return labeler.zfill(5) + product.zfill(4) + package.zfill(2)


def ndc_coverage(
    nadac_rows: Sequence[Mapping[str, Any]],
    rxnorm_ndc_rows: Iterable[Mapping[str, Any]],
    package_rows: Iterable[Mapping[str, Any]],
) -> list[dict[str, Any]]:
    """Share of distinct NADAC ndc found in RxNorm (ATV) and in ndc_package (11-digit form)."""
    nadac = {str(r["ndc"]).strip() for r in nadac_rows if not is_missing(r.get("ndc"))}
    atv = {str(r["ATV"]).strip() for r in rxnorm_ndc_rows if not is_missing(r.get("ATV"))}
    packages = {normalize_ndc11(r.get("ndcpackagecode")) for r in package_rows}
    packages.discard(None)
    return [
        _row("nadac.ndc_in_rxnorm_atv", len(nadac & atv), len(nadac)),
        _row("nadac.ndc_in_ndc_package", len(nadac & packages), len(nadac)),
    ]
