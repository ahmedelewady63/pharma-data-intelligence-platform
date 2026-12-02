"""Calculate simple match metrics after a reviewer labels the sample CSV."""

from __future__ import annotations

import argparse
import csv
from pathlib import Path


def evaluate(review_file: Path) -> dict[str, float | int]:
    """Compare predicted RxCUIs with reviewer-entered expected RxCUIs."""
    rows = _read_rows(review_file)
    return _score_rows(rows)


def _read_rows(review_file: Path) -> list[dict[str, str]]:
    with review_file.open(encoding="utf-8-sig", newline="") as file:
        return list(csv.DictReader(file))


def _score_rows(rows: list[dict[str, str]]) -> dict[str, float | int]:
    labeled = 0
    true_positive = 0
    false_positive = 0
    false_negative = 0
    true_negative = 0

    for row in rows:
        expected = (row.get("expected_rxcui") or "").strip().upper()
        if not expected:
            continue

        predicted = (row.get("predicted_rxcui") or "").strip().upper()
        labeled += 1
        expected_is_match = expected != "NONE"
        predicted_is_match = bool(predicted) and predicted != "NONE"

        if expected_is_match and predicted_is_match and expected == predicted:
            true_positive += 1
        elif expected_is_match and predicted_is_match:
            # A wrong RxCUI is both a false positive and a missed correct match.
            false_positive += 1
            false_negative += 1
        elif expected_is_match:
            false_negative += 1
        elif predicted_is_match:
            false_positive += 1
        else:
            true_negative += 1

    precision_denominator = true_positive + false_positive
    recall_denominator = true_positive + false_negative
    precision = true_positive / precision_denominator if precision_denominator else 0.0
    recall = true_positive / recall_denominator if recall_denominator else 0.0
    accuracy = (true_positive + true_negative) / labeled if labeled else 0.0
    return {
        "labeled_rows": labeled,
        "true_positive": true_positive,
        "false_positive": false_positive,
        "false_negative": false_negative,
        "true_negative": true_negative,
        "precision": precision,
        "recall": recall,
        "accuracy": accuracy,
    }


def evaluate_by_method(review_file: Path) -> dict[str, dict[str, float | int]]:
    """Calculate the same metrics separately for each labeled match method."""
    grouped: dict[str, list[dict[str, str]]] = {}
    for row in _read_rows(review_file):
        if not (row.get("expected_rxcui") or "").strip():
            continue
        method = (row.get("match_method") or "unknown").strip() or "unknown"
        grouped.setdefault(method, []).append(row)
    return {method: _score_rows(rows) for method, rows in sorted(grouped.items())}


def main() -> None:
    parser = argparse.ArgumentParser(description="Evaluate manually reviewed match results.")
    parser.add_argument("review_file", type=Path)
    args = parser.parse_args()
    result = evaluate(args.review_file)
    by_method = evaluate_by_method(args.review_file)
    if not result["labeled_rows"]:
        print("No labels found. Fill expected_rxcui first (use NONE for no valid match).")
        return

    print(f"Reviewed rows: {result['labeled_rows']}")
    print(f"Correct matches: {result['true_positive']}")
    print(f"False positives: {result['false_positive']}")
    print(f"Missed matches:  {result['false_negative']}")
    print(f"Correct none:    {result['true_negative']}")
    print(f"Precision: {result['precision']:.3f}")
    print(f"Recall:    {result['recall']:.3f}")
    print(f"Accuracy:  {result['accuracy']:.3f}")
    print("\nBy match method:")
    print("Method                 Rows  Precision  Recall  Accuracy")
    for method, metrics in by_method.items():
        print(
            f"{method:<22} {metrics['labeled_rows']:>4}  "
            f"{metrics['precision']:.3f}      {metrics['recall']:.3f}   "
            f"{metrics['accuracy']:.3f}"
        )


if __name__ == "__main__":
    main()
