import csv

from matching.evaluate import evaluate_by_method


def test_evaluation_reports_metrics_for_each_method(tmp_path):
    path = tmp_path / "review.csv"
    with path.open("w", encoding="utf-8", newline="") as file:
        writer = csv.DictWriter(
            file, fieldnames=["expected_rxcui", "predicted_rxcui", "match_method"]
        )
        writer.writeheader()
        writer.writerows(
            [
                {"expected_rxcui": "123", "predicted_rxcui": "123", "match_method": "exact"},
                {"expected_rxcui": "456", "predicted_rxcui": "999", "match_method": "fuzzy"},
                {"expected_rxcui": "NONE", "predicted_rxcui": "", "match_method": "none"},
            ]
        )

    metrics = evaluate_by_method(path)

    assert metrics["exact"]["true_positive"] == 1
    assert metrics["fuzzy"]["false_positive"] == 1
    assert metrics["fuzzy"]["false_negative"] == 1
    assert metrics["none"]["true_negative"] == 1
