# Matching (Member 2)

Reads Member 1's Parquet staging tables and writes `match_drug`, `match_product_us`, and `match_product_eg`.

## Run in PowerShell

```powershell
.\.venv\Scripts\python.exe -m pip install -r requirements-dev.txt
.\.venv\Scripts\python.exe -m matching.run --staging-dir .\data\staging --output-dir .\data\processed\matching --fuzzy-egypt
```

Add `--fuzzy` instead of `--fuzzy-egypt` to enable fuzzy fallback on FAERS and Egypt; this can take a long time with the full FAERS history.

## Matching rules

- `matching.normalize` builds a separate matching key and preserves the input name.
- FAERS uses exact product/ingredient matches, then brand-to-ingredient relations, then optional fuzzy matches.
- US products use an exact NDC mapping first, then exact active substance names.
- Egyptian products use exact ingredients or ingredient sets, brand relations, then optional fuzzy fallback.
- `matching_profile.json` reports output rows and counts by match method. Scores are ranking values, not measured accuracy.
- Fuzzy fallback is restricted to ingredient concepts; fuzzy Egyptian matching is skipped for multi-ingredient mixtures without an exact RxNorm ingredient-set match.
- `match_method` records how a candidate was found (for example `exact`, `fuzzy`, or `ndc_code`); `match_status` records `MATCHED`, `NEEDS_REVIEW`, `UNMATCHED`, or `CONFLICT`.
- When equally ranked distinct RxCUIs are found, `match_status` is `CONFLICT` and `RXCUI` is left empty until reviewed.

## Review and metrics

Create a 240-row review sample from the outputs:

```powershell
.\.venv\Scripts\python.exe -m matching.review_set --results-dir .\data\processed\matching --output .\data\processed\matching\golden_set_review.csv
```

Fill `expected_rxcui` with the manually verified RxNorm ID, or `NONE` if no valid match exists. Then calculate metrics:

```powershell
.\.venv\Scripts\python.exe -m matching.evaluate .\data\processed\matching\golden_set_review.csv
```

The review labels must be entered before precision/recall can be reported. The normalization examples can be run with `python -m pytest tests/matching/test_normalize.py -q`.
