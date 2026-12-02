# Profiling of the real staging data and contract assumptions (Member 3)

Source: staging_final.zip from the team Drive (11 staging tables), profiled with `python -m dataguard.cli profile`
(DuckDB) and validated with `python -m dataguard.cli validate`. One profiling report per table is in
`reports/profiling/` (Parquet: column, missing %, distinct, min, max, top values). Rows per table:
eg_product 25,070 / ndc_product 112,296 / ndc_package 217,307 / nadac 292,042 / rxnorm_concept 141,074 /
rxnorm_ndc 441,951 / rxnorm_relation 553,500 / faers_demo 12,667,151 / faers_drug 49,504,541 /
faers_reac 37,517,078 / faers_outc 9,203,693.

## The two questions the PDF asks (p.16)
- NADAC `pharmacy_type_indicator`: NOT "I/C only". All 292,042 rows have the single value `C/I`.
- NADAC `classification_for_rate_setting`: G 275,110, B 16,132, B-ANDA 584, B-BIO 216 (4 values, no nulls).
  The proposed rules in `dataguard/rules/stg_nadac.yaml` (status proposed, off by default) list other values,
  so they would reject real data. They stay off until the leader confirms the corrected lists.

## Other contract checks (real data)
- NADAC `pricing_unit`: EA 240,548, ML 35,304, GM 16,190 (all in EA/ML/GM). `otc`: N / Y only. No null NDC.
- NADAC `effective_date` is after `as_of_date` in 6 rows (rejected). `as_of_date` has 38 distinct weekly values
  (2026-01-07 to 2026-09-23). This reading of the dates comes from the data pattern, not from NADAC documentation.
- FAERS demo `sex`: F, M, UNK, plus P 158, T 73, I 109 outside the contract set (F, M, UNK, NS); 1,891,371 NULL
  (a missing value makes the rule "not applicable"; only not_null judges it). `age` max 120.
- FAERS demo `event_dt`: type DATE, but 57 values are before year 1900 (minimum 0001-01-01) and 19 are in the future
  (maximum 5023-09-06). The contract says only "is a date", so the date rule accepts them. Leader decision: add a
  plausible-range rule or not.
- FAERS drug: 457,244 (primaryid, drug_seq) keys are duplicated (905,574 extra rows, largest key repeated 154 times);
  the unique rule rejects the extra rows and keeps the first. `role_cod`: C, SS, PS, I and 1,199 rows `DN`
  (outside the contract set PS, SS, C, I) and 2 NULL.
- FAERS reac and outc: no rule failures. The reference (orphan primaryid) rules did not run because no reference tables were supplied, so orphans are not checked.
- RxNorm: `stg_rxnorm_concept.tty` has 22 values and 107,970 rows fall outside the contract list (needs review);
  `stg_rxnorm_ndc.atv` has 202,892 rows that are not 11 digits (dashed codes like 0409-1159-18; needs review).
  `SAB` is the single value RXNORM and `SUPPRESS` the single value N.

## Abnormal-count limits (rule exists, limit NOT set; the leader or owner chooses)
Reports with many rows, from the real data (12,667,151 reports):
- drugs per report: p99 27, p99.9 91, max 2,663; more than 50 drugs: 32,857 reports; more than 100: 10,958; more than 200: 4,008.
- reactions per report: p99 18, max 456; more than 30: 37,496; more than 50: 10,645; more than 100: 1,251.
These are warnings only (reports are flagged, never deleted). Setting a limit is a team decision; the numbers are the evidence.
