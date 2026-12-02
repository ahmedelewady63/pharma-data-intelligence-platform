# 0002 - DataGuard status decision and quality score

Status: **Proposed** (not approved). Written by Member 3. The project owner approves or
changes it; until then nothing may depend on these numbers. This file is in
`docs/decisions/`, which is owner-only (PDF decision D3), so Member 3 proposes it in a pull
request and the owner decides whether it is merged, edited or moved.

## Context

DataGuard returns `ACCEPTED`, `REJECTED` or `NEEDS_REVIEW` and a quality score. The PDF
(decision D5) gives a starting proposal and says the numbers are to be tuned on real data.
`MockDataGuard` never returns `NEEDS_REVIEW`, so the rule for it is defined here.

## Proposal (decision 1: status and score) - numbers from PDF D5

| Item | Proposal | Source |
| --- | --- | --- |
| Any `error` rule fails | `REJECTED` | PDF D5 |
| Only `warning` rules fail | `NEEDS_REVIEW` | PDF D5 |
| No rule fails | `ACCEPTED` | PDF D5 |
| Record score | `100 - 25 per error - 5 per warning`, floor 0 | PDF D5 ("e.g. error 25, warning 5") |
| Table score weights | completeness 30, validity 30, uniqueness 20, consistency 20 | PDF D5 |
| Dimension of each rule type | `not_null` completeness; `regex`, `range`, `set_in`, `date` validity; `unique` uniqueness; `referential`, `max_group_size`, `date_order` consistency | Member 3 (not in the PDF) |
| A dimension with no checks | left out, remaining weights rescaled | Member 3 (not in the PDF) |

The constants are in `dataguard/scoring.py`. The PDF says "numbers to be tuned on real data";
no real data has been profiled yet.

## Open decisions for the owner

2. **`faers.drugname`.** `drugname` is `nullable: true` in `contracts.yaml` and in
   `contracts/event_schema.json`, but `tests/test_interfaces.py` requires an empty drugname
   to be `REJECTED` (for `MockDataGuard`). DataGuard does not decide this silently. The default
   policy is `accept` (contract-valid data is not rejected). The owner picks one:
   `RuleDataGuard(drugname_policy="accept" | "review" | "reject")`, CLI `--drugname-policy`.
   `review` gives NEEDS_REVIEW (warning), `reject` gives REJECTED (error, what the mock does).
   Both non-default rules are `status: proposed` in `faers.yaml`. Options: keep `accept` and
   change the interface test, change the contract, or choose `review` or `reject`.
3. **Group-size limits.** The PDF gives the observed maximums (4,113 drugs and 611 reactions
   per report) but no limits. Rules `stg_faers_drug.primaryid.group_size` and
   `stg_faers_reac.primaryid.group_size` have `max: null` and are skipped (and reported as
   skipped) until a limit is chosen after profiling. A limit can be set per run with
   `--threshold RULE_ID=NUMBER` or `RuleDataGuard(thresholds=...)`.
4. **Source names.** Rules are keyed by staging table name (`stg_nadac`, ...). Streaming events
   use the source name `faers`. The PDF does not say whether M5 will call `validate(event,
   "FAERS")` or a table name; lookup is case-insensitive.
5. **Proposed rules.** Rules that are not stated in the contract are marked `status: proposed`
   in the YAML and are OFF by default (listed in each run's output as "proposed rules not
   enabled"). Turn them on with `enable_proposed=True` or a list of rule ids, CLI
   `--include-proposed` or `--enable-rule ID`. See the next section.
6. **Where the outputs live and the CI install.** Outputs go to `DATA_DIR/processed/dataguard/`.
   Tests that need `duckdb` and `pyarrow` are skipped in CI, which installs only
   `requirements-dev.txt`. The owner decides whether CI also installs `requirements/dataguard.txt`.
7. **Post-match checks.** `post_match.py` has helper functions only. M2 and M6 must agree who
   runs match rate and Unknown rate so dbt tests do not repeat them.

## Proposed rules (off by default)

| Rule | Why it was proposed | Severity if enabled |
| --- | --- | --- |
| `faers.drugname.not_null_interface_test` | existing interface test (policy `reject`) | error |
| `faers.drugname.not_null_review` | middle option (policy `review`) | warning |
| `stg_nadac.pharmacy_type_indicator.set_in` (C, I) | seed check says "confirm in profiling" | warning |
| `stg_nadac.classification.set_in` (B, G) | contract note, other values to be confirmed in profiling | warning |

No price check for `stg_eg_product.price_egp` exists (removed: it had no source).

Active rules that depend on a caller or an owner choice: `*.primaryid.in_demo` and
`fact_*.report_key.in_dim_report` need reference data passed in (otherwise skipped and listed);
`stg_rxnorm_ndc.atv.digits11` follows the contract note (11 digits) as a warning. Every other
active rule comes from a `nullable: false` column, an enum in `contracts/enums.yaml`, a contract
note, or a line in `dataguard_seed_checks`.

## Consequences

If approved, the numbers move from this proposal to the final record. If changed, edit
`dataguard/scoring.py` and the README; no rule file changes.
