# DataGuard quality report

## Result per run and source

| run | source | rows | accepted | needs review | rejected | score | skipped rules |
|---|---|---|---|---|---|---|---|
| final | stg_eg_product | 25070 | 25070 | 0 | 0 | 100.0 |  |
| final | stg_faers_demo | 12667151 | 12666811 | 340 | 0 | 100.0 |  |
| final | stg_faers_drug | 49504541 | 48597891 | 1076 | 905574 | 99.63 | stg_faers_drug.primaryid.group_size |
| final | stg_faers_outc | 9203693 | 9203693 | 0 | 0 | 100.0 |  |
| final | stg_faers_reac | 37517078 | 37517078 | 0 | 0 | 100.0 | stg_faers_reac.primaryid.group_size |
| final | stg_nadac | 292042 | 292036 | 0 | 6 | 100.0 |  |
| final | stg_ndc_package | 217307 | 217307 | 0 | 0 | 100.0 |  |
| final | stg_ndc_product | 112296 | 112296 | 0 | 0 | 100.0 |  |
| final | stg_rxnorm_concept | 141074 | 33104 | 107970 | 0 | 61.73 |  |
| final | stg_rxnorm_ndc | 441951 | 239059 | 202892 | 0 | 77.05 |  |
| final | stg_rxnorm_relation | 553500 | 553500 | 0 | 0 | 100.0 |  |

## Rules with the most failures (top 10)

| run | source | rule | severity | checked | failed | pass rate |
|---|---|---|---|---|---|---|
| final | stg_faers_drug | stg_faers_drug.primary_key.unique | error | 49504541 | 905574 | 0.9817 |
| final | stg_rxnorm_ndc | stg_rxnorm_ndc.atv.digits11 | warning | 441951 | 202892 | 0.5409 |
| final | stg_rxnorm_concept | stg_rxnorm_concept.tty.set_in | warning | 141074 | 107970 | 0.2347 |
| final | stg_faers_drug | stg_faers_drug.role_cod.set_in | warning | 49504539 | 1199 | 1.0 |
| final | stg_faers_demo | stg_faers_demo.sex.set_in | warning | 10775780 | 340 | 1.0 |
| final | stg_nadac | stg_nadac.effective_date.not_after_as_of_date | error | 292042 | 6 | 1.0 |

## Notes

- Scores use the proposed formula in docs/decisions/0002 (not approved by the owner).
- Rules listed as skipped did not run (no limit set, or reference data not supplied).
- Rejected and needs-review rows are kept in the Parquet tables with the original record.
