# Supplemental Logic

> All data is generated. The rules are a simplified reading of public Basel III and Hong Kong texts, made for a software
> exercise. This is not regulatory advice, and it is not endorsed by or connected with the HKMA or any bank.
> Translated from Chinese by a program and corrected by hand.

The question is [QUESTION.md](QUESTION.md). Where the question is unclear, this page counts; the reference answer and the program use the same logic. The logic in this document is set by an AI model (Claude) and does not constitute legal advice; differences from regulations are listed in the final section and, checked against the official texts, in [REGULATIONS.md](../REGULATIONS.md).

`as_of_date` = 2025-12-31. All inputs are single Parquet files, with file names as `<table_name>.parquet`.

## 1. Input

Amount `decimal(18,2)`, ratios (`pd_raw`, `lgd_raw`, `ccf`, `el_be_rate`) `decimal(9,6)`, exchange rate `decimal(18,8)`, date `date`, `pledge_rank` and `lien_rank` are `int32`, others are `string` or `boolean`. Only the following columns can be null: `annual_sales_hkd`, `ext_rating`, `maturity_date` (only for `dim_collateral`), `seller_call_date`.

One additional reference table `ref_stc_rw` (`stc_class`, `ext_rating`, `risk_weight decimal(5,4)`), values are taken from [BIS CRE20](https://www.bis.org/committees/bcbs/basel-framework/81428/chapter-no-footnotes.pdf) Tables 1, 6, 7, 10, and CRE20.47:

| stc_class | AAA to AA- | A+ to A- | BBB+ to BBB- | BB+ to BB- | B+ to B- | CCC | NR |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `SOV` | 0% | 20% | 50% | 100% | 100% | 150% | 100% |
| `BANK` | 20% | 30% | 50% | 100% | 100% | 150% | 75% (Assumption: SCRA B) |
| `CORP` | 20% | 50% | 75% | 100% | 150% | 150% | 100% |
| `SME` | Same as `CORP` | | | | | | 85% |

Ratings are only `AAA, AA+, AA, AA-, A+, A, A-, BBB+, BBB, BBB-, BB+, BB, BB-, B+, B, B-, CCC, NR`. Null `ext_rating` is treated as `NR`.

## 2. Numerical Precision

1. Convert each amount individually: `round_half_up(Amount × Exchange Rate, 2)`.
2. `EAD = drawn + accrued + round_half_up(undrawn × CCF, 2)`, all three components are converted values. Therefore, EAD is accurate to the cent, and the total EAD in the report must be exactly equal to the sum of the details.
3. `V_init = round_half_up(market_value_hkd × (1 − H_c), 2)`.
4. `f_MM` and `m` are calculated using exact values, and `m` is finally `round_half_up` to 10 decimal places. Do not round the days divided by 365 initially.
5. Waterfall allocation: `cap = V_rem × m` rounded down to 6 decimal places; `E_S = min(EAD_rem, cap)`. If `cap <= EAD_rem`, collateral is exhausted, `consumed = V_rem`; otherwise `consumed = min(V_rem, E_S ÷ m rounded up to 6 decimal places)`. Pairs where `E_S = 0` are not output.
6. Use Float64 for Correlation, K, RWA, and EL, with no intermediate rounding. The relative error of N and N⁻¹ must be less than 1e-12.

Allowable error for scoring: Allocation amount 0.0001 HKD; RWA and EL per-row relative error 1e-8 or absolute error 0.0001 HKD; Report RWA and EL 0.01 HKD or relative error 1e-9; EAD must be exactly equal.

## 3. Classification (Corporate/Institutional)

Order is from top to bottom; the first match applies:

1. `is_default` → `DEFAULTED`, PD = 1.
2. `obligor_type = SOV` → `SOVEREIGN`. No lower limit for PD, can be 0; when PD = 0, K = 0, EL = 0.
3. `BANK` → `BANK`.
4. `NON_FIN_CORP` and `0 < annual_sales_hkd <= 500,000,000` → `SME_CORP`.
5. Others → `LARGE_CORP`, including all `FIN_CORP`, and cases where `annual_sales_hkd` is null, 0, or negative.

- `annual_sales_hkd` is the group turnover; do not sum by `group_id` again.
- Correlation adjustment for SME is only applied to `SME_CORP`.
- Except for Sovereign, the PD lower limit is 0.0005.
- `LGD_U`: `SUB` is always 75%; for `SENIOR`, `NON_FIN_CORP` is 40%, others are 45%. For defaulted borrowers, still use `LGD_U` based on `obligor_type`.

All retail mortgages are `RETAIL_RESIDENTIAL_MORTGAGE`, including defaulted ones (PD = 1).

## 4. Maturity Mismatch

- Both `maturity_date` and `seller_call_date` of the collateral are null: no maturity date, `f_MM = 1`. If only one is null, use the other.
- `t_orig` is the effective maturity date (considering `seller_call_date`) minus `issue_date`.
- Guarantee contracts use the same set of rules.

## 5. Collateral Allocation

- All pairs are processed one by one by `(coll_id, pledge_rank, facility_id)` from smallest to largest, with strings compared by ASCII.
- If loan and collateral currencies differ, `H_fx = 8%`.
- Defaulted loans also participate in allocation. Retail mortgages do not participate.

## 6. Guarantee Substitution

After all collateral allocation is complete, using the remaining `EAD_rem`, process each loan by `guar_id` from smallest to largest.

1. If the guarantor defaults, it is not accepted.
2. Compare the FIRB risk weights of both parties `K × 12.5`. For the borrower, use their own PD, `LGD_U`, and R; for the guarantor, use their own PD, `SENIOR`'s `LGD_U`, and R (including SME and `is_large_fi` adjustments), without considering collateral. The guarantor's weight must be less than the borrower's by more than 1e-12 to be accepted. When the borrower defaults, the risk weight is 0, so substitution will not occur.
3. `cap = round_half_up(guar_amount × exchange rate, 2) × m` round down to 6 decimal places, `G = min(EAD_rem, cap)`, then subtract `G` from `EAD_rem`.

After split:

| Part | EAD | PD, R | LGD |
| --- | --- | --- | --- |
| Each guaranteed part where `G > 0` | `G` | Guarantor | Guarantor's `LGD_U` for `SENIOR` |
| `OWN` | `EAD − ΣG` | Borrower | `(LGD_U × EAD_rem + Σ LGD_S × E_S) ÷ (EAD − ΣG)` |

Parts where EAD is 0 are not output. The guaranteed parts are categorized into the guarantor's asset class and PD Band in the report.

Defaulting borrower: RWA = 0, EL = LGD* × EAD.

## 7. STC

- Corporate and institutional loans use the EAD before collateral and guarantees. `stc_class`: `SOV`, `BANK`, `SME_CORP` use `SME`, others use `CORP`.
- Default: Specific provision (HKD) ≥ 20% × (drawn + accrued) and (drawn + accrued) > 0, is 100%, otherwise 150%.
- Retail default: `is_ipre = false` is 100%; `is_ipre = true` uses the rule above. Do not multiply by foreign currency multiplier.
- Retail non-default: First take the weight in the table (`is_regulatory_rre = false` is 75%, ignore LTV), then multiply by the unhedged foreign currency multiplier, capped at 150%.
- LTV numerator is all loans with the same `prop_id` and `lien_rank` less than or equal to this record; loans of the same rank are mutually included, including defaulting loans. Amount is converted HKD; undrawn limit does not multiply by CCF.
- LTV segments are compared using the numerator and "threshold × valuation", do not round first.
- The question gives no rule for `is_completed`; it is not used.

## 8. Output

Eight Parquet files, each is a single file or folder of `<out>/<name>.parquet`. Column names must be identical, order does not matter. Non-amount calculated columns can use `double` or `decimal` with sufficient decimal places.

| Name | Column |
| --- | --- |
| `out_facility` one row per loan, present in both books | `facility_id, book, asset_class, pd_eff, ead, lgd_star, irb_rwa, el, ltv, stc_rw, stc_rwa` |
| `out_portion` one row per split portion, retail is one `OWN` row | `facility_id, portion_id, asset_class, pd_band, pd, lgd, ead, irb_rwa, el` |
| `out_alloc` | `coll_id, facility_id, pledge_rank, f_mm, h_fx, m, e_s, consumed` |
| `out_guar` one row per guarantee, even if there is no substitute | `guar_id, facility_id, guarantor_id, f_mm, h_fx, m, covered` |
| `rpt_mabs3_iiic_summary` | `asset_class, pd_band, ead, avg_pd, avg_lgd, el, irb_rwa` |
| `rpt_output_floor_check` one row | `irb_rwa, stc_rwa, floor_rwa, floor_addon, final_rwa` |
| `rpt_el_ep_reconcile` one row | `total_el, total_ep, shortfall, excess` |
| `rpt_stc_summary` | `asset_class, risk_weight, ead, stc_rwa` |

- `book` is `CORP` or `RETAIL`. `ltv` for corporate is null, retail is rounded to 10 decimal places.
- `out_facility.lgd_star`: For corporate, use the formula from Section 3.3, `E_U` includes the guaranteed portion; for retail, it is `LGD_eff`. `irb_rwa` and `el` are the sums of each portion.
- `portion_id` is `OWN` or `guar_id`.
- `f_mm` is rounded to 10 decimal places.
- Report 1 is aggregated by `out_portion`, averages are weighted by EAD. Report RWA and EL are rounded to 2 decimal places, averages are not rounded.
- `floor_rwa = 0.725 × stc_rwa`, `floor_addon = max(0, floor_rwa − irb_rwa)`, `final_rwa = max(irb_rwa, floor_rwa)`.
- `total_ep` is the sum of all specific and general provisions (after conversion) for both books. `shortfall = max(0, EL − EP)`, `excess = max(0, EP − EL)`.

There are only the following eight `pd_band`, including the lower limit but excluding the upper limit:

`0.00-0.15%`, `0.15-0.25%`, `0.25-0.50%`, `0.50-0.75%`, `0.75-2.50%`, `2.50-10.00%`, `10.00-100.00%`, `DEFAULT` (PD = 1).

## 9. Tracing back

One command: input `asset_class` and `pd_band` of Report 1, and print CSV to standard output: `facility_id,portion_id,portion_ead,coll_id,e_s,f_mm`. Each portion has one row per collateral; if there is no collateral or it is a guarantee portion, leave the last three columns empty. The sum of `portion_ead`, counted once per `(facility_id, portion_id)`, equals the EAD of that cell.

## 10. Regulatory Changes (Phase 2)

1. `LGD_U` for `SENIOR` `NON_FIN_CORP` changed from 40% to 42% for both borrower and guarantor.
2. Added `coll_type = OTHER_PHYSICAL`: `H_c = 40%`, `LGD_S = 25%`.

## 11. Differences between Exam and Regulations

These were noted when the exercise was made. The full list is in [REGULATIONS.md](../REGULATIONS.md).

Calculation still follows the exam.

- The exam sets the hair-cut rate for equity collateral (`FIN_EQUITY`) to 0%; BIS CRE22 has a hair-cut rate for equities.
- The exam directly uses 72.5% as the output floor; Hong Kong has a phased transition period, and the exam is specified as a simplified version.
- The exam's STC does not account for any risk mitigation; regulations allow eligible collateral and guarantees.
- The exam uses 75% for all cases where `is_regulatory_rre = false`; BIS CRE20 handles them separately based on borrower and whether rent is collected.
