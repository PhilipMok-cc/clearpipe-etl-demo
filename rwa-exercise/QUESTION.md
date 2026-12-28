# HKMA 2025 BCR Credit Risk RWA Calculation Exercise

> All data is generated. The rules are a simplified reading of public Basel III and Hong Kong texts, made for a software
> exercise. This is not regulatory advice, and it is not endorsed by or connected with the HKMA or any bank.
> Translated from Chinese by a program and corrected by hand.
> The exercise **simulates** part of what a bank does for its credit-risk report. [REGULATIONS.md](../REGULATIONS.md) names
> the rules, checked against the official texts later, and lists where the exercise differs from them. The output is not a return.

This exercise is based on the **final Basel III reforms of the "Banking (Capital) Rules" (BCR, Cap. 155L / BCAR 2023) effective January 1, 2025, by the Hong Kong Monetary Authority (HKMA)**, and covers a simplified **credit RWA calculation**.

The exercise adopts a **dual-track approach of IRB (Corporate FIRB + Retail IRB) and STC (Standardized Approach)**, and intentionally introduces five technical difficulties:
1. **Non 1:1 dynamic waterfall allocation of commingled collateral pools** (including maturity mismatch and FX mismatch)
2. **Multi-priority charge (1st/2nd mortgage) LTV cross-row cumulative windows**
3. **Non-native SQL mathematical functions** (Standard Normal Cumulative Distribution Function $N(\cdot)$ and its inverse function $N^{-1}(\cdot)$)
4. **Super Group Data Skew and 1-to-N Guarantee Substitution (Row Explosion)**
5. **Fine-grained Audit Lineage and Zero-residual Reconciliation**

---

## I. Compliance Scope and Benchmarks (Regulatory Standard vs. Assessment Unified Specification)

| Item | Current Regulatory Standard (HKMA BCR 2025+ / BIS Basel III) | This Assessment Simplified Assumptions & Unified Specification |
|---|---|---|
| **Corresponding Regulatory Reports** | `MA(BS)3(IIIc)` (IRB Method) and `MA(BS)3(IIIb)` (STC Standardized Approach) | Produces **core summary pages** of two tables, **Output Floor checklists**, and **EL-EP reconciliation tables** |
| **Asset Class Scope** | Covers Sovereign, Bank, Corporate, Retail, CIS, Securitization, Derivatives (SA-CCR), etc. | **Only includes Banking Book** Sovereign, Bank/Financial Institution, Large Corporate, SME loans and off-balance sheet commitments, as well as **Retail Residential Mortgages**; excludes Securitization and Derivatives for now |
| **PD Floor** | Corporate, Bank, and Retail exposures are **0.05%** (Sovereign exempt; Default exposure is **100%**) | Strictly applies current regulatory values |
| **FIRB Regulatory LGD** | Unsecured Senior: **Non-financial Corporates 40%**, **Financial Institutions/Banks/Sovereign 45%**; Subordinated Debt **75%** | Strictly apply current regulatory values; collateral covers two major categories: "Cash/Eligible Financial Collateral" and "Eligible Commercial/Residential Property" |
| **IRB 1.06 Multiplier** | **Abolished** (section 224 of the BCR was repealed by L.N. 167 of 2023) | **Do not multiply by 1.06** (Key compliance check point) |
| **HK Residential Mortgage Floor** | HKMA announced on **October 18, 2024**, the removal of the 15%/25% risk weight floor for IRB banks' HK residential mortgages | **Do not apply the old 15%/25% floor**; controlled by the bank-wide 72.5% Output Floor instead |
| **Off-balance Sheet Credit Conversion Factor (CCF)** | Unconditionally Cancellable Commitment (UCC) increased to **10%**; Irrevocable Commitment is **40%** | Use three tiers: 10% (UCC), 40% (General Commitment), 100% (Direct Credit Substitute/Guarantees issued) |
| **Output Floor** | Aggregate level must not be lower than **72.5%** of total RWA under the Standardized Approach (HK has a phased transition period) | Simplified to check directly against the final **72.5%** ratio at the bank aggregate level (not per transaction) |
| **Day Count and Amount Precision** | Based on bank internal accounting and regulatory standards | Uniformly use `ACT/365` for year calculation; all amounts converted to HKD using high-precision Decimal/Float64; intermediate steps to Float32 are prohibited |

---

## II. Simulated Bank Dataset Specification (Input Schema & Practical Traps)

It is recommended to generate **8 Parquet / CSV source tables** using a fixed random seed, testing across three scale tiers:
* **S File (100k exposures)**: Verify formula correctness and Cold Start latency.
* **M File (10 million credit records)**: Time and memory on one machine.
* **L File (100M exposures)**: Extreme throughput, disk Spill, and OOM stability testing.
* **Ledger Ratio Suggestion**: Retail Residential Mortgage accounts for approx. **40%** of total exposures, while Corporate/Bank/Sovereign accounts for **60%** (close to the actual structure of large retail and commercial banks in HK).

### 1. Source Table Structure

| Table Name | Core Column | Description & Key |
|---|---|---|
| `dim_obligor` | `obligor_id`, `group_id`, `obligor_type` (SOV/BANK/FIN_CORP/NON_FIN_CORP), `is_large_fi` (bool), `annual_sales_hkd`, `internal_grade`, `pd_raw`, `ext_rating` (AAA..NR), `is_default` | Corporate/Institutional obligor master; `annual_sales_hkd` determines SME; `is_large_fi` triggers 1.25x correlation multiplier |
| `fact_facility` | `facility_id`, `obligor_id`, `currency`, `drawn_bal`, `accrued_int`, `undrawn_limit`, `obs_type` (UCC/IRREVOCABLE/DIRECT_SUB), `seniority` (SENIOR/SUB), `maturity_date`, `specific_provision`, `general_provision` | Corporate/Institutional facility details; **accrued interest must be included in principal for interest calculation** |
| `dim_collateral` | `coll_id`, `coll_type` (CASH/FIN_EQUITY/RRE/CRE), `currency`, `market_value`, `issue_date`, `maturity_date`, `seller_call_date` (nullable) | Collateral master; `issue_date` and `seller_call_date` are used for maturity date mismatch check |
| `map_fac_coll` | `facility_id`, `coll_id`, `pledge_rank` (1, 2, 3...) | **Many-to-many mapping table** (one collateral to multiple facilities, one facility to multiple collaterals) |
| `fact_guarantee` | `guar_id`, `facility_id`, `guarantor_id`, `currency`, `guar_amount`, `issue_date`, `maturity_date`, `seller_call_date` (nullable) | Guarantor contract (`guarantor_id` links back to `dim_obligor`) |
| `dim_property` | `prop_id`, `location_code` (HK/NON_HK), `origination_val_hkd`, `current_val_hkd`, `reval_trigger` (bool), `is_completed` (bool), `is_regulatory_rre` (bool) | Retail residential property master; provides LTV denominator shared by multiple liens |
| `fact_retail_mortgage` | `facility_id`, `obligor_id`, `prop_id`, `lien_rank` (1, 2...), `loan_currency`, `income_currency`, `is_fx_hedged` (bool), `is_ipre` (bool), `drawn_bal`, `accrued_int`, `undrawn_limit`, `ccf`, `pd_raw`, `lgd_raw`, `el_be_rate`, `is_default`, `specific_provision`, `general_provision` | Retail residential mortgage details |
| `ref_fx_rates` | `currency`, `to_hkd_rate`, `as_of_date` | FX rates table (includes HKD, USD, CNY, EUR, JPY, GBP) |

### 2. Intentionally planted data traps (for testing fake compliance and stress testing engines)
1. **Super Group Data Skew**: Top 0.1% of large real estate/banking groups own 25% of the bank's total corporate `facility_id` and share collateral pools.
2. **Entangled Collateral Pool**: Approximately 15% of collateral guarantees 2 to 8 loans simultaneously, with complex connected components intentionally constructed containing **50 loans × 20 different maturity date collaterals**.
3. **Currency Mismatch**: Approximately 20% of corporate loans have different currencies from collateral/guarantor currencies, triggering an **8% FX mismatch deduction rate**.
4. **First charge normal + Second charge overlimit**: For the same `prop_id` with a valuation of HKD 10 million, the first charge (`lien_rank=1`) borrows 4.5 million ($LTV=45\% \to 20\%$), and the second charge (`lien_rank=2`) has an overdraft limit of 4.5 million (1 million drawn, 3.5 million undrawn). For calculating the second charge LTV, the full amount of the first charge + second charge must be included ($900/1000=90\% \to 40\%$), but when calculating $EAD_{\text{STC}}$, the undrawn portion of the second charge must still be multiplied by CCF.
5. **High-risk investment property FX mortgage ceiling**: JPY denominated investment mortgage (`is_ipre = true`, `income_currency = HKD`, `is_fx_hedged = false`), $LTV = 105\%$ $\to$ lookup $105\% \times 1.5 = 157.5\%$, must be correctly capped at **150% upper limit**.
6. **Call Option Trap**: A 5-year guaranteed contract where the `maturity_date` shows 4 years remaining, but the `seller_call_date` is only 80 days away from `as_of_date` ($< 0.25$ years) $\to$ must trigger a single veto to zero ($f_{MM}=0$).
7. **Original Maturity Trap**: A loan with 2 years remaining, paired with a time deposit collateral that has an original maturity of only 10 months ($< 1$ year) and a current remaining maturity of 8 months ($> 3$ months) $\to$ due to mismatch and original maturity being less than 1 year, the entire item must be rejected ($f_{MM}=0$).
8. **Boundary Bad Data**: Includes `pd_raw = 0.0001` (below the 0.05% floor), `is_default = true` but `pd_raw` not updated to 1.0, `annual_sales_hkd` is NULL or negative, or guarantor credit rating is worse than the borrower (negative substitution not applicable).

---

## III. Five-Stage Core ETL Calculation Tasks

The program must read the source tables and complete the following 5 stages within a single pipeline:

### Stage 1: Cleaning, Conversion, and Asset Classification
1. Convert all amounts to **HKD** based on `ref_fx_rates`.
2. Corporate/Institutional books are classified by `dim_obligor` as: `SOVEREIGN`, `BANK`, `LARGE_CORP`, `SME_CORP` (group annual turnover $\le$ HK$500M), `DEFAULTED`; Retail mortgage books are classified as `RETAIL_RESIDENTIAL_MORTGAGE`.
3. For exposures where `is_default = true`, force $PD = 1.0$; for non-defaulted Corporate, Bank, and Retail exposures, apply the floor $PD_{\text{eff}} = \max(PD_{\text{raw}}, 0.0005)$.

### Stage 2: Calculate Exposure at Default (EAD)
* Corporate/Institutional exposure (accrued interest and principal processed together; UCC = 10%, Irrevocable = 40%, Direct Credit Substitute = 100%):
  $$EAD = \text{drawn\_bal}_{\text{HKD}} + \text{accrued\_int}_{\text{HKD}} + \text{undrawn\_limit}_{\text{HKD}} \times CCF$$
* Retail mortgage exposure uses the `ccf` column in the detail table to calculate $EAD$ using the same formula.

### Stage 3: CRM Credit Risk Mitigation, Maturity Mismatch, and Non-1:1 Dynamic Waterfall Allocation (Corporate/Institutional books)

#### 3.1 Maturity Mismatch Factor $f_{MM}$ (HKMA BCR s.103 / BIS CRE22.10–14)
* Remaining exposure maturity: $T_{\text{raw}} = \frac{\text{fac\_maturity\_date} - \text{as\_of\_date}}{365.0}$
* Protection effective maturity date: If `seller_call_date` is not null, take $\min(\text{prot\_maturity\_date},\; \text{seller\_call\_date})$.
* Protection original maturity: $t_{\text{orig}} = \frac{\text{eff\_prot\_maturity\_date} - \text{issue\_date}}{365.0}$; Protection remaining maturity: $t_{\text{raw}} = \frac{\text{eff\_prot\_maturity\_date} - \text{as\_of\_date}}{365.0}$.
* **Judgment Rules**:
  1. If $t_{\text{raw}} \ge T_{\text{raw}}$: No mismatch, $f_{MM} = 1.0$.
  2. If $t_{\text{raw}} < T_{\text{raw}}$, and ($t_{\text{orig}} < 1.0$ **or** $t_{\text{raw}} \le 0.25$): **Veto, $f_{MM} = 0$**.
  3. Otherwise, apply mismatch discount (cap $T$ at 5 years):
     $$T = \min(5.0,\; T_{\text{raw}}), \qquad t = \min(T,\; t_{\text{raw}}), \qquad f_{MM} = \frac{t - 0.25}{T - 0.25}$$

#### 3.2 Non 1:1 Dynamic Waterfall Allocation Algorithm
1. Each collateral $c$ maintains a base available pool $V_{\text{rem}}(c) = \text{market\_value}_{\text{HKD}}(c) \times (1 - H_c)$ (Cash/Financial collateral $H_c = 0\%$, eligible RRE/CRE properties adopt $H_c = 40\%$ per CRE32.11); each loan $f$ maintains remaining uncovered exposure $EAD_{\text{rem}}(f)$.
2. For each associated pair $(c, f)$, process in order according to deterministic sort key `(coll_id ASC, pledge_rank ASC, facility_id ASC)`:
   * Calculate the combined multiplier for the pair (cross-currency mismatch $H_{fx} = 8\%$, same currency $0\%$):
     $$m(c, f) = (1 - H_{fx}(c, f)) \times f_{MM}(c, f)$$
     *(If $m(c, f) = 0$, skip directly without consuming the collateral pool.)*
   * **Actual effective coverage amount allocated**:
     $$E_{S}(c, f) = \min\Big(EAD_{\text{rem}}(f),\;\; V_{\text{rem}}(c) \times m(c, f)\Big)$$
   * **Bilateral asymmetry deduction**:
     $$EAD_{\text{rem}}(f) \leftarrow EAD_{\text{rem}}(f) - E_{S}(c, f)$$
     $$V_{\text{rem}}(c) \leftarrow V_{\text{rem}}(c) - \frac{E_{S}(c, f)}{m(c, f)}$$

#### 3.3 Comprehensive Effective $LGD^*$ and Substitution
* **Effective $LGD^*$** (Unsecured $LGD_U$: Non-financial senior 40%, Financial/Bank/Sovereign senior 45%, Subordinated 75%; Secured $LGD_{S,i}$: Cash/Financial 0%, Eligible Property 20%):
  $$LGD^* = LGD_U \times \frac{E_U}{EAD} + \sum_i LGD_{S,i} \times \frac{E_{S,i}}{EAD}$$
* **Substitution Approach**: First apply $(1 - H_{fx}) \times f_{MM}$ to the collateral amount; if the guarantor's risk weight is lower than the borrower, split $EAD$ into "protected portion (applying guarantor $PD$ and $LGD$)" and "unprotected portion (maintaining original borrower parameters)".

---

### Stage 4: IRB and STC Dual-track Capital Formula Calculation

#### 4.1 Corporate/Bank/Sovereign FIRB Formula (BIS CRE31.5 / HKMA BCR)
* Base correlation coefficient:
  $$R_{\text{base}} = 0.12 \times \frac{1 - e^{-50 \times PD}}{1 - e^{-50}} + 0.24 \times \left(1 - \frac{1 - e^{-50 \times PD}}{1 - e^{-50}}\right)$$
* **SME size adjustment** (If `annual_sales_hkd` $\le$ 500 million, calculate $S = \max(50, \min(\text{sales\_m}, 500))$ in HKD millions):
  $$R_{\text{adj}} = R_{\text{base}} - 0.04 \times \left(1 - \frac{S - 50}{450}\right)$$
* **Large/Unregulated Financial Institution adjustment**: If `is_large_fi = true`, then $R = 1.25 \times R_{\text{adj}}$.
* Maturity adjustment factor (FIRB fixed $M = 2.5$ years):
  $$b(PD) = (0.11852 - 0.05478 \times \ln(PD))^2$$
* Non-default capital requirement $K$ and $RWA_{\text{FIRB}}$ (**No 1.06 multiplier**):
  $$K = \left[ LGD^* \times N\left(\frac{N^{-1}(PD) + \sqrt{R} \times N^{-1}(0.999)}{\sqrt{1 - R}}\right) - PD \times LGD^* \right] \times \frac{1 + (M - 2.5) \times b(PD)}{1 - 1.5 \times b(PD)}$$
  $$RWA_{\text{FIRB}} = K \times 12.5 \times EAD, \qquad EL = PD \times LGD^* \times EAD$$
* **Default exposure (`is_default = true`)**: Under FIRB, $K = 0$ ($RWA_{\text{FIRB}} = 0$), $EL = LGD^* \times EAD$.

#### 4.2 Retail Residential Mortgage Retail IRB Formula (BCR Part 6 / MA(BS)3(IIIc))
* Input floor: $PD_{\text{eff}} = \max(PD_{\text{raw}}, 0.0005)$; $LGD_{\text{eff}} = \max(LGD_{\text{raw}}, 0.05)$ (the 5% floor of the Basel text; Cap. 155L s.178(1)(c) has 10%, see [REGULATIONS.md](../REGULATIONS.md)).
* **Non-default exposure** (Fixed $R = 0.15$, no maturity adjustment, no 1.06 multiplier, no old version 15%/25% floor):
  $$K = LGD_{\text{eff}} \times N\left(\frac{N^{-1}(PD_{\text{eff}}) + \sqrt{0.15} \times N^{-1}(0.999)}{\sqrt{1 - 0.15}}\right) - PD_{\text{eff}} \times LGD_{\text{eff}}$$
  $$RWA_{\text{IRB, Retail}} = K \times 12.5 \times EAD, \qquad EL = PD_{\text{eff}} \times LGD_{\text{eff}} \times EAD$$
* **Default Exposure (`is_default = true`)**: Introduce Best Estimate Expected Loss $EL_{BE}$ (`el_be_rate`):
  $$K = \max(0,\; LGD_{\text{eff}} - EL_{BE}), \qquad RWA_{\text{IRB, Retail}} = K \times 12.5 \times EAD, \qquad EL = EL_{BE} \times EAD$$

#### 4.3 Synchronous calculation of STC Standard Approach and 72.5% Output Floor
1. **Corporate/Bank/Sovereign STC**: Look up risk weights based on `ext_rating` (e.g., Corporate AAA–AA- 20%, A 50%, BBB 75%, Unrated 100%, SME 85%, Default 100%/150%).
2. **Retail Residential Mortgage STC (BCR s.65A & s.65B Whole Loan Approach)**:
   * **Multi-priority Mortgage LTV Accumulation** (Numerator must include drawn + accrued + 100% undrawn nominal limit of this loan and all higher/equal priority loans; Denominator takes `origination_val_hkd`, or `current_val_hkd` if `reval_trigger = true`):
     $$LTV_i = \frac{\sum_{j:\, \text{prop}_j = \text{prop}_i,\; \text{rank}_j \le \text{rank}_i} \left(\text{drawn\_bal}_j + \text{accrued\_int}_j + \text{undrawn\_limit}_j\right)}{\text{property\_valuation\_hkd}}$$
   * If regulatory conditions are not met (`is_regulatory_rre = false`), apply **75%** directly; otherwise, refer to the table below:

| LTV Range | General Regulatory Residential (`is_ipre = false`) | Investment Residential (`is_ipre = true`) |
|---|---|---|
| $LTV \le 50\%$ | **20%** | **30%** |
| $50\% < LTV \le 60\%$ | **25%** | **35%** |
| $60\% < LTV \le 80\%$ | **30%** | **45%** |
| $80\% < LTV \le 90\%$ | **40%** | **60%** |
| $90\% < LTV \le 100\%$ | **50%** | **75%** |
| $LTV > 100\%$ | **70%** | **105%** |

   * **Unhedged Foreign Currency Mortgage Multiplier (BIS CRE20.92)**: If `loan_currency != income_currency` and `is_fx_hedged = false`:
     $$RW_{\text{STC, Final}} = \min\left(150\%,\; RW_{\text{Table}} \times 1.5\right)$$
3. **Total Output Floor**:
   $$RWA_{\text{Final}} = \max\left(\sum RWA_{\text{IRB, Total}},\;\; 0.725 \times \sum RWA_{\text{STC, Total}}\right)$$

---

### Stage 5: Report Output and Mandatory Reconciliation
Output three target reports:
1. `rpt_mabs3_iiic_summary`: Summary of `EAD`, `Weighted Average PD`, `Weighted Average LGD*`, `EL`, and `IRB RWA` by asset class (including `RETAIL_RESIDENTIAL_MORTGAGE`) × PD Band.
2. `rpt_output_floor_check`: Bank-wide `IRB RWA`, `STC RWA`, `72.5% Floor`, and `Floor Add-on` (RWA that must be additionally provided if the floor is triggered).
3. `rpt_el_ep_reconcile`: Compare total Expected Loss $\sum EL$ with total eligible provisions $\sum (\text{specific\_provision} + \text{general\_provision})$; if a gap appears ($EL > EP$), calculate the amount that must be fully deducted from CET1.

---

## IV. Assessment

| Dimension | Specific Measurements and Mandatory Acceptance Items | Key Focus Areas |
|---|---|---|
| **1. Numerical Accuracy and Conservation** | • Comparison with independent Python/SciPy Golden Answer: Relative error of $RWA$ per row $< 10^{-8}$<br>• $\sum \text{Detail EAD} \equiv \sum \text{Report EAD}$ (accurate to cents, zero rounding difference)<br>• **Collateral Original Value Conservation**: For each collateral $\sum_f \frac{E_S(c,f)}{m(c,f)} \le V_{\text{init}}(c)$ (error $< 10^{-6}$) | Decimal precision, $N^{-1}(\cdot)$ implementation accuracy, no double counting after 1-to-N splitting, no false remaining credit after non-1:1 deduction |
| **2. Computational Performance and Resource Efficiency** | • End-to-end Wall-clock Time for S/M/L tiers<br>• Peak RAM and Disk Spill amount<br>• Isolated measurement of time for "50 Loans × 20 Collateral interleaved pool" subset | Skewed groups, shared collateral pools, spilling to disk |
| **3. Development and Maintenance Cost** | • Effective Lines of Code (LOC) to implement the full set of exam questions<br>• **Regulatory Change Stress Test**: Temporarily change non-financial LGD from 40% to 42% and add a new collateral type; count the number of modifications and measure rerun time | Rule declarative expression capability, code readability, and maintenance agility |
| **4. Auditability** | Randomly sample any cell in `rpt_mabs3_iiic_summary` and require tracing back all original `facility_id`s, applied `coll_id`s, allocation amounts, and $f_{MM}$ conversion factors that compose the number | Essential for an on-site examination by the regulator |

