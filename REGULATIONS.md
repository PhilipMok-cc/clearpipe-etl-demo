# What the simulation is based on

The two larger examples **simulate** how a bank in Hong Kong turns its loan data into the credit-risk figures of a
regulatory report. This page names the rule behind each part, and says what is simplified or left out.

- All data is generated. No bank, customer or loan in it exists.
- It stops at the credit-risk RWA. It does not calculate the capital ratio (CAR), and it does not fill in the return.
- This is a software demonstration. It is **not** a reporting tool, and its output is not a return. Do not use it for real
  reporting.
- The Hong Kong Monetary Authority (HKMA) has not reviewed, approved or endorsed it, and has no connection with it.
- It is our own reading of public texts, not legal or regulatory advice. The texts themselves count.

Compared with the official texts on 28 December 2026. "BCR" below is the Banking (Capital) Rules; "s." is a section.
**Report** is [a simulated bank's RWA report](bank-rwa-report/README.md); **exercise** is the
[credit RWA exercise](rwa-exercise/README.md). Where nothing is said, both do the same.

## The official texts

| Text | Version looked at | Where |
| --- | --- | --- |
| Banking (Capital) Rules, Cap. 155L ("BCR") | in force from 1 January 2026 | [elegislation.gov.hk](https://www.elegislation.gov.hk/hk/cap155L) |
| Banking (Capital) (Amendment) Rules 2023, L.N. 167 of 2023: the Basel III final reform package, Parts 3 and 5 in operation from 1 January 2025 | HKMA letter of 10 October 2024 | [brdr.hkma.gov.hk](https://brdr.hkma.gov.hk/eng/doc-ldg/docId/getPdf/20241010-1-EN/20241010-1-EN.pdf) |
| Return of Capital Adequacy Ratio, MA(BS)3, with its completion instructions | March 2026 | [hkma.gov.hk](https://www.hkma.gov.hk/eng/key-functions/banking/banking-regulatory-and-supervisory-regime/regulatory-supervisory-framework/ma-bs-3/) |
| Guideline on loan classification system: Appendix 2 to the completion instructions of the Quarterly Analysis of Loans and Advances and Provisions, MA(BS)2A | December 2021 | [hkma.gov.hk](https://www.hkma.gov.hk/media/eng/doc/key-functions/banking-stability/banking-policy-and-supervision/regulatory-framework/MA(BS)2A_CI_202203.pdf) |
| "Basel III implementation", on the risk-weight floor for residential mortgages | HKMA letter of 18 October 2024 | [brdr.hkma.gov.hk](https://brdr.hkma.gov.hk/eng/doc-ldg/docId/getPdf/20241124-29-EN/20241124-29-EN.pdf) |

## Which rule is behind which part

### Internal ratings (IRB approach, BCR Part 6)

| Part | Rule | What the examples do |
| --- | --- | --- |
| Lowest PD | s.159(1)(b), (c); s.177(1)(ba), (c) | 0.05% for companies, banks and home loans; 100% in default; no floor for sovereigns |
| LGD without collateral | s.160(1)(a), (ab), (b) | 45% for financial institutions, banks and sovereigns; 40% for other companies; 75% for subordinated debt |
| LGD with collateral | s.160(3), Formula 19, Table 18B | LGD\*: 0% for financial collateral and 20% for real estate, after a haircut of 40% on real estate |
| Amount at risk (EAD) | s.163, Table 20 | drawn amount and interest, plus 10%, 40% or 100% of what is not drawn |
| Risk-weight of companies, banks and sovereigns | s.156(2), Formula 16; maturity of 2.5 years, s.167(1)(a) | the formula as it stands |
| Smaller companies | s.157 | lower correlation, by yearly sales between HK$50 million and HK$500 million |
| Large or unregulated financial institutions | s.157A | correlation times 1.25; a column of the customer file says who they are |
| Loans to companies in default | s.156(4), s.220(2)(c) | K is zero; the expected loss is the LGD |
| Home loans | s.176(2), Formula 21; in default s.176(5) | correlation 0.15; in default, LGD less the best estimate of the loss |
| No scaling factor of 1.06 | s.224, repealed by L.N. 167 of 2023 | not applied |
| No risk-weight floor of its own for home loans | HKMA letter of 18 October 2024 | not applied |

### Protection

| Part | Rule | What the examples do |
| --- | --- | --- |
| Another currency | Schedule 7, Table C, item 3; s.100(4), Formula 11 | 8% less |
| Protection that ends before the loan | s.103, Formula 12 | (t − 0.25) ÷ (T − 0.25), at most 5 years; nothing when it was agreed for less than one year or has three months or less to run; the first date on which it can be ended counts |
| Guarantees | s.215, s.216(2) to (6) | the covered part gets the PD and LGD of the guarantor, the rest stays with the borrower |

### Standardised approach (STC approach, BCR Part 4)

| Part | Rule | What the examples do |
| --- | --- | --- |
| Sovereigns | s.55, Table 2 | 0% to 150% by rating, 100% without one |
| Banks | s.59, Table 3; s.59C, Table 4A | 20% to 150% by rating; 75% without one, which is grade B |
| Companies | s.61, Table 5 | 20% to 150% by rating; 100% without one, 85% for a small business |
| What is not drawn | s.71, Schedule 6 | 10%, 40% or 100% |
| Loan to value of a home | s.65A | what is drawn, with interest, and all that is not drawn, compared with the value at the start or a lower one |
| Risk-weight of a home loan | s.65B, Tables 6 and 7 | 20% to 70%; 30% to 105% when the rent pays the loan |
| Income in another currency | s.65B(4) | times 1.5, at most 150% |

### Totals and grades

| Part | Rule | What the examples do |
| --- | --- | --- |
| Output floor | s.356, Table 36 | at least 72.5% of the standardised result |
| Expected loss and provisions | s.220(1) | the shortfall and the excess |
| Five grades (report only) | MA(BS)2A, Appendix 2, paragraph 3 and Appendix 2.1, paragraph 9 | Pass, Special mention, Substandard, Doubtful, Loss; more than 3 months late is Substandard, more than 6 months Doubtful; back to Pass after 6 months on time, which the guideline says of rescheduled loans |

### Where the figures would go in the return

The output follows the idea of these forms, not their layout, item numbers or cells.

| Output | Form of MA(BS)3 |
| --- | --- |
| By class and PD band: exposure, average PD and LGD, expected loss, RWA | Part IIIc, Division B: Forms IRB_CSB and IRB_RETAIL |
| Expected loss against provisions | Part IIIc, Division F: Form IRB_ELEP |
| By class and risk-weight | Part IIIb |
| Output floor | Part I, Division B |

## What is simplified, different or missing

**Different from the rules in force**

- **LGD of home loans.** Both use a floor of 5%, the figure of the Basel text. Hong Kong requires 10% (s.178(1)(c)).
- **Shares as collateral.** Both take no haircut. Schedule 7 has 20% for shares in main indices and 30% for other listed ones.
- **Output floor.** Both use 72.5% at once. Table 36 starts at 50% for 2025 and 55% for 2026, and reaches 72.5% in 2030.
  The real floor also counts market, CVA and operational risk.
- **Defaulted loans, standardised.** Both use 100% when a fifth has been set aside and 150% otherwise, as in the Basel text.
  Under s.67 it is 150%, or 100% for a home loan that the rent does not pay.
- **Several loans on one home.** Both work out the ratio loan by loan, in the order of the charges. s.65A(2) gives one
  ratio to all loans on the same property.
- **Homes that do not meet the requirements.** Both use 75% for all, and times 1.5 for income in another currency. s.65D
  has 75% for individuals and 150% when the rent pays the loan, and s.65B(4) does not reach these loans.
- **Provisions, standardised.** Both weigh the full amount. In the BCR the exposure amount is net of specific provisions
  (s.51(1), s.71(1)(b)).
- **Smaller companies.** Both include sales of exactly HK$500 million in the internal ratings; s.143(3) says less than that.

**Simplified**

- The standardised result takes no account of collateral or guarantees (s.52(5) allows it).
- Whether collateral, guarantees and homes meet the legal requirements (s.65, s.77 to 80, s.98 and 99A, s.204 to 210) is
  not checked. The input files say so, or it is assumed.
- Ratings come as letters, and we chose which letter stands for which credit quality grade. The mapping of rating agencies
  (s.54D), the due diligence of s.54C and short-term ratings are
  left out.
- PD, LGD of home loans, and the best estimate of loss come from the input files. How a bank estimates them is not shown.
- The excess of provisions is shown without the limit of 0.6% (s.220(1)(c)).
- The order in which collateral is shared between loans, by the rank of the pledge, is our own choice.
- The grades use days late only. The guideline asks for judgement, looks at security, and names many other signs. More than
  30 days for Special mention, and Loss when nine tenths have been set aside, are our own choices, as are 90 and 180 days
  for three and six months.

**Not there at all**

- The capital base and the capital ratio itself, market risk, CVA risk, operational risk, and sovereign concentration risk.
- Counterparty risk of derivatives and securities financing, securitisation, funds, equities, cryptoassets, specialised
  lending, commercial real estate as a class of its own, and other retail lending such as cards.
- The advanced IRB approach, and the approval that a bank needs before it may use internal ratings.
- The forms of the return, its checks, and sending it to the HKMA.
