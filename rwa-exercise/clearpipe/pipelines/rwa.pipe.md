# Credit Risk RWA (FIRB, Retail IRB, STC, Output Floor)

Sequence: Regulatory parameters → Borrower → Loan EAD → Mismatch factor of collateral → Collateral allocation → Guarantee substitution → Retail mortgage → Line-by-line and sub-part results → Report.
All regulatory numbers are in `config/regulation.csv`; STC external rating weights are in the input `ref_stc_rw`.

~~~~toml pipeline
id = "rwa"
version = "1.0.0"

[params]
in_dir     = { type = "string", default = "data/S" }
out_dir    = { type = "string", default = "out" }
as_of_date = { type = "date", default = "2025-12-31" }
~~~~

## 1. Source

~~~~toml node
id = "src_reg"
type = "source.file"
uri = "config/regulation.csv"

[schema]
rule  = "string!"
key1  = "string!"
key2  = "string?"
value = "decimal(18, 6)!"
note  = "string?"
~~~~

~~~~toml node
id = "src_stc_rw"
type = "source.file"
uri = "${param.in_dir}/ref_stc_rw.parquet"

[schema]
stc_class   = "string!"
ext_rating  = "string!"
risk_weight = "decimal(5, 4)!"
~~~~

~~~~toml node
id = "src_fx"
type = "source.file"
uri = "${param.in_dir}/ref_fx_rates.parquet"

[schema]
currency    = "string!"
to_hkd_rate = "decimal(18, 8)!"
as_of_date  = "date!"
~~~~

~~~~toml node
id = "src_obligor"
type = "source.file"
uri = "${param.in_dir}/dim_obligor.parquet"

[schema]
obligor_id       = "string!"
obligor_type     = "string!"
is_large_fi      = "boolean!"
annual_sales_hkd = "decimal(18, 2)?"
pd_raw           = "decimal(9, 6)!"
ext_rating       = "string?"
is_default       = "boolean!"
~~~~

~~~~toml node
id = "src_facility"
type = "source.file"
uri = "${param.in_dir}/fact_facility.parquet"

[schema]
facility_id        = "string!"
obligor_id         = "string!"
currency           = "string!"
drawn_bal          = "decimal(18, 2)!"
accrued_int        = "decimal(18, 2)!"
undrawn_limit      = "decimal(18, 2)!"
obs_type           = "string!"
seniority          = "string!"
maturity_date      = "date!"
specific_provision = "decimal(18, 2)!"
general_provision  = "decimal(18, 2)!"
~~~~

~~~~toml node
id = "src_collateral"
type = "source.file"
uri = "${param.in_dir}/dim_collateral.parquet"

[schema]
coll_id          = "string!"
coll_type        = "string!"
currency         = "string!"
market_value     = "decimal(18, 2)!"
issue_date       = "date!"
maturity_date    = "date?"
seller_call_date = "date?"
~~~~

~~~~toml node
id = "src_pledge"
type = "source.file"
uri = "${param.in_dir}/map_fac_coll.parquet"

[schema]
facility_id = "string!"
coll_id     = "string!"
pledge_rank = "int!"
~~~~

~~~~toml node
id = "src_guarantee"
type = "source.file"
uri = "${param.in_dir}/fact_guarantee.parquet"

[schema]
guar_id          = "string!"
facility_id      = "string!"
guarantor_id     = "string!"
currency         = "string!"
guar_amount      = "decimal(18, 2)!"
issue_date       = "date!"
maturity_date    = "date!"
seller_call_date = "date?"
~~~~

~~~~toml node
id = "src_property"
type = "source.file"
uri = "${param.in_dir}/dim_property.parquet"

[schema]
prop_id             = "string!"
origination_val_hkd = "decimal(18, 2)!"
current_val_hkd     = "decimal(18, 2)!"
reval_trigger       = "boolean!"
is_regulatory_rre   = "boolean!"
~~~~

~~~~toml node
id = "src_mortgage"
type = "source.file"
uri = "${param.in_dir}/fact_retail_mortgage.parquet"

[schema]
facility_id        = "string!"
prop_id            = "string!"
lien_rank          = "int!"
loan_currency      = "string!"
income_currency    = "string!"
is_fx_hedged       = "boolean!"
is_ipre            = "boolean!"
drawn_bal          = "decimal(18, 2)!"
accrued_int        = "decimal(18, 2)!"
undrawn_limit      = "decimal(18, 2)!"
ccf                = "decimal(9, 6)!"
pd_raw             = "decimal(9, 6)!"
lgd_raw            = "decimal(9, 6)!"
el_be_rate         = "decimal(9, 6)!"
is_default         = "boolean!"
specific_provision = "decimal(18, 2)!"
general_provision  = "decimal(18, 2)!"
~~~~

## 2. Regulatory parameters

Single values are arranged in a row for `CROSS JOIN` in each step.

~~~~toml node
id = "tr_reg"
type = "transform.sql"
sql = '''
  SELECT
    MAX(CASE WHEN key1 = 'PD_FLOOR' THEN value END) AS pd_floor,
    MAX(CASE WHEN key1 = 'RETAIL_LGD_FLOOR' THEN value END) AS retail_lgd_floor,
    MAX(CASE WHEN key1 = 'H_FX' THEN value END) AS h_fx,
    MAX(CASE WHEN key1 = 'SME_SALES_MAX' THEN value END) AS sme_sales_max,
    MAX(CASE WHEN key1 = 'LARGE_FI_MULT' THEN value END) AS large_fi_mult,
    MAX(CASE WHEN key1 = 'RETAIL_R' THEN value END) AS retail_r,
    MAX(CASE WHEN key1 = 'CONFIDENCE' THEN value END) AS confidence,
    MAX(CASE WHEN key1 = 'RWA_MULT' THEN value END) AS rwa_mult,
    MAX(CASE WHEN key1 = 'STC_DEFAULT_RW' THEN value END) AS default_rw,
    MAX(CASE WHEN key1 = 'STC_DEFAULT_RW_PROV' THEN value END) AS default_rw_prov,
    MAX(CASE WHEN key1 = 'STC_DEFAULT_PROV_MIN' THEN value END) AS default_prov_min,
    MAX(CASE WHEN key1 = 'STC_NON_REG_RRE_RW' THEN value END) AS non_reg_rre_rw,
    MAX(CASE WHEN key1 = 'STC_FX_MULT' THEN value END) AS fx_mult,
    MAX(CASE WHEN key1 = 'STC_FX_RW_CAP' THEN value END) AS fx_rw_cap,
    MAX(CASE WHEN key1 = 'OUTPUT_FLOOR' THEN value END) AS output_floor
  FROM reg
  WHERE rule = 'SCALAR'
'''

[inputs]
reg = "src_reg"
~~~~

LTV segments: The upper limit of the previous segment is the lower limit of the current segment (exclusive).

~~~~toml node
id = "tr_reg_rre"
type = "transform.sql"
sql = '''
  SELECT is_ipre, ltv_upto, rw,
         COALESCE(LAG(ltv_upto) OVER (PARTITION BY is_ipre ORDER BY ltv_upto), CAST(-1 AS decimal(11, 2))) AS ltv_over
  FROM (
    SELECT key1 = 'true' AS is_ipre, CAST(key2 AS decimal(11, 2)) AS ltv_upto, value AS rw
    FROM reg
    WHERE rule = 'RRE_RW'
  ) b
'''

[inputs]
reg = "src_reg"
~~~~

## 3. Borrower (guarantors use the same table)

`k_unit` is K when LGD = 1, so `K = LGD × k_unit`. K for Default and PD = 0 is 0.

~~~~toml node
id = "tr_obligor"
type = "transform.sql"
sql = '''
  WITH cls AS (
    SELECT o.*,
      CASE WHEN o.is_default THEN 'DEFAULTED'
           WHEN o.obligor_type = 'SOV' THEN 'SOVEREIGN'
           WHEN o.obligor_type = 'BANK' THEN 'BANK'
           WHEN o.obligor_type = 'NON_FIN_CORP' AND o.annual_sales_hkd > 0 AND o.annual_sales_hkd <= r.sme_sales_max THEN 'SME_CORP'
           ELSE 'LARGE_CORP' END AS asset_class,
      CASE WHEN o.is_default THEN CAST(1 AS decimal(9, 6))
           WHEN o.obligor_type = 'SOV' THEN o.pd_raw
           ELSE CAST(GREATEST(o.pd_raw, r.pd_floor) AS decimal(9, 6)) END AS pd_eff,
      TO_FLOAT(r.large_fi_mult) AS fi_mult,
      NORM_INV(TO_FLOAT(r.confidence)) AS z
    FROM o CROSS JOIN r
  ),
  p AS (
    SELECT cls.*,
      CASE WHEN asset_class = 'DEFAULTED' OR pd_eff = 0 THEN NULL ELSE TO_FLOAT(pd_eff) END AS pd,
      GREATEST(TO_FLOAT(50), LEAST(TO_FLOAT(annual_sales_hkd) / 1000000, TO_FLOAT(500))) AS s
    FROM cls
  ),
  c AS (
    SELECT p.*,
      ( 0.12 * (1 - EXP(-50 * pd)) / (1 - EXP(-50.0))
        + 0.24 * (1 - (1 - EXP(-50 * pd)) / (1 - EXP(-50.0)))
        - CASE WHEN asset_class = 'SME_CORP' THEN 0.04 * (1 - (s - 50) / 450) ELSE 0.0 END
      ) * CASE WHEN is_large_fi THEN fi_mult ELSE 1.0 END AS r,
      POWER(0.11852 - 0.05478 * LN(pd), 2) AS b
    FROM p
  )
  SELECT c.obligor_id, c.obligor_type, c.asset_class, c.pd_eff,
    COALESCE((NORM_CDF((NORM_INV(c.pd) + SQRT(c.r) * c.z) / SQRT(1 - c.r)) - c.pd) / (1 - 1.5 * c.b), 0.0) AS k_unit,
    l.value AS lgd_senior,
    w.risk_weight AS stc_rw
  FROM c
  JOIN g l ON l.rule = 'LGD_U' AND l.key2 = 'SENIOR' AND l.key1 = c.obligor_type
  JOIN w ON w.stc_class = CASE WHEN c.obligor_type IN ('SOV', 'BANK') THEN c.obligor_type
                               WHEN c.asset_class = 'SME_CORP' THEN 'SME' ELSE 'CORP' END
        AND w.ext_rating = COALESCE(c.ext_rating, 'NR')
'''

[inputs]
o = "src_obligor"
r = "tr_reg"
g = "src_reg"
w = "src_stc_rw"
~~~~

## 4. Corporate/Institutional Loan: Conversion, EAD, STC

~~~~toml node
id = "tr_fac"
type = "transform.sql"
sql = '''
  WITH h AS (
    SELECT f.facility_id, f.obligor_id, f.currency, f.obs_type, f.seniority, f.maturity_date,
      ROUND_HALF_UP(f.drawn_bal * x.to_hkd_rate, 2) + ROUND_HALF_UP(f.accrued_int * x.to_hkd_rate, 2) AS on_bs,
      ROUND_HALF_UP(f.undrawn_limit * x.to_hkd_rate, 2) AS undrawn,
      ROUND_HALF_UP(f.specific_provision * x.to_hkd_rate, 2) AS sp,
      ROUND_HALF_UP(f.general_provision * x.to_hkd_rate, 2) AS gp
    FROM f JOIN x ON x.currency = f.currency
  )
  SELECT h.facility_id, h.currency, h.maturity_date,
    CAST(h.on_bs + ROUND_HALF_UP(h.undrawn * c.value, 2) AS decimal(18, 2)) AS ead,
    CAST(h.sp + h.gp AS decimal(18, 2)) AS ep,
    l.value AS lgd_u,
    o.asset_class, o.pd_eff, o.k_unit,
    CASE WHEN o.asset_class <> 'DEFAULTED' THEN CAST(o.stc_rw AS decimal(9, 6))
         WHEN h.on_bs > 0 AND h.sp >= h.on_bs * r.default_prov_min THEN CAST(r.default_rw_prov AS decimal(9, 6))
         ELSE CAST(r.default_rw AS decimal(9, 6)) END AS stc_rw,
    TO_FLOAT(r.rwa_mult) AS rwa_mult
  FROM h
  JOIN o ON o.obligor_id = h.obligor_id
  JOIN g c ON c.rule = 'CCF' AND c.key1 = h.obs_type
  JOIN g l ON l.rule = 'LGD_U' AND l.key1 = o.obligor_type AND l.key2 = h.seniority
  CROSS JOIN r
'''

[inputs]
f = "src_facility"
x = "src_fx"
o = "tr_obligor"
g = "src_reg"
r = "tr_reg"
~~~~

## 5. Maturity mismatch and Currency mismatch (Same rules for collateral and guarantee)

Days are all used as integers; `(t − 0.25) ÷ (T − 0.25)` is multiplied by 4 × 365 on both sides, so there is no intermediate rounding.

~~~~toml node
id = "tr_prot"
type = "transform.sql"
sql = '''
  SELECT 'COLL' AS kind, p.coll_id AS prot_id, p.facility_id, p.pledge_rank, c.currency, c.issue_date,
         COALESCE(LEAST(c.maturity_date, c.seller_call_date), c.maturity_date, c.seller_call_date) AS end_date
  FROM p JOIN c ON c.coll_id = p.coll_id
  UNION ALL
  SELECT 'GUAR' AS kind, g.guar_id AS prot_id, g.facility_id, CAST(NULL AS int) AS pledge_rank, g.currency, g.issue_date,
         COALESCE(LEAST(g.maturity_date, g.seller_call_date), g.maturity_date, g.seller_call_date) AS end_date
  FROM g
'''

[inputs]
p = "src_pledge"
c = "src_collateral"
g = "src_guarantee"
~~~~

~~~~toml node
id = "tr_mismatch"
type = "transform.sql"
sql = '''
  WITH d AS (
    SELECT p.kind, p.prot_id, p.facility_id, p.pledge_rank, p.end_date,
      f.ead, f.lgd_u, f.k_unit,
      f.maturity_date - $as_of_date AS fac_days,
      p.end_date - $as_of_date AS prot_days,
      p.end_date - p.issue_date AS orig_days,
      CASE WHEN p.currency = f.currency THEN CAST(0 AS decimal(9, 6)) ELSE CAST(r.h_fx AS decimal(9, 6)) END AS h_fx
    FROM p JOIN f ON f.facility_id = p.facility_id CROSS JOIN r
  ),
  n AS (
    SELECT d.*,
      CASE WHEN end_date IS NULL OR prot_days >= fac_days THEN 1
           WHEN orig_days < 365 OR 4 * prot_days <= 365 THEN 0
           ELSE 4 * LEAST(prot_days, 1825) - 365 END AS num,
      CASE WHEN end_date IS NULL OR prot_days >= fac_days THEN 1
           WHEN orig_days < 365 OR 4 * prot_days <= 365 THEN 1
           ELSE 4 * LEAST(fac_days, 1825) - 365 END AS den
    FROM d
  )
  SELECT kind, prot_id, facility_id, pledge_rank, ead, lgd_u, k_unit, h_fx,
    CAST(ROUND_HALF_UP(CAST(num AS decimal(38, 20)) / den, 10) AS decimal(12, 10)) AS f_mm,
    CAST(ROUND_HALF_UP(CAST((1 - h_fx) * num AS decimal(38, 20)) / den, 10) AS decimal(12, 10)) AS m
  FROM n
'''

[inputs]
p = "tr_prot"
f = "tr_fac"
r = "tr_reg"
~~~~

## 6. Collateral Waterfall Allocation

~~~~toml node
id = "tr_supply"
type = "transform.sql"
sql = '''
  SELECT c.coll_id, s.value AS lgd_s,
    CAST(ROUND_HALF_UP(ROUND_HALF_UP(c.market_value * x.to_hkd_rate, 2) * (1 - h.value), 2) AS decimal(18, 2)) AS v_init
  FROM c
  JOIN x ON x.currency = c.currency
  JOIN g h ON h.rule = 'COLL_HC' AND h.key1 = c.coll_type
  JOIN g s ON s.rule = 'COLL_LGD_S' AND s.key1 = c.coll_type
'''

[inputs]
c = "src_collateral"
x = "src_fx"
g = "src_reg"
~~~~

~~~~toml node
id = "tr_link"
type = "transform.sql"
sql = "SELECT prot_id AS coll_id, facility_id, pledge_rank, f_mm, h_fx, m FROM p WHERE kind = 'COLL' AND m > 0"

[inputs]
p = "tr_mismatch"
~~~~

~~~~toml node
id = "tr_demand"
type = "transform.sql"
sql = "SELECT facility_id, MAX(ead) AS ead FROM p WHERE kind = 'COLL' AND m > 0 GROUP BY facility_id"

[inputs]
p = "tr_mismatch"
~~~~

Sequence is `(coll_id, pledge_rank, facility_id)`; if scores are equal, the node itself increments by `facility_id`.

~~~~toml node
id = "wf_coll"
type = "transform.waterfall"
supply = "tr_supply"
demand = "tr_demand"
links = "tr_link"
supply_key = "coll_id"
supply_amt = "v_init"
demand_key = "facility_id"
demand_amt = "ead"
link_eff_col = "m"
scale = 6

[[passes]]
name = "pledge"
mode = "priority"
order_by = ["coll_id ASC", "pledge_rank ASC"]
~~~~

~~~~toml node
id = "tr_alloc"
type = "transform.sql"
sql = '''
  SELECT a.coll_id, a.facility_id, l.pledge_rank, l.f_mm, l.h_fx, l.m,
         a.demand_covered AS e_s, a.supply_used AS consumed, s.lgd_s
  FROM a
  JOIN l ON l.coll_id = a.coll_id AND l.facility_id = a.facility_id
  JOIN s ON s.coll_id = a.coll_id
  WHERE a.demand_covered > 0
'''

[inputs]
a = "wf_coll.allocations"
l = "tr_link"
s = "tr_supply"
~~~~

~~~~toml node
id = "tr_coll_sum"
type = "transform.sql"
sql = '''
  SELECT facility_id, CAST(SUM(e_s) AS decimal(18, 6)) AS e_s,
         CAST(SUM(e_s * lgd_s) AS decimal(38, 12)) AS lgd_e_s
  FROM a GROUP BY facility_id
'''

[inputs]
a = "tr_alloc"
~~~~

## 7. Guarantee substitution

The guarantor's risk weight must be less than the borrower's by more than 1e-12 to be accepted. If not accepted, the `cap` is 0.

~~~~toml node
id = "tr_guar"
type = "transform.sql"
sql = '''
  SELECT g.guar_id, g.facility_id, g.guarantor_id, p.f_mm, p.h_fx, p.m,
    o.asset_class, o.pd_eff, o.k_unit, o.lgd_senior,
    TO_FLOAT(r.rwa_mult) AS rwa_mult,
    CAST(p.ead - COALESCE(s.e_s, 0) AS decimal(18, 6)) AS ead_rem,
    CASE WHEN o.asset_class <> 'DEFAULTED'
          AND o.k_unit * TO_FLOAT(o.lgd_senior) * TO_FLOAT(r.rwa_mult)
              < p.k_unit * TO_FLOAT(p.lgd_u) * TO_FLOAT(r.rwa_mult) - POWER(10.0, -12)
         THEN CAST(TRUNC_DEC(ROUND_HALF_UP(g.guar_amount * x.to_hkd_rate, 2) * p.m, 6) AS decimal(18, 6))
         ELSE CAST(0 AS decimal(18, 6)) END AS cap
  FROM g
  JOIN p ON p.kind = 'GUAR' AND p.prot_id = g.guar_id
  JOIN x ON x.currency = g.currency
  JOIN o ON o.obligor_id = g.guarantor_id
  LEFT JOIN s ON s.facility_id = g.facility_id
  CROSS JOIN r
'''

[inputs]
g = "src_guarantee"
p = "tr_mismatch"
x = "src_fx"
o = "tr_obligor"
s = "tr_coll_sum"
r = "tr_reg"
~~~~

~~~~toml node
id = "tr_guar_demand"
type = "transform.sql"
sql = "SELECT facility_id, MAX(ead_rem) AS ead_rem FROM g GROUP BY facility_id"

[inputs]
g = "tr_guar"
~~~~

~~~~toml node
id = "wf_guar"
type = "transform.waterfall"
supply = "tr_guar"
demand = "tr_guar_demand"
links = "tr_guar"
supply_key = "guar_id"
supply_amt = "cap"
demand_key = "facility_id"
demand_amt = "ead_rem"
scale = 6

[[passes]]
name = "guarantee"
mode = "priority"
order_by = ["guar_id ASC"]
~~~~

~~~~toml node
id = "tr_guar_cover"
type = "transform.sql"
sql = '''
  SELECT g.*, COALESCE(a.demand_covered, CAST(0 AS decimal(18, 6))) AS covered
  FROM g LEFT JOIN a ON a.guar_id = g.guar_id
'''

[inputs]
g = "tr_guar"
a = "wf_guar.allocations"
~~~~

~~~~toml node
id = "tr_portion_guar"
type = "transform.sql"
sql = '''
  SELECT facility_id, guar_id AS portion_id, asset_class, pd_eff AS pd,
    TO_FLOAT(lgd_senior) AS lgd, covered AS ead,
    k_unit * TO_FLOAT(lgd_senior) * rwa_mult * TO_FLOAT(covered) AS irb_rwa,
    TO_FLOAT(pd_eff) * TO_FLOAT(lgd_senior) * TO_FLOAT(covered) AS el
  FROM g WHERE covered > 0
'''

[inputs]
g = "tr_guar_cover"
~~~~

## 8. Corporate/Institutional Transaction-level Results

`own_*` represents the parts without collateral substitution. When EAD is 0, there is no LGD\*; use `LGD_U`.

~~~~toml node
id = "tr_corp"
type = "transform.sql"
sql = '''
  WITH gs AS (
    SELECT facility_id, CAST(SUM(ead) AS decimal(18, 6)) AS g, SUM(irb_rwa) AS g_rwa, SUM(el) AS g_el
    FROM pg GROUP BY facility_id
  ),
  j AS (
    SELECT f.*,
      COALESCE(s.e_s, CAST(0 AS decimal(18, 6))) AS e_s,
      TO_FLOAT(COALESCE(s.lgd_e_s, CAST(0 AS decimal(38, 12)))) AS lgd_e_s,
      CAST(f.ead - COALESCE(gs.g, CAST(0 AS decimal(18, 6))) AS decimal(18, 6)) AS own_ead,
      COALESCE(gs.g_rwa, 0.0) AS g_rwa,
      COALESCE(gs.g_el, 0.0) AS g_el
    FROM f
    LEFT JOIN s ON s.facility_id = f.facility_id
    LEFT JOIN gs ON gs.facility_id = f.facility_id
  ),
  k AS (
    SELECT j.*,
      CASE WHEN ead > 0 THEN (TO_FLOAT(lgd_u) * TO_FLOAT(ead - e_s) + lgd_e_s) / TO_FLOAT(ead) ELSE TO_FLOAT(lgd_u) END AS lgd_star,
      CASE WHEN own_ead > 0 THEN (TO_FLOAT(lgd_u) * TO_FLOAT(own_ead - e_s) + lgd_e_s) / TO_FLOAT(own_ead) ELSE 0.0 END AS own_lgd
    FROM j
  ),
  z AS (
    SELECT k.*, k_unit * own_lgd * rwa_mult * TO_FLOAT(own_ead) AS own_rwa,
      TO_FLOAT(pd_eff) * own_lgd * TO_FLOAT(own_ead) AS own_el
    FROM k
  )
  SELECT facility_id, asset_class, pd_eff, ead, ep, lgd_star,
    e_s, own_ead, own_lgd, own_rwa, own_el,
    own_rwa + g_rwa AS irb_rwa, own_el + g_el AS el,
    stc_rw, TO_FLOAT(stc_rw) * TO_FLOAT(ead) AS stc_rwa
  FROM z
'''

[inputs]
f = "tr_fac"
s = "tr_coll_sum"
pg = "tr_portion_guar"
~~~~

## 9. Retail Residential Mortgage

Step 1: Convert, and calculate the cumulative higher and same-priority amounts for the same property (unutilized limit is not multiplied by CCF). `RANGE` allows same-priority items to include each other.

~~~~toml node
id = "tr_ret_ltv"
type = "transform.sql"
sql = '''
  WITH h AS (
    SELECT m.facility_id, m.prop_id, m.lien_rank, m.is_ipre, m.is_default, m.ccf, m.pd_raw, m.lgd_raw, m.el_be_rate,
      m.loan_currency <> m.income_currency AND NOT m.is_fx_hedged AS fx_open,
      ROUND_HALF_UP(m.drawn_bal * x.to_hkd_rate, 2) + ROUND_HALF_UP(m.accrued_int * x.to_hkd_rate, 2) AS on_bs,
      ROUND_HALF_UP(m.undrawn_limit * x.to_hkd_rate, 2) AS undrawn,
      ROUND_HALF_UP(m.specific_provision * x.to_hkd_rate, 2) AS sp,
      ROUND_HALF_UP(m.general_provision * x.to_hkd_rate, 2) AS gp
    FROM m JOIN x ON x.currency = m.loan_currency
  )
  SELECT h.*, p.is_regulatory_rre,
    CASE WHEN p.reval_trigger THEN p.current_val_hkd ELSE p.origination_val_hkd END AS valuation,
    CAST(SUM(h.on_bs + h.undrawn) OVER (
      PARTITION BY h.prop_id ORDER BY h.lien_rank
      RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    ) AS decimal(20, 2)) AS ltv_num
  FROM h JOIN p ON p.prop_id = h.prop_id
'''

[inputs]
m = "src_mortgage"
x = "src_fx"
p = "src_property"
~~~~

Step 2: Weight, K, RWA, EL.

~~~~toml node
id = "tr_retail"
type = "transform.sql"
sql = '''
  WITH a AS (
    SELECT t.*, b.rw AS rre_rw, r.default_rw, r.default_rw_prov, r.default_prov_min, r.non_reg_rre_rw, r.fx_mult, r.fx_rw_cap,
      TO_FLOAT(r.rwa_mult) AS rwa_mult, TO_FLOAT(r.retail_r) AS rr, NORM_INV(TO_FLOAT(r.confidence)) AS z,
      CAST(t.on_bs + ROUND_HALF_UP(t.undrawn * t.ccf, 2) AS decimal(18, 2)) AS ead,
      CASE WHEN t.is_default THEN CAST(1 AS decimal(9, 6)) ELSE CAST(GREATEST(t.pd_raw, r.pd_floor) AS decimal(9, 6)) END AS pd_eff,
      CASE WHEN t.is_default THEN NULL ELSE TO_FLOAT(GREATEST(t.pd_raw, r.pd_floor)) END AS pd,
      TO_FLOAT(GREATEST(t.lgd_raw, r.retail_lgd_floor)) AS lgd
    FROM t
    JOIN b ON b.is_ipre = t.is_ipre
          AND t.ltv_num > b.ltv_over * t.valuation AND t.ltv_num <= b.ltv_upto * t.valuation
    CROSS JOIN r
  ),
  k AS (
    SELECT a.*,
      CASE WHEN is_default THEN GREATEST(0.0, lgd - TO_FLOAT(el_be_rate))
           ELSE lgd * (NORM_CDF((NORM_INV(pd) + SQRT(rr) * z) / SQRT(1 - rr)) - pd) END AS k,
      CASE WHEN is_default THEN TO_FLOAT(el_be_rate) ELSE pd * lgd END AS el_rate,
      CAST(CASE
        WHEN is_default AND NOT is_ipre THEN default_rw_prov
        WHEN is_default AND on_bs > 0 AND sp >= on_bs * default_prov_min THEN default_rw_prov
        WHEN is_default THEN default_rw
        ELSE LEAST(fx_rw_cap, CASE WHEN is_regulatory_rre THEN rre_rw ELSE non_reg_rre_rw END
                              * CASE WHEN fx_open THEN fx_mult ELSE CAST(1 AS decimal(18, 6)) END)
      END AS decimal(9, 6)) AS stc_rw
    FROM a
  )
  SELECT facility_id, 'RETAIL_RESIDENTIAL_MORTGAGE' AS asset_class, pd_eff, ead,
    CAST(sp + gp AS decimal(18, 2)) AS ep, lgd AS lgd_star,
    k * rwa_mult * TO_FLOAT(ead) AS irb_rwa,
    el_rate * TO_FLOAT(ead) AS el,
    CAST(ROUND_HALF_UP(CAST(ltv_num AS decimal(38, 14)) / valuation, 10) AS decimal(20, 10)) AS ltv,
    stc_rw, TO_FLOAT(stc_rw) * TO_FLOAT(ead) AS stc_rwa
  FROM k
'''

[inputs]
t = "tr_ret_ltv"
b = "tr_reg_rre"
r = "tr_reg"
~~~~

## 10. Both books together

~~~~toml node
id = "tr_facility"
type = "transform.sql"
sql = '''
  SELECT facility_id, 'CORP' AS book, asset_class, pd_eff, ead, lgd_star, irb_rwa, el,
         CAST(NULL AS decimal(20, 10)) AS ltv, stc_rw, stc_rwa, ep
  FROM c
  UNION ALL
  SELECT facility_id, 'RETAIL' AS book, asset_class, pd_eff, ead, lgd_star, irb_rwa, el, ltv, stc_rw, stc_rwa, ep
  FROM t
'''

[inputs]
c = "tr_corp"
t = "tr_retail"
~~~~

~~~~toml node
id = "tr_portion"
type = "transform.sql"
sql = '''
  SELECT u.book, u.facility_id, u.portion_id, u.asset_class,
    CASE WHEN u.pd >= 1 THEN 'DEFAULT'
         WHEN u.pd * 10000 < 15 THEN '0.00-0.15%'
         WHEN u.pd * 10000 < 25 THEN '0.15-0.25%'
         WHEN u.pd * 10000 < 50 THEN '0.25-0.50%'
         WHEN u.pd * 10000 < 75 THEN '0.50-0.75%'
         WHEN u.pd * 10000 < 250 THEN '0.75-2.50%'
         WHEN u.pd * 10000 < 1000 THEN '2.50-10.00%'
         ELSE '10.00-100.00%' END AS pd_band,
    u.pd, u.lgd, u.ead, u.irb_rwa, u.el
  FROM (
    SELECT 'CORP' AS book, facility_id, 'OWN' AS portion_id, asset_class, pd_eff AS pd, own_lgd AS lgd, own_ead AS ead, own_rwa AS irb_rwa, own_el AS el
    FROM c WHERE own_ead > 0
    UNION ALL
    SELECT 'CORP' AS book, facility_id, portion_id, asset_class, pd, lgd, ead, irb_rwa, el
    FROM g
    UNION ALL
    SELECT 'RETAIL' AS book, facility_id, 'OWN' AS portion_id, asset_class, pd_eff AS pd, lgd_star AS lgd, CAST(ead AS decimal(18, 6)) AS ead, irb_rwa, el
    FROM t WHERE ead > 0
  ) u
'''

[inputs]
c = "tr_corp"
g = "tr_portion_guar"
t = "tr_retail"
~~~~

## 11. Report

~~~~toml node
id = "tr_rpt_irb"
type = "transform.sql"
sql = '''
  SELECT asset_class, pd_band, CAST(SUM(ead) AS decimal(38, 6)) AS ead,
    TO_FLOAT(SUM(pd * ead)) / TO_FLOAT(SUM(ead)) AS avg_pd,
    SUM(lgd * TO_FLOAT(ead)) / TO_FLOAT(SUM(ead)) AS avg_lgd,
    ROUND_HALF_UP(CAST(SUM(el) AS decimal(38, 8)), 2) AS el,
    ROUND_HALF_UP(CAST(SUM(irb_rwa) AS decimal(38, 8)), 2) AS irb_rwa
  FROM p
  GROUP BY asset_class, pd_band
  ORDER BY asset_class, pd_band
'''

[inputs]
p = "tr_portion"
~~~~

~~~~toml node
id = "tr_total"
type = "transform.sql"
sql = "SELECT SUM(irb_rwa) AS irb_rwa, SUM(stc_rwa) AS stc_rwa, SUM(el) AS el, SUM(ep) AS ep FROM f"

[inputs]
f = "tr_facility"
~~~~

~~~~toml node
id = "tr_rpt_floor"
type = "transform.sql"
sql = '''
  SELECT ROUND_HALF_UP(CAST(irb_rwa AS decimal(38, 8)), 2) AS irb_rwa,
    ROUND_HALF_UP(CAST(stc_rwa AS decimal(38, 8)), 2) AS stc_rwa,
    ROUND_HALF_UP(CAST(floor_rwa AS decimal(38, 8)), 2) AS floor_rwa,
    ROUND_HALF_UP(CAST(GREATEST(0.0, floor_rwa - irb_rwa) AS decimal(38, 8)), 2) AS floor_addon,
    ROUND_HALF_UP(CAST(GREATEST(irb_rwa, floor_rwa) AS decimal(38, 8)), 2) AS final_rwa
  FROM (SELECT t.irb_rwa, t.stc_rwa, TO_FLOAT(r.output_floor) * t.stc_rwa AS floor_rwa FROM t CROSS JOIN r) a
'''

[inputs]
t = "tr_total"
r = "tr_reg"
~~~~

~~~~toml node
id = "tr_rpt_el"
type = "transform.sql"
sql = '''
  SELECT total_el, total_ep,
    GREATEST(CAST(0 AS decimal(38, 2)), total_el - total_ep) AS shortfall,
    GREATEST(CAST(0 AS decimal(38, 2)), total_ep - total_el) AS excess
  FROM (
    SELECT CAST(ROUND_HALF_UP(CAST(el AS decimal(38, 8)), 2) AS decimal(38, 2)) AS total_el, CAST(ep AS decimal(38, 2)) AS total_ep FROM t
  ) a
'''

[inputs]
t = "tr_total"
~~~~

~~~~toml node
id = "tr_rpt_stc"
type = "transform.sql"
sql = '''
  SELECT asset_class, stc_rw AS risk_weight, CAST(SUM(ead) AS decimal(38, 2)) AS ead,
    ROUND_HALF_UP(CAST(SUM(stc_rwa) AS decimal(38, 8)), 2) AS stc_rwa
  FROM f
  GROUP BY asset_class, stc_rw
  ORDER BY asset_class, stc_rw
'''

[inputs]
f = "tr_facility"
~~~~

## 12. Output

~~~~toml node
id = "tr_out_facility"
type = "transform.sql"
sql = "SELECT facility_id, book, asset_class, pd_eff, ead, lgd_star, irb_rwa, el, ltv, stc_rw, stc_rwa FROM f"

[inputs]
f = "tr_facility"
~~~~

~~~~toml node
id = "tr_out_portion"
type = "transform.sql"
sql = "SELECT facility_id, portion_id, asset_class, pd_band, pd, lgd, ead, irb_rwa, el FROM p"

[inputs]
p = "tr_portion"
~~~~

~~~~toml node
id = "tr_out_alloc"
type = "transform.sql"
sql = "SELECT coll_id, facility_id, pledge_rank, f_mm, h_fx, m, e_s, consumed FROM a"

[inputs]
a = "tr_alloc"
~~~~

~~~~toml node
id = "tr_out_guar"
type = "transform.sql"
sql = "SELECT guar_id, facility_id, guarantor_id, f_mm, h_fx, m, covered FROM g"

[inputs]
g = "tr_guar_cover"
~~~~

~~~~toml node
id = "out_facility"
type = "sink.file"
input = "tr_out_facility"
uri = "${param.out_dir}/out_facility.parquet"
~~~~

~~~~toml node
id = "out_portion"
type = "sink.file"
input = "tr_out_portion"
uri = "${param.out_dir}/out_portion.parquet"
~~~~

~~~~toml node
id = "out_alloc"
type = "sink.file"
input = "tr_out_alloc"
uri = "${param.out_dir}/out_alloc.parquet"
~~~~

~~~~toml node
id = "out_guar"
type = "sink.file"
input = "tr_out_guar"
uri = "${param.out_dir}/out_guar.parquet"
~~~~

~~~~toml node
id = "rpt_mabs3_iiic_summary"
type = "sink.file"
input = "tr_rpt_irb"
uri = "${param.out_dir}/rpt_mabs3_iiic_summary.parquet"
~~~~

~~~~toml node
id = "rpt_output_floor_check"
type = "sink.file"
input = "tr_rpt_floor"
uri = "${param.out_dir}/rpt_output_floor_check.parquet"
~~~~

~~~~toml node
id = "rpt_el_ep_reconcile"
type = "sink.file"
input = "tr_rpt_el"
uri = "${param.out_dir}/rpt_el_ep_reconcile.parquet"
~~~~

~~~~toml node
id = "rpt_stc_summary"
type = "sink.file"
input = "tr_rpt_stc"
uri = "${param.out_dir}/rpt_stc_summary.parquet"
~~~~

## 13. Reconciliation

Reconcile during execution before publish; stop if they do not match. Equal row counts also indicate no missing exchange rates, parameters, borrowers, or ratings, and no duplicate keys.

~~~~toml test
id = "cnt_obligor"
type = "contract"
assert = "src_obligor.COUNT() == tr_obligor.COUNT()"
~~~~

~~~~toml test
id = "cnt_corp"
type = "contract"
assert = "src_facility.COUNT() == tr_corp.COUNT()"
~~~~

~~~~toml test
id = "cnt_retail"
type = "contract"
assert = "src_mortgage.COUNT() == tr_retail.COUNT()"
~~~~

~~~~toml test
id = "cnt_facility"
type = "contract"
assert = "src_facility.COUNT() + src_mortgage.COUNT() == out_facility.COUNT()"
~~~~

~~~~toml test
id = "cnt_protection"
type = "contract"
assert = "src_pledge.COUNT() + src_guarantee.COUNT() == tr_mismatch.COUNT()"
~~~~

~~~~toml test
id = "cnt_supply"
type = "contract"
assert = "src_collateral.COUNT() == tr_supply.COUNT()"
~~~~

~~~~toml test
id = "cnt_guarantee"
type = "contract"
assert = "src_guarantee.COUNT() == out_guar.COUNT()"
~~~~

~~~~toml test
id = "sum_ead_split"
type = "contract"
assert = "tr_facility.GROUP_BY(book).SUM(ead) == tr_portion.GROUP_BY(book).SUM(ead)"
~~~~

~~~~toml test
id = "sum_ead_irb_report"
type = "contract"
assert = "out_portion.GROUP_BY(asset_class).SUM(ead) == rpt_mabs3_iiic_summary.GROUP_BY(asset_class).SUM(ead)"
~~~~

~~~~toml test
id = "sum_ead_stc_report"
type = "contract"
assert = "out_facility.GROUP_BY(asset_class).SUM(ead) == rpt_stc_summary.GROUP_BY(asset_class).SUM(ead)"
~~~~

Conservation: For each collateral, the amount used cannot exceed `V_init`; for each loan, the amount covered cannot exceed EAD. `tr_breach` only lists violations and must have 0 rows.

~~~~toml node
id = "tr_breach"
type = "transform.sql"
sql = '''
  SELECT 'COLL' AS kind, a.coll_id AS id
  FROM (SELECT coll_id, SUM(consumed) AS used FROM a GROUP BY coll_id) a JOIN s ON s.coll_id = a.coll_id
  WHERE a.used > s.v_init
  UNION ALL
  SELECT 'FAC' AS kind, facility_id AS id FROM c WHERE e_s < 0 OR own_ead < e_s
'''

[inputs]
a = "tr_alloc"
s = "tr_supply"
c = "tr_corp"
~~~~

~~~~toml test
id = "no_breach"
type = "contract"
assert = "tr_breach.COUNT() == 0"
~~~~

## 14. Test

### Borrower: Default, Sovereign PD = 0, PD Floor, SME Threshold, Dirty Turnover

~~~~toml test
id = "tc_obligor"
target = "tr_obligor"
match_mode = "subset"
relative_tolerance = "0.000000000001"
~~~~

#### Input: `tc_obligor.o`

| obligor_id | obligor_type | is_large_fi boolean | annual_sales_hkd decimal(18, 2) | pd_raw decimal(9, 6) | ext_rating string | is_default boolean |
| :--- | :--- | :--- | ---: | ---: | :--- | :--- |
| DEF | NON_FIN_CORP | false | 100000000.00 | 0.002000 | BBB | true |
| SOV0 | SOV | false | NULL | 0.000000 | AAA | false |
| BANK | BANK | false | NULL | 0.000100 | AAA | false |
| SME | NON_FIN_CORP | false | 250000000.00 | 0.010000 | NULL | false |
| SMALL | NON_FIN_CORP | false | 10000000.00 | 0.000100 | NULL | false |
| EDGE | NON_FIN_CORP | false | 500000000.00 | 0.010000 | NULL | false |
| NULLS | NON_FIN_CORP | false | NULL | 0.010000 | NULL | false |
| NEG | NON_FIN_CORP | false | -5.00 | 0.010000 | BBB | false |
| BIGFI | FIN_CORP | true | 100000000.00 | 0.010000 | BBB | false |

#### Input: `tc_obligor.r`

| pd_floor decimal(18, 6) | sme_sales_max decimal(18, 6) | large_fi_mult decimal(18, 6) | confidence decimal(18, 6) |
| ---: | ---: | ---: | ---: |
| 0.000500 | 500000000.000000 | 1.250000 | 0.999000 |

#### Input: `tc_obligor.g`

| rule | key1 | key2 | value decimal(18, 6) |
| :--- | :--- | :--- | ---: |
| LGD_U | NON_FIN_CORP | SENIOR | 0.400000 |
| LGD_U | FIN_CORP | SENIOR | 0.450000 |
| LGD_U | BANK | SENIOR | 0.450000 |
| LGD_U | SOV | SENIOR | 0.450000 |
| LGD_U | SOV | SUB | 0.750000 |

#### Input: `tc_obligor.w`

| stc_class | ext_rating | risk_weight decimal(5, 4) |
| :--- | :--- | ---: |
| SOV | AAA | 0.0000 |
| BANK | AAA | 0.2000 |
| CORP | BBB | 0.7500 |
| CORP | NR | 1.0000 |
| SME | NR | 0.8500 |
| SME | BBB | 0.7500 |

#### Expect: `tc_obligor.out`

| obligor_id | asset_class | pd_eff | k_unit | stc_rw |
| :--- | :--- | ---: | ---: | ---: |
| DEF | DEFAULTED | 1.000000 | 0.0 | 0.7500 |
| SOV0 | SOVEREIGN | 0.000000 | 0.0 | 0.0000 |
| BANK | BANK | 0.000500 | 0.034935406880723 | 0.2000 |
| SME | SME_CORP | 0.010000 | 0.144182510987558 | 0.8500 |
| SMALL | SME_CORP | 0.000500 | 0.027370284815368 | 0.8500 |
| EDGE | SME_CORP | 0.010000 | 0.164118758030314 | 0.8500 |
| NULLS | LARGE_CORP | 0.010000 | 0.164118758030314 | 1.0000 |
| NEG | LARGE_CORP | 0.010000 | 0.164118758030314 | 0.7500 |
| BIGFI | LARGE_CORP | 0.010000 | 0.209687804459760 | 0.7500 |

### Effective Maturity Date: Seller Termination Clause

~~~~toml test
id = "tc_prot"
target = "tr_prot"
match_mode = "subset"
~~~~

#### Input: `tc_prot.p`

| coll_id | facility_id | pledge_rank |
| :--- | :--- | ---: |
| C1 | F1 | 1 |
| C2 | F1 | 1 |
| C3 | F1 | 1 |

#### Input: `tc_prot.c`

| coll_id | currency | issue_date date | maturity_date date | seller_call_date date |
| :--- | :--- | :--- | :--- | :--- |
| C1 | HKD | 2024-01-01 | NULL | NULL |
| C2 | HKD | 2024-01-01 | NULL | 2026-06-30 |
| C3 | HKD | 2024-01-01 | 2027-06-30 | NULL |

#### Input: `tc_prot.g`

| guar_id | facility_id | currency | issue_date date | maturity_date date | seller_call_date date |
| :--- | :--- | :--- | :--- | :--- | :--- |
| G1 | F1 | HKD | 2024-12-31 | 2029-12-31 | 2026-03-21 |

#### Expect: `tc_prot.out`

| kind | prot_id | end_date |
| :--- | :--- | :--- |
| COLL | C1 | NULL |
| COLL | C2 | 2026-06-30 |
| COLL | C3 | 2027-06-30 |
| GUAR | G1 | 2026-03-21 |

### Maturity Mismatch Three Rules, Five-Year Cap, Cross-currency

A Rule 1; B Original Term Less Than One Year; C Remaining 80 Days; D Remaining 91 Days (Still Not Exceeding 0.25 Year); E Remaining 92 Days; F Discounted; G Discounted and Cross-currency; H No Maturity Date plus Cross-currency; I Loan Exceeds Five Years; J Both Sides Exceed Five Years.

~~~~toml test
id = "tc_mismatch"
target = "tr_mismatch"
match_mode = "subset"

[params]
as_of_date = "2025-12-31"
~~~~

#### Input: `tc_mismatch.p`

| kind | prot_id | facility_id | pledge_rank | currency | issue_date date | end_date date |
| :--- | :--- | :--- | ---: | :--- | :--- | :--- |
| COLL | A | F2Y | 1 | HKD | 2025-12-01 | 2027-12-31 |
| COLL | B | F2Y | 1 | HKD | 2025-11-01 | 2026-08-31 |
| GUAR | C | F2Y | 1 | HKD | 2022-01-01 | 2026-03-21 |
| COLL | D | F2Y | 1 | HKD | 2022-01-01 | 2026-04-01 |
| COLL | E | F2Y | 1 | HKD | 2022-01-01 | 2026-04-02 |
| COLL | F | F2Y | 1 | HKD | 2025-12-31 | 2026-12-31 |
| COLL | G | F2Y | 1 | USD | 2025-12-31 | 2026-12-31 |
| COLL | H | F2Y | 1 | USD | 2025-12-31 | NULL |
| COLL | I | F10Y | 1 | HKD | 2022-01-01 | 2029-12-31 |
| COLL | J | F10Y | 1 | HKD | 2022-01-01 | 2031-12-31 |

#### Input: `tc_mismatch.f`

| facility_id | currency | maturity_date date | ead decimal(18, 2) | lgd_u decimal(18, 6) | k_unit decimal(18, 6) |
| :--- | :--- | :--- | ---: | ---: | ---: |
| F2Y | HKD | 2027-12-31 | 100.00 | 0.400000 | 0.100000 |
| F10Y | HKD | 2035-12-31 | 100.00 | 0.400000 | 0.100000 |

#### Input: `tc_mismatch.r`

| h_fx decimal(18, 6) |
| ---: |
| 0.080000 |

#### Expect: `tc_mismatch.out`

| prot_id | f_mm | h_fx | m |
| :--- | ---: | ---: | ---: |
| A | 1.0000000000 | 0.000000 | 1.0000000000 |
| B | 0.0000000000 | 0.000000 | 0.0000000000 |
| C | 0.0000000000 | 0.000000 | 0.0000000000 |
| D | 0.0000000000 | 0.000000 | 0.0000000000 |
| E | 0.0011741683 | 0.000000 | 0.0011741683 |
| F | 0.4285714286 | 0.000000 | 0.4285714286 |
| G | 0.4285714286 | 0.080000 | 0.3942857143 |
| H | 1.0000000000 | 0.080000 | 0.9200000000 |
| I | 0.7900504686 | 0.000000 | 0.7900504686 |
| J | 1.0000000000 | 0.000000 | 1.0000000000 |

### Waterfall Allocation: Bilateral Deduction and Order

C1 (100) first pays F2 in Priority 1 (requires 46, multiplier 0.92, collateral used 50), remaining 50 pays F1, multiplier 0.5, only covers 25. C2 then covers the remaining 15 of F1.

~~~~toml test
id = "tc_waterfall"
target = "wf_coll"
match_mode = "subset"
~~~~

#### Input: `tc_waterfall.supply`

| coll_id | v_init decimal(18, 2) |
| :--- | ---: |
| C1 | 100.00 |
| C2 | 30.00 |

#### Input: `tc_waterfall.demand`

| facility_id | ead decimal(18, 2) |
| :--- | ---: |
| F1 | 40.00 |
| F2 | 46.00 |

#### Input: `tc_waterfall.links`

| coll_id | facility_id | pledge_rank | m decimal(12, 10) |
| :--- | :--- | ---: | ---: |
| C2 | F1 | 1 | 1.0000000000 |
| C1 | F1 | 2 | 0.5000000000 |
| C1 | F2 | 1 | 0.9200000000 |

#### Expect: `tc_waterfall.allocations`

| coll_id | facility_id | demand_covered | supply_used |
| :--- | :--- | ---: | ---: |
| C1 | F2 | 46.000000 | 50.000000 |
| C1 | F1 | 25.000000 | 50.000000 |
| C2 | F1 | 15.000000 | 15.000000 |

### Guarantee substitution: Accept and Reject

G1 Guarantor is better, Accept; G2 is worse; G3 Default; G4 Risk Weight is the same; G5 is Sovereign with PD = 0, Accept; G6 Borrower has defaulted (K = 0).

~~~~toml test
id = "tc_guarantee"
target = "tr_guar"
match_mode = "subset"
~~~~

#### Input: `tc_guarantee.g`

| guar_id | facility_id | guarantor_id | currency | guar_amount decimal(18, 2) |
| :--- | :--- | :--- | :--- | ---: |
| G1 | F1 | GOOD | USD | 10.00 |
| G2 | F1 | WORSE | HKD | 10.00 |
| G3 | F1 | DEF | HKD | 10.00 |
| G4 | F1 | SAME | HKD | 10.00 |
| G5 | F1 | SOV0 | HKD | 10.00 |
| G6 | FDEF | GOOD | HKD | 10.00 |

#### Input: `tc_guarantee.p`

| kind | prot_id | facility_id | ead decimal(18, 2) | lgd_u decimal(18, 6) | k_unit decimal(18, 6) | f_mm decimal(12, 10) | h_fx decimal(9, 6) | m decimal(12, 10) |
| :--- | :--- | :--- | ---: | ---: | ---: | ---: | ---: | ---: |
| GUAR | G1 | F1 | 100.00 | 0.400000 | 0.100000 | 1.0000000000 | 0.080000 | 0.9200000000 |
| GUAR | G2 | F1 | 100.00 | 0.400000 | 0.100000 | 1.0000000000 | 0.000000 | 1.0000000000 |
| GUAR | G3 | F1 | 100.00 | 0.400000 | 0.100000 | 1.0000000000 | 0.000000 | 1.0000000000 |
| GUAR | G4 | F1 | 100.00 | 0.400000 | 0.100000 | 1.0000000000 | 0.000000 | 1.0000000000 |
| GUAR | G5 | F1 | 100.00 | 0.400000 | 0.100000 | 1.0000000000 | 0.000000 | 1.0000000000 |
| GUAR | G6 | FDEF | 100.00 | 0.400000 | 0.000000 | 1.0000000000 | 0.000000 | 1.0000000000 |

#### Input: `tc_guarantee.x`

| currency | to_hkd_rate decimal(18, 8) |
| :--- | ---: |
| HKD | 1.00000000 |
| USD | 7.78000000 |

#### Input: `tc_guarantee.o`

| obligor_id | asset_class | pd_eff decimal(9, 6) | k_unit decimal(18, 6) | lgd_senior decimal(18, 6) |
| :--- | :--- | ---: | ---: | ---: |
| GOOD | BANK | 0.001000 | 0.050000 | 0.450000 |
| WORSE | LARGE_CORP | 0.050000 | 0.200000 | 0.400000 |
| DEF | DEFAULTED | 1.000000 | 0.000000 | 0.400000 |
| SAME | LARGE_CORP | 0.010000 | 0.100000 | 0.400000 |
| SOV0 | SOVEREIGN | 0.000000 | 0.000000 | 0.450000 |

#### Input: `tc_guarantee.s`

| facility_id | e_s decimal(18, 6) |
| :--- | ---: |
| F1 | 30.000000 |

#### Input: `tc_guarantee.r`

| rwa_mult decimal(18, 6) |
| ---: |
| 12.500000 |

#### Expect: `tc_guarantee.out`

| guar_id | ead_rem | cap |
| :--- | ---: | ---: |
| G1 | 70.000000 | 71.576000 |
| G2 | 70.000000 | 0.000000 |
| G3 | 70.000000 | 0.000000 |
| G4 | 70.000000 | 0.000000 |
| G5 | 70.000000 | 10.000000 |
| G6 | 100.000000 | 0.000000 |

### LTV Cumulative: First Mortgage, Second Mortgage, Same Priority, Defaulted Loan, Revaluation

P1 is a trap in the question (45% and 90%); P2 Two transactions are both Second Mortgages, mutual inclusion, First Mortgage already defaulted but still included; P3 Trigger Revaluation, use Present Value.

~~~~toml test
id = "tc_ltv"
target = "tr_ret_ltv"
match_mode = "subset"
~~~~

#### Input: `tc_ltv.m`

| facility_id | prop_id | lien_rank | is_ipre | is_default | ccf decimal(9, 6) | pd_raw decimal(9, 6) | lgd_raw decimal(9, 6) | el_be_rate decimal(9, 6) | loan_currency | income_currency | is_fx_hedged | drawn_bal decimal(18, 2) | accrued_int decimal(18, 2) | undrawn_limit decimal(18, 2) | specific_provision decimal(18, 2) | general_provision decimal(18, 2) |
| :--- | :--- | ---: | :--- | :--- | ---: | ---: | ---: | ---: | :--- | :--- | :--- | ---: | ---: | ---: | ---: | ---: |
| M1 | P1 | 1 | false | false | 0.400000 | 0.010000 | 0.200000 | 0.000000 | HKD | HKD | false | 4500000.00 | 0.00 | 0.00 | 0.00 | 0.00 |
| M2 | P1 | 2 | false | false | 0.400000 | 0.010000 | 0.200000 | 0.000000 | HKD | HKD | false | 1000000.00 | 0.00 | 3500000.00 | 0.00 | 0.00 |
| M3 | P2 | 1 | false | true | 0.400000 | 0.010000 | 0.200000 | 0.000000 | HKD | HKD | false | 100.00 | 1.00 | 0.00 | 0.00 | 0.00 |
| M4 | P2 | 2 | false | false | 0.400000 | 0.010000 | 0.200000 | 0.000000 | HKD | HKD | false | 200.00 | 0.00 | 0.00 | 0.00 | 0.00 |
| M5 | P2 | 2 | false | false | 0.400000 | 0.010000 | 0.200000 | 0.000000 | JPY | HKD | false | 1000.00 | 0.00 | 0.00 | 0.00 | 0.00 |
| M6 | P3 | 1 | false | false | 0.400000 | 0.010000 | 0.200000 | 0.000000 | JPY | HKD | true | 1000.00 | 0.00 | 0.00 | 0.00 | 0.00 |

#### Input: `tc_ltv.x`

| currency | to_hkd_rate decimal(18, 8) |
| :--- | ---: |
| HKD | 1.00000000 |
| JPY | 0.04970000 |

#### Input: `tc_ltv.p`

| prop_id | origination_val_hkd decimal(18, 2) | current_val_hkd decimal(18, 2) | reval_trigger | is_regulatory_rre |
| :--- | ---: | ---: | :--- | :--- |
| P1 | 10000000.00 | 1.00 | false | true |
| P2 | 1000.00 | 1.00 | false | true |
| P3 | 1000.00 | 900.00 | true | false |

#### Expect: `tc_ltv.out`

| facility_id | fx_open | valuation | ltv_num |
| :--- | :--- | ---: | ---: |
| M1 | false | 10000000.00 | 4500000.00 |
| M2 | false | 10000000.00 | 9000000.00 |
| M3 | false | 1000.00 | 101.00 |
| M4 | false | 1000.00 | 350.70 |
| M5 | true | 1000.00 | 350.70 |
| M6 | false | 900.00 | 49.70 |

### Retail: LTV Threshold, Weight Cap, Default

R1 45% → 20%; R2 Exactly 90% → 40%; R3 One cent over → 50%; R4 Rental Income 105% Foreign Currency → 157.5% capped at 150%; R5 Does not meet regulatory conditions 75%; R6 Same as above plus Foreign Currency multiplier 112.5%; D1 to D3 Default (K uses EL_BE; Rental Income looks at provisioning, do not multiply by Foreign Currency multiplier).

~~~~toml test
id = "tc_retail"
target = "tr_retail"
match_mode = "subset"
relative_tolerance = "0.000000000001"
~~~~

#### Input: `tc_retail.t`

| facility_id | is_ipre | is_default | ccf decimal(9, 6) | pd_raw decimal(9, 6) | lgd_raw decimal(9, 6) | el_be_rate decimal(9, 6) | fx_open | on_bs decimal(18, 2) | undrawn decimal(18, 2) | sp decimal(18, 2) | gp decimal(18, 2) | is_regulatory_rre | valuation decimal(18, 2) | ltv_num decimal(20, 2) |
| :--- | :--- | :--- | ---: | ---: | ---: | ---: | :--- | ---: | ---: | ---: | ---: | :--- | ---: | ---: |
| R1 | false | false | 0.400000 | 0.010000 | 0.200000 | 0.000000 | false | 60.00 | 100.00 | 0.00 | 1.00 | true | 1000.00 | 450.00 |
| R2 | false | false | 0.400000 | 0.010000 | 0.200000 | 0.000000 | false | 100.00 | 0.00 | 0.00 | 0.00 | true | 1000.00 | 900.00 |
| R3 | false | false | 0.400000 | 0.010000 | 0.200000 | 0.000000 | false | 100.00 | 0.00 | 0.00 | 0.00 | true | 1000.00 | 900.01 |
| R4 | true | false | 0.400000 | 0.010000 | 0.200000 | 0.000000 | true | 100.00 | 0.00 | 0.00 | 0.00 | true | 1000.00 | 1050.00 |
| R5 | true | false | 0.400000 | 0.010000 | 0.200000 | 0.000000 | false | 100.00 | 0.00 | 0.00 | 0.00 | false | 1000.00 | 1050.00 |
| R6 | false | false | 0.400000 | 0.010000 | 0.200000 | 0.000000 | true | 100.00 | 0.00 | 0.00 | 0.00 | false | 1000.00 | 100.00 |
| D1 | false | true | 0.400000 | 0.010000 | 0.300000 | 0.100000 | true | 100.00 | 0.00 | 0.00 | 0.00 | true | 1000.00 | 100.00 |
| D2 | true | true | 0.400000 | 0.010000 | 0.010000 | 0.100000 | true | 100.00 | 0.00 | 20.00 | 0.00 | true | 1000.00 | 100.00 |
| D3 | true | true | 0.400000 | 0.010000 | 0.300000 | 0.100000 | true | 100.00 | 0.00 | 19.99 | 0.00 | false | 1000.00 | 100.00 |

#### Input: `tc_retail.b`

| is_ipre | ltv_over decimal(11, 2) | ltv_upto decimal(11, 2) | rw decimal(18, 6) |
| :--- | ---: | ---: | ---: |
| false | -1.00 | 0.50 | 0.200000 |
| false | 0.50 | 0.90 | 0.400000 |
| false | 0.90 | 999999999.00 | 0.500000 |
| true | -1.00 | 1.00 | 0.300000 |
| true | 1.00 | 999999999.00 | 1.050000 |

#### Input: `tc_retail.r`

| pd_floor decimal(18, 6) | retail_lgd_floor decimal(18, 6) | retail_r decimal(18, 6) | confidence decimal(18, 6) | rwa_mult decimal(18, 6) | default_rw decimal(18, 6) | default_rw_prov decimal(18, 6) | default_prov_min decimal(18, 6) | non_reg_rre_rw decimal(18, 6) | fx_mult decimal(18, 6) | fx_rw_cap decimal(18, 6) |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0.000500 | 0.050000 | 0.150000 | 0.999000 | 12.500000 | 1.500000 | 1.000000 | 0.200000 | 0.750000 | 1.500000 | 1.500000 |

#### Expect: `tc_retail.out`

| facility_id | pd_eff | ead | irb_rwa | el | ltv | stc_rw |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: |
| R1 | 0.010000 | 100.00 | 25.066189138686525 | 0.2 | 0.4500000000 | 0.200000 |
| R2 | 0.010000 | 100.00 | 25.066189138686525 | 0.2 | 0.9000000000 | 0.400000 |
| R3 | 0.010000 | 100.00 | 25.066189138686525 | 0.2 | 0.9000100000 | 0.500000 |
| R4 | 0.010000 | 100.00 | 25.066189138686525 | 0.2 | 1.0500000000 | 1.500000 |
| R5 | 0.010000 | 100.00 | 25.066189138686525 | 0.2 | 1.0500000000 | 0.750000 |
| R6 | 0.010000 | 100.00 | 25.066189138686525 | 0.2 | 0.1000000000 | 1.125000 |
| D1 | 1.000000 | 100.00 | 250.0 | 10.0 | 0.1000000000 | 1.000000 |
| D2 | 1.000000 | 100.00 | 0.0 | 10.0 | 0.1000000000 | 1.000000 |
| D3 | 1.000000 | 100.00 | 250.0 | 10.0 | 0.1000000000 | 1.500000 |

### Entire Pipeline: One loan with collateral and guarantee, one defaulted loan, one mortgage

Use the real `config/regulation.csv`. F1 EAD 1,000: Cash collateral 300, Bank guarantee 400, LGD for the remaining 600 is 45% × 300 ÷ 600 = 22.5%.
FD default, provision exactly 20%, STC weight 100%.

~~~~toml test
id = "tc_flow"
type = "flow"
match_mode = "subset"
relative_tolerance = "0.0000000001"
read_files = ["src_reg"]

[params]
as_of_date = "2025-12-31"
~~~~

#### Input: `tc_flow.src_stc_rw`

| stc_class | ext_rating | risk_weight |
| :--- | :--- | ---: |
| CORP | NR | 1.0000 |
| BANK | AAA | 0.2000 |

#### Input: `tc_flow.src_fx`

| currency | to_hkd_rate | as_of_date |
| :--- | ---: | :--- |
| HKD | 1.00000000 | 2025-12-31 |

#### Input: `tc_flow.src_obligor`

| obligor_id | obligor_type | is_large_fi | annual_sales_hkd | pd_raw | ext_rating | is_default |
| :--- | :--- | :--- | ---: | ---: | :--- | :--- |
| O1 | FIN_CORP | false | NULL | 0.020000 | NULL | false |
| O2 | NON_FIN_CORP | false | NULL | 0.020000 | NULL | true |
| B1 | BANK | false | NULL | 0.000100 | AAA | false |

#### Input: `tc_flow.src_facility`

| facility_id | obligor_id | currency | drawn_bal | accrued_int | undrawn_limit | obs_type | seniority | maturity_date | specific_provision | general_provision |
| :--- | :--- | :--- | ---: | ---: | ---: | :--- | :--- | :--- | ---: | ---: |
| F1 | O1 | HKD | 850.00 | 50.00 | 1000.00 | UCC | SENIOR | 2027-12-31 | 0.00 | 1.00 |
| FD | O2 | HKD | 100.00 | 0.00 | 0.00 | UCC | SUB | 2027-12-31 | 20.00 | 0.00 |

#### Input: `tc_flow.src_collateral`

| coll_id | coll_type | currency | market_value | issue_date | maturity_date | seller_call_date |
| :--- | :--- | :--- | ---: | :--- | :--- | :--- |
| C1 | CASH | HKD | 300.00 | 2024-01-01 | NULL | NULL |

#### Input: `tc_flow.src_pledge`

| facility_id | coll_id | pledge_rank |
| :--- | :--- | ---: |
| F1 | C1 | 1 |

#### Input: `tc_flow.src_guarantee`

| guar_id | facility_id | guarantor_id | currency | guar_amount | issue_date | maturity_date | seller_call_date |
| :--- | :--- | :--- | :--- | ---: | :--- | :--- | :--- |
| G1 | F1 | B1 | HKD | 400.00 | 2024-01-01 | 2030-12-31 | NULL |
| G2 | FD | B1 | HKD | 400.00 | 2024-01-01 | 2030-12-31 | NULL |

#### Input: `tc_flow.src_property`

| prop_id | origination_val_hkd | current_val_hkd | reval_trigger | is_regulatory_rre |
| :--- | ---: | ---: | :--- | :--- |
| P1 | 1000.00 | 1000.00 | false | true |

#### Input: `tc_flow.src_mortgage`

| facility_id | prop_id | lien_rank | loan_currency | income_currency | is_fx_hedged | is_ipre | drawn_bal | accrued_int | undrawn_limit | ccf | pd_raw | lgd_raw | el_be_rate | is_default | specific_provision | general_provision |
| :--- | :--- | ---: | :--- | :--- | :--- | :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | :--- | ---: | ---: |
| M1 | P1 | 1 | HKD | HKD | false | false | 100.00 | 0.00 | 0.00 | 1.000000 | 0.010000 | 0.200000 | 0.000000 | false | 0.00 | 0.00 |

#### Expect: `tc_flow.out_facility`

| facility_id | asset_class | ead | lgd_star | irb_rwa | el | ltv | stc_rw | stc_rwa |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| F1 | LARGE_CORP | 1000.00 | 0.315 | 423.16735175638 | 2.79 | NULL | 1.000000 | 1000.0 |
| FD | DEFAULTED | 100.00 | 0.75 | 0.0 | 75.0 | NULL | 1.000000 | 100.0 |
| M1 | RETAIL_RESIDENTIAL_MORTGAGE | 100.00 | 0.2 | 25.066189138687 | 0.2 | 0.1000000000 | 0.200000 | 20.0 |

#### Expect: `tc_flow.out_portion`

| facility_id | portion_id | asset_class | pd_band | pd | lgd | ead | irb_rwa | el |
| :--- | :--- | :--- | :--- | ---: | ---: | ---: | ---: | ---: |
| F1 | OWN | LARGE_CORP | 0.75-2.50% | 0.020000 | 0.225 | 600.000000 | 344.56268627475 | 2.7 |
| F1 | G1 | BANK | 0.00-0.15% | 0.000500 | 0.45 | 400.000000 | 78.604665481627 | 0.09 |
| FD | OWN | DEFAULTED | DEFAULT | 1.000000 | 0.75 | 100.000000 | 0.0 | 75.0 |
| M1 | OWN | RETAIL_RESIDENTIAL_MORTGAGE | 0.75-2.50% | 0.010000 | 0.2 | 100.000000 | 25.066189138687 | 0.2 |

#### Expect: `tc_flow.out_guar`

| guar_id | covered |
| :--- | ---: |
| G1 | 400.000000 |
| G2 | 0.000000 |

#### Expect: `tc_flow.rpt_output_floor_check`

| irb_rwa | stc_rwa | floor_rwa | floor_addon | final_rwa |
| ---: | ---: | ---: | ---: | ---: |
| 448.23000000 | 1120.00000000 | 812.00000000 | 363.77000000 | 812.00000000 |

#### Expect: `tc_flow.rpt_el_ep_reconcile`

| total_el | total_ep | shortfall | excess |
| ---: | ---: | ---: | ---: |
| 77.99 | 21.00 | 56.99 | 0.00 |
