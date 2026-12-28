"""Cut the entangled pool (3 components of 50 loans x 20 collaterals) out of a data set, to time it alone.

    python subset.py S E
"""
import os, sys
import duckdb

src, out = sys.argv[1:]
os.makedirs(out, exist_ok=True)
fac = "(starts_with(facility_id, 'TF2_') or facility_id in ('TF6', 'TF8E'))"  # one or two guarantees, so no table is empty
for table, where in {
    "fact_facility": fac, "map_fac_coll": fac, "dim_collateral": "starts_with(coll_id, 'TC2_')",
    "dim_obligor": f"obligor_id in ('TO6G', 'TO8EG') or obligor_id in (select obligor_id from '{src}/fact_facility.parquet' where {fac})",
    "fact_guarantee": "facility_id in ('TF6', 'TF8E')", "fact_retail_mortgage": "facility_id in ('TM4_1', 'TM4_2')",
    "dim_property": "prop_id = 'TP4'", "ref_fx_rates": "true", "ref_stc_rw": "true",
}.items():
    duckdb.sql(f"copy (select * from '{src}/{table}.parquet' where {where}) to '{out}/{table}.parquet' (format parquet)")
