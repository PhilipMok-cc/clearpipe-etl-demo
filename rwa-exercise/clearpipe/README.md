# The exercise in ClearPipe

In this folder (the commands are also in `commands.json`):

```bash
clearpipe test pipelines/rwa.pipe.md
clearpipe run pipelines/rwa.pipe.md -p in_dir=<input folder> -p out_dir=<output folder>
clearpipe query - -t portion=<output>/out_portion.parquet -t alloc=<output>/out_alloc.parquet \
  -p asset_class=BANK -p 'pd_band=0.15-0.25%' < sql/trace.sql
```

For another date add `-p as_of_date=2026-12-31`.

Steps, with the sections of `pipelines/rwa.pipe.md`:

1. Sources and the parameters of the rules (1, 2).
2. Classes of borrowers, PD, and K per unit of LGD; guarantors use the same table (3).
3. Loans in HKD, EAD, LGD_U, STC weights (4).
4. Maturity and currency mismatch, the same rules for collateral and guarantees (5).
5. Collateral waterfall (6), then guarantee substitution with the EAD that is left (7).
6. LGD\*, RWA and EL per loan (8); running LTV, IRB and STC of mortgages (9).
7. Both books together, the split details, four reports, output (10 to 12).
8. Reconciliation (13): row counts, EAD, conservation of collateral. If they do not agree, the run stops and publishes nothing. Tests (14).

To change a rule, change only `config/regulation.csv`: LGD, haircuts, weights, CCF, floor. A new kind of collateral needs one `COLL_HC` and one `COLL_LGD_S` row; if either is missing, `cnt_supply` stops the run. External rating weights come from the input `ref_stc_rw`. Maturity rules (1, 0.25 and 5 years) and the constants of the formulas are in the pipeline.
