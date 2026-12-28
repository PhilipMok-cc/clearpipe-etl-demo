-- Trace back: which loans, collateral, allocated amounts and f_MM make up one cell of report 1. The last three columns are empty for guaranteed parts and parts without collateral.
SELECT p.facility_id, p.portion_id, p.ead AS portion_ead, a.coll_id, a.e_s, a.f_mm
FROM portion p
LEFT JOIN alloc a ON a.facility_id = p.facility_id AND p.portion_id = 'OWN'
WHERE p.asset_class = $asset_class AND p.pd_band = $pd_band
ORDER BY p.facility_id, p.portion_id, a.coll_id
