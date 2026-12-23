-- Reusable all-fishways finalization. Call again after dam updates if needed.
-- Fishway provenance uses _ds; dam provenance uses _dsid.
CREATE OR REPLACE FUNCTION cabd.finalize_fishway_attributes()
RETURNS void LANGUAGE plpgsql AS $final$
BEGIN
  UPDATE fishways.fishways f SET province_territory_code = n.code
  FROM cabd.province_territory_codes n
  WHERE f.province_territory_code IS NULL
    AND ST_Contains(n.geometry, f.original_point);
  UPDATE fishways.fishways SET province_territory_code = 'us'
  WHERE province_territory_code IS NULL;
  UPDATE fishways.fishways f SET nhn_watershed_id = n.id
  FROM cabd.nhn_workunit n
  WHERE f.nhn_watershed_id IS NULL AND ST_Contains(n.polygon, f.original_point);
  UPDATE fishways.fishways f SET municipality = n.csdname
  FROM cabd.census_subdivisions n
  WHERE f.municipality IS NULL AND ST_Contains(n.geometry, f.original_point);

  -- Spatial association only for currently unlinked fishways. Deterministic
  -- nearest dam within 100 m; retain explicit submitted associations.
  UPDATE fishways.fishways f
  SET dam_id = (
    SELECT d.cabd_id FROM dams.dams d
    WHERE d.snapped_point IS NOT NULL AND f.original_point IS NOT NULL
      AND ST_DWithin(f.original_point::geography, d.snapped_point::geography, 100)
    ORDER BY ST_Distance(f.original_point::geography, d.snapped_point::geography), d.cabd_id
    LIMIT 1
  )
  WHERE f.dam_id IS NULL AND f.original_point IS NOT NULL
    AND EXISTS (SELECT 1 FROM dams.dams d WHERE d.snapped_point IS NOT NULL
      AND ST_DWithin(f.original_point::geography, d.snapped_point::geography, 100));

  -- A qualifying associated fishway can supply upstream passage type.
  -- Choose deterministically when multiple fishways refer to the same dam.
  WITH selected AS (
    SELECT DISTINCT ON (f.dam_id)
      f.dam_id, f.fishpass_type_code, fs.fishpass_type_code_ds
    FROM fishways.fishways f
    LEFT JOIN fishways.fishways_attribute_source fs ON fs.cabd_id = f.cabd_id
    WHERE f.dam_id IS NOT NULL AND f.fishpass_type_code IS NOT NULL
      AND f.fishpass_type_code IS DISTINCT FROM
        (SELECT code FROM cabd.upstream_passage_type_codes WHERE name_en = 'Unknown')
    ORDER BY f.dam_id, f.cabd_id
  ), changed AS (
    UPDATE dams.dams d SET up_passage_type_code = s.fishpass_type_code
    FROM selected s WHERE d.cabd_id = s.dam_id
      AND d.up_passage_type_code IS DISTINCT FROM s.fishpass_type_code
    RETURNING d.cabd_id
  )
  UPDATE dams.dams_attribute_source ds
  SET up_passage_type_code_dsid = s.fishpass_type_code_ds
  FROM selected s JOIN changed c ON c.cabd_id = s.dam_id
  WHERE ds.cabd_id = s.dam_id AND s.fishpass_type_code_ds IS NOT NULL;

  UPDATE fishways.fishways
  SET fishpass_type_code = (SELECT code FROM cabd.upstream_passage_type_codes WHERE name_en = 'Unknown')
  WHERE fishpass_type_code IS NULL;
END;
$final$;
