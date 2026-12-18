BEGIN;
ALTER TABLE waterfalls.waterfalls ADD COLUMN IF NOT EXISTS passability_status_note text;
COMMENT ON COLUMN waterfalls.waterfalls.passability_status_note IS 'Unstructured notes to provide context for the assigned passability status code (e.g., species restrictions).';
ALTER TABLE cabd.waterfall_updates ADD COLUMN IF NOT EXISTS passability_status_note text;
ALTER TABLE waterfalls.waterfalls_attribute_source ADD COLUMN IF NOT EXISTS passability_status_note_ds uuid;

ALTER TABLE cabd.waterfall_updates
  ADD COLUMN IF NOT EXISTS fall_name_2_en varchar(512),
  ADD COLUMN IF NOT EXISTS fall_name_2_fr varchar(512),
  ADD COLUMN IF NOT EXISTS passability_status_note text;

DO $block$
BEGIN
 IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conrelid='waterfalls.waterfalls_attribute_source'::regclass AND conname='waterfalls_attribute_source_passability_status_note_ds_fkey') THEN
  ALTER TABLE waterfalls.waterfalls_attribute_source ADD CONSTRAINT waterfalls_attribute_source_passability_status_note_ds_fkey FOREIGN KEY (passability_status_note_ds) REFERENCES cabd.data_source(id) ON UPDATE NO ACTION ON DELETE NO ACTION;
 END IF;
END;
$block$;
DO $block$
DECLARE v text;
BEGIN
 FOREACH v IN ARRAY ARRAY['cabd.waterfalls_view','cabd.waterfalls_ncc_view'] LOOP
  IF NOT EXISTS (SELECT 1 FROM cabd.feature_type_metadata WHERE view_name=v AND field_name='passability_status_note') THEN
   UPDATE cabd.feature_type_metadata SET vw_simple_order=vw_simple_order+1 WHERE view_name=v AND vw_simple_order>=9;
   UPDATE cabd.feature_type_metadata SET vw_all_order=vw_all_order+1 WHERE view_name=v AND vw_all_order>=14;
   INSERT INTO cabd.feature_type_metadata(view_name,field_name,name_en,description_en,is_link,data_type,vw_simple_order,vw_all_order,include_vector_tile,name_fr,description_fr,is_name_search,shape_field_name)
   VALUES(v,'passability_status_note','Passability Status Note','Unstructured notes to provide context for the assigned passability status code (e.g., species restrictions).',false,'text',9,14,false,'Note sur l’état du passage','Unstructured notes to provide context for the assigned passability status code (e.g., species restrictions).',false,'passnote');
  END IF;
 END LOOP;
END;
$block$;
-- Add the new field at the END to preserve existing view column order.
CREATE OR REPLACE VIEW cabd.waterfalls_view_en AS
SELECT
    w.cabd_id,
    'features/datasources/'::text || w.cabd_id AS datasource_url,
    'waterfalls'::text AS feature_type,
    st_y(w.snapped_point) AS latitude,
    st_x(w.snapped_point) AS longitude,
    w.fall_name_en,
    w.fall_name_fr,
    w.fall_name_2_en,
    w.fall_name_2_fr,
    w.waterbody_name_en,
    w.waterbody_name_fr,
    w.nhn_watershed_id,
    nhn.name_en AS nhn_watershed_name,
    w.province_territory_code,
    pt.name_en AS province_territory,
    w.municipality,
    w.fall_height_m,
    w.last_modified,
    w.use_analysis,
    w.comments,
    w.complete_level_code,
    cl.name_en AS complete_level,
    w.passability_status_code,
    ps.name_en AS passability_status,
    CASE WHEN up.cabd_id IS NOT NULL THEN true ELSE false END AS updates_pending,
    w.include_in_act,
    CASE WHEN w.snapped_point IS NULL THEN w.original_point ELSE w.snapped_point END AS geometry,
    w.passability_status_note
FROM waterfalls.waterfalls w
JOIN cabd.province_territory_codes pt ON w.province_territory_code::text = pt.code::text
LEFT JOIN waterfalls.waterfall_complete_level_codes cl ON cl.code = w.complete_level_code
LEFT JOIN cabd.nhn_workunit nhn ON nhn.id::text = w.nhn_watershed_id::text
LEFT JOIN cabd.passability_status_codes ps ON ps.code = w.passability_status_code
LEFT JOIN cabd.updates_pending up ON up.cabd_id = w.cabd_id;
ALTER VIEW cabd.waterfalls_view_en OWNER TO cabd;
GRANT SELECT ON cabd.waterfalls_view_en TO PUBLIC;
GRANT ALL ON cabd.waterfalls_view_en TO alexl, cabd;
GRANT SELECT ON cabd.waterfalls_view_en TO cwf_user, foundry_viewer;
GRANT SELECT ON cabd.waterfalls_view_en TO egouge;


-- Add the new field at the END to preserve existing view column order.
CREATE OR REPLACE VIEW cabd.waterfalls_view_fr AS
SELECT
    w.cabd_id,
    'features/datasources/'::text || w.cabd_id AS datasource_url,
    'waterfalls'::text AS feature_type,
    st_y(w.snapped_point) AS latitude,
    st_x(w.snapped_point) AS longitude,
    w.fall_name_en,
    w.fall_name_fr,
    w.fall_name_2_en,
    w.fall_name_2_fr,
    w.waterbody_name_en,
    w.waterbody_name_fr,
    w.nhn_watershed_id,
    nhn.name_fr AS nhn_watershed_name,
    w.province_territory_code,
    pt.name_fr AS province_territory,
    w.municipality,
    w.fall_height_m,
    w.last_modified,
    w.use_analysis,
    w.comments,
    w.complete_level_code,
    cl.name_fr AS complete_level,
    w.passability_status_code,
    ps.name_fr AS passability_status,
    CASE WHEN up.cabd_id IS NOT NULL THEN true ELSE false END AS updates_pending,
    w.include_in_act,
    CASE WHEN w.snapped_point IS NULL THEN w.original_point ELSE w.snapped_point END AS geometry,
    w.passability_status_note
FROM waterfalls.waterfalls w
JOIN cabd.province_territory_codes pt ON w.province_territory_code::text = pt.code::text
LEFT JOIN waterfalls.waterfall_complete_level_codes cl ON cl.code = w.complete_level_code
LEFT JOIN cabd.nhn_workunit nhn ON nhn.id::text = w.nhn_watershed_id::text
LEFT JOIN cabd.passability_status_codes ps ON ps.code = w.passability_status_code
LEFT JOIN cabd.updates_pending up ON up.cabd_id = w.cabd_id;
ALTER VIEW cabd.waterfalls_view_fr OWNER TO cabd;
GRANT SELECT ON cabd.waterfalls_view_fr TO PUBLIC;
GRANT ALL ON cabd.waterfalls_view_fr TO alexl, cabd;
GRANT SELECT ON cabd.waterfalls_view_fr TO cwf_user, foundry_viewer;
GRANT SELECT ON cabd.waterfalls_view_fr TO egouge;


-- Add the new field at the END to preserve existing view column order.
CREATE OR REPLACE VIEW cabd.waterfalls_ncc_view_en AS
SELECT
    w.cabd_id,
    'features/datasources/'::text || w.cabd_id AS datasource_url,
    'waterfalls_ncc'::text AS feature_type,
    st_y(st_transform(w.snapped_ncc, 4617)) AS latitude,
    st_x(st_transform(w.snapped_ncc, 4617)) AS longitude,
    w.fall_name_en,
    w.fall_name_fr,
    w.fall_name_2_en,
    w.fall_name_2_fr,
    w.waterbody_name_en,
    w.waterbody_name_fr,
    w.nhn_watershed_id,
    nhn.name_en AS nhn_watershed_name,
    w.province_territory_code,
    pt.name_en AS province_territory,
    w.municipality,
    w.fall_height_m,
    w.last_modified,
    w.use_analysis,
    w.comments,
    w.complete_level_code,
    cl.name_en AS complete_level,
    w.passability_status_code,
    ps.name_en AS passability_status,
    CASE WHEN up.cabd_id IS NOT NULL THEN true ELSE false END AS updates_pending,
    w.chu_12_id,
    w.chu_10_id,
    w.chu_8_id,
    w.chu_6_id,
    w.chu_4_id,
    w.chu_2_id,
    w.include_in_act,
    w.snapped_ncc AS geometry,
    w.passability_status_note
FROM waterfalls.waterfalls w
JOIN cabd.province_territory_codes pt ON w.province_territory_code::text = pt.code::text
LEFT JOIN waterfalls.waterfall_complete_level_codes cl ON cl.code = w.complete_level_code
LEFT JOIN cabd.nhn_workunit nhn ON nhn.id::text = w.nhn_watershed_id::text
LEFT JOIN cabd.passability_status_codes ps ON ps.code = w.passability_status_code
LEFT JOIN cabd.updates_pending up ON up.cabd_id = w.cabd_id;
ALTER VIEW cabd.waterfalls_ncc_view_en OWNER TO cabd;
GRANT ALL ON cabd.waterfalls_ncc_view_en TO alexl, cabd;
GRANT SELECT ON cabd.waterfalls_ncc_view_en TO cwf_user, foundry_viewer;


-- Add the new field at the END to preserve existing view column order.
CREATE OR REPLACE VIEW cabd.waterfalls_ncc_view_fr AS
SELECT
    w.cabd_id,
    'features/datasources/'::text || w.cabd_id AS datasource_url,
    'waterfalls_ncc'::text AS feature_type,
    st_y(st_transform(w.snapped_ncc, 4617)) AS latitude,
    st_x(st_transform(w.snapped_ncc, 4617)) AS longitude,
    w.fall_name_en,
    w.fall_name_fr,
    w.fall_name_2_en,
    w.fall_name_2_fr,
    w.waterbody_name_en,
    w.waterbody_name_fr,
    w.nhn_watershed_id,
    nhn.name_fr AS nhn_watershed_name,
    w.province_territory_code,
    pt.name_fr AS province_territory,
    w.municipality,
    w.fall_height_m,
    w.last_modified,
    w.use_analysis,
    w.comments,
    w.complete_level_code,
    cl.name_fr AS complete_level,
    w.passability_status_code,
    ps.name_fr AS passability_status,
    CASE WHEN up.cabd_id IS NOT NULL THEN true ELSE false END AS updates_pending,
    w.chu_12_id,
    w.chu_10_id,
    w.chu_8_id,
    w.chu_6_id,
    w.chu_4_id,
    w.chu_2_id,
    w.include_in_act,
    w.snapped_ncc AS geometry,
    w.passability_status_note
FROM waterfalls.waterfalls w
JOIN cabd.province_territory_codes pt ON w.province_territory_code::text = pt.code::text
LEFT JOIN waterfalls.waterfall_complete_level_codes cl ON cl.code = w.complete_level_code
LEFT JOIN cabd.nhn_workunit nhn ON nhn.id::text = w.nhn_watershed_id::text
LEFT JOIN cabd.passability_status_codes ps ON ps.code = w.passability_status_code
LEFT JOIN cabd.updates_pending up ON up.cabd_id = w.cabd_id;
ALTER VIEW cabd.waterfalls_ncc_view_fr OWNER TO cabd;
GRANT ALL ON cabd.waterfalls_ncc_view_fr TO alexl, cabd;
GRANT SELECT ON cabd.waterfalls_ncc_view_fr TO cwf_user, foundry_viewer;

COMMIT;
