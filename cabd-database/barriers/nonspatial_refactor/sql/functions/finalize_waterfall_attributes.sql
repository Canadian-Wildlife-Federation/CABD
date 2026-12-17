-- Independent, all-waterfalls post-publish calculations.
-- Run directly with SELECT cabd.finalize_waterfall_attributes();
-- When called from publish_waterfall_updates, it shares the caller transaction.
-- Preserves the active rules in waterfalls_final_attribute_update.sql.
CREATE OR REPLACE FUNCTION cabd.finalize_waterfall_attributes()
RETURNS void
LANGUAGE plpgsql
AS $function$
BEGIN
  -- Never leave passability NULL. Preserve all existing non-NULL values.
  UPDATE waterfalls.waterfalls
  SET passability_status_code = CASE
    WHEN fall_height_m >= 5 THEN 1
    WHEN fall_height_m < 5 THEN 2
    ELSE 4
  END
  WHERE passability_status_code IS NULL;

  UPDATE waterfalls.waterfalls AS falls
  SET province_territory_code = n.code
  FROM cabd.province_territory_codes AS n
  WHERE ST_Contains(n.geometry, falls.snapped_point)
    AND falls.province_territory_code IS NULL;

  UPDATE waterfalls.waterfalls
  SET province_territory_code = 'us'
  WHERE province_territory_code IS NULL;

  UPDATE waterfalls.waterfalls AS falls
  SET nhn_watershed_id = n.id
  FROM cabd.nhn_workunit AS n
  WHERE ST_Contains(n.polygon, falls.snapped_point)
    AND falls.nhn_watershed_id IS NULL;

  UPDATE waterfalls.waterfalls AS falls
  SET municipality = n.csdname
  FROM cabd.census_subdivisions AS n
  WHERE ST_Contains(n.geometry, falls.snapped_point)
    AND falls.municipality IS NULL;

  -- CHyF waterbody-name queries were commented out in the original;
  -- they are intentionally not activated here.

  UPDATE waterfalls.waterfalls
  SET complete_level_code = CASE
    WHEN (fall_name_en IS NOT NULL OR fall_name_fr IS NOT NULL)
         AND fall_height_m IS NOT NULL THEN 3
    WHEN (fall_name_en IS NOT NULL OR fall_name_fr IS NOT NULL)
         OR fall_height_m IS NOT NULL THEN 2
    ELSE 1
  END
  WHERE complete_level_code IS DISTINCT FROM CASE
    WHEN (fall_name_en IS NOT NULL OR fall_name_fr IS NOT NULL)
         AND fall_height_m IS NOT NULL THEN 3
    WHEN (fall_name_en IS NOT NULL OR fall_name_fr IS NOT NULL)
         OR fall_height_m IS NOT NULL THEN 2
    ELSE 1
  END;
END;
$function$;
