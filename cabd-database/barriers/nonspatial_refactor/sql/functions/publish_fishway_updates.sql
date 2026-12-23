-- YAML-driven attribute mapping and provenance, shared checks, deferred updates,
-- and transactional finalization across all live fishways.

-- Publish fishways from a staging table into live tables.
-- Keeps unresolved rows missing data_source in staging for later reprocessing.
-- Blocks rows that reference a missing dam (dam_id not present in dams.dams),
-- leaving them in staging (not deleted).

DROP FUNCTION IF EXISTS cabd.publish_fishway_updates(regclass, text[], text[]);

CREATE OR REPLACE FUNCTION cabd.publish_fishway_updates(staging_table regclass, attr_columns text[], ds_columns text[])
RETURNS integer
LANGUAGE plpgsql
AS $$
DECLARE
  deleted_from_staging integer := 0;
  attr_set_clause text;
  ds_set_clause text;
BEGIN
  -- Ensure required columns exist
  EXECUTE format('ALTER TABLE %s ADD COLUMN IF NOT EXISTS data_source uuid', staging_table);
  EXECUTE format('ALTER TABLE %s ADD COLUMN IF NOT EXISTS blocked_reason text', staging_table);
  EXECUTE format('ALTER TABLE %s ADD COLUMN IF NOT EXISTS blocked_at timestamptz', staging_table);

  -- Normalize submission timestamps before checking for ordered conflicts.
  BEGIN
    EXECUTE format('ALTER TABLE %s ALTER COLUMN submitted_on TYPE timestamptz USING submitted_on::timestamptz', staging_table);
  EXCEPTION WHEN others THEN
    NULL;
  END;

  -- Retry blocks previously set by this publisher, then re-evaluate checks.
  EXECUTE format('ALTER TABLE %s ADD COLUMN IF NOT EXISTS blocked_check text', staging_table);
  EXECUTE format($q$
    UPDATE %s SET processing_status = 'ready', blocked_reason = NULL,
      blocked_at = NULL, blocked_check = NULL
    WHERE processing_status = 'blocked'
      AND (blocked_check IS NOT NULL
           OR blocked_reason = 'missing data source in cabd.data_source')
  $q$, staging_table);
  EXECUTE format($q$
    UPDATE %1$s u SET processing_status = 'blocked',
      blocked_reason = c.reasons, blocked_check = c.codes, blocked_at = now()
    FROM (
      SELECT id, string_agg(issue, '; ' ORDER BY issue_code) reasons,
        string_agg(issue_code, ',' ORDER BY issue_code) codes
      FROM cabd.check_fishway_updates(%1$L::regclass, false)
      WHERE severity = 'block' GROUP BY id
    ) c WHERE u.id = c.id AND u.processing_status = 'ready'
  $q$, staging_table);
  -- Wait for a new fishway to be inserted before applying its modify/delete.
  EXECUTE format($q$
    UPDATE %1$s u SET processing_status = 'wait'
    FROM cabd.check_fishway_updates(%1$L::regclass, false) c
    WHERE c.id = u.id AND c.issue_code = 'waiting_on_new_feature'
      AND u.processing_status = 'ready'
  $q$, staging_table);
  -- Snapshot ready rows at start
  CREATE TEMP TABLE _fish_ready (id integer PRIMARY KEY) ON COMMIT DROP;
  EXECUTE format($q$
    INSERT INTO _fish_ready (id)
    SELECT id
    FROM %s
    WHERE processing_status = 'ready'
  $q$, staging_table);

  IF NOT EXISTS (SELECT 1 FROM _fish_ready) THEN
    EXECUTE format($q$UPDATE %s SET processing_status = 'ready' WHERE processing_status = 'wait'$q$, staging_table);
    PERFORM cabd.finalize_fishway_attributes();
    RETURN 0;
  END IF;

  -- Resolve data sources for this batch only
  EXECUTE format($q$
    UPDATE %s u
    SET data_source = ds.id
    FROM cabd.data_source ds
    WHERE u.id IN (SELECT id FROM _fish_ready)
      AND lower(ds.name) = lower(btrim(u.data_source_short_name))
  $q$, staging_table);

  -- Publish only the first eligible modify/delete per feature in each run.
  EXECUTE format($q$
    WITH ordered AS (
      SELECT id, row_number() OVER
        (PARTITION BY cabd_id ORDER BY submitted_on, id) rn
      FROM %s WHERE processing_status = 'ready'
        AND entry_classification IN ('modify feature','delete feature')
    ) UPDATE %s SET processing_status = 'wait'
      WHERE id IN (SELECT id FROM ordered WHERE rn > 1)
  $q$, staging_table, staging_table);
  CREATE TEMP TABLE _fish_publishable (id integer PRIMARY KEY) ON COMMIT DROP;
  EXECUTE format($q$
    INSERT INTO _fish_publishable (id)
    SELECT u.id FROM %s u JOIN _fish_ready r ON r.id = u.id
    WHERE u.processing_status = 'ready'
      AND (u.entry_classification = 'delete feature' OR u.data_source IS NOT NULL)
  $q$, staging_table);
  IF NOT EXISTS (SELECT 1 FROM _fish_publishable) THEN
    EXECUTE format($q$UPDATE %s SET processing_status = 'ready' WHERE processing_status = 'wait'$q$, staging_table);
    PERFORM cabd.finalize_fishway_attributes();
    RETURN 0;
  END IF;
  ---------------------------------------------------------------------------
  -- DELETE FEATURES (publishable only)
  ---------------------------------------------------------------------------
  EXECUTE format($q$
    DELETE FROM fishways.species_mapping
    WHERE fishway_id IN (
      SELECT u.cabd_id
      FROM %s u
      JOIN _fish_publishable p ON p.id = u.id
      WHERE u.entry_classification = 'delete feature'
    )
  $q$, staging_table);

  EXECUTE format($q$
    DELETE FROM fishways.fishways_attribute_source
    WHERE cabd_id IN (
      SELECT u.cabd_id
      FROM %s u
      JOIN _fish_publishable p ON p.id = u.id
      WHERE u.entry_classification = 'delete feature'
    )
  $q$, staging_table);

  EXECUTE format($q$
    DELETE FROM fishways.fishways_feature_source
    WHERE cabd_id IN (
      SELECT u.cabd_id
      FROM %s u
      JOIN _fish_publishable p ON p.id = u.id
      WHERE u.entry_classification = 'delete feature'
    )
  $q$, staging_table);

  EXECUTE format($q$
    DELETE FROM fishways.fishways
    WHERE cabd_id IN (
      SELECT u.cabd_id
      FROM %s u
      JOIN _fish_publishable p ON p.id = u.id
      WHERE u.entry_classification = 'delete feature'
    )
  $q$, staging_table);

  ---------------------------------------------------------------------------
  -- INSERT NEW FEATURES (geometry only)
  ---------------------------------------------------------------------------
  EXECUTE format($q$
      INSERT INTO fishways.fishways (
          cabd_id,
          province_territory_code,
          original_point,
          fishpass_type_code
      )
      SELECT
          u.cabd_id,
          u.province_territory_code,
          ST_SetSRID(
              ST_MakePoint(u.longitude::float, u.latitude::float),
              4617
          ),
          COALESCE(
              u.fishpass_type_code,
              (
                  SELECT code
                  FROM cabd.upstream_passage_type_codes
                  WHERE name_en = 'Unknown'
              )
          )
      FROM %s u
      JOIN _fish_publishable p ON p.id = u.id
      WHERE u.entry_classification = 'new feature'
        AND u.latitude IS NOT NULL
        AND u.longitude IS NOT NULL
      ON CONFLICT (cabd_id) DO NOTHING
  $q$, staging_table);

  ---------------------------------------------------------------------------
  -- ENSURE SOURCE TRACKING ROWS EXIST
  ---------------------------------------------------------------------------
  EXECUTE format($q$
    INSERT INTO fishways.fishways_attribute_source (cabd_id)
    SELECT DISTINCT u.cabd_id
    FROM %s u
    JOIN _fish_publishable p ON p.id = u.id
    WHERE u.entry_classification IN ('new feature','modify feature')
    ON CONFLICT (cabd_id) DO NOTHING
  $q$, staging_table);

  EXECUTE format($q$
    INSERT INTO fishways.fishways_feature_source (cabd_id, datasource_id)
    SELECT DISTINCT u.cabd_id, u.data_source
    FROM %s u
    JOIN _fish_publishable p ON p.id = u.id
    WHERE u.entry_classification IN ('new feature','modify feature')
      AND u.data_source IS NOT NULL
    ON CONFLICT DO NOTHING
  $q$, staging_table);

  ---------------------------------------------------------------------------
  -- Geometry provenance before overwriting original_point.
  EXECUTE format($q$
    UPDATE fishways.fishways_attribute_source fs
    SET original_point_ds = u.data_source
    FROM %s u JOIN _fish_publishable p ON p.id = u.id
    JOIN fishways.fishways f ON f.cabd_id = u.cabd_id
    WHERE fs.cabd_id = u.cabd_id
      AND u.entry_classification IN ('new feature','modify feature')
      AND u.latitude IS NOT NULL AND u.longitude IS NOT NULL
      AND (u.entry_classification = 'new feature'
        OR f.original_point IS DISTINCT FROM
           ST_SetSRID(ST_MakePoint(u.longitude::float, u.latitude::float), 4617))
  $q$, staging_table);
  ---------------------------------------------------------------------------
  -- MODIFY FEATURES: MOVE GEOMETRY IF PROVIDED
  ---------------------------------------------------------------------------
  EXECUTE format($q$
    UPDATE fishways.fishways f
    SET original_point = ST_SetSRID(ST_MakePoint(u.longitude::float, u.latitude::float), 4617)
    FROM %s u
    JOIN _fish_publishable p ON p.id = u.id
    WHERE u.entry_classification = 'modify feature'
      AND u.latitude IS NOT NULL
      AND u.longitude IS NOT NULL
      AND f.cabd_id = u.cabd_id
  $q$, staging_table);

  ---------------------------------------------------------------------------
  -- LINKAGE: SET dam_id when provided (publishable only; blocked already removed)
  ---------------------------------------------------------------------------
  EXECUTE format($q$
    UPDATE fishways.fishways f
    SET dam_id = u.dam_id
    FROM %s u
    JOIN _fish_publishable p ON p.id = u.id
    WHERE u.entry_classification IN ('new feature','modify feature')
      AND u.dam_id IS NOT NULL
      AND f.cabd_id = u.cabd_id
      AND (f.dam_id IS DISTINCT FROM u.dam_id)
  $q$, staging_table);

  ---------------------------------------------------------------------------
  -- Provenance must be calculated before live attribute values change.
  SELECT string_agg(format(
    '%I = CASE WHEN u.%I IS NOT NULL AND u.%I IS DISTINCT FROM f.%I THEN u.data_source ELSE fs.%I END',
    col || '_ds', col, col, col, col || '_ds'), ', ')
  INTO ds_set_clause FROM unnest(ds_columns) col;
  IF ds_set_clause IS NOT NULL THEN
    EXECUTE format($q$
      UPDATE fishways.fishways_attribute_source fs SET %s
      FROM fishways.fishways f, %s u
      WHERE fs.cabd_id = f.cabd_id AND f.cabd_id = u.cabd_id
        AND u.id IN (SELECT id FROM _fish_publishable)
        AND u.entry_classification IN ('new feature','modify feature')
    $q$, ds_set_clause, staging_table);
  END IF;
  SELECT string_agg(format(
    '%I = CASE WHEN u.%I IS NOT NULL AND u.%I IS DISTINCT FROM f.%I THEN u.%I ELSE f.%I END',
    col, col, col, col, col, col), ', ')
  INTO attr_set_clause FROM unnest(attr_columns) col;
  IF attr_set_clause IS NOT NULL THEN
    EXECUTE format($q$
      UPDATE fishways.fishways f SET %s FROM %s u
      WHERE f.cabd_id = u.cabd_id AND u.id IN (SELECT id FROM _fish_publishable)
        AND u.entry_classification IN ('new feature','modify feature')
    $q$, attr_set_clause, staging_table);
  END IF;
  ---------------------------------------------------------------------------
  -- SPECIES MAPPING (publishable only; keeps current heuristic)
  ---------------------------------------------------------------------------
  EXECUTE format($q$
    INSERT INTO fishways.species_mapping (fishway_id, species_id, known_to_use)
    SELECT u.cabd_id, s.id, true
    FROM %s u
    JOIN _fish_publishable p ON p.id = u.id
    JOIN cabd.fish_species s
      ON u.known_use ILIKE '%%' || s.common_name || '%%'
    ON CONFLICT DO NOTHING
  $q$, staging_table);

  EXECUTE format($q$
    INSERT INTO fishways.species_mapping (fishway_id, species_id, known_to_use)
    SELECT u.cabd_id, s.id, false
    FROM %s u
    JOIN _fish_publishable p ON p.id = u.id
    JOIN cabd.fish_species s
      ON u.known_notuse ILIKE '%%' || s.common_name || '%%'
    ON CONFLICT DO NOTHING
  $q$, staging_table);

  ---------------------------------------------------------------------------
  -- DELETE successfully published rows from staging (publishable only)
  -- Leaves:
  --   - rows with data_source missing (still ready, data_source NULL)
  --   - rows blocked due to missing dam
  ---------------------------------------------------------------------------
  EXECUTE format($q$
    DELETE FROM %s u
    USING _fish_publishable p
    WHERE u.id = p.id
  $q$, staging_table);

  GET DIAGNOSTICS deleted_from_staging = ROW_COUNT;
  EXECUTE format($q$UPDATE %s SET processing_status = 'ready' WHERE processing_status = 'wait'$q$, staging_table);
  PERFORM cabd.finalize_fishway_attributes();
  RETURN deleted_from_staging;
END;
$$;